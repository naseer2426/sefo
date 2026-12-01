package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naseer2426/sefo/internal/server"
	"github.com/naseer2426/sefo/protocol"
)

func TestOpenMigratesLegacyStateAfterIdentityValidation(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, ".sefo")
	if e := os.Mkdir(stateDir, 0700); e != nil {
		t.Fatal(e)
	}
	legacy := diskState{ServerURL: "http://example.test", VaultID: "v", Metadata: metadata{ClientID: "legacy-client", Initialized: true, Files: map[string]localFile{}}, Pending: map[string]pending{}}
	b, e := json.Marshal(legacy)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(stateDir, "state.json"), b, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = Open(context.Background(), Config{ServerURL: "http://example.test", Token: "x", VaultID: "v", LocalPath: root, ClientID: "wrong"}); e == nil {
		t.Fatal("accepted mismatched legacy replica identity")
	}
	c, e := Open(context.Background(), Config{ServerURL: "http://example.test", Token: "x", VaultID: "v", LocalPath: root})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if c.ClientID() != "legacy-client" {
		t.Fatalf("client id = %q", c.ClientID())
	}
	if _, e = os.Stat(filepath.Join(stateDir, "state.json")); !os.IsNotExist(e) {
		t.Fatalf("legacy state was not retired: %v", e)
	}
}

func TestMatchingRemoteTargetKeepsExistingFile(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	h := httptest.NewServer(s.Handler())
	defer h.Close()
	ctx := context.Background()
	a := testReplica(t, h.URL, t.TempDir())
	if e = a.Update(ctx, "same.md", func([]byte) ([]byte, error) { return []byte("same bytes\n"), nil }); e != nil {
		t.Fatal(e)
	}
	b := testReplica(t, h.URL, t.TempDir())
	m, e := b.getManifest(ctx)
	if e != nil {
		t.Fatal(e)
	}
	f := m.Files[0]
	full := filepath.Join(b.root, "same.md")
	if e = os.WriteFile(full, []byte("same bytes\n"), 0600); e != nil {
		t.Fatal(e)
	}
	before, e := os.Stat(full)
	if e != nil {
		t.Fatal(e)
	}
	var v protocol.Version
	if e = b.request(ctx, "GET", b.route("/files/"+f.ID+"?client_id="+b.cfg.ClientID+"&revision=1"), nil, &v); e != nil {
		t.Fatal(e)
	}
	p := pending{Remote: true, Request: protocol.Submit{FileID: f.ID, Path: f.Path, Content: v.Content}, Response: &v, Prepared: true, Expected: v.Content, ExpectedExists: true, Target: v.Content, TargetExists: true}
	if e = b.materializeAck(ctx, f.ID, p); e != nil {
		t.Fatal(e)
	}
	after, e := os.Stat(full)
	if e != nil {
		t.Fatal(e)
	}
	if !os.SameFile(before, after) {
		t.Fatal("matching target was replaced")
	}
}

func testReplica(t *testing.T, url, dir string) *Client {
	t.Helper()
	c, e := Open(context.Background(), Config{ServerURL: url, Token: "secret", VaultID: "v", LocalPath: dir})
	if e != nil {
		t.Fatal(e)
	}
	return c
}
func TestLostSubmitResponseThenSecondUpdate(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	var drop atomic.Bool
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/vaults/v/submit" && drop.Swap(false) {
			rec := httptest.NewRecorder()
			s.Handler().ServeHTTP(rec, r)
			if rec.Code != 200 {
				t.Errorf("inner submit: %d %s", rec.Code, rec.Body.String())
			}
			http.Error(w, "lost response", 502)
			return
		}
		s.Handler().ServeHTTP(w, r)
	}))
	defer h.Close()
	c := testReplica(t, h.URL, t.TempDir())
	ctx := context.Background()
	drop.Store(true)
	if e = c.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("first\n"), nil }); e == nil {
		t.Fatal("expected simulated loss")
	}
	if e = c.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("second\n"), nil }); e != nil {
		t.Fatal(e)
	}
	b := testReplica(t, h.URL, t.TempDir())
	if _, e = b.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	data, _, _ := b.readLocal("a.md")
	if string(data) != "second\n" {
		t.Fatal(string(data))
	}
}

func TestLostTombstoneAckReplaysDurableAckIntent(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	aServer := httptest.NewServer(s.Handler())
	defer aServer.Close()
	ctx := context.Background()
	a := testReplica(t, aServer.URL, t.TempDir())
	if e = a.Update(ctx, "gone.md", func([]byte) ([]byte, error) { return []byte("old\n"), nil }); e != nil {
		t.Fatal(e)
	}
	if e = a.Delete(ctx, "gone.md"); e != nil {
		t.Fatal(e)
	}
	var drop atomic.Bool
	drop.Store(true)
	bServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/vaults/v/ack" && drop.Swap(false) {
			rec := httptest.NewRecorder()
			s.Handler().ServeHTTP(rec, r)
			if rec.Code < 200 || rec.Code >= 300 {
				t.Errorf("inner ack: %d %s", rec.Code, rec.Body.String())
			}
			http.Error(w, "lost ack response", http.StatusBadGateway)
			return
		}
		s.Handler().ServeHTTP(w, r)
	}))
	defer bServer.Close()
	b := testReplica(t, bServer.URL, t.TempDir())
	if _, e = b.Sync(ctx); e == nil {
		t.Fatal("expected simulated ACK response loss")
	}
	if len(b.state.Pending) == 0 {
		t.Fatal("lost ACK intent was not retained")
	}
	if _, e = b.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	if len(b.state.Pending) != 0 {
		t.Fatal("ACK intent was not cleared after replay")
	}
}
func TestRemoteApplyJournalSurvivesCrashBeforeMetadata(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	h := httptest.NewServer(s.Handler())
	defer h.Close()
	ctx := context.Background()
	a := testReplica(t, h.URL, t.TempDir())
	if e = a.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("downloaded\n"), nil }); e != nil {
		t.Fatal(e)
	}
	root := t.TempDir()
	b := testReplica(t, h.URL, root)
	m, e := b.getManifest(ctx)
	if e != nil {
		t.Fatal(e)
	}
	var v protocol.Version
	f := m.Files[0]
	if e = b.request(ctx, "GET", b.route("/files/"+f.ID+"?client_id="+b.cfg.ClientID+"&revision=1"), nil, &v); e != nil {
		t.Fatal(e)
	}
	p := pending{Remote: true, Request: protocol.Submit{FileID: f.ID, Path: f.Path, Deleted: true}, Response: &v, Prepared: true, ExpectedExists: false, TargetExists: true, Target: v.Content}
	if e = b.savePending(f.ID, p); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(root, "a.md"), v.Content, 0600); e != nil {
		t.Fatal(e)
	}
	// Simulate a newer server edit while B restarts from journal, not metadata.
	if e = a.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("newer\n"), nil }); e != nil {
		t.Fatal(e)
	}
	b = testReplica(t, h.URL, root)
	if _, e = b.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	data, _, _ := b.readLocal("a.md")
	if string(data) != "newer\n" {
		t.Fatalf("replayed old content: %s", data)
	}
}
func TestJournalOverflowDoesNotAcknowledgeUnseenRescan(t *testing.T) {
	c := &Client{statePath: filepath.Join(t.TempDir(), "state.json")}
	c.recordChangeLocked(Change{Path: "first"})
	batch := c.AppliedChanges()
	for i := 0; i < appliedLimit; i++ {
		c.recordChangeLocked(Change{Path: "more"})
	}
	if e := c.AcknowledgeChanges(len(batch)); e == nil {
		t.Fatal("accepted stale count checkpoint")
	}
	if e := c.AcknowledgeThrough(batch[0].Checkpoint); e != nil {
		t.Fatal(e)
	}
	changes := c.AppliedChanges()
	if len(changes) == 0 || changes[0].Action != "rescan" {
		t.Fatal("lost rescan")
	}
}

func TestFailedIndexAcknowledgementRemainsVisible(t *testing.T) {
	failSync := false
	ops := defaultStateStoreIO
	ops.sync = func(f *os.File) error {
		if failSync {
			return errors.New("injected sync failure")
		}
		return f.Sync()
	}
	state := diskState{Metadata: metadata{ClientID: "client", Files: map[string]localFile{}}, Pending: map[string]pending{}}
	store, e := installStateStoreWithIO(t.TempDir(), state, ops)
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	c := &Client{store: store, state: state}
	c.recordChangeLocked(Change{Path: "a.md", Action: "update"})
	if e = store.Save(c.state); e != nil {
		t.Fatal(e)
	}
	failSync = true
	if e = c.AcknowledgeThrough(c.state.NextChange); e == nil {
		t.Fatal("expected failed durable acknowledgement")
	}
	if got := c.ChangesSince(0); len(got) != 1 {
		t.Fatalf("failed acknowledgement hid durable event: %#v", got)
	}
}
func TestRunWatchesLocalFilesAndCancelsPromptly(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	h := httptest.NewServer(s.Handler())
	defer h.Close()
	a := testReplica(t, h.URL, t.TempDir())
	b := testReplica(t, h.URL, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- a.Run(ctx) }()
	go func() { done <- b.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	if e = os.WriteFile(filepath.Join(a.root, "a.md"), []byte("live\n"), 0600); e != nil {
		t.Fatal(e)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		v, exists, e := b.readLocal("a.md")
		if e != nil {
			t.Fatal(e)
		}
		if exists && string(v) == "live\n" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("local file event was not synced")
		}
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	cancel()
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Run did not cancel")
		}
	}
	if time.Since(start) > time.Second {
		t.Fatal("slow cancellation")
	}
}

func TestRenameRecoveryPreservesEditedDestination(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	h := httptest.NewServer(s.Handler())
	defer h.Close()
	ctx := context.Background()
	a := testReplica(t, h.URL, t.TempDir())
	if e = a.Update(ctx, "old.md", func([]byte) ([]byte, error) { return []byte("original\n"), nil }); e != nil {
		t.Fatal(e)
	}
	b := testReplica(t, h.URL, t.TempDir())
	if _, e = b.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	var id string
	for fid := range b.state.Metadata.Files {
		id = fid
	}
	req := protocol.Submit{ClientID: a.cfg.ClientID, Sequence: 2, FileID: id, BaseRevision: 1, Path: "new.md", Content: []byte("original\n")}
	var v protocol.Version
	if e = a.request(ctx, "POST", a.route("/submit"), req, &v); e != nil {
		t.Fatal(e)
	}
	if _, e = b.getManifest(ctx); e != nil {
		t.Fatal(e)
	}
	p := pending{Remote: true, Request: protocol.Submit{FileID: id, Path: "old.md", Content: []byte("original\n")}, Response: &v, Prepared: true, Expected: []byte("original\n"), ExpectedExists: true, Target: []byte("original\n"), TargetExists: true}
	if e = b.savePending(id, p); e != nil {
		t.Fatal(e)
	}
	os.Remove(filepath.Join(b.root, "old.md"))
	os.WriteFile(filepath.Join(b.root, "new.md"), []byte("edited after crash\n"), 0600)
	root := b.root
	b = testReplica(t, h.URL, root)
	if _, e = b.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	data, exists, e := b.readLocal("new.md")
	if e != nil || !exists || string(data) != "edited after crash\n" {
		t.Fatalf("%q %v %v", data, exists, e)
	}
}
func TestPathIdentityPrefersLiveReplacement(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	h := httptest.NewServer(s.Handler())
	defer h.Close()
	ctx := context.Background()
	a := testReplica(t, h.URL, t.TempDir())
	if e = a.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("old\n"), nil }); e != nil {
		t.Fatal(e)
	}
	if e = a.Delete(ctx, "a.md"); e != nil {
		t.Fatal(e)
	}
	var v protocol.Version
	if e = a.request(ctx, "POST", a.route("/submit"), protocol.Submit{ClientID: "other", Sequence: 1, FileID: "replacement", Path: "a.md", Content: []byte("replacement\n")}, &v); e != nil {
		t.Fatal(e)
	}
	if _, e = a.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 12; i++ {
		if e = a.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("edited replacement\n"), nil }); e != nil {
			t.Fatal(e)
		}
	}
	m, e := a.getManifest(ctx)
	if e != nil {
		t.Fatal(e)
	}
	for _, f := range m.Files {
		if !f.Deleted && f.ID != "replacement" {
			t.Fatalf("resurrected tombstone: %+v", f)
		}
	}
	b, exists, e := a.readLocal("a.md")
	if e != nil || !exists || string(b) != "edited replacement\n" {
		t.Fatalf("%q %v %v", b, exists, e)
	}
}

func TestSingleSyncDrainsOldOfferedRevision(t *testing.T) {
	s, e := server.Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	h := httptest.NewServer(s.Handler())
	defer h.Close()
	ctx := context.Background()
	a := testReplica(t, h.URL, t.TempDir())
	a.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("old\n"), nil })
	b := testReplica(t, h.URL, t.TempDir())
	if _, e = b.getManifest(ctx); e != nil {
		t.Fatal(e)
	}
	if e = a.Update(ctx, "a.md", func([]byte) ([]byte, error) { return []byte("latest\n"), nil }); e != nil {
		t.Fatal(e)
	}
	if _, e = b.Sync(ctx); e != nil {
		t.Fatal(e)
	}
	got, _, _ := b.readLocal("a.md")
	if string(got) != "latest\n" {
		t.Fatalf("stopped at offered version %q", got)
	}
}
