package server

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/naseer2426/sefo/protocol"
)

func TestPreoffersSurviveRestartAndBoundHistory(t *testing.T) {
	dir := t.TempDir()
	var s *Server
	var h *httptest.Server
	start := func() {
		var err error
		s, err = Open(dir, "secret")
		if err != nil {
			t.Fatal(err)
		}
		h = httptest.NewServer(s.Handler())
	}
	start()
	t.Cleanup(func() { h.Close(); _ = s.Close() })
	ack := func(cid string, rev int64) {
		t.Helper()
		if st, body := call(t, h, "POST", "/v1/vaults/v/ack", protocol.Ack{ClientID: cid, FileID: "f", Revision: rev}, true); st != 204 {
			t.Fatalf("ack: %d %s", st, body)
		}
	}
	advance := func(seq int64) {
		t.Helper()
		submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: seq, BaseRevision: seq - 1, Path: "a.md", Content: []byte(fmt.Sprint(seq))})
		ack("a", seq)
	}
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 1, Path: "a.md", Content: []byte("1")})
	ack("a", 1)
	if st, _ := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true); st != 200 {
		t.Fatal(st)
	}
	ack("b", 1)
	advance(2)
	advance(3)
	// B's preoffered 2 and acknowledged base 1 must survive both GC and restart.
	h.Close()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	start()
	for _, rev := range []int{1, 2} {
		if st, body := call(t, h, "GET", fmt.Sprintf("/v1/vaults/v/files/f?client_id=b&revision=%d", rev), nil, true); st != 200 {
			t.Fatalf("lost pin %d: %d %s", rev, st, body)
		}
	}
	for rev := int64(4); rev <= 20; rev++ {
		advance(rev)
	}
	var count int
	if err := s.db.QueryRow(`SELECT count(*) FROM versions WHERE file_id='v:f'`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("versions=%d err=%v; want base, offer, head only", count, err)
	}
	var offers int
	if err := s.db.QueryRow(`SELECT count(*) FROM offers WHERE file_id='v:f'`).Scan(&offers); err != nil || offers != 1 {
		t.Fatalf("offers=%d err=%v", offers, err)
	}
	var before, after int64
	if err := s.db.QueryRow(`SELECT total_changes()`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	_, body := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	var m protocol.Manifest
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	if !m.More || len(m.Files) != 1 || m.Files[0].Revision != 2 {
		t.Fatalf("stale offer: %s", body)
	}
	if st, _ := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=unknown&preview=true", nil, true); st != 200 {
		t.Fatal(st)
	}
	if err := s.db.QueryRow(`SELECT total_changes()`).Scan(&after); err != nil || after != before {
		t.Fatalf("manifest/preview wrote: %d -> %d err=%v", before, after, err)
	}
	ack("b", 2)
	var successor int64
	if err := s.db.QueryRow(`SELECT revision FROM offers WHERE client_id='v:b' AND file_id='v:f'`).Scan(&successor); err != nil || successor != 20 {
		t.Fatalf("successor before manifest=%d err=%v", successor, err)
	}
	ack("b", 20)
	if st, _ := call(t, h, "POST", "/v1/vaults/v/ack", protocol.Ack{ClientID: "b", FileID: "f", Revision: 2}, true); st != 409 {
		t.Fatalf("regressed ack=%d", st)
	}
	if st, _ := call(t, h, "POST", "/v1/vaults/v/ack", protocol.Ack{ClientID: "unknown", FileID: "f", Revision: 20}, true); st != 409 {
		t.Fatalf("unoffered ack=%d", st)
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM versions WHERE file_id='v:f'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("drained versions=%d err=%v", count, err)
	}
	// Enrollment is per file: B still discovers new identities through manifest.
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "g", Sequence: 1, Path: "g.md", Content: []byte("new")})
	if err := s.db.QueryRow(`SELECT count(*) FROM offers WHERE client_id='v:b' AND file_id='v:g'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("new file unexpectedly preoffered: %d %v", count, err)
	}
	if st, _ := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true); st != 200 {
		t.Fatal(st)
	}
	if err := s.db.QueryRow(`SELECT count(*) FROM offers WHERE client_id='v:b' AND file_id='v:g'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("new file fallback=%d %v", count, err)
	}
}
