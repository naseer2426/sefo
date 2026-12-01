package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/naseer2426/sefo/protocol"
)

func testServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
	s, e := Open(t.TempDir(), "secret")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = s.Close() })
	h := httptest.NewServer(s.Handler())
	t.Cleanup(h.Close)
	return s, h
}
func call(t *testing.T, h *httptest.Server, method, path string, v any, auth bool) (int, []byte) {
	t.Helper()
	var b bytes.Buffer
	if v != nil {
		if e := json.NewEncoder(&b).Encode(v); e != nil {
			t.Fatal(e)
		}
	}
	r, e := http.NewRequest(method, h.URL+path, &b)
	if e != nil {
		t.Fatal(e)
	}
	if auth {
		r.Header.Set("Authorization", "Bearer secret")
	}
	r.Header.Set("Content-Type", "application/json")
	res, e := http.DefaultClient.Do(r)
	if e != nil {
		t.Fatal(e)
	}
	defer res.Body.Close()
	var out bytes.Buffer
	_, _ = out.ReadFrom(res.Body)
	return res.StatusCode, out.Bytes()
}

func TestOfflineBaseMergeAndRetryReplay(t *testing.T) {
	_, h := testServer(t)
	create := protocol.Submit{ClientID: "a", Sequence: 1, FileID: "f", BaseRevision: 0, Path: "notes/a.md", Content: []byte("x\ny\nz\n")}
	st, b := call(t, h, "POST", "/v1/vaults/v/submit", create, true)
	if st != 200 {
		t.Fatalf("create %d %s", st, b)
	}
	var v protocol.Version
	_ = json.Unmarshal(b, &v)
	base := v.Revision
	remote := protocol.Submit{ClientID: "b", Sequence: 1, FileID: "f", BaseRevision: base, Path: "notes/a.md", Content: []byte("X\ny\nz\n")}
	st, b = call(t, h, "POST", "/v1/vaults/v/submit", remote, true)
	if st != 200 {
		t.Fatalf("remote %d %s", st, b)
	}
	offline := protocol.Submit{ClientID: "a", Sequence: 2, FileID: "f", BaseRevision: base, Path: "notes/a.md", Content: []byte("x\ny\nZ\n")}
	st, b = call(t, h, "POST", "/v1/vaults/v/submit", offline, true)
	if st != 200 {
		t.Fatalf("offline %d %s", st, b)
	}
	_ = json.Unmarshal(b, &v)
	if string(v.Content) != "X\ny\nZ\n" {
		t.Fatalf("merge=%q", v.Content)
	}
	first := v.Revision
	st, b = call(t, h, "POST", "/v1/vaults/v/submit", offline, true)
	if st != 200 {
		t.Fatalf("retry %d %s", st, b)
	}
	_ = json.Unmarshal(b, &v)
	if v.Revision != first {
		t.Fatalf("retry revision %d != %d", v.Revision, first)
	}
	offline.Content = []byte("different")
	st, _ = call(t, h, "POST", "/v1/vaults/v/submit", offline, true)
	if st != 409 {
		t.Fatalf("changed replay status %d", st)
	}
}

func TestAuthAndPathAttacks(t *testing.T) {
	_, h := testServer(t)
	st, _ := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=c", nil, false)
	if st != 401 {
		t.Fatalf("unauthenticated status %d", st)
	}
	for _, p := range []string{"../escape", ".git/config", ".sefo/state", "a\\b", "/absolute"} {
		in := protocol.Submit{ClientID: "c", Sequence: 1, FileID: "f", Path: p, Content: []byte("x")}
		st, _ = call(t, h, "POST", "/v1/vaults/v/submit", in, true)
		if st != 400 {
			t.Errorf("path %q status=%d", p, st)
		}
	}
}

func TestAckPinsAndGC(t *testing.T) {
	s, h := testServer(t)
	create := protocol.Submit{ClientID: "c", Sequence: 1, FileID: "f", Path: "a", Content: []byte("one")}
	st, b := call(t, h, "POST", "/v1/vaults/v/submit", create, true)
	if st != 200 {
		t.Fatal(st, string(b))
	}
	var v protocol.Version
	_ = json.Unmarshal(b, &v)
	r1 := v.Revision
	initialAck := protocol.Ack{ClientID: "c", FileID: "f", Revision: r1}
	st, _ = call(t, h, "POST", "/v1/vaults/v/ack", initialAck, true)
	if st != 204 {
		t.Fatalf("initial ack %d", st)
	}
	create.Sequence = 2
	create.BaseRevision = r1
	create.Content = []byte("two")
	st, b = call(t, h, "POST", "/v1/vaults/v/submit", create, true)
	if st != 200 {
		t.Fatal(st, string(b))
	}
	_ = json.Unmarshal(b, &v)
	r2 := v.Revision
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM versions WHERE file_id='v:f'`).Scan(&n)
	if n != 2 {
		t.Fatalf("expected base and head pinned, got %d", n)
	}
	ack := protocol.Ack{ClientID: "c", FileID: "f", Revision: r2}
	st, _ = call(t, h, "POST", "/v1/vaults/v/ack", ack, true)
	if st != 204 {
		t.Fatalf("ack %d", st)
	}
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM versions WHERE file_id='v:f'`).Scan(&n)
	if n != 1 {
		t.Fatalf("expected GC to retain head only, got %d", n)
	}
	ack.Revision = r1
	st, _ = call(t, h, "POST", "/v1/vaults/v/ack", ack, true)
	if st != 409 {
		t.Fatalf("regressing ack status %d", st)
	}
}
