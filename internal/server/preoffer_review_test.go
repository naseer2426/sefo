package server

import (
	"encoding/json"
	"github.com/naseer2426/sefo/protocol"
	"testing"
)

func TestReviewSubmitPreservesOutstandingOffer(t *testing.T) {
	_, h := testServer(t)
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 1, Path: "a.md", Content: []byte("1")})
	call(t, h, "POST", "/v1/vaults/v/ack", protocol.Ack{ClientID: "a", FileID: "f", Revision: 1}, true)
	submitOK(t, h, "v", protocol.Submit{ClientID: "b", FileID: "f", Sequence: 1, BaseRevision: 1, Path: "a.md", Content: []byte("2")})
	_, body := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=a", nil, true)
	var m protocol.Manifest
	json.Unmarshal(body, &m)
	if len(m.Files) != 1 || m.Files[0].Revision != 2 {
		t.Fatal(string(body))
	}
	submitOK(t, h, "v", protocol.Submit{ClientID: "b", FileID: "f", Sequence: 2, BaseRevision: 2, Path: "a.md", Content: []byte("3")})
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 2, BaseRevision: 1, Path: "a.md", Content: []byte("4")})
	st, body := call(t, h, "GET", "/v1/vaults/v/files/f?client_id=a&revision=2", nil, true)
	if st != 200 {
		t.Fatalf("unacknowledged manifest offer 2 lost: HTTP %d %s", st, body)
	}
}
func TestReviewSuccessorDrain(t *testing.T) {
	s, h := testServer(t)
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 1, Path: "a.md", Content: []byte("1")})
	call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 2, BaseRevision: 1, Path: "a.md", Content: []byte("2")})
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 3, BaseRevision: 2, Path: "a.md", Content: []byte("3")})
	_, body := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	var m protocol.Manifest
	json.Unmarshal(body, &m)
	if !m.More || m.Files[0].Revision != 1 {
		t.Fatal(string(body))
	}
	if st, body := call(t, h, "POST", "/v1/vaults/v/ack", protocol.Ack{ClientID: "b", FileID: "f", Revision: 1}, true); st != 204 {
		t.Fatal(st, string(body))
	}
	var rev int64
	if e := s.db.QueryRow("SELECT revision FROM offers WHERE client_id='v:b' AND file_id='v:f'").Scan(&rev); e != nil || rev != 3 {
		t.Fatal(rev, e)
	}
	_, body = call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	json.Unmarshal(body, &m)
	if m.Files[0].Revision != 3 {
		t.Fatal(string(body))
	}
}
