package server

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/naseer2426/sefo/protocol"
)

func submitOK(t *testing.T, h *httptest.Server, vault string, in protocol.Submit) protocol.Version {
	t.Helper()
	st, b := call(t, h, "POST", "/v1/vaults/"+vault+"/submit", in, true)
	if st != 200 {
		t.Fatalf("submit: %d %s", st, b)
	}
	var v protocol.Version
	if e := json.Unmarshal(b, &v); e != nil {
		t.Fatal(e)
	}
	return v
}
func TestVaultIsolationAndCreateCollision(t *testing.T) {
	_, h := testServer(t)
	for _, vault := range []string{"one", "two"} {
		submitOK(t, h, vault, protocol.Submit{ClientID: "a", FileID: "same", Sequence: 1, Path: "a.md", Content: []byte(vault)})
	}
	for _, vault := range []string{"one", "two"} {
		st, b := call(t, h, "GET", "/v1/vaults/"+vault+"/files/same?client_id=a&revision=1", nil, true)
		if st != 200 {
			t.Fatal(st, string(b))
		}
		var v protocol.Version
		json.Unmarshal(b, &v)
		if string(v.Content) != vault || v.ID != "same" || v.Path != "a.md" {
			t.Fatal(v)
		}
	}
	v := submitOK(t, h, "one", protocol.Submit{ClientID: "b", FileID: "other", Sequence: 1, Path: "a.md", Content: []byte("other")})
	if v.Path == "a.md" {
		t.Fatal("collision did not get alternate")
	}
}
func TestRenameAlternateCollisionAndOfflineContent(t *testing.T) {
	_, h := testServer(t)
	for i, p := range []string{"a.md", "b.md", "b-f1.md"} {
		submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: fmt.Sprintf("f%d", i+1), Sequence: 1, Path: p, Content: []byte("original")})
	}
	call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	v := submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f1", Sequence: 2, BaseRevision: 1, Path: "b.md", Content: []byte("original")})
	if v.Path == "b.md" || v.Path == "b-f1.md" {
		t.Fatal("occupied alternate", v.Path)
	}
	renamed := v.Path
	v = submitOK(t, h, "v", protocol.Submit{ClientID: "b", FileID: "f1", Sequence: 1, BaseRevision: 1, Path: "a.md", Content: []byte("edited offline")})
	if v.Path != renamed {
		t.Fatalf("offline content undid rename: %s != %s", v.Path, renamed)
	}
}
func TestManifestOfferRemainsFetchable(t *testing.T) {
	_, h := testServer(t)
	r := protocol.Submit{ClientID: "a", FileID: "f", Sequence: 1, Path: "a.md", Content: []byte("first")}
	submitOK(t, h, "v", r)
	call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	for i := 2; i <= 4; i++ {
		r.Sequence = int64(i)
		r.BaseRevision = int64(i - 1)
		r.Content = []byte(fmt.Sprint(i))
		submitOK(t, h, "v", r)
	}
	_, b := call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	var m protocol.Manifest
	json.Unmarshal(b, &m)
	if len(m.Files) != 1 || m.Files[0].Revision != 1 {
		t.Fatalf("offer changed: %s", b)
	}
	st, b := call(t, h, "GET", "/v1/vaults/v/files/f?client_id=b&revision=1", nil, true)
	if st != 200 {
		t.Fatal(st, string(b))
	}
	st, _ = call(t, h, "POST", "/v1/vaults/v/ack", protocol.Ack{ClientID: "b", FileID: "f", Revision: 1}, true)
	if st != 204 {
		t.Fatal(st)
	}
	_, b = call(t, h, "GET", "/v1/vaults/v/manifest?client_id=b", nil, true)
	json.Unmarshal(b, &m)
	if m.Files[0].Revision != 4 {
		t.Fatal(string(b))
	}
}

func TestCollisionNameStaysPortable(t *testing.T) {
	_, h := testServer(t)
	name := ""
	for i := 0; i < 252; i++ {
		name += "a"
	}
	name += ".md"
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f1", Sequence: 1, Path: name, Content: []byte("one")})
	v := submitOK(t, h, "v", protocol.Submit{ClientID: "b", FileID: "f2", Sequence: 1, Path: name, Content: []byte("two")})
	if !validPath(v.Path) || len(v.Path) > 255 {
		t.Fatal(v.Path)
	}
}
