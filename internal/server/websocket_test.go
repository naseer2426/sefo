package server

import (
	"github.com/gorilla/websocket"
	"github.com/naseer2426/sefo/protocol"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestBrowserWebSocketAuthenticationAndHints(t *testing.T) {
	_, h := testServer(t)
	u := "ws" + strings.TrimPrefix(h.URL, "http") + "/v1/vaults/v/events?client_id=browser&cursor=0"
	header := http.Header{"Origin": []string{"app://obsidian.md"}}
	bad, _, e := websocket.DefaultDialer.Dial(u, header)
	if e != nil {
		t.Fatal(e)
	}
	bad.SetReadDeadline(time.Now().Add(2 * time.Second))
	bad.WriteJSON(map[string]string{"token": "wrong"})
	if _, _, e = bad.ReadMessage(); e == nil {
		t.Fatal("bad token accepted")
	}
	bad.Close()
	conn, _, e := websocket.DefaultDialer.Dial(u, header)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	conn.WriteJSON(map[string]string{"token": "secret"})
	submitOK(t, h, "v", protocol.Submit{ClientID: "a", FileID: "f", Sequence: 1, Path: "a.md", Content: []byte("hello")})
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var hint map[string]int64
	if e = conn.ReadJSON(&hint); e != nil {
		t.Fatal(e)
	}
	if hint["cursor"] < 1 {
		t.Fatal(hint)
	}
	_, res, e := websocket.DefaultDialer.Dial(u, http.Header{"Origin": []string{"http://localhost.evil.example"}})
	if e == nil || res == nil || res.StatusCode != 403 {
		t.Fatalf("spoofed origin accepted %v %v", res, e)
	}
}
