package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReviewHeaderCorruptionFailsClosed(t *testing.T) {
	d := t.TempDir()
	s, e := installStateStore(d, testDiskState("old"))
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Save(testDiskState("new")); e != nil {
		t.Fatal(e)
	}
	s.Close()
	p := filepath.Join(d, "state.0")
	b, _ := os.ReadFile(p)
	b[8] ^= 1
	os.WriteFile(p, b, 0600)
	r, v, e := openStateStore(d)
	if r != nil {
		defer r.Close()
	}
	if e == nil {
		t.Fatalf("accepted corrupted complete newest frame; recovered %q", v.Metadata.ClientID)
	}
}
func TestReviewDanglingSlotFailsClosed(t *testing.T) {
	d := t.TempDir()
	s, e := installStateStore(d, testDiskState("old"))
	if e != nil {
		t.Fatal(e)
	}
	s.Save(testDiskState("new"))
	s.Close()
	os.Remove(filepath.Join(d, "state.0"))
	os.Symlink(filepath.Join(d, "absent"), filepath.Join(d, "state.0"))
	r, v, e := openStateStore(d)
	if r != nil {
		defer r.Close()
	}
	if e == nil {
		t.Fatalf("accepted dangling newest slot; recovered %q", v.Metadata.ClientID)
	}
}
func reviewInstalling(t *testing.T, d string, initial diskState) {
	t.Helper()
	ops := defaultStateStoreIO
	calls := 0
	ops.rename = func(a, b string) error {
		calls++
		if calls == 2 {
			return errors.New("crash before INSTALLED")
		}
		return os.Rename(a, b)
	}
	if _, e := installStateStoreWithIO(d, initial, ops); e == nil {
		t.Fatal("expected interrupted install")
	}
}
func TestReviewInstallingBootstrapIntegrity(t *testing.T) {
	d := t.TempDir()
	v := testDiskState("old")
	b, _ := json.Marshal(v)
	os.WriteFile(filepath.Join(d, "state.json"), b, 0600)
	reviewInstalling(t, d, v)
	p := filepath.Join(d, "state.marker")
	b, _ = os.ReadFile(p)
	b = []byte(strings.Replace(string(b), `"client_id":"old"`, `"client_id":"nld"`, 1))
	os.WriteFile(p, b, 0600)
	r, vp, e := openStateStore(d)
	if r != nil {
		defer r.Close()
	}
	if e == nil {
		t.Fatalf("resumed corrupted bootstrap despite matching legacy digest: %q", vp.Metadata.ClientID)
	}
}
func TestReviewLargeInstallingResume(t *testing.T) {
	d := t.TempDir()
	v := testDiskState("old")
	v.Applied = []Change{{Path: strings.Repeat("x", 1<<20)}}
	reviewInstalling(t, d, v)
	r, _, e := openStateStore(d)
	if r != nil {
		defer r.Close()
	}
	if e != nil {
		t.Fatalf("cannot resume valid interrupted install: %v", e)
	}
}

type reviewRoundTrip func(*http.Request) (*http.Response, error)

func (f reviewRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestReviewConcurrentPoisonStopsSync(t *testing.T) {
	root := t.TempDir()
	v := testDiskState("one")
	v.Metadata.Initialized = true
	v.NextChange = 1
	v.Applied = []Change{{Checkpoint: 1}}
	s, e := installStateStore(filepath.Join(root, ".sefo"), v)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	c := &Client{root: root, state: v, store: s, cfg: Config{ServerURL: "https://example.test", VaultID: "vault"}}
	calls := 0
	afterPoison := false
	c.http = &http.Client{Transport: reviewRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		body := `{"Files":[],"Cursor":0,"More":false}`
		if calls == 1 {
			s.io.sync = func(*os.File) error { return errors.New("injected fsync failure") }
			if e := c.AcknowledgeThrough(1); e == nil {
				t.Fatal("expected poison")
			}
			body = `{"Files":[],"Cursor":0,"More":true}`
		} else {
			afterPoison = true
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})}
	_, e = c.Sync(context.Background())
	if e == nil || afterPoison {
		t.Fatalf("Sync error=%v; network after poison=%v; calls=%d", e, afterPoison, calls)
	}
}

func TestRemoveDurableRetriesDirectoryBarrier(t *testing.T) {
	d := t.TempDir()
	p := filepath.Join(d, "note.md")
	if e := os.WriteFile(p, []byte("note"), 0600); e != nil {
		t.Fatal(e)
	}
	calls := 0
	boom := errors.New("directory sync interrupted")
	if e := removeDurableWithSync(p, func(string) error { calls++; return boom }); !errors.Is(e, boom) {
		t.Fatal(e)
	}
	if _, e := os.Stat(p); !os.IsNotExist(e) {
		t.Fatal("name was not removed")
	}
	if e := removeDurableWithSync(p, func(parent string) error {
		calls++
		if parent != d {
			t.Fatal(parent)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if calls != 2 {
		t.Fatalf("barriers=%d", calls)
	}
}
func TestCompleteFrameHeaderCorruptionFailsClosed(t *testing.T) {
	for _, offset := range []int{0, 8, 12, 20, 28, 44} {
		t.Run(fmt.Sprint(offset), func(t *testing.T) {
			d := t.TempDir()
			s, e := installStateStore(d, testDiskState("old"))
			if e != nil {
				t.Fatal(e)
			}
			if e = s.Save(testDiskState("new")); e != nil {
				t.Fatal(e)
			}
			s.Close()
			p := filepath.Join(d, "state.0")
			b, e := os.ReadFile(p)
			if e != nil {
				t.Fatal(e)
			}
			b[offset] ^= 1
			if e = os.WriteFile(p, b, 0600); e != nil {
				t.Fatal(e)
			}
			if _, _, e = openStateStore(d); e == nil {
				t.Fatal("accepted damaged complete header")
			}
		})
	}
}
func TestSlotSymlinkNeverRedirectsSave(t *testing.T) {
	d := t.TempDir()
	s, e := installStateStore(d, testDiskState("old"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	outside := filepath.Join(t.TempDir(), "unrelated")
	os.WriteFile(outside, []byte("unchanged"), 0600)
	os.Remove(filepath.Join(d, "state.0"))
	os.Symlink(outside, filepath.Join(d, "state.0"))
	if e = s.Save(testDiskState("new")); e == nil {
		t.Fatal("accepted symlink")
	}
	b, _ := os.ReadFile(outside)
	if string(b) != "unchanged" {
		t.Fatal("changed unrelated file")
	}
}
