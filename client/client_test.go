package client_test

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/naseer2426/sefo/client"
	"github.com/naseer2426/sefo/internal/server"
)

func setup(t *testing.T) (context.Context, string) {
	t.Helper()
	s, e := server.Open(t.TempDir(), "test-token")
	if e != nil {
		t.Fatal(e)
	}
	h := httptest.NewServer(s.Handler())
	t.Cleanup(func() { h.Close(); s.Close() })
	return context.Background(), h.URL
}
func replica(t *testing.T, ctx context.Context, u string) (*client.Client, string) {
	t.Helper()
	dir := t.TempDir()
	c, e := client.Open(ctx, client.Config{ServerURL: u, Token: "test-token", VaultID: "notes", LocalPath: dir})
	if e != nil {
		t.Fatal(e)
	}
	return c, dir
}
func sync(t *testing.T, ctx context.Context, c *client.Client) {
	t.Helper()
	if _, e := c.Sync(ctx); e != nil {
		t.Fatal(e)
	}
}
func write(t *testing.T, root, path, content string) {
	t.Helper()
	p := filepath.Join(root, path)
	if e := os.MkdirAll(filepath.Dir(p), 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(p, []byte(content), 0600); e != nil {
		t.Fatal(e)
	}
}
func read(t *testing.T, root, path string) string {
	t.Helper()
	b, e := os.ReadFile(filepath.Join(root, path))
	if e != nil {
		t.Fatal(e)
	}
	return string(b)
}

func TestOfflineDisjointConvergenceAndRestart(t *testing.T) {
	ctx, u := setup(t)
	a, ad := replica(t, ctx, u)
	b, bd := replica(t, ctx, u)
	write(t, ad, "tasks.md", "- [ ] first\n- [ ] second\n")
	sync(t, ctx, a)
	sync(t, ctx, b)
	write(t, ad, "tasks.md", "- [x] first\n- [ ] second\n")
	sync(t, ctx, a)
	write(t, bd, "tasks.md", "- [ ] first\n- [x] second\n")
	sync(t, ctx, b)
	sync(t, ctx, a)
	want := "- [x] first\n- [x] second\n"
	if got := read(t, ad, "tasks.md"); got != want {
		t.Fatalf("A %q", got)
	}
	if got := read(t, bd, "tasks.md"); got != want {
		t.Fatalf("B %q", got)
	}
	if e := b.Close(); e != nil {
		t.Fatal(e)
	}
	var e error
	b, e = client.Open(ctx, client.Config{ServerURL: u, Token: "test-token", VaultID: "notes", LocalPath: bd})
	if e != nil {
		t.Fatal(e)
	}
	sync(t, ctx, b)
	write(t, bd, "tasks.md", want+"third\n")
	sync(t, ctx, b)
	sync(t, ctx, a)
	if got := read(t, ad, "tasks.md"); got != want+"third\n" {
		t.Fatal(got)
	}
}
func TestDeletePropagation(t *testing.T) {
	ctx, u := setup(t)
	a, ad := replica(t, ctx, u)
	b, bd := replica(t, ctx, u)
	write(t, ad, "a.md", "hello\n")
	sync(t, ctx, a)
	sync(t, ctx, b)
	if e := os.Remove(filepath.Join(ad, "a.md")); e != nil {
		t.Fatal(e)
	}
	sync(t, ctx, a)
	sync(t, ctx, b)
	if _, e := os.Stat(filepath.Join(bd, "a.md")); !os.IsNotExist(e) {
		t.Fatalf("deleted file exists: %v", e)
	}
}
func TestDiffSeesUnsyncedLocalContent(t *testing.T) {
	ctx, u := setup(t)
	a, ad := replica(t, ctx, u)
	write(t, ad, "a.md", "hello\n")
	sync(t, ctx, a)
	write(t, ad, "a.md", "edited\n")
	diff, e := a.DiffRemote(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(diff) == 0 {
		t.Fatal("DiffRemote ignored local edits")
	}
}

func TestRecreateAndAdopt(t *testing.T) {
	ctx, u := setup(t)
	a, ad := replica(t, ctx, u)
	write(t, ad, "a.md", "original\n")
	sync(t, ctx, a)
	os.Remove(filepath.Join(ad, "a.md"))
	sync(t, ctx, a)
	write(t, ad, "a.md", "recreated\n")
	sync(t, ctx, a)
	b, bd := replica(t, ctx, u)
	sync(t, ctx, b)
	if read(t, bd, "a.md") != "recreated\n" {
		t.Fatal("recreation failed")
	}
	dir := t.TempDir()
	write(t, dir, "a.md", "adopted\n")
	c, e := client.Open(ctx, client.Config{ServerURL: u, Token: "test-token", VaultID: "notes", LocalPath: dir, AdoptExisting: true})
	if e != nil {
		t.Fatal(e)
	}
	sync(t, ctx, c)
	sync(t, ctx, a)
	if read(t, ad, "a.md") != "adopted\n" {
		t.Fatal("adoption failed")
	}
}
func TestConcurrentCreatesGetDistinctPaths(t *testing.T) {
	ctx, u := setup(t)
	a, ad := replica(t, ctx, u)
	b, bd := replica(t, ctx, u)
	sync(t, ctx, a)
	sync(t, ctx, b)
	write(t, ad, "a.md", "A\n")
	write(t, bd, "a.md", "B\n")
	sync(t, ctx, a)
	sync(t, ctx, b)
	sync(t, ctx, a)
	sync(t, ctx, b)
	for _, root := range []string{ad, bd} {
		entries, e := os.ReadDir(root)
		if e != nil {
			t.Fatal(e)
		}
		got := map[string]bool{}
		for _, f := range entries {
			if !f.IsDir() {
				got[read(t, root, f.Name())] = true
			}
		}
		if !got["A\n"] || !got["B\n"] {
			t.Fatal(got)
		}
	}
}

func TestExternalRenameAndOfflineEdit(t *testing.T) {
	ctx, u := setup(t)
	a, ad := replica(t, ctx, u)
	b, bd := replica(t, ctx, u)
	write(t, ad, "old.md", "first\nsecond\n")
	sync(t, ctx, a)
	sync(t, ctx, b)
	write(t, bd, "old.md", "first\nSECOND\n")
	if e := os.Rename(filepath.Join(ad, "old.md"), filepath.Join(ad, "new.md")); e != nil {
		t.Fatal(e)
	}
	sync(t, ctx, a)
	sync(t, ctx, b)
	sync(t, ctx, a)
	for _, root := range []string{ad, bd} {
		if _, e := os.Stat(filepath.Join(root, "old.md")); !os.IsNotExist(e) {
			t.Fatal("old path resurrected", e)
		}
		if got := read(t, root, "new.md"); got != "first\nSECOND\n" {
			t.Fatal(got)
		}
	}
}
