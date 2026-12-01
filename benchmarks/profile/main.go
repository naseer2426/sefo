// Command profile measures warm Sefo edits and records separate client/server
// strace logs. Run from the repository root: go run ./benchmarks/profile.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/naseer2426/sefo/client"
	"github.com/naseer2426/sefo/internal/server"
)

const token = "profile-only-token"

type config struct {
	Files, Size, Edits int
	Root, URL          string
}
type edit struct {
	Index, Version                                                 int
	WriteMillis, SourceSyncMillis, ReceiverSyncMillis, TotalMillis float64
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "__server":
			serve(os.Args[2], os.Args[3])
			return
		case "__client":
			var c config
			if e := json.Unmarshal([]byte(os.Args[2]), &c); e != nil {
				die(e)
			}
			runClient(c)
			return
		}
	}
	files := flag.Int("files", 10, "notes")
	size := flag.Int("size", 8192, "note bytes")
	edits := flag.Int("edits", 20, "warm edits")
	out := flag.String("out", "", "directory for retained trace and profile output")
	flag.Parse()
	if *files < 2 || *size < 64 || *edits < 1 {
		die(fmt.Errorf("files >=2, size >=64, edits >=1 required"))
	}
	traceRoot := *out
	if traceRoot == "" {
		traceRoot = filepath.Join(os.TempDir(), fmt.Sprintf("sefo-profile-%d", time.Now().UnixNano()))
	}
	if e := os.MkdirAll(traceRoot, 0700); e != nil {
		die(e)
	}
	root, e := os.MkdirTemp("", "sefo-profile-work-")
	if e != nil {
		die(e)
	}
	defer os.RemoveAll(root)
	serverDir := filepath.Join(root, "server")
	_ = os.MkdirAll(serverDir, 0700)
	addr, e := freeAddr()
	if e != nil {
		die(e)
	}
	exe, e := os.Executable()
	if e != nil {
		die(e)
	}
	serverTrace := filepath.Join(traceRoot, "server.strace")
	srv := exec.Command("/usr/bin/strace", "-f", "-ttt", "-T", "-yy", "-o", serverTrace, exe, "__server", serverDir, addr)
	if e = srv.Start(); e != nil {
		die(e)
	}
	defer func() { _ = srv.Process.Kill(); _, _ = srv.Process.Wait() }()
	if e = waitReady("http://" + addr); e != nil {
		die(e)
	}
	for _, dir := range []string{filepath.Join(root, "a"), filepath.Join(root, "b")} {
		if e = os.MkdirAll(dir, 0700); e != nil {
			die(e)
		}
	}
	for i := 0; i < *files; i++ {
		if e = os.WriteFile(filepath.Join(root, "a", fmt.Sprintf("note-%04d.md", i)), content(i, 0, *size), 0644); e != nil {
			die(e)
		}
	}
	c := config{Files: *files, Size: *size, Edits: *edits, Root: root, URL: "http://" + addr}
	raw, _ := json.Marshal(c)
	clientTrace := filepath.Join(traceRoot, "client.strace")
	cmd := exec.Command("/usr/bin/strace", "-f", "-ttt", "-T", "-yy", "-o", clientTrace, exe, "__client", string(raw))
	editFile, e := os.Create(filepath.Join(traceRoot, "edits.jsonl"))
	if e != nil {
		die(e)
	}
	cmd.Stdout = editFile
	markerFile, e := os.Create(filepath.Join(traceRoot, "markers.log"))
	if e != nil {
		die(e)
	}
	cmd.Stderr = markerFile
	if e = cmd.Run(); e != nil {
		die(e)
	}
	_ = editFile.Close()
	_ = markerFile.Close()
	fmt.Printf("trace_directory=%s\n", traceRoot)
}

func serve(dir, addr string) {
	s, e := server.Open(dir, token)
	if e != nil {
		die(e)
	}
	defer s.Close()
	if e = http.ListenAndServe(addr, s.Handler()); e != nil {
		die(e)
	}
}
func runClient(c config) {
	ctx := context.Background()
	a := filepath.Join(c.Root, "a")
	b := filepath.Join(c.Root, "b")
	ca, e := client.Open(ctx, client.Config{ServerURL: c.URL, Token: token, VaultID: "profile", LocalPath: a, AdoptExisting: true})
	if e != nil {
		die(e)
	}
	defer ca.Close()
	if _, e = ca.Sync(ctx); e != nil {
		die(e)
	}
	cb, e := client.Open(ctx, client.Config{ServerURL: c.URL, Token: token, VaultID: "profile", LocalPath: b, Clone: true})
	if e != nil {
		die(e)
	}
	defer cb.Close()
	if _, e = cb.Sync(ctx); e != nil {
		die(e)
	}
	// Enrollment and initial receiver clone are deliberately outside the epoch markers.
	for i := 0; i < c.Edits; i++ {
		index := i % c.Files
		version := i/c.Files + 1
		start := time.Now().UnixNano()
		fmt.Fprintf(os.Stderr, "PROFILE_BEGIN %d %d\n", i+1, start)
		t := time.Now()
		if e = os.WriteFile(filepath.Join(a, fmt.Sprintf("note-%04d.md", index)), content(index, version, c.Size), 0644); e != nil {
			die(e)
		}
		writeMS := float64(time.Since(t).Microseconds()) / 1000
		t = time.Now()
		if _, e = ca.Sync(ctx); e != nil {
			die(e)
		}
		srcMS := float64(time.Since(t).Microseconds()) / 1000
		t = time.Now()
		if _, e = cb.Sync(ctx); e != nil {
			die(e)
		}
		dstMS := float64(time.Since(t).Microseconds()) / 1000
		end := time.Now().UnixNano()
		fmt.Fprintf(os.Stderr, "PROFILE_END %d %d\n", i+1, end)
		_ = json.NewEncoder(os.Stdout).Encode(edit{Index: index, Version: version, WriteMillis: writeMS, SourceSyncMillis: srcMS, ReceiverSyncMillis: dstMS, TotalMillis: float64(end-start) / 1e6})
	}
}
func content(index, version, size int) []byte {
	b := make([]byte, size)
	state := uint32(index + 1)
	for i := range b {
		state ^= state << 13
		state ^= state >> 17
		state ^= state << 5
		b[i] = 'a' + byte(state%26)
	}
	count := size / 64
	if count > 64 {
		count = 64
	}
	n := uint64(version)
	if count < 64 {
		n &= (uint64(1) << count) - 1
	}
	gray := n ^ (n >> 1)
	off := 0
	for j := 0; j < count; j++ {
		ch := byte(' ')
		if gray&(uint64(1)<<j) != 0 {
			ch = 'x'
		}
		line := []byte(fmt.Sprintf("- [%c] task %02d note %04d\n", ch, j, index))
		copy(b[off:], line)
		off += len(line)
	}
	return b
}
func freeAddr() (string, error) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		return "", e
	}
	defer l.Close()
	return l.Addr().String(), nil
}
func waitReady(url string) error {
	cl := http.Client{Timeout: 300 * time.Millisecond}
	end := time.Now().Add(15 * time.Second)
	for time.Now().Before(end) {
		r, e := cl.Get(url + "/healthz")
		if e == nil {
			r.Body.Close()
			if r.StatusCode == 204 {
				return nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("server did not become ready")
}
func die(e error) { fmt.Fprintln(os.Stderr, e); os.Exit(1) }
