// Benchmark-only measurement of client metadata over a longer edit sequence.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/naseer2426/sefo/client"
	"github.com/naseer2426/sefo/internal/server"
)

const token = "optimized-metadata-token"

func main() {
	ctx := context.Background()
	root, err := os.MkdirTemp("", "sefo-metadata-")
	check(err)
	defer os.RemoveAll(root)
	serverDir := filepath.Join(root, "server")
	check(os.MkdirAll(serverDir, 0700))
	srv, err := server.Open(serverDir, token)
	check(err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	go func() { _ = http.Serve(ln, srv.Handler()) }()
	defer srv.Close()
	defer ln.Close()
	url := "http://" + ln.Addr().String()
	a, b := filepath.Join(root, "a"), filepath.Join(root, "b")
	check(os.MkdirAll(a, 0700))
	check(os.MkdirAll(b, 0700))
	for i := 0; i < 100; i++ {
		check(os.WriteFile(filepath.Join(a, fmt.Sprintf("note-%04d.md", i)), content(i, 0, 8192), 0644))
	}
	ca, err := client.Open(ctx, client.Config{ServerURL: url, Token: token, VaultID: "long-metadata", LocalPath: a, AdoptExisting: true})
	check(err)
	_, err = ca.Sync(ctx)
	check(err)
	cb, err := client.Open(ctx, client.Config{ServerURL: url, Token: token, VaultID: "long-metadata", LocalPath: b, Clone: true})
	check(err)
	_, err = cb.Sync(ctx)
	check(err)
	peak := uint64(0)
	var samples []uint64
	for i := 0; i < 300; i++ {
		check(os.WriteFile(filepath.Join(a, "note-0000.md"), content(0, i+1, 8192), 0644))
		if _, err = ca.Sync(ctx); err != nil {
			check(err)
		}
		if _, err = cb.Sync(ctx); err != nil {
			check(err)
		}
		n := metadata(a) + metadata(b)
		samples = append(samples, n)
		if n > peak {
			peak = n
		}
	}
	beforeClose := metadata(a) + metadata(b)
	check(ca.Close())
	check(cb.Close())
	afterClose := metadata(a) + metadata(b)
	out := map[string]any{"edits": 300, "peak_metadata_logical_bytes_active": peak, "final_metadata_logical_bytes_active": beforeClose, "metadata_logical_bytes_after_close": afterClose, "samples": samples, "sampled_at": time.Now().UTC()}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	check(enc.Encode(out))
}

func metadata(root string) uint64 {
	var total uint64
	_ = filepath.WalkDir(filepath.Join(root, ".sefo"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() {
			if info, e := d.Info(); e == nil {
				total += uint64(info.Size())
			}
		}
		return nil
	})
	return total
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

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
