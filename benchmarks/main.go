package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/naseer2426/sefo/client"
	"github.com/naseer2426/sefo/internal/server"
)

const token = "benchmark-token"

type config struct{ Files, Size, Edits, Repetitions int }
type sample struct {
	Scenario, Tool                           string
	Repetition                               int
	InitialCloneMillis                       float64
	InitialSeedSyncMillis                    float64
	LatencyMillis                            []float64
	LatencySummary                           latencySummary
	DiskBeforeGC, DiskAfterGC                diskStats
	ServerDisk                               diskStats
	PeakClientRSSBytes, GitChildPeakRSSBytes uint64
}
type latencySummary struct{ P50Millis, P95Millis, MeanMillis float64 }
type diskStats struct{ PayloadLogicalBytes, MetadataLogicalBytes, PayloadAllocatedBytes, MetadataAllocatedBytes uint64 }
type report struct {
	GeneratedAt         time.Time
	GitVersion          string
	CPU                 string
	Filesystem          string
	GoVersion, OS, Arch string
	Config              config
	Notes               []string
	Samples             []sample
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "__trial" {
		var c config
		if e := json.Unmarshal([]byte(os.Args[5]), &c); e != nil {
			fatal(e)
		}
		rep, e := strconv.Atoi(os.Args[4])
		if e != nil {
			fatal(e)
		}
		sample, e := runTrial(c, rep, os.Args[3], os.Args[2])
		if e != nil {
			fatal(e)
		}
		if e = json.NewEncoder(os.Stdout).Encode(sample); e != nil {
			fatal(e)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "__server" {
		runServer()
		return
	}
	var c config
	flag.IntVar(&c.Files, "files", 100, "generated note count")
	flag.IntVar(&c.Size, "size", 8192, "bytes per note")
	flag.IntVar(&c.Edits, "edits", 200, "edits per workload")
	flag.IntVar(&c.Repetitions, "repetitions", 1, "independent runs")
	out := flag.String("out", "benchmarks/results.json", "JSON output path")
	flag.Parse()
	if c.Files < 2 || c.Size < 64 || c.Edits < 1 || c.Repetitions < 1 {
		fatal(errors.New("files >= 2, size >= 64, edits and repetitions positive"))
	}
	r := report{GeneratedAt: time.Now().UTC(), GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, Config: c, Notes: []string{
		"Localhost HTTP only; this does not model WAN/mobile latency or notification-driven background runs.",
		"Sefo Sync is invoked explicitly on both replicas after every edit. Initial enrollment/clone is timed separately.",
		"Git performs one commit and push per edit, with a pull on the receiver; automatic GC is disabled and explicit GC is measured after edits.",
		"Each trial is a fresh process. PeakClientRSSBytes is kernel process high-water RSS for the Go harness and two clients; GitChildPeakRSSBytes is the largest Git command high-water RSS. Sefo server runs separately. These are not a like-for-like persistent-client RAM comparison.",
		"Client disk totals both replicas, separating note payload from metadata (.sefo or .git). Logical bytes count regular files; allocated bytes include directories. Git clone --no-local prevents remote object hardlinks. Sefo server storage is separate.",
		"Filesystem and durability behavior differ: client/server writes and Git operations have different fsync semantics. Post-GC Git still retains complete reachable history.",
		"Each revision toggles one checkbox byte, using Gray-code states of 64 tasks per 8 KiB note. Other content is stable. Corpus is synthetic; localhost results do not establish production-scale performance.",
	}}
	r.GitVersion = commandVersion("git", "--version")
	if data, e := os.ReadFile("/proc/cpuinfo"); e == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "model name") {
				r.CPU = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
				break
			}
		}
	}
	var fs syscall.Statfs_t
	if syscall.Statfs(os.TempDir(), &fs) == nil {
		r.Filesystem = fmt.Sprintf("type=0x%x", fs.Type)
	}
	for rep := 1; rep <= c.Repetitions; rep++ {
		for _, scenario := range []string{"hot-file", "round-robin"} {
			for _, tool := range []string{"sefo", "git"} {
				fmt.Fprintf(os.Stderr, "running %s %s repetition %d\n", tool, scenario, rep)
				exe, e := os.Executable()
				if e != nil {
					fatal(e)
				}
				cfg, _ := json.Marshal(c)
				cmd := exec.Command(exe, "__trial", tool, scenario, strconv.Itoa(rep), string(cfg))
				raw, e := cmd.Output()
				var s sample
				if e == nil {
					e = json.Unmarshal(raw, &s)
				} else if ee, ok := e.(*exec.ExitError); ok {
					e = fmt.Errorf("%w: %s", e, ee.Stderr)
				}
				if e != nil {
					fatal(e)
				}
				r.Samples = append(r.Samples, s)
			}
		}
	}
	for i := range r.Samples {
		r.Samples[i].LatencySummary = summarize(r.Samples[i].LatencyMillis)
	}
	b, e := json.MarshalIndent(r, "", "  ")
	if e != nil {
		fatal(e)
	}
	if e = os.MkdirAll(filepath.Dir(*out), 0755); e != nil {
		fatal(e)
	}
	if e = os.WriteFile(*out, append(b, '\n'), 0644); e != nil {
		fatal(e)
	}
	fmt.Printf("wrote %s (%d samples)\n", *out, len(r.Samples))
}
func fatal(e error) { fmt.Fprintln(os.Stderr, e); os.Exit(1) }
func runServer() {
	dir := os.Getenv("SEFO_BENCH_SERVER_DIR")
	if dir == "" {
		fatal(errors.New("missing server dir"))
	}
	s, e := server.Open(dir, token)
	if e != nil {
		fatal(e)
	}
	defer s.Close()
	addr := os.Getenv("SEFO_BENCH_ADDR")
	if addr == "" {
		addr = "127.0.0.1:38191"
	}
	if e = http.ListenAndServe(addr, s.Handler()); e != nil {
		fatal(e)
	}
}

func runTrial(c config, rep int, scenario, tool string) (sample, error) {
	root, e := os.MkdirTemp("", "sefo-benchmark-")
	if e != nil {
		return sample{}, e
	}
	defer os.RemoveAll(root)
	s := sample{Scenario: scenario, Tool: tool, Repetition: rep}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	if tool == "sefo" {
		serverDir := filepath.Join(root, "server")
		if e = os.MkdirAll(serverDir, 0700); e != nil {
			return s, e
		}
		addr := freeAddr()
		exe, e := os.Executable()
		if e != nil {
			return s, e
		}
		cmd := exec.Command(exe, "__server")
		cmd.Env = append(os.Environ(), "SEFO_BENCH_SERVER_DIR="+serverDir, "SEFO_BENCH_ADDR="+addr)
		if e = cmd.Start(); e != nil {
			return s, e
		}
		defer func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() }()
		url := "http://" + addr
		if e = waitReady(ctx, url); e != nil {
			return s, e
		}
		a, b := filepath.Join(root, "sefo-a"), filepath.Join(root, "sefo-b")
		if e = seed(a, c); e != nil {
			return s, e
		}
		ca, e := client.Open(ctx, client.Config{ServerURL: url, Token: token, VaultID: "bench", LocalPath: a, AdoptExisting: true})
		if e != nil {
			return s, e
		}
		defer ca.Close()
		initialSync := time.Now()
		if _, e = ca.Sync(ctx); e != nil {
			return s, e
		}
		s.InitialSeedSyncMillis = float64(time.Since(initialSync).Microseconds()) / 1000
		t := time.Now()
		cb, e := client.Open(ctx, client.Config{ServerURL: url, Token: token, VaultID: "bench", LocalPath: b, Clone: true})
		if e != nil {
			return s, e
		}
		if _, e = cb.Sync(ctx); e != nil {
			return s, e
		}
		s.InitialCloneMillis = float64(time.Since(t).Microseconds()) / 1000
		defer cb.Close()
		for i := 0; i < c.Edits; i++ {
			idx := editIndex(i, c, scenario)
			start := time.Now()
			version := i + 1
			if scenario == "round-robin" {
				version = i/c.Files + 1
			}
			if e = writeVersion(a, idx, version, c.Size); e != nil {
				return s, e
			}
			if _, e = ca.Sync(ctx); e != nil {
				return s, e
			}
			if _, e = cb.Sync(ctx); e != nil {
				return s, e
			}
			s.LatencyMillis = append(s.LatencyMillis, float64(time.Since(start).Microseconds())/1000)
		}
		if e = verify(a, b, c); e != nil {
			return s, fmt.Errorf("sefo correctness: %w", e)
		}
		s.DiskBeforeGC, e = measureCombined(a, b)
		if e != nil {
			return s, e
		}
		s.DiskAfterGC = s.DiskBeforeGC
		s.ServerDisk, e = measureServer(serverDir)
		if e != nil {
			return s, e
		}
	} else {
		bare := filepath.Join(root, "remote.git")
		a := filepath.Join(root, "git-a")
		b := filepath.Join(root, "git-b")
		if e = git("", &s, "init", "--bare", bare); e != nil {
			return s, e
		}
		if e = git("", &s, "--git-dir", bare, "config", "gc.auto", "0"); e != nil {
			return s, e
		}
		if e = seed(a, c); e != nil {
			return s, e
		}
		if e = os.MkdirAll(a, 0755); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "init"); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "config", "user.name", "Benchmark"); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "config", "user.email", "bench@example.invalid"); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "remote", "add", "origin", bare); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "add", "."); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "commit", "-m", "seed"); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "branch", "-M", "main"); e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "push", "-u", "origin", "main"); e != nil {
			return s, e
		}
		t := time.Now()
		if e = git("", &s, "clone", "--no-local", "--quiet", "--branch", "main", bare, b); e != nil {
			return s, e
		}
		s.InitialCloneMillis = float64(time.Since(t).Microseconds()) / 1000
		for _, dir := range []string{a, b} {
			if e = gitAt(dir, &s, "config", "user.name", "Benchmark"); e != nil {
				return s, e
			}
			if e = gitAt(dir, &s, "config", "user.email", "bench@example.invalid"); e != nil {
				return s, e
			}
		}
		for i := 0; i < c.Edits; i++ {
			idx := editIndex(i, c, scenario)
			start := time.Now()
			version := i + 1
			if scenario == "round-robin" {
				version = i/c.Files + 1
			}
			if e = writeVersion(a, idx, version, c.Size); e != nil {
				return s, e
			}
			if e = gitAt(a, &s, "add", "."); e != nil {
				return s, e
			}
			if e = gitAt(a, &s, "commit", "-m", fmt.Sprintf("edit %d", i+1)); e != nil {
				return s, e
			}
			if e = gitAt(a, &s, "push", "origin", "main"); e != nil {
				return s, e
			}
			if e = gitAt(b, &s, "pull", "--quiet", "--ff-only", "origin", "main"); e != nil {
				return s, e
			}
			s.LatencyMillis = append(s.LatencyMillis, float64(time.Since(start).Microseconds())/1000)
		}
		if e = verify(a, b, c); e != nil {
			return s, fmt.Errorf("git correctness: %w", e)
		}
		s.DiskBeforeGC, e = measureCombined(a, b)
		if e != nil {
			return s, e
		}
		if e = gitAt(a, &s, "gc", "--prune=now"); e != nil {
			return s, e
		}
		if e = gitAt(b, &s, "gc", "--prune=now"); e != nil {
			return s, e
		}
		s.DiskAfterGC, e = measureCombined(a, b)
		if e != nil {
			return s, e
		}
	}
	var usage syscall.Rusage
	if e := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); e == nil {
		s.PeakClientRSSBytes = uint64(usage.Maxrss) * 1024
	}
	return s, nil
}

func freeAddr() string {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		fatal(e)
	}
	a := l.Addr().String()
	_ = l.Close()
	return a
}
func waitReady(ctx context.Context, url string) error {
	cl := http.Client{Timeout: 300 * time.Millisecond}
	for {
		req, _ := http.NewRequestWithContext(ctx, "GET", url+"/healthz", nil)
		resp, e := cl.Do(req)
		if e == nil {
			resp.Body.Close()
			if resp.StatusCode == 204 {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("server readiness: %w", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}
func seed(dir string, c config) error {
	if e := os.MkdirAll(dir, 0755); e != nil {
		return e
	}
	for i := 0; i < c.Files; i++ {
		if e := writeVersion(dir, i, 0, c.Size); e != nil {
			return e
		}
	}
	return nil
}
func editIndex(i int, c config, scenario string) int {
	if scenario == "hot-file" {
		return 0
	}
	return i % c.Files
}
func writeVersion(dir string, index, version, size int) error {
	return os.WriteFile(filepath.Join(dir, fmt.Sprintf("note-%04d.md", index)), content(index, version, size), 0644)
}

// Gray-coded task states change exactly one checkbox byte per file revision.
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
	counter := uint64(version)
	if count < 64 {
		counter &= (uint64(1) << count) - 1
	}
	gray := counter ^ counter>>1
	offset := 0
	for j := 0; j < count; j++ {
		checked := ' '
		if gray&(uint64(1)<<j) != 0 {
			checked = 'x'
		}
		line := []byte(fmt.Sprintf("- [%c] task %02d note %04d\n", checked, j, index))
		copy(b[offset:], line)
		offset += len(line)
	}
	return b
}

func verify(a, b string, c config) error {
	for i := 0; i < c.Files; i++ {
		n := fmt.Sprintf("note-%04d.md", i)
		x, e := os.ReadFile(filepath.Join(a, n))
		if e != nil {
			return e
		}
		y, e := os.ReadFile(filepath.Join(b, n))
		if e != nil {
			return e
		}
		hx, hy := sha256.Sum256(x), sha256.Sum256(y)
		if hx != hy {
			return fmt.Errorf("content mismatch %s (%s != %s)", n, hex.EncodeToString(hx[:]), hex.EncodeToString(hy[:]))
		}
	}
	return nil
}
func gitAt(dir string, s *sample, args ...string) error { return gitIn(dir, s, args...) }
func git(dir string, s *sample, args ...string) error   { return gitIn(dir, s, args...) }
func gitIn(dir string, s *sample, args ...string) error {
	cmdArgs := append([]string{"-f", "__GIT_RSS_KB__%M", "git", "-c", "gc.auto=0", "-c", "maintenance.auto=false", "-c", "commit.gpgsign=false"}, args...)
	cmd := exec.Command("/usr/bin/time", cmdArgs...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null")
	out, e := cmd.CombinedOutput()
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.HasPrefix(lines[i], "__GIT_RSS_KB__") {
			var kb uint64
			if _, pe := fmt.Sscanf(lines[i], "__GIT_RSS_KB__%d", &kb); pe == nil && kb*1024 > s.GitChildPeakRSSBytes {
				s.GitChildPeakRSSBytes = kb * 1024
			}
			lines = append(lines[:i], lines[i+1:]...)
			break
		}
	}
	if e != nil {
		return fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), e, strings.TrimSpace(strings.Join(lines, "\n")))
	}
	return nil
}
func measure(root string) (diskStats, error) {
	var d diskStats
	e := filepath.WalkDir(root, func(p string, ent fs.DirEntry, e error) error {
		if e != nil {
			return e
		}
		info, e := ent.Info()
		if e != nil {
			return e
		}
		n := uint64(info.Size())
		if ent.IsDir() {
			n = 0
		}
		var allocated uint64
		if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Blocks > 0 {
			allocated = uint64(st.Blocks) * 512
		}
		rel, _ := filepath.Rel(root, p)
		first := strings.Split(rel, string(filepath.Separator))[0]
		meta := first == ".sefo" || first == ".git"
		if meta {
			d.MetadataLogicalBytes += n
			d.MetadataAllocatedBytes += allocated
		} else {
			d.PayloadLogicalBytes += n
			d.PayloadAllocatedBytes += allocated
		}
		return nil
	})
	return d, e
}
func measureCombined(paths ...string) (diskStats, error) {
	var total diskStats
	for _, p := range paths {
		d, e := measure(p)
		if e != nil {
			return total, e
		}
		total.PayloadLogicalBytes += d.PayloadLogicalBytes
		total.MetadataLogicalBytes += d.MetadataLogicalBytes
		total.PayloadAllocatedBytes += d.PayloadAllocatedBytes
		total.MetadataAllocatedBytes += d.MetadataAllocatedBytes
	}
	return total, nil
}
func measureServer(path string) (diskStats, error) {
	d, e := measure(path)
	if e != nil {
		return d, e
	}
	// Server SQLite/WAL files are infrastructure metadata, not note payload.
	d.MetadataLogicalBytes += d.PayloadLogicalBytes
	d.MetadataAllocatedBytes += d.PayloadAllocatedBytes
	d.PayloadLogicalBytes, d.PayloadAllocatedBytes = 0, 0
	return d, nil
}

func summarize(v []float64) latencySummary {
	if len(v) == 0 {
		return latencySummary{}
	}
	x := append([]float64(nil), v...)
	sort.Float64s(x)
	var sum float64
	for _, n := range x {
		sum += n
	}
	return latencySummary{P50Millis: percentile(x, .50), P95Millis: percentile(x, .95), MeanMillis: sum / float64(len(x))}
}
func percentile(sorted []float64, p float64) float64 {
	i := int(float64(len(sorted)-1)*p + .5)
	return sorted[i]
}

func commandVersion(name string, args ...string) string {
	out, e := exec.Command(name, args...).Output()
	if e != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}
