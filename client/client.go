// Package client implements a durable local Sefo vault replica.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/gorilla/websocket"
	"github.com/naseer2426/sefo/internal/merge"
	"github.com/naseer2426/sefo/protocol"
)

const defaultInterval = 30 * time.Second
const appliedLimit = 10000

type Config struct {
	ServerURL, Token, VaultID, LocalPath string
	ReconcileInterval                    time.Duration
	// ClientID identifies this installation. Leave empty to generate one.
	ClientID string
	OnError  func(error)
	// AdoptExisting permits an uninitialized, non-empty directory to be enrolled.
	// Clone is an explicit alternative for a new replica of an existing vault.
	AdoptExisting bool
	Clone         bool
}

type Change struct {
	Path, OldPath, Action, FileID string
	Revision                      int64
	Checkpoint                    int64
}

// AppliedChanges returns the durable, unacknowledged local application journal.
func (c *Client) AppliedChanges() []Change {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readGeneration = c.state.Generation
	c.readCheckpoint = c.state.NextChange
	return append([]Change(nil), c.state.Applied...)
}

// AcknowledgeChanges durably removes the first count applied changes after a consumer
// has committed them. If the bounded journal overflowed, it contains a single rescan.
func (c *Client) AcknowledgeChanges(count int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readGeneration != c.state.Generation {
		return errors.New("change journal reset: read changes again")
	}
	if count > 0 && count <= len(c.state.Applied) && c.state.Applied[count-1].Checkpoint > c.readCheckpoint {
		return errors.New("checkpoint was not read")
	}
	if count < 0 || count > len(c.state.Applied) {
		return errors.New("invalid applied change checkpoint")
	}
	c.state.Applied = append([]Change(nil), c.state.Applied[count:]...)
	return c.persistLocked()
}

type metadata struct {
	ClientID    string               `json:"client_id"`
	Initialized bool                 `json:"initialized"`
	Cursor      int64                `json:"cursor"`
	Files       map[string]localFile `json:"files"`
}
type localFile struct {
	Path               string `json:"path"`
	Revision, Sequence int64
	Hash               string
	Deleted            bool
}
type pending struct {
	Request        protocol.Submit   `json:"request"`
	Response       *protocol.Version `json:"response,omitempty"`
	LocalAfter     []byte            `json:"local_after,omitempty"`
	HasLocalAfter  bool              `json:"has_local_after,omitempty"`
	Remote         bool              `json:"remote,omitempty"`
	Prepared       bool              `json:"prepared,omitempty"`
	Applied        bool              `json:"applied,omitempty"`
	Expected       []byte            `json:"expected,omitempty"`
	ExpectedExists bool              `json:"expected_exists,omitempty"`
	Target         []byte            `json:"target,omitempty"`
	TargetExists   bool              `json:"target_exists,omitempty"`
}
type diskState struct {
	Metadata   metadata           `json:"metadata"`
	Pending    map[string]pending `json:"pending"`
	Applied    []Change           `json:"applied"`
	NextChange int64              `json:"next_change"`
	Generation int64              `json:"generation"`
	ServerURL  string             `json:"server_url"`
	VaultID    string             `json:"vault_id"`
}

type Client struct {
	cfg             Config
	root, statePath string
	state           diskState
	http            *http.Client
	mu              sync.Mutex
	closed          bool
	applyMu         sync.Mutex
	readGeneration  int64
	readCheckpoint  int64
	notifications   chan struct{}
}

func Open(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.ServerURL == "" || cfg.Token == "" || cfg.VaultID == "" || cfg.LocalPath == "" {
		return nil, errors.New("ServerURL, Token, VaultID and LocalPath are required")
	}
	u, e := url.Parse(cfg.ServerURL)
	if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid server URL")
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = defaultInterval
	}
	if !safeID(cfg.VaultID) {
		return nil, errors.New("unsafe vault ID")
	}
	root, err := filepath.Abs(cfg.LocalPath)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	stateDir := filepath.Join(root, ".sefo")
	if fi, e := os.Lstat(stateDir); e == nil {
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			return nil, errors.New("unsafe .sefo state directory")
		}
	} else if os.IsNotExist(e) {
		if e = os.Mkdir(stateDir, 0700); e != nil && !os.IsExist(e) {
			return nil, e
		}
	} else {
		return nil, e
	}
	requestedClientID := cfg.ClientID
	if requestedClientID != "" && !safeID(requestedClientID) {
		return nil, errors.New("unsafe client ID")
	}
	c := &Client{cfg: cfg, root: root, statePath: filepath.Join(stateDir, "state.json"), http: &http.Client{Timeout: 60 * time.Second}, notifications: make(chan struct{}, 1)}
	c.state = diskState{ServerURL: strings.TrimRight(cfg.ServerURL, "/"), VaultID: cfg.VaultID, Metadata: metadata{ClientID: cfg.ClientID, Files: map[string]localFile{}}, Pending: map[string]pending{}}
	if b, e := os.ReadFile(c.statePath); e == nil {
		if e = json.Unmarshal(b, &c.state); e != nil {
			return nil, fmt.Errorf("read client state: %w", e)
		}
		if c.state.Metadata.Files == nil {
			c.state.Metadata.Files = map[string]localFile{}
		}
		if c.state.Pending == nil {
			c.state.Pending = map[string]pending{}
		}
		if requestedClientID != "" && requestedClientID != c.state.Metadata.ClientID {
			return nil, errors.New("ClientID does not match existing replica")
		}
		if c.state.ServerURL != "" && (c.state.ServerURL != strings.TrimRight(cfg.ServerURL, "/") || c.state.VaultID != cfg.VaultID) {
			return nil, errors.New("replica is bound to a different server or vault")
		}
		c.cfg.ClientID = c.state.Metadata.ClientID
	} else if !os.IsNotExist(e) {
		return nil, e
	} else {
		if requestedClientID == "" {
			cfg.ClientID, err = randomID()
			if err != nil {
				return nil, err
			}
			c.cfg.ClientID = cfg.ClientID
			c.state.Metadata.ClientID = cfg.ClientID
		}
		entries, e := os.ReadDir(root)
		if e != nil {
			return nil, e
		}
		for _, ent := range entries {
			if ent.Name() != ".sefo" {
				if !cfg.AdoptExisting && !cfg.Clone {
					return nil, errors.New("non-empty directory: set AdoptExisting or Clone explicitly")
				}
				break
			}
		}
		if cfg.Clone {
			for _, ent := range entries {
				if ent.Name() != ".sefo" {
					return nil, errors.New("Clone requires an empty directory")
				}
			}
		}
		if err = c.persist(); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Client) Sync(ctx context.Context) ([]Change, error) {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	before := c.state.NextChange
	c.mu.Unlock()
	if err := c.sync(ctx); err != nil {
		return c.changesSince(before), err
	}
	return c.changesSince(before), nil
}
func (c *Client) changesSince(checkpoint int64) []Change {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []Change
	for _, change := range c.state.Applied {
		if change.Checkpoint > checkpoint {
			out = append(out, change)
		}
	}
	return out
}

// ChangesSince returns outstanding applied changes after a stable checkpoint.
// A rescan action invalidates older incremental assumptions; acknowledge it only
// after rebuilding the index. Checkpoints are monotonically increasing across resets.
func (c *Client) ChangesSince(checkpoint int64) []Change { return c.changesSince(checkpoint) }
func (c *Client) AcknowledgeThrough(checkpoint int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if checkpoint > c.state.NextChange {
		return errors.New("future checkpoint")
	}
	i := 0
	for i < len(c.state.Applied) && c.state.Applied[i].Checkpoint <= checkpoint {
		i++
	}
	c.state.Applied = append([]Change(nil), c.state.Applied[i:]...)
	return c.persistLocked()
}
func (c *Client) recordChangeLocked(change Change) {
	if c.notifications != nil {
		select {
		case c.notifications <- struct{}{}:
		default:
		}
	}
	c.state.NextChange++
	change.Checkpoint = c.state.NextChange
	// Consumers need latest file state rather than a history of repeated edits.
	// New checkpoints prevent acknowledgements of superseded events clearing this one.
	if change.FileID != "" && change.Action != "rename" {
		for i, old := range c.state.Applied {
			if old.FileID == change.FileID && old.Path == change.Path && old.Action != "rename" {
				c.state.Applied = append(c.state.Applied[:i], c.state.Applied[i+1:]...)
				break
			}
		}
	}
	if len(c.state.Applied) >= appliedLimit {
		c.state.Generation++
		c.state.Applied = []Change{{Action: "rescan", Checkpoint: change.Checkpoint}}
	} else {
		c.state.Applied = append(c.state.Applied, change)
	}
}

func (c *Client) sync(ctx context.Context) error {
	if err := c.recover(ctx); err != nil {
		return err
	}
	var err error
	if !c.state.Metadata.Initialized {
		m0, e := c.getManifest(ctx)
		if e != nil {
			return e
		}
		for _, f := range m0.Files {
			full, e := c.localPath(f.Path, false)
			if e != nil {
				return e
			}
			b, e := os.ReadFile(full)
			if os.IsNotExist(e) || f.Deleted {
				continue
			}
			if e != nil {
				return e
			}
			c.mu.Lock()
			_, known := c.state.Metadata.Files[f.ID]
			if !known {
				c.state.Metadata.Files[f.ID] = localFile{Path: f.Path, Revision: f.Revision, Hash: f.Hash, Deleted: f.Deleted}
				err = c.persistLocked()
			}
			c.mu.Unlock()
			if err != nil {
				return err
			}
			if !known && hash(b) == f.Hash {
				v := protocol.Version{File: f, Content: b}
				p := pending{Remote: true, Applied: true, Response: &v, Request: protocol.Submit{FileID: f.ID, Path: f.Path}}
				if e := c.savePending(f.ID, p); e != nil {
					return e
				}
				if e := c.materializeAck(ctx, f.ID, p); e != nil {
					return e
				}
			}
		}
		c.mu.Lock()
		c.state.Metadata.Initialized = true
		err = c.persistLocked()
		c.mu.Unlock()
		if err != nil {
			return err
		}
	}
	if err = c.importLocal(ctx); err != nil {
		return err
	}
	for {
		m, err := c.getManifest(ctx)
		if err != nil {
			return err
		}
		for _, f := range m.Files {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := c.applyRemote(ctx, f); err != nil {
				return err
			}
		}
		c.mu.Lock()
		if c.state.Metadata.Cursor != m.Cursor || !c.state.Metadata.Initialized {
			c.state.Metadata.Cursor = m.Cursor
			c.state.Metadata.Initialized = true
			err = c.persistLocked()
		}
		c.mu.Unlock()
		if err != nil || !m.More {
			return err
		}
	}
}

func (c *Client) Flush(ctx context.Context) error {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if err := c.checkOpen(); err != nil {
		return err
	}
	return c.sync(ctx)
}
func (c *Client) DiffRemote(ctx context.Context) ([]Change, error) {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	var m protocol.Manifest
	e := c.request(ctx, "GET", c.route("/manifest?client_id="+url.QueryEscape(c.cfg.ClientID)+"&preview=true"), nil, &m)
	if e != nil {
		return nil, e
	}
	local := map[string]string{}
	e = filepath.WalkDir(c.root, func(p string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if p == c.root {
			return nil
		}
		r, _ := filepath.Rel(c.root, p)
		r = filepath.ToSlash(r)
		if excluded(r) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return errors.New("symlink in vault")
		}
		if d.IsDir() {
			return nil
		}
		data, e := os.ReadFile(p)
		if e != nil {
			return e
		}
		local[r] = hash(data)
		return nil
	})
	if e != nil {
		return nil, e
	}
	var out []Change
	for _, f := range m.Files {
		h, ok := local[f.Path]
		delete(local, f.Path)
		if f.Deleted {
			if ok {
				out = append(out, Change{Path: f.Path, Action: "delete", FileID: f.ID, Revision: f.Revision})
			}
			continue
		}
		if !ok || h != f.Hash {
			out = append(out, Change{Path: f.Path, Action: "update", FileID: f.ID, Revision: f.Revision})
		}
	}
	for p := range local {
		out = append(out, Change{Path: p, Action: "local-only"})
	}
	return out, nil
}

func (c *Client) Run(ctx context.Context) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer watcher.Close()
	addDirs := func() error {
		return filepath.WalkDir(c.root, func(p string, d os.DirEntry, e error) error {
			if e != nil {
				return e
			}
			r, _ := filepath.Rel(c.root, p)
			if r != "." && excluded(filepath.ToSlash(r)) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if d.IsDir() {
				return watcher.Add(p)
			}
			return nil
		})
	}
	if err = addDirs(); err != nil {
		return err
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err = c.Sync(ctx); err != nil {
			if c.cfg.OnError != nil {
				c.cfg.OnError(err)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
		waitCtx, cancel := context.WithTimeout(ctx, c.cfg.ReconcileInterval)
		hint := make(chan error, 1)
		go func() { hint <- c.waitHint(waitCtx) }()
		waiting := true
		for waiting {
			select {
			case <-ctx.Done():
				cancel()
				<-hint
				return ctx.Err()
			case <-hint:
				waiting = false
			case <-waitCtx.Done():
				waiting = false
			case event, ok := <-watcher.Events:
				if !ok {
					cancel()
					return errors.New("filesystem watcher closed")
				}
				r, e := filepath.Rel(c.root, event.Name)
				if e == nil && !excluded(filepath.ToSlash(r)) {
					_ = addDirs()
					waiting = false
				}
			case _, ok := <-watcher.Errors:
				if !ok {
					cancel()
					return errors.New("filesystem watcher closed")
				}
				waiting = false
			}
		}
		cancel()
		// A short debounce combines save bursts and atomic-save rename events.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *Client) Update(ctx context.Context, path string, fn func([]byte) ([]byte, error)) error {
	return c.Mutate(ctx, path, func(b []byte, _ bool) ([]byte, error) { return fn(b) })
}

// Mutate serializes a callback against incoming sync. The callback sees whether
// the file exists, so creates and updates can enforce their own preconditions.
func (c *Client) Mutate(ctx context.Context, path string, fn func([]byte, bool) ([]byte, error)) error {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if err := c.checkOpen(); err != nil {
		return err
	}
	rel, err := cleanPath(path)
	if err != nil {
		return err
	}
	full, err := c.localPath(rel, true)
	if err != nil {
		return err
	}
	old, err := os.ReadFile(full)
	exists := err == nil
	if os.IsNotExist(err) {
		old = nil
	} else if err != nil {
		return err
	}
	next, err := fn(append([]byte(nil), old...), exists)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(full), 0700); err != nil {
		return err
	}
	if err = atomicWrite(full, next, 0600); err != nil {
		return err
	}
	if err = c.recover(ctx); err != nil {
		return err
	}
	return c.importLocal(ctx)
}
func excluded(rel string) bool {
	for _, part := range strings.Split(rel, "/") {
		if strings.EqualFold(part, ".sefo") || strings.EqualFold(part, ".git") || strings.EqualFold(part, ".obsidian") || strings.HasPrefix(part, ".sefo-tmp-") {
			return true
		}
	}
	return false
}
func (c *Client) Close() error {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return c.persistLocked()
}

func (c *Client) importLocal(ctx context.Context) error { // scan is intentionally conservative: only initialized paths can become tombstones.
	var paths []string
	err := filepath.WalkDir(c.root, func(p string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if p == c.root {
			return nil
		}
		rel, _ := filepath.Rel(c.root, p)
		rel = filepath.ToSlash(rel)
		if excluded(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink in vault: %s", rel)
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if _, e := cleanPath(rel); e != nil {
			return e
		}
		paths = append(paths, rel)
		return nil
	})
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, p := range paths {
		seen[p] = true
		full, _ := c.localPath(p, false)
		b, e := os.ReadFile(full)
		if e != nil {
			return e
		}
		c.mu.Lock()
		var id string
		var old localFile
		for fid, l := range c.state.Metadata.Files {
			if l.Path == p && (id == "" || (!l.Deleted && old.Deleted) || l.Deleted == old.Deleted && l.Revision > old.Revision) {
				id = fid
				old = l
			}
		}
		c.mu.Unlock()
		h := hash(b)
		if id == "" { // Recognize an external move when its contents are unchanged.
			c.mu.Lock()
			renameID := ""
			for fid, l := range c.state.Metadata.Files {
				if l.Deleted || l.Hash != h || l.Path == p {
					continue
				}
				oldPath, e := c.localPath(l.Path, false)
				if e != nil {
					continue
				}
				if _, e = os.Stat(oldPath); os.IsNotExist(e) && (renameID == "" || fid < renameID) {
					renameID = fid
				}
			}
			c.mu.Unlock()
			if renameID != "" {
				if e = c.submitLocalID(ctx, renameID, p, b, false); e != nil {
					return e
				}
				continue
			}
		}
		if id == "" || old.Deleted || old.Hash != h {
			if e = c.submitLocalID(ctx, id, p, b, false); e != nil {
				return e
			}
		}
	}
	c.mu.Lock()
	var missing []localFile
	for _, l := range c.state.Metadata.Files {
		if !l.Deleted && !seen[l.Path] {
			full, e := c.localPath(l.Path, false)
			if e != nil {
				c.mu.Unlock()
				return e
			}
			if _, e = os.Stat(full); e == nil {
				continue
			} else if !os.IsNotExist(e) {
				c.mu.Unlock()
				return e
			}
			missing = append(missing, l)
		}
	}
	c.mu.Unlock()
	for _, l := range missing {
		if e := c.submitLocal(ctx, l.Path, nil, true); e != nil {
			return e
		}
	}
	return nil
}

func (c *Client) submitLocal(ctx context.Context, path string, b []byte, deleted bool) error {
	return c.submitLocalID(ctx, "", path, b, deleted)
}
func (c *Client) submitLocalID(ctx context.Context, id string, path string, b []byte, deleted bool) error {
	c.mu.Lock()
	var l localFile
	if id != "" {
		l = c.state.Metadata.Files[id]
	}
	requested := id
	for fid, v := range c.state.Metadata.Files {
		if requested != "" {
			break
		}
		if v.Path == path && (id == "" || (!v.Deleted && l.Deleted) || v.Deleted == l.Deleted && v.Revision > l.Revision) {
			id = fid
			l = v
		}
	}
	if id == "" {
		id, _ = randomID()
	}
	l.Sequence++
	req := protocol.Submit{ClientID: c.cfg.ClientID, Sequence: l.Sequence, FileID: id, BaseRevision: l.Revision, Path: path, Content: append([]byte(nil), b...), Deleted: deleted}
	c.state.Pending[id] = pending{Request: req}
	if l.Revision == 0 {
		l.Path = path
	}
	l.Sequence = req.Sequence
	c.state.Metadata.Files[id] = l
	e := c.persistLocked()
	c.mu.Unlock()
	if e != nil {
		return e
	}
	return c.recoverOne(ctx, id)
}
func (c *Client) recover(ctx context.Context) error {
	c.mu.Lock()
	ids := make([]string, 0, len(c.state.Pending))
	for id := range c.state.Pending {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		if e := ctx.Err(); e != nil {
			return e
		}
		if e := c.recoverOne(ctx, id); e != nil {
			return e
		}
	}
	return nil
}
func (c *Client) recoverOne(ctx context.Context, id string) error {
	c.mu.Lock()
	p, ok := c.state.Pending[id]
	c.mu.Unlock()
	if !ok {
		return nil
	}
	if p.Response == nil {
		var v protocol.Version
		if e := c.request(ctx, "POST", "/v1/vaults/"+url.PathEscape(c.cfg.VaultID)+"/submit", p.Request, &v); e != nil {
			return e
		}
		p.Response = &v
		c.mu.Lock()
		c.state.Pending[id] = p
		e := c.persistLocked()
		c.mu.Unlock()
		if e != nil {
			return e
		}
	}
	return c.materializeAck(ctx, id, p)
}
func (c *Client) route(suffix string) string {
	return "/v1/vaults/" + url.PathEscape(c.cfg.VaultID) + suffix
}
func (c *Client) ack(ctx context.Context, id string, revision int64) error {
	return c.request(ctx, "POST", c.route("/ack"), protocol.Ack{ClientID: c.cfg.ClientID, FileID: id, Revision: revision}, nil)
}
func (c *Client) readLocal(path string) ([]byte, bool, error) {
	full, e := c.localPath(path, false)
	if e != nil {
		return nil, false, e
	}
	b, e := os.ReadFile(full)
	if os.IsNotExist(e) {
		return nil, false, nil
	}
	return b, e == nil, e
}
func (c *Client) savePending(id string, p pending) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.Pending[id] = p
	return c.persistLocked()
}
func same(b []byte, exists bool, want []byte, wantExists bool) bool {
	return exists == wantExists && (!exists || bytes.Equal(b, want))
}
func (c *Client) materializeAck(ctx context.Context, id string, p pending) error {
	v := *p.Response
	if _, e := cleanPath(v.Path); e != nil {
		return e
	}
	if v.ID != id || hash(v.Content) != v.Hash {
		return errors.New("invalid server version")
	}
	if !p.Applied {
		current, exists, e := c.readLocal(p.Request.Path)
		if e != nil {
			return e
		}
		// After a crash a renamed file may already be at its destination.
		if p.Prepared && p.Request.Path != v.Path {
			dst, de, e := c.readLocal(v.Path)
			if e != nil {
				return e
			}
			if de && !exists {
				if same(dst, de, p.Target, p.TargetExists) {
					current, exists = p.Expected, p.ExpectedExists
				} else {
					p.Expected = append([]byte(nil), p.Target...)
					p.ExpectedExists = p.TargetExists
					current, exists = dst, true
				}
			}
		}
		if !p.Prepared {
			p.Expected = append([]byte(nil), current...)
			p.ExpectedExists = exists
			p.Target = append([]byte(nil), v.Content...)
			p.TargetExists = !v.Deleted
			if !same(current, exists, p.Request.Content, !p.Request.Deleted) {
				p.TargetExists = exists
				if exists {
					if v.Deleted {
						p.Target = append([]byte(nil), current...)
					} else {
						p.Target = merge.ForPath(v.Path, p.Request.Content, v.Content, current)
					}
				} else {
					p.Target = nil
				}
			}
			p.Prepared = true
			if e = c.savePending(id, p); e != nil {
				return e
			}
		} else if !same(current, exists, p.Expected, p.ExpectedExists) && !same(current, exists, p.Target, p.TargetExists) {
			// A new local edit after preparation wins over its overlapping target spans.
			if exists {
				p.Target = merge.ForPath(v.Path, p.Expected, p.Target, current)
			} else {
				p.Target = nil
			}
			p.TargetExists = exists
			p.Expected = append([]byte(nil), current...)
			p.ExpectedExists = exists
			if e = c.savePending(id, p); e != nil {
				return e
			}
		}
		full, e := c.localPath(v.Path, true)
		if e != nil {
			return e
		}
		if p.Request.Path != v.Path {
			dst, de, e := c.readLocal(v.Path)
			if e != nil {
				return e
			}
			if de && !same(dst, de, p.Target, p.TargetExists) {
				// Preserve an unrelated local file that appeared at the destination.
				backup := filepath.ToSlash(filepath.Join(filepath.Dir(v.Path), ".sefo-recovered-"+id+"-"+hash(dst)[:12]))
				if len(backup) > 4096 {
					backup = ".sefo-recovered-" + id + "-" + hash(dst)[:12]
				}
				bp, e := c.localPath(backup, true)
				if e != nil {
					return e
				}
				if _, e = os.Stat(bp); e == nil {
					return errors.New("rename destination and recovery copy both occupied")
				}
				if e = atomicWrite(bp, dst, 0600); e != nil {
					return e
				}
			}
		}
		if p.TargetExists {
			if e = atomicWrite(full, p.Target, 0600); e != nil {
				return e
			}
		} else {
			if e = os.Remove(full); e != nil && !os.IsNotExist(e) {
				return e
			}
		}
		if p.Request.Path != v.Path {
			old, e := c.localPath(p.Request.Path, false)
			if e != nil {
				return e
			}
			b, ex, e := c.readLocal(p.Request.Path)
			if e != nil {
				return e
			}
			if same(b, ex, p.Expected, p.ExpectedExists) {
				if e = os.Remove(old); e != nil && !os.IsNotExist(e) {
					return e
				}
			}
		}
		c.mu.Lock()
		old := c.state.Metadata.Files[id]
		c.state.Metadata.Files[id] = localFile{Path: v.Path, Revision: v.Revision, Sequence: old.Sequence, Hash: v.Hash, Deleted: v.Deleted}
		p.Applied = true
		c.state.Pending[id] = p
		c.recordChangeLocked(Change{Path: v.Path, OldPath: old.Path, Action: action(old, old.Revision != 0, v.File), FileID: id, Revision: v.Revision})
		e = c.persistLocked()
		c.mu.Unlock()
		if e != nil {
			return e
		}
	}
	if e := c.ack(ctx, id, v.Revision); e != nil {
		return e
	}
	c.mu.Lock()
	delete(c.state.Pending, id)
	e := c.persistLocked()
	c.mu.Unlock()
	return e
}
func (c *Client) applyRemote(ctx context.Context, f protocol.File) error {
	c.mu.Lock()
	l, known := c.state.Metadata.Files[f.ID]
	c.mu.Unlock()
	if known && f.Revision < l.Revision {
		return nil
	}
	if known && l.Revision == f.Revision && l.Hash == f.Hash && l.Path == f.Path && l.Deleted == f.Deleted {
		return nil
	}
	if !known && f.Deleted {
		if e := c.ack(ctx, f.ID, f.Revision); e != nil {
			return e
		}
		c.mu.Lock()
		c.state.Metadata.Files[f.ID] = localFile{Path: f.Path, Revision: f.Revision, Hash: f.Hash, Deleted: true}
		e := c.persistLocked()
		c.mu.Unlock()
		return e
	}

	source := f.Path
	if known {
		source = l.Path
	}
	before, exists, e := c.readLocal(source)
	if e != nil {
		return e
	}
	if !known && exists {
		if e = c.submitLocal(ctx, source, before, false); e != nil {
			return e
		}
		return c.applyRemote(ctx, f)
	}
	// A local edit after the import scan must be submitted against its old base.
	if known && (exists == l.Deleted || (exists && hash(before) != l.Hash)) {
		return c.submitLocal(ctx, source, before, !exists)
	}
	var v protocol.Version
	if e = c.request(ctx, "GET", c.route("/files/"+url.PathEscape(f.ID)+"?client_id="+url.QueryEscape(c.cfg.ClientID)+fmt.Sprintf("&revision=%d", f.Revision)), nil, &v); e != nil {
		return e
	}
	p := pending{Remote: true, Request: protocol.Submit{FileID: f.ID, Path: source, Content: before, Deleted: !exists}, Response: &v}
	if e = c.savePending(f.ID, p); e != nil {
		return e
	}
	return c.materializeAck(ctx, f.ID, p)
}

func (c *Client) getManifest(ctx context.Context) (protocol.Manifest, error) {
	var m protocol.Manifest
	e := c.request(ctx, "GET", "/v1/vaults/"+url.PathEscape(c.cfg.VaultID)+"/manifest?client_id="+url.QueryEscape(c.cfg.ClientID), nil, &m)
	return m, e
}
func (c *Client) request(ctx context.Context, method, path string, in, out any) error {
	var b io.Reader
	if in != nil {
		x, e := json.Marshal(in)
		if e != nil {
			return e
		}
		b = bytes.NewReader(x)
	}
	u := strings.TrimRight(c.cfg.ServerURL, "/") + path
	req, e := http.NewRequestWithContext(ctx, method, u, b)
	if e != nil {
		return e
	}
	req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, e := c.http.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return fmt.Errorf("server %s: %s", res.Status, strings.TrimSpace(string(data)))
	}
	if out != nil {
		return json.NewDecoder(res.Body).Decode(out)
	}
	return nil
}
func (c *Client) waitHint(ctx context.Context) error {
	u, e := url.Parse(strings.TrimRight(c.cfg.ServerURL, "/"))
	if e != nil {
		return e
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return errors.New("ServerURL must use http or https")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/vaults/" + url.PathEscape(c.cfg.VaultID) + "/events"
	q := u.Query()
	q.Set("client_id", c.cfg.ClientID)
	c.mu.Lock()
	cursor := c.state.Metadata.Cursor
	c.mu.Unlock()
	q.Set("cursor", fmt.Sprint(cursor))
	u.RawQuery = q.Encode()
	d := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	h := http.Header{"Authorization": []string{"Bearer " + c.cfg.Token}}
	conn, _, e := d.DialContext(ctx, u.String(), h)
	if e != nil {
		return e
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetReadDeadline(time.Now().Add(c.cfg.ReconcileInterval))
	_, _, e = conn.ReadMessage()
	return e
}

func (c *Client) localPath(rel string, createParents bool) (string, error) {
	rel, e := cleanPath(rel)
	if e != nil {
		return "", e
	}
	full := filepath.Join(c.root, filepath.FromSlash(rel))
	if !within(c.root, full) {
		return "", errors.New("path escapes vault")
	}
	cur := c.root
	parts := strings.Split(rel, "/")
	for i, p := range parts {
		cur = filepath.Join(cur, p)
		fi, e := os.Lstat(cur)
		if os.IsNotExist(e) {
			if createParents && i < len(parts)-1 {
				continue
			}
			break
		}
		if e != nil {
			return "", e
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("symlink path rejected")
		}
		if i < len(parts)-1 && !fi.IsDir() {
			return "", errors.New("non-directory path component")
		}
	}
	return full, nil
}
func (c *Client) persist() error { c.mu.Lock(); defer c.mu.Unlock(); return c.persistLocked() }
func (c *Client) persistLocked() error {
	if e := os.MkdirAll(filepath.Dir(c.statePath), 0700); e != nil {
		return e
	}
	b, e := json.Marshal(c.state)
	if e != nil {
		return e
	}
	return atomicWrite(c.statePath, b, 0600)
}
func (c *Client) checkOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errors.New("client is closed")
	}
	return nil
}
func safeID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}
func cleanPath(p string) (string, error) {
	if len(p) > 4096 || p == "" || strings.ContainsAny(p, "\\\x00<>:\"|?*") || strings.HasPrefix(p, "/") {
		return "", errors.New("unsafe relative path")
	}
	for _, part := range strings.Split(p, "/") {
		if len(part) > 255 || strings.HasSuffix(part, ".") || strings.HasSuffix(part, " ") || part == "" || part == "." || part == ".." || strings.EqualFold(part, ".sefo") || strings.EqualFold(part, ".git") {
			return "", errors.New("unsafe relative path")
		}
	}
	return p, nil
}
func hash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func randomID() (string, error) {
	b := make([]byte, 16)
	if _, e := rand.Read(b); e != nil {
		return "", e
	}
	return hex.EncodeToString(b), nil
}
func within(root, path string) bool {
	r, e := filepath.Rel(root, path)
	return e == nil && r != ".." && !strings.HasPrefix(r, ".."+string(os.PathSeparator))
}
func atomicWrite(path string, b []byte, mode os.FileMode) error {
	if e := os.MkdirAll(filepath.Dir(path), 0700); e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(path), ".sefo-tmp-")
	if e != nil {
		return e
	}
	name := f.Name()
	defer os.Remove(name)
	if e = f.Chmod(mode); e != nil {
		f.Close()
		return e
	}
	if _, e = f.Write(b); e != nil {
		f.Close()
		return e
	}
	if e = f.Sync(); e != nil {
		f.Close()
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	if e = os.Rename(name, path); e != nil {
		return e
	}
	d, e := os.Open(filepath.Dir(path))
	if e == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
func action(old localFile, ok bool, f protocol.File) string {
	if f.Deleted {
		return "delete"
	}
	if !ok || old.Deleted {
		return "create"
	}
	if old.Path != f.Path {
		return "rename"
	}
	return "update"
}

// WithSnapshot coordinates a consumer's local reads and checkpoint commit with
// incoming sync and managed writes. fn must not call Sync, Update or WithSnapshot.
// It may read ChangesSince and acknowledge a committed checkpoint.
func (c *Client) WithSnapshot(ctx context.Context, fn func() error) error {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if e := ctx.Err(); e != nil {
		return e
	}
	if e := c.checkOpen(); e != nil {
		return e
	}
	return fn()
}

// Delete saves a local deletion before attempting to synchronize it. A network
// error leaves that deletion pending for the next Sync.
func (c *Client) Delete(ctx context.Context, path string) error {
	c.applyMu.Lock()
	defer c.applyMu.Unlock()
	if e := c.checkOpen(); e != nil {
		return e
	}
	full, e := c.localPath(path, false)
	if e != nil {
		return e
	}
	if e = os.Remove(full); e != nil {
		return e
	}
	if e = c.recover(ctx); e != nil {
		return e
	}
	return c.importLocal(ctx)
}

// Notifications is a coalescing hint; read ChangesSince for durable changes.
func (c *Client) Notifications() <-chan struct{} { return c.notifications }
func (c *Client) ClientID() string               { return c.cfg.ClientID }
