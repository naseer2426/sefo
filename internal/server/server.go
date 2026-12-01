// Package server provides the durable HTTP and WebSocket synchronization API.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/naseer2426/sefo/internal/merge"
	"github.com/naseer2426/sefo/protocol"
	_ "modernc.org/sqlite"
)

const maxSafe int64 = 9007199254740991

var identifier = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type Server struct {
	db       *sql.DB
	token    string
	mux      sync.Mutex
	events   map[string]map[chan int64]struct{}
	closed   bool
	shutdown chan struct{}
	origins  map[string]bool
}

func Open(dataDir, token string) (*Server, error) {
	if token == "" {
		return nil, errors.New("token is required")
	}
	if dataDir == "" {
		return nil, errors.New("data directory is required")
	}
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", "file:"+path.Join(dataDir, "sefo.db")+"?_pragma=synchronous(FULL)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Server{db: db, token: token, events: make(map[string]map[chan int64]struct{}), shutdown: make(chan struct{}), origins: map[string]bool{}}
	for _, origin := range strings.Split(os.Getenv("SEFO_ALLOWED_ORIGINS"), ",") {
		if origin = strings.TrimSpace(origin); origin != "" {
			s.origins[origin] = true
		}
	}
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)`,
		`INSERT OR IGNORE INTO meta(key,value) VALUES('cursor',0)`,
		`CREATE TABLE IF NOT EXISTS versions (file_id TEXT NOT NULL, revision INTEGER NOT NULL, path TEXT NOT NULL, hash TEXT NOT NULL, deleted INTEGER NOT NULL, content BLOB NOT NULL, PRIMARY KEY(file_id,revision))`,
		`CREATE TABLE IF NOT EXISTS heads (file_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, path TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS acks (client_id TEXT NOT NULL,file_id TEXT NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(client_id,file_id))`,
		`CREATE TABLE IF NOT EXISTS offers (client_id TEXT NOT NULL,file_id TEXT NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(client_id,file_id))`,
		`CREATE TABLE IF NOT EXISTS submissions (client_id TEXT NOT NULL,file_id TEXT NOT NULL,sequence INTEGER NOT NULL,payload_hash TEXT NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(client_id,file_id))`,
	} {
		if _, err = db.Exec(q); err != nil {
			db.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *Server) Handler() http.Handler { return http.HandlerFunc(s.serve) }
func (s *Server) Close() error {
	s.mux.Lock()
	defer s.mux.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	close(s.shutdown)
	return s.db.Close()
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); origin != "" {
		if !allowedOrigin(origin) && !s.origins[origin] {
			writeErr(w, 403, "origin denied")
			return
		}
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Vary", "Origin")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(204)
			return
		}
	}
	if r.URL.Path == "/healthz" && r.Method == http.MethodGet {
		w.WriteHeader(204)
		return
	}
	if !s.authorized(r) && !(websocket.IsWebSocketUpgrade(r) && strings.HasSuffix(r.URL.Path, "/events")) {
		writeErr(w, 401, "unauthorized")
		return
	}
	if r.URL.Path == "/v1/vaults" || !strings.HasPrefix(r.URL.Path, "/v1/vaults/") {
		writeErr(w, 404, "not found")
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/vaults/"), "/")
	if len(parts) < 2 || !validID(parts[0]) {
		writeErr(w, 400, "invalid vault id")
		return
	}
	vault, rest := parts[0], strings.Join(parts[1:], "/") // DB is a single logical vault; vault is a safe namespace key.
	switch {
	case rest == "manifest" && r.Method == http.MethodGet:
		s.manifest(w, r, vault)
	case strings.HasPrefix(rest, "files/") && r.Method == http.MethodGet:
		s.file(w, r, vault, strings.TrimPrefix(rest, "files/"))
	case rest == "submit" && r.Method == http.MethodPost:
		s.submit(w, r, vault)
	case rest == "ack" && r.Method == http.MethodPost:
		s.ack(w, r, vault)
	case rest == "events" && r.Method == http.MethodGet:
		s.eventsWS(w, r, vault)
	default:
		writeErr(w, 404, "not found")
	}
}

func (s *Server) authorized(r *http.Request) bool {
	a := strings.TrimSpace(r.Header.Get("Authorization"))
	return subtle.ConstantTimeCompare([]byte(a), []byte("Bearer "+s.token)) == 1
}
func scoped(vault, id string) string   { return vault + ":" + id }
func unscoped(vault, id string) string { return strings.TrimPrefix(id, vault+":") }
func externalVersion(vault string, v protocol.Version) protocol.Version {
	if v.Content == nil {
		v.Content = []byte{}
	}
	v.ID = unscoped(vault, v.ID)
	v.Path = strings.TrimPrefix(v.Path, vault+"/")
	return v
}
func validID(x string) bool { return identifier.MatchString(x) }
func validPath(p string) bool {
	if len(p) > 4096 || p == "" || strings.ContainsAny(p, "\\\x00<>:\"|?*") || strings.HasPrefix(p, "/") || path.Clean(p) != p || p == "." {
		return false
	}
	for _, v := range strings.Split(p, "/") {
		if strings.HasSuffix(v, ".") || strings.HasSuffix(v, " ") || len(v) > 255 || v == "" || v == "." || v == ".." || strings.EqualFold(v, ".git") || strings.EqualFold(v, ".sefo") {
			return false
		}
	}
	return true
}
func writeErr(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(protocol.Error{Error: msg})
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func queryID(r *http.Request, k string) (string, bool) {
	v := r.URL.Query().Get(k)
	return v, validID(v)
}
func (s *Server) cursor(ctx context.Context) (int64, error) {
	var n int64
	e := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key='cursor'`).Scan(&n)
	return n, e
}

func (s *Server) manifest(w http.ResponseWriter, r *http.Request, vault string) {
	cid, ok := queryID(r, "client_id")
	if !ok {
		writeErr(w, 400, "invalid client_id")
		return
	}
	cid = scoped(vault, cid)
	tx, e := s.db.BeginTx(r.Context(), nil)
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	defer tx.Rollback()
	query := `SELECT h.file_id,v.path,v.revision,v.hash,v.deleted,h.revision FROM heads h LEFT JOIN offers o ON o.file_id=h.file_id AND o.client_id=? JOIN versions v ON v.file_id=h.file_id AND v.revision=COALESCE(o.revision,h.revision) WHERE substr(h.file_id,1,?)=? ORDER BY v.path`
	if r.URL.Query().Get("preview") == "true" {
		query = `SELECT h.file_id,v.path,v.revision,v.hash,v.deleted,h.revision FROM heads h LEFT JOIN offers o ON 0 AND o.client_id=? JOIN versions v ON v.file_id=h.file_id AND v.revision=h.revision WHERE substr(h.file_id,1,?)=? ORDER BY v.path`
	}
	rows, e := tx.QueryContext(r.Context(), query, cid, len(vault)+1, vault+":")
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	files := []protocol.File{}
	more := false
	for rows.Next() {
		var f protocol.File
		var d int
		var headRevision int64
		e = rows.Scan(&f.ID, &f.Path, &f.Revision, &f.Hash, &d, &headRevision)
		if e != nil {
			break
		}
		f.Deleted = d != 0
		if f.Revision < headRevision {
			more = true
		}
		files = append(files, f)
	}
	if err := rows.Err(); err != nil {
		e = err
	}
	rows.Close()
	for _, f := range files {
		if r.URL.Query().Get("preview") == "true" {
			continue
		}
		_, e = tx.ExecContext(r.Context(), `INSERT INTO offers(client_id,file_id,revision) SELECT ?,?,? WHERE NOT EXISTS(SELECT 1 FROM acks WHERE client_id=? AND file_id=? AND revision>=?) AND NOT EXISTS(SELECT 1 FROM offers WHERE client_id=? AND file_id=?) ON CONFLICT(client_id,file_id) DO NOTHING`, cid, f.ID, f.Revision, cid, f.ID, f.Revision, cid, f.ID)
		if e != nil {
			break
		}
	}
	rows.Close()
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	var c int64
	e = tx.QueryRowContext(r.Context(), `SELECT value FROM meta WHERE key='cursor'`).Scan(&c)
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if e = tx.Commit(); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	for i := range files {
		files[i].ID = unscoped(vault, files[i].ID)
		files[i].Path = strings.TrimPrefix(files[i].Path, vault+"/")
	}
	writeJSON(w, protocol.Manifest{Cursor: c, Files: files, More: more})
}

func (s *Server) file(w http.ResponseWriter, r *http.Request, vault, id string) {
	cid, ok := queryID(r, "client_id")
	if !ok || !validID(id) {
		writeErr(w, 400, "invalid id")
		return
	}
	rev, e := strconv.ParseInt(r.URL.Query().Get("revision"), 10, 64)
	if e != nil || rev < 1 || rev > maxSafe {
		writeErr(w, 400, "invalid revision")
		return
	}
	cid = scoped(vault, cid)
	id = scoped(vault, id)
	var v protocol.Version
	var d int
	e = s.db.QueryRowContext(r.Context(), `SELECT file_id,path,revision,hash,deleted,content FROM versions WHERE file_id=? AND revision=?`, id, rev).Scan(&v.ID, &v.Path, &v.Revision, &v.Hash, &d, &v.Content)
	if e != nil {
		writeErr(w, 404, "version unavailable")
		return
	}
	v.Deleted = d != 0
	var allowed int
	e = s.db.QueryRowContext(r.Context(), `SELECT EXISTS(SELECT 1 FROM heads WHERE file_id=? AND revision=?) OR EXISTS(SELECT 1 FROM offers WHERE client_id=? AND file_id=? AND revision=?) OR EXISTS(SELECT 1 FROM submissions WHERE client_id=? AND file_id=? AND revision=?) OR EXISTS(SELECT 1 FROM acks WHERE client_id=? AND file_id=? AND revision=?)`, id, rev, cid, id, rev, cid, id, rev, cid, id, rev).Scan(&allowed)
	if e != nil || allowed == 0 {
		writeErr(w, 404, "version unavailable")
		return
	}
	writeJSON(w, externalVersion(vault, v))
}

func hash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func (s *Server) submit(w http.ResponseWriter, r *http.Request, vault string) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<20)
	var in protocol.Submit
	if e := json.NewDecoder(r.Body).Decode(&in); e != nil {
		writeErr(w, 400, "invalid request")
		return
	}
	if !validID(in.ClientID) || !validID(in.FileID) || !validPath(in.Path) || in.Sequence < 1 || in.Sequence > maxSafe || in.BaseRevision < 0 || in.BaseRevision > maxSafe {
		writeErr(w, 400, "invalid submission")
		return
	}
	in.ClientID = scoped(vault, in.ClientID)
	in.FileID = scoped(vault, in.FileID)
	in.Path = vault + "/" + in.Path
	ph := hash(append(append([]byte(fmt.Sprintf("%t\x00%s\x00", in.Deleted, in.Path)), in.Content...), []byte(fmt.Sprintf("\x00%d", in.BaseRevision))...))
	tx, e := s.db.BeginTx(r.Context(), nil)
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	defer tx.Rollback()
	var oldSeq int64
	var oldHash string
	var oldRev int64
	e = tx.QueryRowContext(r.Context(), `SELECT sequence,payload_hash,revision FROM submissions WHERE client_id=? AND file_id=?`, in.ClientID, in.FileID).Scan(&oldSeq, &oldHash, &oldRev)
	if e == nil {
		if in.Sequence == oldSeq {
			if ph != oldHash {
				writeErr(w, 409, "sequence replay differs")
				return
			}
			var v protocol.Version
			var d int
			if e = tx.QueryRowContext(r.Context(), `SELECT file_id,path,revision,hash,deleted,content FROM versions WHERE file_id=? AND revision=?`, in.FileID, oldRev).Scan(&v.ID, &v.Path, &v.Revision, &v.Hash, &d, &v.Content); e != nil {
				writeErr(w, 500, "retry result unavailable")
				return
			}
			v.Deleted = d != 0
			writeJSON(w, externalVersion(vault, v))
			return
		}
		if in.Sequence < oldSeq {
			writeErr(w, 409, "sequence is stale")
			return
		}
	} else if e != sql.ErrNoRows {
		writeErr(w, 500, "storage error")
		return
	}
	var headRev int64
	var headPath string
	he := tx.QueryRowContext(r.Context(), `SELECT revision,path FROM heads WHERE file_id=?`, in.FileID).Scan(&headRev, &headPath)
	if he != nil && he != sql.ErrNoRows {
		writeErr(w, 500, "storage error")
		return
	}
	if in.BaseRevision != 0 {
		var valid int
		er := tx.QueryRowContext(r.Context(), `SELECT EXISTS(SELECT 1 FROM versions WHERE file_id=? AND revision=?)`, in.FileID, in.BaseRevision).Scan(&valid)
		if er != nil || valid == 0 {
			writeErr(w, 409, "unknown base revision")
			return
		}
	}
	if he == nil && in.BaseRevision == 0 {
		writeErr(w, 409, "base zero is create only")
		return
	}
	if he == sql.ErrNoRows && in.BaseRevision != 0 {
		writeErr(w, 409, "file does not exist")
		return
	}
	// An unchanged incoming path is not a rename: preserve a rename made remotely.
	if he == nil && in.BaseRevision > 0 {
		var basePath string
		if e = tx.QueryRowContext(r.Context(), `SELECT path FROM versions WHERE file_id=? AND revision=?`, in.FileID, in.BaseRevision).Scan(&basePath); e != nil {
			writeErr(w, 409, "unknown base")
			return
		}
		if in.Path == basePath {
			in.Path = headPath
		}
	}
	// Every live path (including alternates and ancestor paths) is unique within a vault.
	rows, er := tx.QueryContext(r.Context(), `SELECT h.file_id,h.path FROM heads h JOIN versions v ON v.file_id=h.file_id AND v.revision=h.revision WHERE substr(h.file_id,1,?)=? AND v.deleted=0`, len(vault)+1, vault+":")
	if er != nil {
		writeErr(w, 500, "storage error")
		return
	}
	occupied := []string{}
	for rows.Next() {
		var id, p string
		if er = rows.Scan(&id, &p); er != nil {
			break
		}
		if id != in.FileID {
			occupied = append(occupied, strings.ToLower(p))
		}
	}
	if rows.Err() != nil {
		er = rows.Err()
	}
	rows.Close()
	if er != nil {
		writeErr(w, 500, "storage error")
		return
	}
	conflict := func(candidate string) bool {
		candidate = strings.ToLower(candidate)
		for _, p := range occupied {
			if p == candidate || strings.HasPrefix(p, candidate+"/") || strings.HasPrefix(candidate, p+"/") {
				return true
			}
		}
		return false
	}
	if !in.Deleted && conflict(in.Path) {
		original := in.Path
		for n := 0; ; n++ {
			candidate := alternate(original, in.FileID)
			if n > 0 {
				candidate = alternate(original, in.FileID+"-"+strconv.Itoa(n))
			}
			if n >= 2 || len(candidate) > 4096 {
				prefix := vault + "/"
				candidate = prefix + path.Base(alternate("conflict-"+path.Base(original), in.FileID+"-"+strconv.Itoa(n)))
			}
			if validPath(candidate) && !conflict(candidate) {
				in.Path = candidate
				break
			}
			if n >= 1000 {
				writeErr(w, 409, "no available alternate path")
				return
			}
		}
	}

	var content []byte
	if in.Deleted {
		if he == sql.ErrNoRows {
			writeErr(w, 409, "cannot delete unknown file")
			return
		}
		if in.BaseRevision != headRev { // delete versus unseen edit favors current edit
			var headContent []byte
			var h string
			var d int
			_ = tx.QueryRowContext(r.Context(), `SELECT content,hash,deleted FROM versions WHERE file_id=? AND revision=?`, in.FileID, headRev).Scan(&headContent, &h, &d)
			if d == 0 {
				in.Deleted = false
				in.Content = headContent
				in.Path = headPath
			} else {
				in.Deleted = true
				in.Content = nil
			}
		}
	}
	if !in.Deleted {
		content = append([]byte(nil), in.Content...)
	}
	if !in.Deleted && he == nil && headRev != in.BaseRevision {
		var base []byte
		er := tx.QueryRowContext(r.Context(), `SELECT content FROM versions WHERE file_id=? AND revision=?`, in.FileID, in.BaseRevision).Scan(&base)
		if er != nil {
			writeErr(w, 409, "unknown base revision")
			return
		}
		var current []byte
		var d int
		er = tx.QueryRowContext(r.Context(), `SELECT content,deleted FROM versions WHERE file_id=? AND revision=?`, in.FileID, headRev).Scan(&current, &d)
		if er != nil {
			writeErr(w, 500, "storage error")
			return
		}
		if d == 1 {
			content = append([]byte(nil), in.Content...)
		} else {
			content = merge.ForPath(in.Path, base, current, in.Content)
		}
	}
	if in.Deleted {
		content = []byte{}
	}
	if content == nil {
		content = []byte{}
	}
	var next int64
	if e = tx.QueryRowContext(r.Context(), `SELECT COALESCE(MAX(revision),0)+1 FROM versions WHERE file_id=?`, in.FileID).Scan(&next); e != nil || next > maxSafe {
		writeErr(w, 500, "revision limit")
		return
	}
	h := hash(content)
	if in.Deleted {
		h = hash(nil)
	}
	if _, e = tx.ExecContext(r.Context(), `INSERT INTO versions(file_id,revision,path,hash,deleted,content) VALUES(?,?,?,?,?,?)`, in.FileID, next, in.Path, h, boolInt(in.Deleted), content); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if _, e = tx.ExecContext(r.Context(), `INSERT INTO heads(file_id,revision,path) VALUES(?,?,?) ON CONFLICT(file_id) DO UPDATE SET revision=excluded.revision,path=excluded.path`, in.FileID, next, in.Path); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if _, e = tx.ExecContext(r.Context(), `INSERT INTO submissions(client_id,file_id,sequence,payload_hash,revision) VALUES(?,?,?,?,?) ON CONFLICT(client_id,file_id) DO UPDATE SET sequence=excluded.sequence,payload_hash=excluded.payload_hash,revision=excluded.revision`, in.ClientID, in.FileID, in.Sequence, ph, next); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	var cursor int64
	if e = tx.QueryRowContext(r.Context(), `UPDATE meta SET value=value+1 WHERE key='cursor' RETURNING value`).Scan(&cursor); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if _, e = tx.ExecContext(r.Context(), `INSERT INTO offers(client_id,file_id,revision) VALUES(?,?,?) ON CONFLICT(client_id,file_id) DO NOTHING`, in.ClientID, in.FileID, next); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	// Known receivers can be offered this head during the submit transaction.
	// Existing offers remain immutable until their receiver acknowledges them.
	if _, e = tx.ExecContext(r.Context(), `INSERT INTO offers(client_id,file_id,revision)
		SELECT clients.client_id,?,? FROM (
			SELECT client_id FROM acks WHERE file_id=?
			UNION SELECT client_id FROM submissions WHERE file_id=?
		) clients
		WHERE clients.client_id<>?
		AND NOT EXISTS(SELECT 1 FROM acks WHERE client_id=clients.client_id AND file_id=? AND revision>=?)
		AND NOT EXISTS(SELECT 1 FROM offers WHERE client_id=clients.client_id AND file_id=?)
		ON CONFLICT(client_id,file_id) DO NOTHING`, in.FileID, next, in.FileID, in.FileID, in.ClientID, in.FileID, next, in.FileID); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if e = gc(tx, in.FileID); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if e = tx.Commit(); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	s.notify(vault, cursor)
	writeJSON(w, externalVersion(vault, protocol.Version{File: protocol.File{ID: in.FileID, Path: in.Path, Revision: next, Hash: h, Deleted: in.Deleted}, Content: content}))
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
func alternate(p, id string) string {
	dir, name := path.Split(p)
	ext := path.Ext(name)
	if len(ext) > 32 {
		ext = ""
	}
	stem := strings.TrimSuffix(name, ext)
	suffix := "-" + id[strings.Index(id, ":")+1:]
	stem = truncateUTF8(stem, 255-len(suffix)-len(ext))
	return dir + stem + suffix + ext
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request, vault string) {
	var in protocol.Ack
	if e := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); e != nil {
		writeErr(w, 400, "invalid request")
		return
	}
	if !validID(in.ClientID) || !validID(in.FileID) || in.Revision < 1 || in.Revision > maxSafe {
		writeErr(w, 400, "invalid acknowledgement")
		return
	}
	in.ClientID = scoped(vault, in.ClientID)
	in.FileID = scoped(vault, in.FileID)
	tx, e := s.db.BeginTx(r.Context(), nil)
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	defer tx.Rollback()
	var offered int
	e = tx.QueryRowContext(r.Context(), `SELECT EXISTS(SELECT 1 FROM offers WHERE client_id=? AND file_id=? AND revision=?) OR EXISTS(SELECT 1 FROM submissions WHERE client_id=? AND file_id=? AND revision=?) OR EXISTS(SELECT 1 FROM acks WHERE client_id=? AND file_id=? AND revision=?)`, in.ClientID, in.FileID, in.Revision, in.ClientID, in.FileID, in.Revision, in.ClientID, in.FileID, in.Revision).Scan(&offered)
	if e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	var old int64
	ackErr := tx.QueryRowContext(r.Context(), `SELECT revision FROM acks WHERE client_id=? AND file_id=?`, in.ClientID, in.FileID).Scan(&old)
	if ackErr != nil && ackErr != sql.ErrNoRows {
		writeErr(w, 500, "storage error")
		return
	}
	if in.Revision < old {
		writeErr(w, 409, "acknowledgement regressed")
		return
	}
	duplicateWithStaleOffer := false
	if in.Revision == old && ackErr == nil {
		var stale int
		if e = tx.QueryRowContext(r.Context(), `SELECT EXISTS(SELECT 1 FROM offers WHERE client_id=? AND file_id=? AND revision<=?)`, in.ClientID, in.FileID, in.Revision).Scan(&stale); e != nil {
			writeErr(w, 500, "storage error")
			return
		}
		if stale == 0 {
			w.WriteHeader(204)
			return
		}
		duplicateWithStaleOffer = true
	}
	if offered == 0 && !duplicateWithStaleOffer {
		writeErr(w, 409, "revision was not offered")
		return
	}
	if _, e = tx.ExecContext(r.Context(), `INSERT INTO acks(client_id,file_id,revision) VALUES(?,?,?) ON CONFLICT(client_id,file_id) DO UPDATE SET revision=excluded.revision`, in.ClientID, in.FileID, in.Revision); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if _, e = tx.ExecContext(r.Context(), `DELETE FROM offers WHERE client_id=? AND file_id=? AND revision<=?`, in.ClientID, in.FileID, in.Revision); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	var head int64
	if e = tx.QueryRowContext(r.Context(), `SELECT revision FROM heads WHERE file_id=?`, in.FileID).Scan(&head); e != nil && e != sql.ErrNoRows {
		writeErr(w, 500, "storage error")
		return
	}
	if head > in.Revision {
		if _, e = tx.ExecContext(r.Context(), `INSERT INTO offers(client_id,file_id,revision) SELECT ?,?,? WHERE NOT EXISTS(SELECT 1 FROM offers WHERE client_id=? AND file_id=?) ON CONFLICT(client_id,file_id) DO NOTHING`, in.ClientID, in.FileID, head, in.ClientID, in.FileID); e != nil {
			writeErr(w, 500, "storage error")
			return
		}
	}
	if e = gc(tx, in.FileID); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	if e = tx.Commit(); e != nil {
		writeErr(w, 500, "storage error")
		return
	}
	w.WriteHeader(204)
}

func gc(tx *sql.Tx, id string) error {
	_, e := tx.Exec(`DELETE FROM versions WHERE file_id=? AND revision NOT IN (SELECT revision FROM heads WHERE file_id=? UNION SELECT revision FROM acks WHERE file_id=? UNION SELECT revision FROM offers WHERE file_id=? UNION SELECT revision FROM submissions WHERE file_id=?)`, id, id, id, id, id)
	return e
}

func allowedOrigin(origin string) bool {
	if origin == "" || origin == "app://obsidian.md" {
		return true
	}
	u, e := url.Parse(origin)
	return e == nil && u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1")
}
func (s *Server) eventsWS(w http.ResponseWriter, r *http.Request, vault string) {
	_, ok := queryID(r, "client_id")
	if !ok {
		writeErr(w, 400, "invalid client_id")
		return
	}
	origin := r.Header.Get("Origin")
	if !allowedOrigin(origin) && !s.origins[origin] {
		writeErr(w, 403, "origin denied")
		return
	}
	cursor, e := strconv.ParseInt(r.URL.Query().Get("cursor"), 10, 64)
	if e != nil || cursor < 0 || cursor > maxSafe {
		writeErr(w, 400, "invalid cursor")
		return
	}
	up := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }, HandshakeTimeout: 5 * time.Second}
	conn, e := up.Upgrade(w, r, nil)
	if e != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(4096)
	authed := s.authorized(r)
	if !authed {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		var msg struct {
			Token string `json:"token"`
		}
		if conn.ReadJSON(&msg) != nil || msg.Token != s.token {
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "unauthorized"), time.Now().Add(time.Second))
			conn.Close()
			return
		}
	}
	_ = conn.SetReadDeadline(time.Time{})
	disconnected := make(chan struct{})
	go func() {
		defer close(disconnected)
		for {
			if _, _, e := conn.ReadMessage(); e != nil {
				return
			}
		}
	}()
	ch := make(chan int64, 8)
	s.mux.Lock()
	if s.closed {
		s.mux.Unlock()
		conn.Close()
		return
	}
	if s.events[vault] == nil {
		s.events[vault] = make(map[chan int64]struct{})
	}
	s.events[vault][ch] = struct{}{}
	s.mux.Unlock()
	defer func() { s.mux.Lock(); delete(s.events[vault], ch); s.mux.Unlock(); conn.Close() }()
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	var now int64
	if e = s.db.QueryRow(`SELECT value FROM meta WHERE key='cursor'`).Scan(&now); e == nil && now > cursor {
		_ = conn.WriteJSON(map[string]int64{"cursor": now})
	}
	for {
		select {
		case n := <-ch:
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if conn.WriteJSON(map[string]int64{"cursor": n}) != nil {
				return
			}
		case <-s.shutdown:
			return
		case <-disconnected:
			return
		case <-r.Context().Done():
			return
		}
	}
}
func (s *Server) notify(vault string, c int64) {
	s.mux.Lock()
	defer s.mux.Unlock()
	for ch := range s.events[vault] {
		select {
		case ch <- c:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- c:
			default:
			}
		}
	}
}

// Stable ordering helper used in protocol fixtures and diagnostics.
func sortedFiles(fs []protocol.File) {
	sort.Slice(fs, func(i, j int) bool { return fs[i].Path < fs[j].Path })
}
