package client

// The state store keeps exactly two complete snapshots. Slot replacement is
// intentionally in-place: after installation it needs a file sync, but no
// rename or directory sync for each checkpoint.
import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	stateSlotMagic               = "SEFOST01"
	stateSlotVersion      uint32 = 1
	stateHeaderSize              = 48
	maxStateFrame                = 256 << 20
	stateMarkerInstalling        = "INSTALLING"
	stateMarkerInstalled         = "INSTALLED"
)

var stateCRC = crc32.MakeTable(crc32.Castagnoli)

// stateStoreIO is a private seam for deterministic durability-failure tests.
type stateStoreIO struct {
	openFile func(string, int, os.FileMode) (*os.File, error)
	write    func(*os.File, []byte) (int, error)
	sync     func(*os.File) error
	truncate func(*os.File, int64) error
	rename   func(string, string) error
	remove   func(string) error
}

var defaultStateStoreIO = stateStoreIO{
	openFile: os.OpenFile,
	write:    func(f *os.File, p []byte) (int, error) { return f.Write(p) },
	sync:     func(f *os.File) error { return f.Sync() },
	truncate: func(f *os.File, n int64) error { return f.Truncate(n) },
	rename:   os.Rename,
	remove:   os.Remove,
}

type stateStoreMarker struct {
	Status       string     `json:"status"`
	UUID         string     `json:"uuid"`
	Bootstrap    *diskState `json:"bootstrap,omitempty"`
	LegacyDigest string     `json:"legacy_digest,omitempty"`
}

type stateStore struct {
	dir        string
	active     *os.File
	activeSlot int
	seq        uint64
	uuid       [16]byte
	poison     error
	io         stateStoreIO
}

func openStateStore(dir string) (*stateStore, *diskState, error) {
	return openStateStoreWithIO(dir, defaultStateStoreIO)
}

func openStateStoreWithIO(dir string, ops stateStoreIO) (*stateStore, *diskState, error) {
	marker, markerErr := readStateMarker(dir)
	_, markerStatErr := os.Lstat(filepath.Join(dir, "state.marker"))
	_, s0Err := os.Lstat(filepath.Join(dir, "state.0"))
	_, s1Err := os.Lstat(filepath.Join(dir, "state.1"))
	_, legacyErr := os.Lstat(filepath.Join(dir, "state.json"))
	for _, e := range []error{markerStatErr, s0Err, s1Err, legacyErr} {
		if e != nil && !os.IsNotExist(e) {
			return nil, nil, e
		}
	}
	hasArtifacts := markerStatErr == nil || s0Err == nil || s1Err == nil
	if !hasArtifacts && os.IsNotExist(legacyErr) {
		return nil, nil, nil
	}
	if markerStatErr != nil && !os.IsNotExist(markerStatErr) {
		return nil, nil, markerStatErr
	}
	if !hasArtifacts {
		if legacyErr == nil {
			return nil, nil, nil // Caller validates and migrates legacy JSON.
		}
		if !os.IsNotExist(legacyErr) {
			return nil, nil, fmt.Errorf("inspect legacy state: %w", legacyErr)
		}
		return nil, nil, errors.New("state store artifacts are incomplete")
	}
	if markerErr != nil {
		return nil, nil, fmt.Errorf("state store marker: %w", markerErr)
	}
	if marker.Status == stateMarkerInstalling {
		if marker.Bootstrap == nil {
			return nil, nil, errors.New("installing state marker has no bootstrap")
		}
		if marker.LegacyDigest != "" {
			b, err := readStateArtifact(filepath.Join(dir, "state.json"), maxStateFrame-stateHeaderSize)
			if err != nil {
				return nil, nil, fmt.Errorf("resume legacy migration: %w", err)
			}
			d := sha256.Sum256(b)
			if hex.EncodeToString(d[:]) != marker.LegacyDigest {
				return nil, nil, errors.New("legacy state changed during migration")
			}
			var legacy diskState
			if err = json.Unmarshal(b, &legacy); err != nil {
				return nil, nil, err
			}
			a, _ := json.Marshal(legacy)
			bootstrap, _ := json.Marshal(marker.Bootstrap)
			if sha256.Sum256(a) != sha256.Sum256(bootstrap) {
				return nil, nil, errors.New("migration bootstrap does not match legacy state")
			}
		}
		store, state, err := resumeStateInstall(dir, *marker.Bootstrap, marker.UUID, marker.LegacyDigest, ops)
		return store, state, err
	}
	if marker.Status != stateMarkerInstalled {
		return nil, nil, errors.New("invalid state store marker status")
	}
	uuid, err := decodeUUID(marker.UUID)
	if err != nil {
		return nil, nil, err
	}
	store := &stateStore{dir: dir, uuid: uuid, io: ops}
	valid := make([]slotSnapshot, 0, 2)
	var slotErrors [2]error
	for i := 0; i < 2; i++ {
		snap, e := readStateSlot(filepath.Join(dir, fmt.Sprintf("state.%d", i)), i, uuid)
		if e == nil {
			valid = append(valid, snap)
		} else {
			slotErrors[i] = e
			// A complete frame with a bad checksum could be corruption of the
			// newest durable state. Falling back would silently roll back edits.
			if !errors.Is(e, io.ErrUnexpectedEOF) {
				return nil, nil, fmt.Errorf("state snapshot checksum failure in slot %d: %w", i, e)
			}
		}
	}
	if len(valid) == 0 {
		return nil, nil, fmt.Errorf("both state snapshots are invalid (slot 0: %v; slot 1: %v)", slotErrors[0], slotErrors[1])
	}
	if len(valid) == 2 && valid[0].seq == valid[1].seq && valid[0].digest != valid[1].digest {
		return nil, nil, errors.New("conflicting state snapshots have the same sequence")
	}
	best := valid[0]
	if len(valid) == 2 && valid[1].seq > best.seq {
		best = valid[1]
	}
	payload, err := readSelectedPayload(filepath.Join(dir, fmt.Sprintf("state.%d", best.slot)), best.length)
	if err != nil {
		return nil, nil, err
	}
	var state diskState
	if err = json.Unmarshal(payload, &state); err != nil {
		return nil, nil, fmt.Errorf("decode selected state snapshot: %w", err)
	}
	f, err := openRegularStateFile(ops, filepath.Join(dir, fmt.Sprintf("state.%d", best.slot)), os.O_RDWR, false)
	if err != nil {
		return nil, nil, err
	}
	store.active = f
	store.activeSlot = best.slot
	store.seq = best.seq
	return store, &state, nil
}

func installStateStore(dir string, initial diskState) (*stateStore, error) {
	return installStateStoreWithIO(dir, initial, defaultStateStoreIO)
}

func installStateStoreWithIO(dir string, initial diskState, ops stateStoreIO) (*stateStore, error) {
	if err := mkdirDurable(dir); err != nil {
		return nil, err
	}
	legacyPath := filepath.Join(dir, "state.json")
	var legacyDigest string
	if b, e := readStateArtifact(legacyPath, maxStateFrame-stateHeaderSize); e == nil {
		var legacy diskState
		if e = json.Unmarshal(b, &legacy); e != nil {
			return nil, fmt.Errorf("read legacy state: %w", e)
		}
		d := sha256.Sum256(b)
		legacyDigest = hex.EncodeToString(d[:])
		initial = legacy
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	uuid := make([]byte, 16)
	if _, err := rand.Read(uuid); err != nil {
		return nil, err
	}
	marker := stateStoreMarker{Status: stateMarkerInstalling, UUID: hex.EncodeToString(uuid), Bootstrap: &initial, LegacyDigest: legacyDigest}
	if err := writeMarkerDurable(dir, marker, ops); err != nil {
		return nil, err
	}
	store, _, err := resumeStateInstall(dir, initial, marker.UUID, legacyDigest, ops)
	return store, err
}

func resumeStateInstall(dir string, initial diskState, uuidText, legacyDigest string, ops stateStoreIO) (*stateStore, *diskState, error) {
	uuid, err := decodeUUID(uuidText)
	if err != nil {
		return nil, nil, err
	}
	payload, err := json.Marshal(initial)
	if err != nil {
		return nil, nil, err
	}
	frame, err := encodeStateFrame(1, uuid, payload)
	if err != nil {
		return nil, nil, err
	}
	for i := 0; i < 2; i++ {
		f, e := openRegularStateFile(ops, filepath.Join(dir, fmt.Sprintf("state.%d", i)), os.O_RDWR, true)
		if e != nil {
			return nil, nil, e
		}
		e = writeExactAt(f, frame, 0, ops)
		if e == nil {
			e = ops.truncate(f, int64(len(frame)))
		}
		if e == nil {
			e = ops.sync(f)
		}
		ce := f.Close()
		if e == nil {
			e = ce
		}
		if e != nil {
			return nil, nil, e
		}
	}
	if err = syncDir(dir); err != nil {
		return nil, nil, err
	}
	marker := stateStoreMarker{Status: stateMarkerInstalled, UUID: uuidText, LegacyDigest: legacyDigest}
	if err = writeMarkerDurable(dir, marker, ops); err != nil {
		return nil, nil, err
	}
	if legacyDigest != "" {
		if err = ops.remove(filepath.Join(dir, "state.json")); err != nil && !os.IsNotExist(err) {
			return nil, nil, err
		}
		if err = syncDir(dir); err != nil {
			return nil, nil, err
		}
	}
	f, err := openRegularStateFile(ops, filepath.Join(dir, "state.1"), os.O_RDWR, false)
	if err != nil {
		return nil, nil, err
	}
	return &stateStore{dir: dir, active: f, activeSlot: 1, seq: 1, uuid: uuid, io: ops}, &initial, nil
}

func (s *stateStore) Save(state diskState) error {
	if s.poison != nil {
		return fmt.Errorf("state store is poisoned: %w", s.poison)
	}
	if s.seq == ^uint64(0) {
		return errors.New("state storage sequence overflow")
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return err
	}
	frame, err := encodeStateFrame(s.seq+1, s.uuid, payload)
	if err != nil {
		return err
	}
	target := 1 - s.activeSlot
	f, err := openRegularStateFile(s.io, filepath.Join(s.dir, fmt.Sprintf("state.%d", target)), os.O_RDWR, false)
	if err == nil {
		err = writeExactAt(f, frame, 0, s.io)
	}
	if err == nil {
		err = s.io.truncate(f, int64(len(frame)))
	}
	if err == nil {
		err = s.io.sync(f)
	}
	if f != nil {
		if ce := f.Close(); err == nil {
			err = ce
		}
	}
	if err != nil {
		s.poison = err
		return err
	}
	newActive, err := openRegularStateFile(s.io, filepath.Join(s.dir, fmt.Sprintf("state.%d", target)), os.O_RDWR, false)
	if err != nil {
		s.poison = err
		return err
	}
	old := s.active
	s.active = newActive
	s.activeSlot = target
	s.seq++
	if old != nil {
		if err = old.Close(); err != nil {
			s.poison = err
			return err
		}
	}
	return nil
}

func (s *stateStore) Err() error { return s.poison }
func (s *stateStore) Close() error {
	if s.active == nil {
		return nil
	}
	err := s.active.Close()
	s.active = nil
	return err
}

type slotSnapshot struct {
	slot   int
	seq    uint64
	length int64
	digest [32]byte
}

var errStateChecksum = errors.New("state frame checksum mismatch")

func readStateSlot(path string, slot int, uuid [16]byte) (slotSnapshot, error) {
	f, err := openRegularStateFile(defaultStateStoreIO, path, os.O_RDONLY, false)
	if err != nil {
		return slotSnapshot{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return slotSnapshot{}, err
	}
	if st.Size() < stateHeaderSize {
		return slotSnapshot{}, io.ErrUnexpectedEOF
	}
	if st.Size() > maxStateFrame {
		return slotSnapshot{}, errors.New("state frame exceeds 256 MiB limit")
	}
	h := make([]byte, stateHeaderSize)
	if _, err = io.ReadFull(f, h); err != nil {
		return slotSnapshot{}, err
	}
	if string(h[:8]) != stateSlotMagic {
		return slotSnapshot{}, errors.New("invalid state frame magic")
	}
	if binary.BigEndian.Uint32(h[8:12]) != stateSlotVersion {
		return slotSnapshot{}, errors.New("unsupported state frame version")
	}
	seq := binary.BigEndian.Uint64(h[12:20])
	n := binary.BigEndian.Uint64(h[20:28])
	if n > maxStateFrame-stateHeaderSize || uint64(st.Size()) != stateHeaderSize+n {
		return slotSnapshot{}, errors.New("state frame length mismatch")
	}
	if string(h[28:44]) != string(uuid[:]) {
		return slotSnapshot{}, errors.New("state frame UUID mismatch")
	}
	got := binary.BigEndian.Uint32(h[44:48])
	binary.BigEndian.PutUint32(h[44:48], 0)
	c := crc32.Update(0, stateCRC, h)
	digest := sha256.New()
	buf := make([]byte, 32*1024)
	remaining := int64(n)
	for remaining > 0 {
		chunk := buf
		if int64(len(chunk)) > remaining {
			chunk = chunk[:remaining]
		}
		if _, err = io.ReadFull(f, chunk); err != nil {
			return slotSnapshot{}, err
		}
		c = crc32.Update(c, stateCRC, chunk)
		_, _ = digest.Write(chunk)
		remaining -= int64(len(chunk))
	}
	if c != got {
		return slotSnapshot{}, errStateChecksum
	}
	var sum [32]byte
	copy(sum[:], digest.Sum(nil))
	return slotSnapshot{slot: slot, seq: seq, length: int64(n), digest: sum}, nil
}

func readSelectedPayload(path string, length int64) ([]byte, error) {
	f, err := openRegularStateFile(defaultStateStoreIO, path, os.O_RDONLY, false)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if length < 0 || length > maxStateFrame-stateHeaderSize {
		return nil, errors.New("state payload exceeds size limit")
	}
	b := make([]byte, int(length))
	if _, err = f.ReadAt(b, stateHeaderSize); err != nil {
		return nil, err
	}
	return b, nil
}
func encodeStateFrame(seq uint64, uuid [16]byte, payload []byte) ([]byte, error) {
	if len(payload) > maxStateFrame-stateHeaderSize {
		return nil, errors.New("state payload exceeds 256 MiB limit")
	}
	b := make([]byte, stateHeaderSize+len(payload))
	copy(b[:8], stateSlotMagic)
	binary.BigEndian.PutUint32(b[8:12], stateSlotVersion)
	binary.BigEndian.PutUint64(b[12:20], seq)
	binary.BigEndian.PutUint64(b[20:28], uint64(len(payload)))
	copy(b[28:44], uuid[:])
	copy(b[stateHeaderSize:], payload)
	c := crc32.Update(0, stateCRC, b[:stateHeaderSize])
	c = crc32.Update(c, stateCRC, payload)
	binary.BigEndian.PutUint32(b[44:48], c)
	return b, nil
}
func writeExactAt(f *os.File, b []byte, off int64, ops stateStoreIO) error {
	for len(b) > 0 {
		n, e := ops.write(f, b)
		if n < 0 || n > len(b) {
			return errors.New("invalid write count")
		}
		off += int64(n)
		_ = off
		b = b[n:]
		if e != nil {
			return e
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

const maxStateMarker = maxStateFrame + 8192

type stateMarkerEnvelope struct {
	Payload  json.RawMessage `json:"payload"`
	Checksum string          `json:"checksum"`
}

func readStateMarker(dir string) (stateStoreMarker, error) {
	f, e := openRegularStateFile(defaultStateStoreIO, filepath.Join(dir, "state.marker"), os.O_RDONLY, false)
	if e != nil {
		return stateStoreMarker{}, e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil {
		return stateStoreMarker{}, e
	}
	if st.Size() > maxStateMarker {
		return stateStoreMarker{}, errors.New("state marker exceeds size limit")
	}
	b, e := io.ReadAll(io.LimitReader(f, maxStateMarker+1))
	if e != nil {
		return stateStoreMarker{}, e
	}
	if len(b) > maxStateMarker {
		return stateStoreMarker{}, errors.New("state marker exceeds size limit")
	}
	var envelope stateMarkerEnvelope
	if e = json.Unmarshal(b, &envelope); e != nil {
		return stateStoreMarker{}, e
	}
	digest := sha256.Sum256(envelope.Payload)
	if len(envelope.Payload) == 0 || envelope.Checksum != hex.EncodeToString(digest[:]) {
		return stateStoreMarker{}, errors.New("state marker checksum mismatch")
	}
	var m stateStoreMarker
	e = json.Unmarshal(envelope.Payload, &m)
	return m, e
}
func writeMarkerDurable(dir string, m stateStoreMarker, ops stateStoreIO) error {
	payload, e := json.Marshal(m)
	if e != nil {
		return e
	}
	if len(payload) > maxStateFrame+4096 {
		return errors.New("state marker exceeds size limit")
	}
	digest := sha256.Sum256(payload)
	b, e := json.Marshal(stateMarkerEnvelope{Payload: payload, Checksum: hex.EncodeToString(digest[:])})
	if e != nil {
		return e
	}
	if len(b) > maxStateMarker {
		return errors.New("state marker exceeds size limit")
	}
	tmp := filepath.Join(dir, "state.marker.tmp")
	f, e := openRegularStateFile(ops, tmp, os.O_WRONLY, true)
	if e != nil {
		return e
	}
	e = ops.truncate(f, 0)
	if e == nil {
		e = writeExactAt(f, b, 0, ops)
	}
	if e == nil {
		e = ops.sync(f)
	}
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	if e = ops.rename(tmp, filepath.Join(dir, "state.marker")); e != nil {
		return e
	}
	return syncDir(dir)
}

// Reject links/devices and detect replacement around open before any writes.
func openRegularStateFile(ops stateStoreIO, p string, flags int, create bool) (*os.File, error) {
	before, e := os.Lstat(p)
	if e != nil && !os.IsNotExist(e) {
		return nil, e
	}
	if e == nil && !before.Mode().IsRegular() {
		return nil, fmt.Errorf("state artifact is not a regular file: %s", p)
	}
	if os.IsNotExist(e) {
		if !create {
			return nil, e
		}
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, e := ops.openFile(p, flags, 0600)
	if e != nil {
		return nil, e
	}
	actual, e := f.Stat()
	if e != nil {
		f.Close()
		return nil, e
	}
	after, e := os.Lstat(p)
	if e != nil || !after.Mode().IsRegular() || !actual.Mode().IsRegular() || !os.SameFile(actual, after) || (before != nil && !os.SameFile(before, actual)) {
		f.Close()
		return nil, fmt.Errorf("state artifact changed while opening: %s", p)
	}
	return f, nil
}
func mkdirDurable(path string) error {
	abs, e := filepath.Abs(path)
	if e != nil {
		return e
	}
	missing := []string{}
	cur := abs
	for {
		_, e = os.Stat(cur)
		if e == nil {
			break
		}
		if !os.IsNotExist(e) {
			return e
		}
		missing = append(missing, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			return e
		}
		cur = parent
	}
	for i := len(missing) - 1; i >= 0; i-- {
		if e = os.Mkdir(missing[i], 0700); e != nil && !os.IsExist(e) {
			return e
		}
		if e = syncDir(filepath.Dir(missing[i])); e != nil {
			return e
		}
	}
	return nil
}
func syncDir(path string) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	return f.Sync()
}
func decodeUUID(s string) ([16]byte, error) {
	var u [16]byte
	b, e := hex.DecodeString(s)
	if e != nil || len(b) != 16 {
		return u, errors.New("invalid state store UUID")
	}
	copy(u[:], b)
	return u, nil
}

func readStateArtifact(p string, limit int64) ([]byte, error) {
	f, e := openRegularStateFile(defaultStateStoreIO, p, os.O_RDONLY, false)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil {
		return nil, e
	}
	if st.Size() > limit {
		return nil, errors.New("state artifact exceeds size limit")
	}
	b, e := io.ReadAll(io.LimitReader(f, limit+1))
	if e != nil {
		return nil, e
	}
	if int64(len(b)) > limit {
		return nil, errors.New("state artifact exceeds size limit")
	}
	return b, nil
}
