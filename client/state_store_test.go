package client

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func testDiskState(name string) diskState {
	return diskState{Metadata: metadata{ClientID: name, Files: map[string]localFile{}}, Pending: map[string]pending{}, ServerURL: "https://example.test", VaultID: "vault"}
}

func TestStateStoreAlternatesAndShrinksSlots(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	s, err := installStateStore(dir, testDiskState("initial"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	large := testDiskState("large")
	large.Applied = make([]Change, 500)
	for i := range large.Applied {
		large.Applied[i].Path = string(make([]byte, 512))
	}
	if err = s.Save(large); err != nil {
		t.Fatal(err)
	}
	small := testDiskState("small")
	if err = s.Save(small); err != nil {
		t.Fatal(err)
	}
	st0, err := os.Stat(filepath.Join(dir, "state.0"))
	if err != nil {
		t.Fatal(err)
	}
	st1, err := os.Stat(filepath.Join(dir, "state.1"))
	if err != nil {
		t.Fatal(err)
	}
	if st0.Size() <= st1.Size() {
		t.Fatalf("expected inactive large snapshot retained in slot 0 and exact smaller active slot 1; sizes %d %d", st0.Size(), st1.Size())
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, state, err := openStateStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if state.Metadata.ClientID != "small" {
		t.Fatalf("recovered %q, want latest snapshot", state.Metadata.ClientID)
	}
	if reopened.seq != 3 {
		t.Fatalf("sequence = %d, want 3", reopened.seq)
	}
}

func TestStateStoreMigratesLegacyAndMakesSlotsAuthoritative(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	legacy := testDiskState("legacy")
	b, _ := json.Marshal(legacy)
	if err := os.WriteFile(filepath.Join(dir, "state.json"), b, 0600); err != nil {
		t.Fatal(err)
	}
	s, err := installStateStore(dir, testDiskState("should-not-replace-legacy"))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, "state.json")); !os.IsNotExist(err) {
		t.Fatalf("legacy file remains: %v", err)
	}
	if err = os.WriteFile(filepath.Join(dir, "state.json"), []byte(`{"Metadata":{"ClientID":"stale"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	r, state, err := openStateStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if state.Metadata.ClientID != "legacy" {
		t.Fatalf("recovered stale json instead of slots: %#v", state.Metadata)
	}
}

func TestStateStoreRejectsCompleteChecksumFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	s, err := installStateStore(dir, testDiskState("one"))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Save(testDiskState("two")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	p := filepath.Join(dir, "state.0")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 0x80
	if err = os.WriteFile(p, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = openStateStore(dir); err == nil {
		t.Fatal("expected complete checksum failure to fail closed")
	}
}

func TestStateStorePoisonedAfterWriteFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	s, err := installStateStore(dir, testDiskState("one"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	boom := errors.New("injected short write")
	orig := s.io.write
	s.io.write = func(f *os.File, p []byte) (int, error) { return 0, boom }
	if err = s.Save(testDiskState("two")); !errors.Is(err, boom) {
		t.Fatalf("Save error = %v", err)
	}
	if err = s.Save(testDiskState("three")); err == nil {
		t.Fatal("expected sticky poison")
	}
	if !errors.Is(s.Err(), boom) {
		t.Fatalf("Err() = %v", s.Err())
	}
	s.io.write = orig
}

func TestStateStoreSequenceOverflowAndTornInactiveFallback(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	s, err := installStateStore(dir, testDiskState("one"))
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Save(testDiskState("two")); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	// The highest sequence is slot 0; make it unmistakably incomplete.
	if err = os.Truncate(filepath.Join(dir, "state.0"), 12); err != nil {
		t.Fatal(err)
	}
	r, state, err := openStateStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if state.Metadata.ClientID != "one" {
		t.Fatalf("torn slot recovered %q, want prior snapshot", state.Metadata.ClientID)
	}
	_ = r.Close()
	r.seq = ^uint64(0)
	if err = r.Save(testDiskState("overflow")); err == nil {
		t.Fatal("expected sequence overflow")
	}
	_ = r.Close()
}

func TestStateStoreRepeatedSavesKeepTwoSlots(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	s, err := installStateStore(dir, testDiskState("start"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 100; i++ {
		state := testDiskState("current")
		state.Applied = []Change{{Path: string(make([]byte, 1024+i%7))}}
		if err = s.Save(state); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	slots := 0
	for _, entry := range entries {
		if entry.Name() == "state.0" || entry.Name() == "state.1" {
			slots++
		}
		if entry.Name() == "state.json" {
			t.Fatal("legacy history retained after installation")
		}
	}
	if slots != 2 || len(entries) != 3 {
		t.Fatalf("store files = %v; want marker and exactly two slots", entries)
	}
}

func TestStateStoreLegacyWithoutArtifactsReturnsNil(t *testing.T) {
	dir := filepath.Join(t.TempDir(), ".sefo")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(testDiskState("legacy"))
	if err := os.WriteFile(filepath.Join(dir, "state.json"), b, 0600); err != nil {
		t.Fatal(err)
	}
	s, state, err := openStateStore(dir)
	if err != nil || s != nil || state != nil {
		t.Fatalf("openStateStore = %v, %v, %v; want nil legacy handoff", s, state, err)
	}
}
