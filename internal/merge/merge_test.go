package merge

import "testing"

func TestDisjointLineEdits(t *testing.T) {
	got := string(Merge([]byte("a\nb\nc\n"), []byte("A\nb\nc\n"), []byte("a\nb\nC\n")))
	if got != "A\nb\nC\n" {
		t.Fatalf("got %q", got)
	}
}

func TestOverlapIncomingWins(t *testing.T) {
	got := string(Merge([]byte("a\nb\nc\n"), []byte("a\nserver\nc\n"), []byte("a\nclient\nc\n")))
	if got != "a\nclient\nc\n" {
		t.Fatalf("got %q", got)
	}
}

func TestFrontmatterAtomicConflict(t *testing.T) {
	base := []byte("---\na: 1\nb: 2\n---\nfirst\nsecond\n")
	current := []byte("---\nc: 1\nb: 2\n---\nFIRST\nsecond\n")
	incoming := []byte("---\na: 1\nc: 2\n---\nfirst\nSECOND\n")
	got := string(Merge(base, current, incoming))
	want := "---\na: 1\nc: 2\n---\nFIRST\nSECOND\n"
	if got != want {
		t.Fatalf("got %q", got)
	}
}
