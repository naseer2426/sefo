// Package merge implements the server's deterministic three-way text merge.
package merge

import (
	"bytes"
	"gopkg.in/yaml.v3"
	"path"
	"strings"
	"unicode/utf8"
)

type edit struct {
	a, b        int
	replacement []string
}

// Merge preserves disjoint line edits. For overlapping edits the incoming side
// wins. Binary data and malformed/large inputs use incoming as the safe fallback.
func Merge(base, current, incoming []byte) []byte {
	if bytes.Equal(current, incoming) {
		return append([]byte(nil), incoming...)
	}
	result := mergeText(base, current, incoming)
	// Treat frontmatter as an atomic block when both branches changed it.
	// This avoids duplicate keys, broken indentation, and invalid typed values.
	bh, bb, bok := frontmatter(base)
	ch, cb, cok := frontmatter(current)
	ih, ib, iok := frontmatter(incoming)
	if bok || cok || iok {
		var header []byte
		switch {
		case bytes.Equal(ch, bh):
			header = ih
		case bytes.Equal(ih, bh):
			header = ch
		default:
			header = ih
		}
		result = append(append([]byte(nil), header...), mergeText(bb, cb, ib)...)
		if !validFrontmatter(result) {
			return append([]byte(nil), incoming...)
		}
	}
	return result
}
func frontmatter(b []byte) (header, body []byte, ok bool) {
	if !bytes.HasPrefix(b, []byte("---\n")) && !bytes.HasPrefix(b, []byte("---\r\n")) {
		return nil, b, false
	}
	lines := bytes.SplitAfter(b, []byte("\n"))
	offset := len(lines[0])
	for _, line := range lines[1:] {
		offset += len(line)
		trim := bytes.TrimSpace(line)
		if bytes.Equal(trim, []byte("---")) || bytes.Equal(trim, []byte("...")) {
			return b[:offset], b[offset:], true
		}
	}
	return nil, b, false
}
func validFrontmatter(b []byte) bool {
	h, _, ok := frontmatter(b)
	if !ok {
		return true
	}
	lines := bytes.SplitAfter(h, []byte("\n"))
	if len(lines) < 2 {
		return false
	}
	body := bytes.Join(lines[1:len(lines)-1], nil)
	var value any
	return yaml.Unmarshal(body, &value) == nil
}
func mergeText(base, current, incoming []byte) []byte {
	if bytes.Equal(current, base) {
		return append([]byte(nil), incoming...)
	}
	if bytes.Equal(incoming, base) {
		return append([]byte(nil), current...)
	}
	if utf8.Valid(base) && utf8.Valid(current) && utf8.Valid(incoming) && !bytes.Contains(base, []byte{0}) && !bytes.Contains(current, []byte{0}) && !bytes.Contains(incoming, []byte{0}) {
		b, c, i := split(base), split(current), split(incoming)
		if (len(b)+1)*(len(c)+1) <= 1000000 && (len(b)+1)*(len(i)+1) <= 1000000 {
			ce, ie := changes(b, c), changes(b, i)
			all := append([]edit(nil), ce...)
			for _, x := range ie {
				for n := 0; n < len(all); {
					if overlap(all[n], x) {
						all = append(all[:n], all[n+1:]...)
						continue
					}
					n++
				}
				all = append(all, x)
			}
			// Stable order, then apply from right to left.
			for a := 0; a < len(all); a++ {
				for z := a + 1; z < len(all); z++ {
					if all[a].a < all[z].a || (all[a].a == all[z].a && all[a].b <= all[z].b) {
						continue
					}
					all[a], all[z] = all[z], all[a]
				}
			}
			out := append([]string(nil), b...)
			for n := len(all) - 1; n >= 0; n-- {
				x := all[n]
				out = append(out[:x.a], append(append([]string(nil), x.replacement...), out[x.b:]...)...)
			}
			return []byte(strings.Join(out, ""))
		}
	}
	return append([]byte(nil), incoming...)
}

func split(p []byte) []string {
	if len(p) == 0 {
		return nil
	}
	s := strings.SplitAfter(string(p), "\n")
	return s
}
func overlap(a, b edit) bool {
	// Insertions at the same boundary conflict; a boundary insertion is disjoint
	// from a replacement ending/starting there.
	if a.a == a.b && b.a == b.b {
		return a.a == b.a
	}
	if a.a == a.b {
		return a.a > b.a && a.a < b.b
	}
	if b.a == b.b {
		return b.a > a.a && b.a < a.b
	}
	return a.a < b.b && b.a < a.b
}

// changes uses an LCS table to turn a branch into non-overlapping base spans.
func changes(base, side []string) []edit {
	n, m := len(base), len(side)
	dp := make([][]int, n+1)
	for x := range dp {
		dp[x] = make([]int, m+1)
	}
	for x := n - 1; x >= 0; x-- {
		for y := m - 1; y >= 0; y-- {
			if base[x] == side[y] {
				dp[x][y] = dp[x+1][y+1] + 1
			} else if dp[x+1][y] >= dp[x][y+1] {
				dp[x][y] = dp[x+1][y]
			} else {
				dp[x][y] = dp[x][y+1]
			}
		}
	}
	var out []edit
	x, y := 0, 0
	for x < n || y < m {
		if x < n && y < m && base[x] == side[y] {
			x++
			y++
			continue
		}
		a := x
		var repl []string
		for x < n || y < m {
			if x < n && y < m && base[x] == side[y] {
				break
			}
			if y < m && (x == n || dp[x][y+1] > dp[x+1][y]) {
				repl = append(repl, side[y])
				y++
			} else if x < n {
				x++
			} else {
				repl = append(repl, side[y])
				y++
			}
		}
		out = append(out, edit{a, x, repl})
	}
	return out
}

// ForPath merges Markdown/plain text; structured and binary files resolve as
// whole versions to avoid synthesizing invalid JSON, YAML or canvas documents.
func ForPath(p string, base, current, incoming []byte) []byte {
	switch strings.ToLower(path.Ext(p)) {
	case ".md", ".markdown", ".txt":
		return Merge(base, current, incoming)
	}
	if bytes.Equal(incoming, base) {
		return append([]byte(nil), current...)
	}
	return append([]byte(nil), incoming...)
}
