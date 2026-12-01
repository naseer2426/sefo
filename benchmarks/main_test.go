package main

import "testing"

func TestWorkloadOnlyChangesOneCheckboxByte(t *testing.T) {
	for _, size := range []int{64, 1024, 8192} {
		for version := 1; version < 64; version++ {
			a, b := content(4, version-1, size), content(4, version, size)
			changes := 0
			for i := range a {
				if a[i] != b[i] {
					changes++
					if !((a[i] == ' ' && b[i] == 'x') || (a[i] == 'x' && b[i] == ' ')) {
						t.Fatalf("non-checkbox byte changed at %d", i)
					}
				}
			}
			if changes != 1 {
				t.Fatalf("size %d version %d changed %d bytes", size, version, changes)
			}
		}
	}
}
