package types

import (
	"reflect"
	"testing"
)

func newDisk(name, parent string, children ...string) DiskInfo {
	c := map[string]bool{}
	for _, ch := range children {
		c[ch] = true
	}
	return DiskInfo{Name: name, Parent: parent, Children: c}
}

// TestGetFoldableExtraSnapshots covers longhorn/longhorn#11113: the healthy replica purged a parent snapshot P while the failed
// replica was away, so the chains differ by name, and the rebuild would delete P and send the data of the merged
// child again. The snapshots that can be folded locally must be found, and the others must be left to be removed.
func TestGetFoldableExtraSnapshots(t *testing.T) {
	tests := []struct {
		name     string
		from     map[string]DiskInfo
		to       map[string]DiskInfo
		expected []string
	}{
		{
			name: "target-only parent of a shared child is folded into it",
			from: map[string]DiskInfo{"C": newDisk("C", "", "head-1")},
			to: map[string]DiskInfo{
				"C": newDisk("C", "P", "head-2"),
				"P": newDisk("P", "", "C"),
			},
			expected: []string{"P"},
		},
		{
			// P1 only becomes the parent of the shared C after P2 is folded.
			name: "several purges while away are folded in order",
			from: map[string]DiskInfo{"C": newDisk("C", "", "head-1")},
			to: map[string]DiskInfo{
				"C":  newDisk("C", "P2", "head-2"),
				"P2": newDisk("P2", "P1", "C"),
				"P1": newDisk("P1", "", "P2"),
			},
			expected: []string{"P2", "P1"},
		},
		{
			name: "equal chains have nothing to fold",
			from: map[string]DiskInfo{
				"C": newDisk("C", "P", "head-1"),
				"P": newDisk("P", "", "C"),
			},
			to: map[string]DiskInfo{
				"C": newDisk("C", "P", "head-2"),
				"P": newDisk("P", "", "C"),
			},
			expected: []string{},
		},
		{
			name: "target-only leaf has no child to fold into",
			from: map[string]DiskInfo{"A": newDisk("A", "", "head-1")},
			to: map[string]DiskInfo{
				"A":    newDisk("A", "", "head-2"),
				"LEAF": newDisk("LEAF", ""),
			},
			expected: []string{},
		},
		{
			name: "target-only disk with two children cannot be folded into either",
			from: map[string]DiskInfo{
				"C1": newDisk("C1", "", "head-1"),
				"C2": newDisk("C2", "", "head-1"),
			},
			to: map[string]DiskInfo{
				"C1": newDisk("C1", "P", "head-2"),
				"C2": newDisk("C2", "P", "head-2"),
				"P":  newDisk("P", "", "C1", "C2"),
			},
			expected: []string{},
		},
		{
			// Folding into a disk that the healthy replica does not have would not make the chains equal.
			name: "target-only child is not a fold target",
			from: map[string]DiskInfo{"A": newDisk("A", "", "head-1")},
			to: map[string]DiskInfo{
				"A": newDisk("A", "", "head-2"),
				"P": newDisk("P", "", "Q"),
				"Q": newDisk("Q", "P", "head-2"),
			},
			expected: []string{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			toBefore := map[string]DiskInfo{}
			for k, v := range tc.to {
				toBefore[k] = v
			}

			got := GetFoldableExtraSnapshots(tc.from, tc.to)
			if !reflect.DeepEqual(got, tc.expected) {
				t.Fatalf("expected %v, got %v", tc.expected, got)
			}
			if !reflect.DeepEqual(toBefore, tc.to) {
				t.Fatalf("the input chain must not be modified")
			}
		})
	}
}
