package types

import (
	"sort"
)

// GetFoldableExtraSnapshots returns the snapshots of a replica to rebuild (toTargetSnaps) that can be folded into their only child locally,
// in the order they must be folded, so the replica ends up with the snapshots of the healthy replica (fromSourceSnaps) without receiving their data again.
//
// While a replica is away, a snapshot purge on the healthy replicas coalesces a parent snapshot P into its child C and renames the result to C.
// The rebuild matches snapshots by name, so P is an extra snapshot on the replica to rebuild, and deleting it makes the whole content of C be sent again (longhorn/longhorn#11113).
// Replaying the same fold on the replica to rebuild keeps the data:
//
//	The replica then has C with the content of P and C merged, as the healthy replicas.
//
// A snapshot can be folded when it is not on the healthy replica, it has exactly one child, and that child is a snapshot that is on the healthy replica too.
// Folding removes the snapshot from the chain, so the result is applied before the next snapshot is looked at (a snapshot below a folded one then has the shared snapshot as its only child).
// A leaf, a snapshot with several children, or a snapshot whose child is also target-only is left to removeExtraDisks.
//
// The inputs are not modified. The volume head is not in the maps.
func GetFoldableExtraSnapshots(fromSourceSnaps, toTargetSnaps map[string]DiskInfo) []string {
	chain := make(map[string]DiskInfo, len(toTargetSnaps))
	for name, info := range toTargetSnaps {
		children := make(map[string]bool, len(info.Children))
		for child, v := range info.Children {
			children[child] = v
		}
		info.Children = children
		chain[name] = info
	}

	folded := []string{}
	for {
		names := make([]string, 0, len(chain))
		for name := range chain {
			names = append(names, name)
		}
		sort.Strings(names)

		found := false
		for _, name := range names {
			if _, onSource := fromSourceSnaps[name]; onSource {
				continue
			}
			snap := chain[name]
			//   1. A leaf (no children) is removed outright.
			//   2. A snapshot with exactly one child is coalesced into that child (OpCoalesce, then OpReplace).
			//      The child file takes the snapshot's data and keeps the child's name. If the only child is the head, it is pruned instead.
			//   3. A snapshot with several children is skipped: "doesn't meet criteria to be removed, skip it for now"
			if len(snap.Children) != 1 {
				continue
			}
			var childName string
			for childName = range snap.Children {
			}
			child, childInChain := chain[childName]
			if _, childOnSource := fromSourceSnaps[childName]; !childInChain || !childOnSource {
				continue
			}

			// Fold: the child takes the place of the snap in the chain.
			child.Parent = snap.Parent
			chain[childName] = child
			if parent, ok := chain[snap.Parent]; ok && snap.Parent != "" {
				delete(parent.Children, name)
				parent.Children[childName] = true
			}
			delete(chain, name)
			folded = append(folded, name)
			found = true
			break
		}
		if !found {
			return folded
		}
	}
}
