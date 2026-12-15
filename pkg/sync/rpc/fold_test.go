package rpc

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sort"
	"syscall"

	. "gopkg.in/check.v1"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"
	"github.com/longhorn/longhorn-engine/pkg/replica"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"
)

// withTestReplica runs f with a new replica in a new directory. The disk files are handled with the relative paths in
// the replica directory, so the working directory is the replica directory during f.
func withTestReplica(c *C, f func(r *replica.Replica, dir string)) {
	dir := c.MkDir()

	wd, err := os.Getwd()
	c.Assert(err, IsNil)
	c.Assert(os.Chdir(dir), IsNil)
	defer func() {
		c.Assert(os.Chdir(wd), IsNil)
	}()

	size := int64(4 * purgeTestBlockSize)
	r, err := replica.New(context.Background(), size, 512, dir, nil, true, false, 250, 0, false, false,
		types.ReplicaStateInitial, size, "")
	c.Assert(err, IsNil)
	defer func() {
		c.Assert(r.Close(), IsNil)
	}()

	f(r, dir)
}

// testBackingFile is a backing file made of a plain file.
type testBackingFile struct {
	*os.File
}

func (f *testBackingFile) UnmapAt(length uint32, offset int64) (int, error) {
	return int(length), nil
}

func (f *testBackingFile) Size() (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// withBackingTestReplica is like withTestReplica, but the replica has a backing file whose first two blocks are filled
// with 'z' and the volume has 6 blocks. The backing file is created in the replica directory and has the relative path
// "backing", as the replica files do.
func withBackingTestReplica(c *C, f func(r *replica.Replica, dir string)) {
	dir := c.MkDir()

	wd, err := os.Getwd()
	c.Assert(err, IsNil)
	c.Assert(os.Chdir(dir), IsNil)
	defer func() {
		c.Assert(os.Chdir(wd), IsNil)
	}()

	file, err := os.Create(filepath.Join(dir, "backing"))
	c.Assert(err, IsNil)
	_, err = file.Write(bytes.Repeat([]byte{'z'}, 2*purgeTestBlockSize))
	c.Assert(err, IsNil)
	backing := &backingfile.BackingFile{Path: "backing", Disk: &testBackingFile{file}}
	defer func() {
		c.Assert(file.Close(), IsNil)
	}()

	size := int64(6 * purgeTestBlockSize)
	r, err := replica.New(context.Background(), size, 512, dir, backing, true, false, 250, 0, false, false,
		types.ReplicaStateInitial, size, "")
	c.Assert(err, IsNil)
	defer func() {
		c.Assert(r.Close(), IsNil)
	}()

	f(r, dir)
}

// snapshotDisks returns the disks of the replica as the rebuild sees them: without the volume head and the backing
// file.
func snapshotDisks(r *replica.Replica) map[string]types.DiskInfo {
	disks := map[string]types.DiskInfo{}
	for name, info := range r.ListDisks() {
		if name == r.Info().Head || name == r.Info().BackingFilePath {
			continue
		}
		disks[name] = types.DiskInfo{Name: info.Name, Parent: info.Parent, Children: info.Children, Removed: info.Removed}
	}
	return disks
}

func sortedNames(disks map[string]types.DiskInfo) []string {
	names := []string{}
	for name := range disks {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func inodeOf(c *C, path string) uint64 {
	info, err := os.Stat(path)
	c.Assert(err, IsNil)
	return info.Sys().(*syscall.Stat_t).Ino
}

// TestFoldTargetOnlyParentKeepsLocalData is the case of longhorn/longhorn#11113. The healthy replica purged the
// snapshot 000 while the other replica was away, so the chain of the other replica has the extra disk 000 below the
// shared snapshot 001. Replaying the purge on the other replica must give it the chain of the healthy replica with the
// data of 000 and 001 merged, and must reuse the file of 000 (the same inode) instead of writing the data again.
func (s *TestSuite) TestFoldTargetOnlyParentKeepsLocalData(c *C) {
	snap0 := "volume-snap-000.img"
	snap1 := "volume-snap-001.img"

	// The healthy replica: chain 000 <- 001 <- head, then 000 is purged.
	var fromDisks map[string]types.DiskInfo
	withTestReplica(c, func(r *replica.Replica, dir string) {
		writeTestBlock(c, r, 0, 'a')
		c.Assert(r.Snapshot("000", true, util.Now(), nil), IsNil)
		writeTestBlock(c, r, 1, 'b')
		c.Assert(r.Snapshot("001", true, util.Now(), nil), IsNil)

		rmDisk := func(disk string) error { return r.RemoveDiffDisk(disk, false) }
		replaceDisk := func(source, target string) error { return r.ReplaceDisk(target, source) }
		actions := prepareRemoveActions(c, r, snap0)
		c.Assert(executePrepareRemoveActions(actions, &PurgeStatus{}, rmDisk, replaceDisk), IsNil)

		fromDisks = snapshotDisks(r)
		c.Assert(sortedNames(fromDisks), DeepEquals, []string{snap1})
	})

	// The replica that was away: the same chain, not purged.
	withTestReplica(c, func(r *replica.Replica, dir string) {
		writeTestBlock(c, r, 0, 'a')
		c.Assert(r.Snapshot("000", true, util.Now(), nil), IsNil)
		writeTestBlock(c, r, 1, 'b')
		c.Assert(r.Snapshot("001", true, util.Now(), nil), IsNil)
		writeTestBlock(c, r, 2, 'c')

		toDisks := snapshotDisks(r)
		c.Assert(sortedNames(toDisks), DeepEquals, []string{snap0, snap1})
		parentInode := inodeOf(c, filepath.Join(dir, snap0))

		folds := types.GetFoldableExtraSnapshots(fromDisks, toDisks)
		c.Assert(folds, DeepEquals, []string{snap0})

		rmDisk := func(disk string) error { return r.RemoveDiffDisk(disk, false) }
		replaceDisk := func(source, target string) error { return r.ReplaceDisk(target, source) }
		for _, name := range folds {
			actions := prepareRemoveActions(c, r, name)
			c.Assert(executePrepareRemoveActions(actions, &PurgeStatus{}, rmDisk, replaceDisk), IsNil)
		}

		// The chain equals the chain of the healthy replica, so the rebuild has no extra disk to delete.
		c.Assert(sortedNames(snapshotDisks(r)), DeepEquals, sortedNames(fromDisks))
		assertFileNotExist(c, filepath.Join(dir, snap0))

		// The data of 000 was not sent again: its file now has the name of 001.
		c.Assert(inodeOf(c, filepath.Join(dir, snap1)), Equals, parentInode)

		// The data of both snapshots and of the head is intact.
		assertTestBlocks(c, r.ReadAt, []byte{'a', 'b', 'c', 0})
	})
}

// TestFoldTargetOnlyParentOfVolumeWithBackingFile is the same case with a backing image: the purged snapshot 000 is the
// oldest snapshot, so only the backing file is below it. The fold must not touch the backing file, must keep the data of
// 000 (the same inode) and the backing image data below it.
func (s *TestSuite) TestFoldTargetOnlyParentOfVolumeWithBackingFile(c *C) {
	snap0 := "volume-snap-000.img"
	snap1 := "volume-snap-001.img"

	prepare := func(r *replica.Replica) {
		writeTestBlock(c, r, 2, 'a')
		c.Assert(r.Snapshot("000", true, util.Now(), nil), IsNil)
		writeTestBlock(c, r, 3, 'b')
		c.Assert(r.Snapshot("001", true, util.Now(), nil), IsNil)
		writeTestBlock(c, r, 4, 'c')
	}

	var fromDisks map[string]types.DiskInfo
	withBackingTestReplica(c, func(r *replica.Replica, dir string) {
		prepare(r)

		rmDisk := func(disk string) error { return r.RemoveDiffDisk(disk, false) }
		replaceDisk := func(source, target string) error { return r.ReplaceDisk(target, source) }
		actions := prepareRemoveActions(c, r, snap0)
		c.Assert(executePrepareRemoveActions(actions, &PurgeStatus{}, rmDisk, replaceDisk), IsNil)

		fromDisks = snapshotDisks(r)
		c.Assert(sortedNames(fromDisks), DeepEquals, []string{snap1})
		// The backing file is not in the snapshot chain: the oldest snapshot has no parent disk.
		c.Assert(fromDisks[snap1].Parent, Equals, "")
		assertTestBlocks(c, r.ReadAt, []byte{'z', 'z', 'a', 'b', 'c', 0})
	})

	withBackingTestReplica(c, func(r *replica.Replica, dir string) {
		prepare(r)

		toDisks := snapshotDisks(r)
		c.Assert(sortedNames(toDisks), DeepEquals, []string{snap0, snap1})
		c.Assert(toDisks[snap0].Parent, Equals, "")
		parentInode := inodeOf(c, filepath.Join(dir, snap0))

		folds := types.GetFoldableExtraSnapshots(fromDisks, toDisks)
		c.Assert(folds, DeepEquals, []string{snap0})

		rmDisk := func(disk string) error { return r.RemoveDiffDisk(disk, false) }
		replaceDisk := func(source, target string) error { return r.ReplaceDisk(target, source) }
		for _, name := range folds {
			actions := prepareRemoveActions(c, r, name)
			c.Assert(executePrepareRemoveActions(actions, &PurgeStatus{}, rmDisk, replaceDisk), IsNil)
		}

		c.Assert(sortedNames(snapshotDisks(r)), DeepEquals, sortedNames(fromDisks))
		c.Assert(snapshotDisks(r)[snap1].Parent, Equals, fromDisks[snap1].Parent)
		assertFileNotExist(c, filepath.Join(dir, snap0))
		c.Assert(inodeOf(c, filepath.Join(dir, snap1)), Equals, parentInode)
		assertTestBlocks(c, r.ReadAt, []byte{'z', 'z', 'a', 'b', 'c', 0})
	})
}
