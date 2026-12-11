package replica

import (
	"bytes"
	"context"
	"os"
	"path"
	"time"

	. "gopkg.in/check.v1"

	"github.com/longhorn/sparse-tools/sparse"

	btypes "github.com/longhorn/backupstore/types"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"
)

const (
	mb = 1 << 20

	defaultBackupBlockSize = 2 * mb
)

func (s *TestSuite) TestBackup(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	err = os.Chdir(dir)
	c.Assert(err, IsNil)

	r, err := New(context.Background(), 10*mb, bs, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 10*mb, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, 2*mb)
	fill(buf, 1)
	_, err = r.WriteAt(buf, mb)
	c.Assert(err, IsNil)

	volume := "test"

	snap := "000"
	rb := NewBackup("", volume, snap, nil)
	createdTime := util.Now()
	err = r.Snapshot(snap, true, createdTime, nil)
	c.Assert(err, IsNil)

	err = rb.OpenSnapshot(snap, volume)
	c.Assert(err, IsNil)

	mappings, err := rb.CompareSnapshot(snap, "", volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 2)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))
}

func (s *TestSuite) TestBackupWithBackups(c *C) {
	s.testBackupWithBackups(c, nil)
}

func (s *TestSuite) TestBackupWithBackupsAndBacking(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	f, err := NewTestBackingFile(path.Join(dir, "backing"))
	c.Assert(err, IsNil)
	defer func() {
		errClose := f.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, 10*mb)
	fill(buf, 9)

	_, err = f.Write(buf)
	c.Assert(err, IsNil)

	backing := &backingfile.BackingFile{
		Path: "backing",
		Disk: f,
	}

	s.testBackupWithBackups(c, backing)
}

func (s *TestSuite) testBackupWithBackups(c *C, backingFile *backingfile.BackingFile) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	err = os.Chdir(dir)
	c.Assert(err, IsNil)
	volume := "test"

	r, err := New(context.Background(), 10*mb, bs, dir, backingFile, false, false, 250, 0, false, false, types.ReplicaStateInitial, 10*mb, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	// Write layout as follows
	//               0 1 2 3 4 5 6 7 8 9 mb
	// chain[0] head 4 4 4 4 4 4 4 4 4 4
	// chain[1] 003          3 3     3 3
	// chain[2] 002  2 2     2 2
	// chain[3] 001    1 1
	// chain[4] back 9 9 9 9 9 9 9 9 9 9
	buf := make([]byte, 2*mb)
	fill(buf, 1)
	_, err = r.WriteAt(buf, mb)
	c.Assert(err, IsNil)

	snap1 := "001"
	createdTime1 := util.Now()
	err = r.Snapshot(snap1, true, createdTime1, nil)

	snap2 := "002"
	c.Assert(err, IsNil)
	fill(buf, 2)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)
	_, err = r.WriteAt(buf, 4*mb)
	c.Assert(err, IsNil)
	createdTime2 := util.Now()
	err = r.Snapshot(snap2, true, createdTime2, nil)
	c.Assert(err, IsNil)

	snap3 := "003"
	fill(buf, 3)
	_, err = r.WriteAt(buf, 4*mb)
	c.Assert(err, IsNil)
	_, err = r.WriteAt(buf, 8*mb)
	c.Assert(err, IsNil)
	createdTime3 := util.Now()
	err = r.Snapshot(snap3, true, createdTime3, nil)

	c.Assert(err, IsNil)
	buf = make([]byte, 10*mb)
	fill(buf, 4)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	rb := NewBackup("", volume, snap3, backingFile)

	// Test 003 -> ""
	c.Assert(err, IsNil)
	err = rb.OpenSnapshot(snap3, volume)
	c.Assert(err, IsNil)

	// Test read 003
	expected := make([]byte, 10*mb)
	readBuf := make([]byte, 10*mb)
	fill(expected[:2*mb], 2)
	fill(expected[2*mb:3*mb], 1)
	fill(expected[4*mb:6*mb], 3)
	fill(expected[8*mb:10*mb], 3)
	if backingFile != nil {
		fill(expected[3*mb:4*mb], 9)
		fill(expected[6*mb:8*mb], 9)
	}
	err = rb.ReadSnapshot(snap3, volume, 0, readBuf)
	c.Assert(err, IsNil)
	md5Equals(c, readBuf, expected)

	mappings, err := rb.CompareSnapshot(snap3, "", volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 4)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[2].Offset, Equals, int64(4*mb))
	c.Assert(mappings.Mappings[2].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[3].Offset, Equals, int64(8*mb))
	c.Assert(mappings.Mappings[3].Size, Equals, int64(2*mb))

	err = rb.CloseSnapshot(snap3, volume)
	c.Assert(err, IsNil)

	// Test 003 -> 002
	err = rb.OpenSnapshot(snap3, volume)
	c.Assert(err, IsNil)
	mappings, err = rb.CompareSnapshot(snap3, snap2, volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 2)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(4*mb))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(8*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))
	err = rb.CloseSnapshot(snap3, volume)
	c.Assert(err, IsNil)

	// Test 002 -> 001
	err = rb.OpenSnapshot(snap2, volume)
	c.Assert(err, IsNil)

	// Test read 002
	expected = make([]byte, 10*mb)
	readBuf = make([]byte, 10*mb)
	fill(expected[:2*mb], 2)
	fill(expected[2*mb:3*mb], 1)
	fill(expected[4*mb:6*mb], 2)
	if backingFile != nil {
		fill(expected[3*mb:4*mb], 9)
		fill(expected[6*mb:10*mb], 9)
	}
	err = rb.ReadSnapshot(snap2, volume, 0, readBuf)
	c.Assert(err, IsNil)
	md5Equals(c, readBuf, expected)

	mappings, err = rb.CompareSnapshot(snap2, snap1, volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 2)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0*mb))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(4*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))
	err = rb.CloseSnapshot(snap2, volume)
	c.Assert(err, IsNil)

	// Test 002 -> ""
	err = rb.OpenSnapshot(snap2, volume)
	c.Assert(err, IsNil)
	mappings, err = rb.CompareSnapshot(snap2, "", volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 3)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0*mb))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[2].Offset, Equals, int64(4*mb))
	c.Assert(mappings.Mappings[2].Size, Equals, int64(2*mb))
	err = rb.CloseSnapshot(snap2, volume)
	c.Assert(err, IsNil)

	// Test 001 -> ""
	err = rb.OpenSnapshot(snap1, volume)
	c.Assert(err, IsNil)

	// Test read 001
	expected = make([]byte, 10*mb)
	readBuf = make([]byte, 10*mb)
	fill(expected[mb:3*mb], 1)
	if backingFile != nil {
		fill(expected[:mb], 9)
		fill(expected[3*mb:10*mb], 9)
	}
	err = rb.ReadSnapshot(snap1, volume, 0, readBuf)
	c.Assert(err, IsNil)
	md5Equals(c, readBuf, expected)

	mappings, err = rb.CompareSnapshot(snap1, "", volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 2)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0*mb))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))
	err = rb.CloseSnapshot(snap1, volume)
	c.Assert(err, IsNil)
}

// Tests for longhorn/longhorn#14724: a backup must fail when a file of its
// snapshot chain changes while the backup runs.

const (
	chainCheckVolume    = "test"
	chainCheckBlockSize = 4 * b
	// chainCheckSettle keeps a chain change out of the clock tick of the
	// previous write of the same file. A kernel without multigrain timestamps
	// does not show such a change in mtime.
	chainCheckSettle = 20 * time.Millisecond
)

type chainCheckNoopOps struct{}

func (chainCheckNoopOps) UpdateFileHandlingProgress(progress int, done bool, err error) {}

// newChainCheckReplica creates a writable replica of 16 sectors in a new
// directory and makes it the working directory, because OpenSnapshot opens
// the replica in the working directory.
func newChainCheckReplica(c *C) (string, *Replica) {
	dir := c.MkDir()
	c.Assert(os.Chdir(dir), IsNil)
	r, err := New(context.Background(), 16*b, bs, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 16*b, "")
	c.Assert(err, IsNil)
	return dir, r
}

func chainCheckWrite(c *C, r *Replica, val byte, firstSector, sectors int) {
	buf := make([]byte, sectors*b)
	fill(buf, val)
	_, err := r.WriteAt(buf, int64(firstSector*b))
	c.Assert(err, IsNil)
}

func chainCheckOpen(c *C, snap string) *BackupStatus {
	rb := NewBackup("", chainCheckVolume, snap, nil)
	c.Assert(rb.OpenSnapshot(snap, chainCheckVolume), IsNil)
	return rb
}

func chainCheckRead(rb *BackupStatus, snap string, m btypes.Mapping) ([]byte, error) {
	data := make([]byte, m.Size)
	err := rb.ReadSnapshot(snap, chainCheckVolume, m.Offset, data)
	return data, err
}

func chainCheckSectors(vals ...byte) []byte {
	var out []byte
	for _, v := range vals {
		out = append(out, bytes.Repeat([]byte{v}, b)...)
	}
	return out
}

// TestBackupChainCheckNoChange: without a change of the chain, every backup
// method passes and the data is the data of the snapshot.
func (s *TestSuite) TestBackupChainCheckNoChange(c *C) {
	_, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 2, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 3, 4, 2)

	rb := chainCheckOpen(c, "001")
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)

	data, err := chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(1, 1, 2, 2))
	data, err = chainCheckRead(rb, "001", mappings.Mappings[1])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(2, 2, 1, 1))

	c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil)
}

// TestBackupChainCheckSnapshotMarkedRemoved: a snapshot that is marked as
// removed cannot be backed up, because a purge or a trim can have changed its
// data before the backup recorded the baseline.
func (s *TestSuite) TestBackupChainCheckSnapshotMarkedRemoved(c *C) {
	_, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)

	rb := NewBackup("", chainCheckVolume, "000", nil)
	err := rb.OpenSnapshot("000", chainCheckVolume)
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*marked as removed.*`)
	c.Assert(rb.IsOpened, Equals, false)
}

// TestBackupChainCheckUnmapBeforeOpen: with unmapMarkDiskChainRemoved, a trim
// marks the parent X of the volume head as removed and punches holes in X.
// When this happens before the backup opens X, the baseline already has the
// changed mtime, so the backup must fail at OpenSnapshot.
func (s *TestSuite) TestBackupChainCheckUnmapBeforeOpen(c *C) {
	_, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	r.SetUnmapMarkDiskChainRemoved(true)
	_, err := r.UnmapAt(uint32(2*b), int64(4*b))
	c.Assert(err, IsNil)

	rb := NewBackup("", chainCheckVolume, "000", nil)
	err = rb.OpenSnapshot("000", chainCheckVolume)
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*marked as removed.*`)
	c.Assert(rb.IsOpened, Equals, false)
}

// TestBackupChainCheckAncestorMarkedRemoved: a snapshot below X that is marked
// as removed does not stop the backup of X.
func (s *TestSuite) TestBackupChainCheckAncestorMarkedRemoved(c *C) {
	_, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 2, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)

	rb := chainCheckOpen(c, "001")
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)
	data, err := chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(1, 1, 2, 2))
	c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil)
}

// TestBackupChainCheckCoalesceIntoSnapshot: the purge of the backed-up
// snapshot X folds the child of X into X. The next read fails.
func (s *TestSuite) TestBackupChainCheckCoalesceIntoSnapshot(c *C) {
	dir, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 2, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "000")
	defer func() { c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("000", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)
	_, err = chainCheckRead(rb, "000", mappings.Mappings[0])
	c.Assert(err, IsNil)

	time.Sleep(chainCheckSettle)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)
	actions, err := r.PrepareRemoveDisk("000")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(actions[0].Action, Equals, OpCoalesce)
	c.Assert(sparse.FoldFile(path.Join(dir, actions[0].Target), path.Join(dir, actions[0].Source), chainCheckNoopOps{}), IsNil)

	_, err = chainCheckRead(rb, "000", mappings.Mappings[1])
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`)
}

// TestBackupChainCheckPruneSnapshot: the purge of the backed-up snapshot X,
// the parent of the volume head, punches holes in X. The next read fails.
func (s *TestSuite) TestBackupChainCheckPruneSnapshot(c *C) {
	dir, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 4, 2)

	rb := chainCheckOpen(c, "000")
	defer func() { c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("000", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)
	_, err = chainCheckRead(rb, "000", mappings.Mappings[0])
	c.Assert(err, IsNil)

	time.Sleep(chainCheckSettle)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)
	actions, err := r.PrepareRemoveDisk("000")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 1)
	c.Assert(actions[0].Action, Equals, OpPrune)
	c.Assert(sparse.PruneFile(path.Join(dir, actions[0].Source), path.Join(dir, actions[0].Target), chainCheckNoopOps{}), IsNil)

	_, err = chainCheckRead(rb, "000", mappings.Mappings[1])
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`)
}

// TestBackupChainCheckUnmapSnapshot: a trim punches holes in the volume head
// and in its removed parent X. The next read fails.
func (s *TestSuite) TestBackupChainCheckUnmapSnapshot(c *C) {
	_, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "000")
	defer func() { c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("000", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)
	_, err = chainCheckRead(rb, "000", mappings.Mappings[0])
	c.Assert(err, IsNil)

	time.Sleep(chainCheckSettle)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)
	_, err = r.UnmapAt(uint32(2*b), int64(4*b))
	c.Assert(err, IsNil)

	_, err = chainCheckRead(rb, "000", mappings.Mappings[1])
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`)
}

// TestBackupChainCheckSnapshotRemoved: the full purge of the backed-up
// snapshot X (coalesce, then replace) removes the file of X. The next read
// fails.
func (s *TestSuite) TestBackupChainCheckSnapshotRemoved(c *C) {
	dir, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 2, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "000")
	defer func() { c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("000", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)
	_, err = chainCheckRead(rb, "000", mappings.Mappings[0])
	c.Assert(err, IsNil)

	time.Sleep(chainCheckSettle)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)
	actions, err := r.PrepareRemoveDisk("000")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(sparse.FoldFile(path.Join(dir, actions[0].Target), path.Join(dir, actions[0].Source), chainCheckNoopOps{}), IsNil)
	c.Assert(actions[1].Action, Equals, OpReplace)
	c.Assert(r.ReplaceDisk(actions[1].Target, actions[1].Source), IsNil)
	_, err = os.Stat(path.Join(dir, "volume-snap-000.img"))
	c.Assert(os.IsNotExist(err), Equals, true)

	_, err = chainCheckRead(rb, "000", mappings.Mappings[1])
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*does not exist.*deletion, purge, or trim.*`)
}

// TestBackupChainCheckSnapshotReplaced: the purge of the parent P of the
// backed-up snapshot X folds X into P and moves P to the path of X, so the
// path of X has another inode. The next read fails.
func (s *TestSuite) TestBackupChainCheckSnapshotReplaced(c *C) {
	dir, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 2, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)
	_, err = chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, IsNil)

	time.Sleep(chainCheckSettle)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)
	actions, err := r.PrepareRemoveDisk("000")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(actions[0].Target, Equals, "volume-snap-001.img")
	c.Assert(sparse.FoldFile(path.Join(dir, actions[0].Target), path.Join(dir, actions[0].Source), chainCheckNoopOps{}), IsNil)
	c.Assert(r.ReplaceDisk(actions[1].Target, actions[1].Source), IsNil)

	_, err = chainCheckRead(rb, "001", mappings.Mappings[1])
	c.Assert(err, ErrorMatches, `.*volume-snap-001\.img.*inode.*deletion, purge, or trim.*`)
}

// TestBackupChainCheckEmptyDelta: an incremental backup with an empty delta
// calls ReadSnapshot zero times, so CompareSnapshot fails when the chain
// changed before it returned.
func (s *TestSuite) TestBackupChainCheckEmptyDelta(c *C) {
	dir, r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "000", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 0)

	time.Sleep(chainCheckSettle)
	c.Assert(r.MarkDiskAsRemoved("000"), IsNil)
	actions, err := r.PrepareRemoveDisk("000")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(sparse.FoldFile(path.Join(dir, actions[0].Target), path.Join(dir, actions[0].Source), chainCheckNoopOps{}), IsNil)
	c.Assert(r.ReplaceDisk(actions[1].Target, actions[1].Source), IsNil)

	_, err = rb.CompareSnapshot("001", "000", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, ErrorMatches, `.*volume-snap-001\.img.*deletion, purge, or trim.*`)
}
