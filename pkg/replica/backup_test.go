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

	mappings, err = rb.CompareSnapshot(snap2, snap1, volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 2)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0*mb))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(4*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))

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

	mappings, err = rb.CompareSnapshot(snap1, "", volume, defaultBackupBlockSize)
	c.Assert(err, IsNil)
	c.Assert(len(mappings.Mappings), Equals, 2)
	c.Assert(mappings.BlockSize, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[0].Offset, Equals, int64(0*mb))
	c.Assert(mappings.Mappings[0].Size, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Offset, Equals, int64(2*mb))
	c.Assert(mappings.Mappings[1].Size, Equals, int64(2*mb))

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
	err = rb.CloseSnapshot(snap1, volume)
	c.Assert(err, IsNil)
}

// Tests for longhorn/longhorn#14724: OpenSnapshot and CompareSnapshot refuse a
// snapshot with the removed mark. CompareSnapshot and ReadSnapshot fail when
// the mtime of a checked file changes.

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

// newChainCheckReplica creates a writable replica of 16 sectors with the
// backing file backing (can be nil) in a new directory. It makes the directory
// the working directory, because OpenSnapshot opens the replica there.
func newChainCheckReplica(c *C, backing *backingfile.BackingFile) *Replica {
	dir := c.MkDir()
	c.Assert(os.Chdir(dir), IsNil)
	r, err := New(context.Background(), 16*b, bs, dir, backing, true, false, 250, 0, false, false, types.ReplicaStateInitial, 16*b, "")
	c.Assert(err, IsNil)
	return r
}

func chainCheckWrite(c *C, r *Replica, val byte, firstSector, sectors int) {
	buf := make([]byte, sectors*b)
	fill(buf, val)
	_, err := r.WriteAt(buf, int64(firstSector*b))
	c.Assert(err, IsNil)
}

func chainCheckSnapshot(c *C, r *Replica, name string) {
	c.Assert(r.Snapshot(name, true, util.Now(), nil), IsNil)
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

// countOpenFileDescriptors returns the number of open file descriptors of the
// test process.
func countOpenFileDescriptors(c *C) int {
	entries, err := os.ReadDir("/proc/self/fd")
	c.Assert(err, IsNil)
	return len(entries)
}

// chainCheckPurge marks snapshot name of r as removed and runs the coalesce,
// prune, and replace actions of PrepareRemoveDisk with the real writers.
func chainCheckPurge(c *C, r *Replica, name string) {
	c.Assert(r.MarkDiskAsRemoved(name), IsNil)
	actions, err := r.PrepareRemoveDisk(name)
	c.Assert(err, IsNil)
	c.Assert(actions, Not(HasLen), 0)
	for _, a := range actions {
		switch a.Action {
		case OpCoalesce:
			c.Assert(sparse.FoldFile(r.diskPath(a.Target), r.diskPath(a.Source), chainCheckNoopOps{}), IsNil)
		case OpPrune:
			c.Assert(sparse.PruneFile(r.diskPath(a.Source), r.diskPath(a.Target), chainCheckNoopOps{}), IsNil)
		case OpReplace:
			c.Assert(r.ReplaceDisk(a.Target, a.Source), IsNil)
		default:
			c.Fatalf("unexpected action %v for snapshot %v", a.Action, name)
		}
	}
}

// TestReadSnapshotChainUnchanged: without a change of the chain, CompareSnapshot
// and the reads pass, and the reads return the data of the snapshot.
func (s *TestSuite) TestReadSnapshotChainUnchanged(c *C) {
	r := newChainCheckReplica(c, nil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	chainCheckSnapshot(c, r, "000")
	chainCheckWrite(c, r, 2, 2, 4)
	chainCheckSnapshot(c, r, "001")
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

// TestReadSnapshotBeforeCompareSnapshot: ReadSnapshot before the first
// CompareSnapshot fails, because the files that the backup reads are not known.
func (s *TestSuite) TestReadSnapshotBeforeCompareSnapshot(c *C) {
	r := newChainCheckReplica(c, nil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 4)
	chainCheckSnapshot(c, r, "000")

	rb := chainCheckOpen(c, "000")
	defer func() { c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil) }()
	_, err := chainCheckRead(rb, "000", btypes.Mapping{Offset: 0, Size: chainCheckBlockSize})
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*before CompareSnapshot.*`)
}

// TestOpenSnapshotRemovedMark: OpenSnapshot refuses a snapshot that is marked
// as removed, because a purge or a trim can have changed its data before the
// baseline. A removed older snapshot does not stop the backup.
func (s *TestSuite) TestOpenSnapshotRemovedMark(c *C) {
	testCases := []struct {
		name    string
		snap    string
		change  func(r *Replica)
		wantErr string
	}{
		{
			name:    "snapshot marked as removed",
			snap:    "001",
			change:  func(r *Replica) { c.Assert(r.MarkDiskAsRemoved("001"), IsNil) },
			wantErr: `.*volume-snap-001\.img.*marked as removed.*`,
		},
		{
			name: "trim marks and punches the parent of the volume head",
			snap: "001",
			change: func(r *Replica) {
				r.SetUnmapMarkDiskChainRemoved(true)
				_, err := r.UnmapAt(uint32(2*b), int64(4*b))
				c.Assert(err, IsNil)
			},
			wantErr: `.*volume-snap-001\.img.*marked as removed.*`,
		},
		{
			name:    "older snapshot marked as removed",
			snap:    "001",
			change:  func(r *Replica) { c.Assert(r.MarkDiskAsRemoved("000"), IsNil) },
			wantErr: "",
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c, nil)
		chainCheckWrite(c, r, 1, 0, 8)
		chainCheckSnapshot(c, r, "000")
		chainCheckWrite(c, r, 2, 2, 4)
		chainCheckSnapshot(c, r, "001")
		tc.change(r)

		rb := NewBackup("", chainCheckVolume, tc.snap, nil)
		err := rb.OpenSnapshot(tc.snap, chainCheckVolume)
		if tc.wantErr == "" {
			c.Assert(err, IsNil)
			c.Assert(rb.CloseSnapshot(tc.snap, chainCheckVolume), IsNil)
		} else {
			c.Assert(err, ErrorMatches, tc.wantErr)
			c.Assert(rb.IsOpened, Equals, false)
		}
		c.Assert(r.Close(), IsNil)
	}
}

// TestReadSnapshotChainChanged: a purge or a trim that changes a file that the
// backup reads, after the read of the first block, fails the next read.
func (s *TestSuite) TestReadSnapshotChainChanged(c *C) {
	testCases := []struct {
		name    string
		snap    string
		change  func(r *Replica)
		wantErr string
	}{
		{
			name:    "purge of the snapshot folds its child into it",
			snap:    "000",
			change:  func(r *Replica) { chainCheckPurge(c, r, "000") },
			wantErr: `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			name:    "purge of the snapshot prunes it",
			snap:    "001",
			change:  func(r *Replica) { chainCheckPurge(c, r, "001") },
			wantErr: `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			name: "trim punches the removed snapshot in the block that is not read yet",
			snap: "001",
			change: func(r *Replica) {
				c.Assert(r.MarkDiskAsRemoved("001"), IsNil)
				_, err := r.UnmapAt(uint32(2*b), int64(4*b))
				c.Assert(err, IsNil)
			},
			wantErr: `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			// An accepted false failure: the data that the backup reads does
			// not change, but the mtime is per file. The fold writes sectors
			// 2-5 of 001 into 000, which gives sectors 0-1 and 6-7 of the
			// blocks.
			name:    "purge of the parent folds the snapshot into a file that the backup reads",
			snap:    "001",
			change:  func(r *Replica) { chainCheckPurge(c, r, "000") },
			wantErr: `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c, nil)
		// 000 has sectors 0-7, 001 has sectors 2-5, and the volume head has
		// sectors 4-5. Each block has 4 sectors.
		chainCheckWrite(c, r, 1, 0, 8)
		chainCheckSnapshot(c, r, "000")
		chainCheckWrite(c, r, 2, 2, 4)
		chainCheckSnapshot(c, r, "001")
		chainCheckWrite(c, r, 3, 4, 2)

		rb := chainCheckOpen(c, tc.snap)
		mappings, err := rb.CompareSnapshot(tc.snap, "", chainCheckVolume, chainCheckBlockSize)
		c.Assert(err, IsNil)
		c.Assert(mappings.Mappings, HasLen, 2)
		_, err = chainCheckRead(rb, tc.snap, mappings.Mappings[0])
		c.Assert(err, IsNil)

		time.Sleep(chainCheckSettle)
		tc.change(r)

		_, err = chainCheckRead(rb, tc.snap, mappings.Mappings[1])
		c.Assert(err, ErrorMatches, tc.wantErr)
		c.Assert(rb.CloseSnapshot(tc.snap, chainCheckVolume), IsNil)
		c.Assert(r.Close(), IsNil)
	}
}

// TestCompareSnapshotChainChanged: CompareSnapshot fails when the backed-up
// snapshot X changed or got the removed mark after OpenSnapshot, also for an
// empty delta. A purge of an unread ancestor passes.
func (s *TestSuite) TestCompareSnapshotChainChanged(c *C) {
	testCases := []struct {
		name         string
		sectors001   int
		compare      string
		change       func(r *Replica)
		wantMappings int
		wantErr      string
	}{
		{
			name:       "full backup, the snapshot is pruned and no sector maps to it",
			sectors001: 4,
			change:     func(r *Replica) { chainCheckPurge(c, r, "001") },
			wantErr:    `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			name:       "empty delta, the snapshot is pruned",
			sectors001: 4,
			compare:    "000",
			change:     func(r *Replica) { chainCheckPurge(c, r, "001") },
			wantErr:    `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			name:         "empty delta, the parent is purged",
			compare:      "000",
			change:       func(r *Replica) { chainCheckPurge(c, r, "000") },
			wantMappings: 0,
			wantErr:      "",
		},
		{
			name:       "the snapshot is marked as removed",
			sectors001: 4,
			change:     func(r *Replica) { c.Assert(r.MarkDiskAsRemoved("001"), IsNil) },
			wantErr:    `.*volume-snap-001\.img.*marked as removed.*`,
		},
		{
			// The trim punches a hole of X, which does not change the mtime
			// of X on btrfs, and the data of 000 that X shows.
			name:       "trim marks the snapshot and punches its parent",
			sectors001: 4,
			change: func(r *Replica) {
				r.SetUnmapMarkDiskChainRemoved(true)
				_, err := r.UnmapAt(uint32(4*b), int64(4*b))
				c.Assert(err, IsNil)
			},
			wantErr: `.*volume-snap-001\.img.*(mtime|marked as removed).*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c, nil)
		// 000 has sectors 0-7, X (001) has sectors 0-3 or no data, and the
		// volume head has sectors 0-7.
		chainCheckWrite(c, r, 1, 0, 8)
		chainCheckSnapshot(c, r, "000")
		if tc.sectors001 > 0 {
			chainCheckWrite(c, r, 2, 0, tc.sectors001)
		}
		chainCheckSnapshot(c, r, "001")
		chainCheckWrite(c, r, 3, 0, 8)

		rb := chainCheckOpen(c, "001")
		time.Sleep(chainCheckSettle)
		tc.change(r)

		mappings, err := rb.CompareSnapshot("001", tc.compare, chainCheckVolume, chainCheckBlockSize)
		if tc.wantErr == "" {
			c.Assert(err, IsNil)
			c.Assert(mappings.Mappings, HasLen, tc.wantMappings)
		} else {
			c.Assert(err, ErrorMatches, tc.wantErr)
		}
		c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil)
		c.Assert(r.Close(), IsNil)
	}
}

// TestReadSnapshotUnreadFilePurged: a purge of an unread ancestor, before or
// after CompareSnapshot, does not fail the backup.
func (s *TestSuite) TestReadSnapshotUnreadFilePurged(c *C) {
	testCases := []struct {
		name          string
		beforeCompare bool
		want          []byte
	}{
		{
			name:          "purge between OpenSnapshot and CompareSnapshot",
			beforeCompare: true,
			want:          chainCheckSectors(3, 3, 3, 3),
		},
		{
			name:          "purge after CompareSnapshot",
			beforeCompare: false,
			want:          chainCheckSectors(3, 3, 3, 3),
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c, nil)
		// 000, 001, and X (002) each have sectors 0-3, so the backup reads only
		// X. The purge of 000 folds 001 into 000.
		chainCheckWrite(c, r, 1, 0, 4)
		chainCheckSnapshot(c, r, "000")
		chainCheckWrite(c, r, 2, 0, 4)
		chainCheckSnapshot(c, r, "001")
		chainCheckWrite(c, r, 3, 0, 4)
		chainCheckSnapshot(c, r, "002")

		rb := chainCheckOpen(c, "002")
		if tc.beforeCompare {
			time.Sleep(chainCheckSettle)
			chainCheckPurge(c, r, "000")
		}
		mappings, err := rb.CompareSnapshot("002", "", chainCheckVolume, chainCheckBlockSize)
		c.Assert(err, IsNil)
		c.Assert(mappings.Mappings, HasLen, 1)
		if !tc.beforeCompare {
			time.Sleep(chainCheckSettle)
			chainCheckPurge(c, r, "000")
		}

		data, err := chainCheckRead(rb, "002", mappings.Mappings[0])
		c.Assert(err, IsNil)
		c.Assert(data, DeepEquals, tc.want)
		c.Assert(rb.CloseSnapshot("002", chainCheckVolume), IsNil)
		c.Assert(r.Close(), IsNil)
	}
}

// TestReadSnapshotParentAndSnapshotPurged: the purge of the parent of the
// backed-up snapshot X, and then of X, does not fail the backup.
func (s *TestSuite) TestReadSnapshotParentAndSnapshotPurged(c *C) {
	r := newChainCheckReplica(c, nil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	// 000 is empty, X (001) has sectors 0-3, and its child 002 has sectors 0-1.
	chainCheckSnapshot(c, r, "000")
	chainCheckWrite(c, r, 2, 0, 4)
	chainCheckSnapshot(c, r, "001")
	chainCheckWrite(c, r, 3, 0, 2)
	chainCheckSnapshot(c, r, "002")

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	// The purge of 000 folds X into the file of 000 and links that file at the
	// name of X. The descriptor of X keeps its data. The purge of X then writes
	// into the file of 000.
	chainCheckPurge(c, r, "000")
	chainCheckPurge(c, r, "001")

	data, err := chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(2, 2, 2, 2))
}

// TestReadSnapshotOldestPurgedEmptySectors: a mapped block has sectors that
// were never written. A purge of the oldest snapshot, which the backup does not
// read, does not fail the backup.
func (s *TestSuite) TestReadSnapshotOldestPurgedEmptySectors(c *C) {
	r := newChainCheckReplica(c, nil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	// 000 has sector 0, X (001) has sectors 0-1, and the volume head has sector 0.
	chainCheckWrite(c, r, 1, 0, 1)
	chainCheckSnapshot(c, r, "000")
	chainCheckWrite(c, r, 2, 0, 2)
	chainCheckSnapshot(c, r, "001")
	chainCheckWrite(c, r, 3, 0, 1)

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	chainCheckPurge(c, r, "000")

	data, err := chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(2, 2, 0, 0))
}

// TestReadSnapshotEmptySectorAfterPurges: a sector without data in a mapped
// block reads as a hole of the backed-up snapshot X. A later purge that writes
// the sector into another file does not change the read.
func (s *TestSuite) TestReadSnapshotEmptySectorAfterPurges(c *C) {
	r := newChainCheckReplica(c, nil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	// 000 has sector 0, 001 and X (002) are empty, and the child 003 of X has
	// sector 1.
	chainCheckWrite(c, r, 1, 0, 1)
	chainCheckSnapshot(c, r, "000")
	chainCheckSnapshot(c, r, "001")
	chainCheckSnapshot(c, r, "002")
	chainCheckWrite(c, r, 4, 1, 1)
	chainCheckSnapshot(c, r, "003")

	rb := chainCheckOpen(c, "002")
	defer func() { c.Assert(rb.CloseSnapshot("002", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("002", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	// The purge of 001 links the file of 001 at the name of X. The purge of X
	// folds sector 1 of 003 into that file.
	chainCheckPurge(c, r, "001")
	chainCheckPurge(c, r, "002")

	data, err := chainCheckRead(rb, "002", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(1, 0, 0, 0))
}

// TestReadSnapshotBackingFileMixedBlock: with a backing file, a sector without
// snapshot data in a mapped block reads the backing file data.
func (s *TestSuite) TestReadSnapshotBackingFileMixedBlock(c *C) {
	// The backing file has 9 in every sector. X (000) and the volume head have
	// sector 0.
	backingFile, err := NewTestBackingFile(path.Join(c.MkDir(), "backing"))
	c.Assert(err, IsNil)
	defer func() { c.Assert(backingFile.Close(), IsNil) }()
	_, err = backingFile.Write(bytes.Repeat([]byte{9}, 16*b))
	c.Assert(err, IsNil)
	backing := &backingfile.BackingFile{Path: "backing", Disk: backingFile}

	r := newChainCheckReplica(c, backing)
	defer func() { c.Assert(r.Close(), IsNil) }()
	chainCheckWrite(c, r, 1, 0, 1)
	chainCheckSnapshot(c, r, "000")
	chainCheckWrite(c, r, 2, 0, 1)

	rb := NewBackup("", chainCheckVolume, "000", backing)
	c.Assert(rb.OpenSnapshot("000", chainCheckVolume), IsNil)
	defer func() { c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("000", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	data, err := chainCheckRead(rb, "000", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(1, 9, 9, 9))
}

// TestReadSnapshotPartialSectorBlock: when a mapped block ends inside a sector,
// a change of the file of that sector fails the read.
func (s *TestSuite) TestReadSnapshotPartialSectorBlock(c *C) {
	r := newChainCheckReplica(c, nil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	// 000 has bytes 4096-4607 (in sector 1). X (001) and the volume head have
	// sector 0. The incremental backup from 000 maps one block of 4352 bytes,
	// which ends inside sector 1.
	_, err := r.WriteAt(bytes.Repeat([]byte{1}, bs), int64(b))
	c.Assert(err, IsNil)
	chainCheckSnapshot(c, r, "000")
	chainCheckWrite(c, r, 2, 0, 1)
	chainCheckSnapshot(c, r, "001")
	chainCheckWrite(c, r, 3, 0, 1)

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "000", chainCheckVolume, int64(b+bs/2))
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	// The fold of X into 000 does not change sector 1, but it changes the mtime
	// of 000.
	chainCheckPurge(c, r, "000")

	_, err = chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`)
}

// TestOpenSnapshotMissingFile: when a file of the chain has no .img file,
// OpenSnapshot fails and does not create the file. It closes the chain files
// that it opened, but not the backing file.
func (s *TestSuite) TestOpenSnapshotMissingFile(c *C) {
	testCases := []struct {
		name    string
		missing string
		backing bool
		wantErr string
	}{
		{
			name:    "backed-up snapshot",
			missing: "volume-snap-001.img",
			wantErr: `.*volume-snap-001\.img.*no such file or directory.*`,
		},
		{
			name:    "older snapshot",
			missing: "volume-snap-000.img",
			wantErr: `.*volume-snap-000\.img.*no such file or directory.*`,
		},
		{
			name:    "backed-up snapshot with a backing file",
			missing: "volume-snap-001.img",
			backing: true,
			wantErr: `.*volume-snap-001\.img.*no such file or directory.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		var backing *backingfile.BackingFile
		var backingFile *TestBackingFile
		if tc.backing {
			var err error
			backingFile, err = NewTestBackingFile(path.Join(c.MkDir(), "backing"))
			c.Assert(err, IsNil)
			c.Assert(backingFile.Truncate(16*b), IsNil)
			backing = &backingfile.BackingFile{Path: "backing", Disk: backingFile}
		}
		r := newChainCheckReplica(c, backing)
		// 000 has sectors 0-7, and its child 001 has sectors 0-3.
		chainCheckWrite(c, r, 1, 0, 8)
		chainCheckSnapshot(c, r, "000")
		chainCheckWrite(c, r, 2, 0, 4)
		chainCheckSnapshot(c, r, "001")
		file := r.diskPath(tc.missing)
		c.Assert(os.Remove(file), IsNil)

		fds := countOpenFileDescriptors(c)
		rb := NewBackup("", chainCheckVolume, "001", backing)
		err := rb.OpenSnapshot("001", chainCheckVolume)
		c.Assert(err, ErrorMatches, tc.wantErr)
		c.Assert(rb.IsOpened, Equals, false)
		c.Assert(countOpenFileDescriptors(c), Equals, fds)
		_, err = os.Stat(file)
		c.Assert(os.IsNotExist(err), Equals, true)
		c.Assert(r.Close(), IsNil)
		if backingFile != nil {
			c.Assert(backingFile.Close(), IsNil)
		}
	}
}
