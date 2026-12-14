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

// Tests for longhorn/longhorn#14724: a backup must fail when a file that it
// checks changes: every file of the snapshot chain until the end of
// CompareSnapshot, and the files that the mapped blocks read after it.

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
func newChainCheckReplica(c *C) *Replica {
	dir := c.MkDir()
	c.Assert(os.Chdir(dir), IsNil)
	r, err := New(context.Background(), 16*b, bs, dir, nil, true, false, 250, 0, false, false, types.ReplicaStateInitial, 16*b, "")
	c.Assert(err, IsNil)
	return r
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

// chainCheckPurge deletes and purges snapshot name of r the way the sync agent
// does: it marks the snapshot as removed and runs the actions of
// PrepareRemoveDisk with the real writers.
func chainCheckPurge(c *C, r *Replica, name string) {
	c.Assert(r.MarkDiskAsRemoved(name), IsNil)
	actions, err := r.PrepareRemoveDisk(name)
	c.Assert(err, IsNil)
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

// TestReadSnapshotChainUnchanged: without a change of the chain, every backup
// method passes and the data is the data of the snapshot.
func (s *TestSuite) TestReadSnapshotChainUnchanged(c *C) {
	r := newChainCheckReplica(c)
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
			name:   "older snapshot marked as removed",
			snap:   "001",
			change: func(r *Replica) { c.Assert(r.MarkDiskAsRemoved("000"), IsNil) },
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c)
		chainCheckWrite(c, r, 1, 0, 8)
		c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
		chainCheckWrite(c, r, 2, 2, 4)
		c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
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
// backup reads fails the next ReadSnapshot. Chain: 000 has sectors 0-7, 001
// has sectors 2-5, and the volume head has sectors 4-5. Each block has 4
// sectors.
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
			name: "trim punches the removed snapshot",
			snap: "001",
			change: func(r *Replica) {
				c.Assert(r.MarkDiskAsRemoved("001"), IsNil)
				_, err := r.UnmapAt(uint32(2*b), int64(2*b))
				c.Assert(err, IsNil)
			},
			wantErr: `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			name:    "purge of the parent folds the snapshot into a file that the backup reads",
			snap:    "001",
			change:  func(r *Replica) { chainCheckPurge(c, r, "000") },
			wantErr: `.*volume-snap-000\.img.*mtime.*deletion, purge, or trim.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c)
		chainCheckWrite(c, r, 1, 0, 8)
		c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
		chainCheckWrite(c, r, 2, 2, 4)
		c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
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

// TestCompareSnapshotChainChanged: CompareSnapshot builds the location map
// from the files as they are, so it fails when any file of the chain changed
// after OpenSnapshot, also for an empty delta, which calls ReadSnapshot zero
// times. Chain: 000 has sectors 0-7,
// 001 has sectors 0-3 or no data, and the volume head has sectors 0-7.
func (s *TestSuite) TestCompareSnapshotChainChanged(c *C) {
	testCases := []struct {
		name       string
		sectors001 int
		compare    string
		purge      string
		wantErr    string
	}{
		{
			name:       "full backup, the snapshot is pruned",
			sectors001: 4,
			purge:      "001",
			wantErr:    `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`,
		},
		{
			name:    "empty delta, the parent is purged",
			compare: "000",
			purge:   "000",
			wantErr: `.*volume-snap-001\.img.*ctime.*deletion, purge, or trim.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c)
		chainCheckWrite(c, r, 1, 0, 8)
		c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
		if tc.sectors001 > 0 {
			chainCheckWrite(c, r, 2, 0, tc.sectors001)
		}
		c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
		chainCheckWrite(c, r, 3, 0, 8)

		rb := chainCheckOpen(c, "001")
		time.Sleep(chainCheckSettle)
		chainCheckPurge(c, r, tc.purge)

		_, err := rb.CompareSnapshot("001", tc.compare, chainCheckVolume, chainCheckBlockSize)
		c.Assert(err, ErrorMatches, tc.wantErr)
		c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil)
		c.Assert(r.Close(), IsNil)
	}
}

// TestReadSnapshotUnreadFilePurged: a purge that changes only files that the
// mapped blocks do not read does not fail the backup. Chain: 000, 001, and
// 002 each have sectors 0-3, so the backup of 002 reads only 002. The purge
// of 000 folds 001 into 000 and removes the old name of 001.
func (s *TestSuite) TestReadSnapshotUnreadFilePurged(c *C) {
	r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 4)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 0, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 3, 0, 4)
	c.Assert(r.Snapshot("002", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "002")
	defer func() { c.Assert(rb.CloseSnapshot("002", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("002", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	chainCheckPurge(c, r, "000")

	data, err := chainCheckRead(rb, "002", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(3, 3, 3, 3))
}

// TestReadSnapshotParentAndSnapshotPurged: the purge of the parent of the
// backed-up snapshot X, and then of X, fails the backup when X is a file that
// the backup reads: the purge of the parent removes the old name of X, which
// changes its ctime. Chain: 000 is empty, X (001) has sectors 0-3, and its
// child 002 has sectors 0-1.
func (s *TestSuite) TestReadSnapshotParentAndSnapshotPurged(c *C) {
	r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 2, 0, 4)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 3, 0, 2)
	c.Assert(r.Snapshot("002", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	chainCheckPurge(c, r, "000")
	chainCheckPurge(c, r, "001")

	_, err = chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, ErrorMatches, `.*volume-snap-001\.img.*ctime.*deletion, purge, or trim.*`)
}

// TestReadSnapshotEmptySectorAfterPurges: a sector without data in a mapped
// block reads the file where it was resolved at CompareSnapshot, not a file
// that a later purge wrote into. Chain: 000 has sector 0, 001 and X (002) are
// empty, and the child 003 of X has sector 1. The purge of 001 puts the inode
// of 001 at the name of X, the purge of X folds sector 1 of 003 into that
// inode, and a new snapshot gets the name of X again.
func (s *TestSuite) TestReadSnapshotEmptySectorAfterPurges(c *C) {
	r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 1)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
	c.Assert(r.Snapshot("002", true, getNow(), nil), IsNil)
	chainCheckWrite(c, r, 4, 1, 1)
	c.Assert(r.Snapshot("003", true, getNow(), nil), IsNil)

	rb := chainCheckOpen(c, "002")
	defer func() { c.Assert(rb.CloseSnapshot("002", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("002", "", chainCheckVolume, chainCheckBlockSize)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	chainCheckPurge(c, r, "001")
	chainCheckPurge(c, r, "002")
	c.Assert(r.Snapshot("002", true, getNow(), nil), IsNil)

	data, err := chainCheckRead(rb, "002", mappings.Mappings[0])
	c.Assert(err, IsNil)
	c.Assert(data, DeepEquals, chainCheckSectors(1, 0, 0, 0))
}

// TestReadSnapshotPartialSectorBlock: a block size that is not a multiple of
// the sector size ends inside a sector, and the read of that block reads the
// whole last sector. A change of the file of that sector fails the read.
// Chain: 000 has bytes 0-4095 (volume sector 0), and X (001) and the volume
// head have bytes 4096-4607 (in volume sector 1). The block is 4352 bytes
// long, so it ends inside volume sector 1.
func (s *TestSuite) TestReadSnapshotPartialSectorBlock(c *C) {
	r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 1)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	_, err := r.WriteAt(bytes.Repeat([]byte{2}, bs), int64(b))
	c.Assert(err, IsNil)
	c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
	_, err = r.WriteAt(bytes.Repeat([]byte{3}, bs), int64(b))
	c.Assert(err, IsNil)

	rb := chainCheckOpen(c, "001")
	defer func() { c.Assert(rb.CloseSnapshot("001", chainCheckVolume), IsNil) }()
	mappings, err := rb.CompareSnapshot("001", "", chainCheckVolume, int64(b+bs/2))
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 1)

	time.Sleep(chainCheckSettle)
	chainCheckPurge(c, r, "001")

	_, err = chainCheckRead(rb, "001", mappings.Mappings[0])
	c.Assert(err, ErrorMatches, `.*volume-snap-001\.img.*mtime.*deletion, purge, or trim.*`)
}

// TestCheckSnapshotFileIdentity: when an opened file of the chain is not the
// file that its name named before the open, or the opened file of the
// backed-up snapshot is not the file that its name names after the open, the
// check fails. A purge and a new snapshot with the same name cause this.
// OpenSnapshot cannot be stopped inside, so this test calls its check on such
// a state. Chain: 000 has sectors 0-7, its child 001 has sectors 0-3, and the
// child 002 of 001 has no data.
func (s *TestSuite) TestCheckSnapshotFileIdentity(c *C) {
	testCases := []struct {
		name       string
		snap       string
		beforeOpen bool
		afterOpen  bool
		notInList  string
		wantErr    string
	}{
		{
			name: "no change",
			snap: "000",
		},
		{
			name:       "snapshot purged and created again during the open",
			snap:       "000",
			beforeOpen: true,
			wantErr:    `.*volume-snap-000\.img.*changed while the backup opened it.*`,
		},
		{
			name:      "snapshot purged and created again after the open",
			snap:      "000",
			afterOpen: true,
			wantErr:   `.*volume-snap-000\.img.*path names another file.*`,
		},
		{
			name:       "older snapshot purged and created again during the open",
			snap:       "002",
			beforeOpen: true,
			wantErr:    `.*volume-snap-001\.img.*changed while the backup opened it.*`,
		},
		{
			name:      "older snapshot not in the list before the open",
			snap:      "002",
			notInList: "volume-snap-000.img",
			wantErr:   `.*volume-snap-000\.img.*did not exist before the backup opened it.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		r := newChainCheckReplica(c)
		chainCheckWrite(c, r, 1, 0, 8)
		c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
		chainCheckWrite(c, r, 2, 0, 4)
		c.Assert(r.Snapshot("001", true, getNow(), nil), IsNil)
		c.Assert(r.Snapshot("002", true, getNow(), nil), IsNil)
		recreate000 := func() {
			chainCheckPurge(c, r, "000")
			c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
		}

		before, err := recordSnapshotFileIDs(r.dir)
		c.Assert(err, IsNil)
		delete(before, tc.notInList)
		if tc.beforeOpen {
			recreate000()
		}
		ro, err := NewReadOnly(context.Background(), r.dir, "volume-snap-"+tc.snap+".img", nil)
		c.Assert(err, IsNil)
		chain, err := recordSnapshotChain(ro)
		c.Assert(err, IsNil)
		if tc.afterOpen {
			recreate000()
		}

		err = checkSnapshotFileIdentity(chain, before)
		if tc.wantErr == "" {
			c.Assert(err, IsNil)
		} else {
			c.Assert(err, ErrorMatches, tc.wantErr)
		}
		c.Assert(ro.Close(), IsNil)
		c.Assert(r.Close(), IsNil)
	}
}

// TestOpenSnapshotMissingFile: OpenSnapshot refuses a snapshot whose file
// does not exist, and does not create the file.
func (s *TestSuite) TestOpenSnapshotMissingFile(c *C) {
	r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	file := r.diskPath("volume-snap-000.img")
	c.Assert(os.Remove(file), IsNil)

	rb := NewBackup("", chainCheckVolume, "000", nil)
	err := rb.OpenSnapshot("000", chainCheckVolume)
	c.Assert(err, ErrorMatches, `.*volume-snap-000\.img.*does not exist.*`)
	c.Assert(rb.IsOpened, Equals, false)
	_, err = os.Stat(file)
	c.Assert(os.IsNotExist(err), Equals, true)
}

// TestOpenSnapshotSnapshotFileRemovedDuringListing: a snapshot file that
// exists in the directory listing but not at the following stat, as after a
// purge between the two, does not fail OpenSnapshot when it is not in the
// chain. A dangling symbolic link gives this state.
func (s *TestSuite) TestOpenSnapshotSnapshotFileRemovedDuringListing(c *C) {
	r := newChainCheckReplica(c)
	defer func() { c.Assert(r.Close(), IsNil) }()

	chainCheckWrite(c, r, 1, 0, 8)
	c.Assert(r.Snapshot("000", true, getNow(), nil), IsNil)
	c.Assert(os.Symlink(r.diskPath("missing"), r.diskPath("volume-snap-unrelated.img")), IsNil)

	rb := chainCheckOpen(c, "000")
	c.Assert(rb.CloseSnapshot("000", chainCheckVolume), IsNil)
}
