package replica

import (
	"bytes"
	"context"
	"os"
	"path"
	"time"

	. "gopkg.in/check.v1"

	"github.com/longhorn/sparse-tools/sparse"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"

	diskutil "github.com/longhorn/longhorn-engine/pkg/util/disk"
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

type noopFileHandlingOperations struct{}

func (noopFileHandlingOperations) UpdateFileHandlingProgress(progress int, done bool, err error) {}

// purgeSnapshot marks snapshot name of r as removed and purges it the way the
// sync agent does.
func purgeSnapshot(c *C, r *Replica, name string) {
	c.Assert(r.MarkDiskAsRemoved(name), IsNil)
	actions, err := r.PrepareRemoveDisk(name)
	c.Assert(err, IsNil)
	c.Assert(actions, Not(HasLen), 0)
	for _, a := range actions {
		switch a.Action {
		case OpCoalesce:
			c.Assert(sparse.FoldFile(r.diskPath(a.Target), r.diskPath(a.Source), noopFileHandlingOperations{}), IsNil)
		case OpPrune:
			c.Assert(sparse.PruneFile(r.diskPath(a.Source), r.diskPath(a.Target), noopFileHandlingOperations{}), IsNil)
		case OpReplace:
			c.Assert(r.ReplaceDisk(a.Target, a.Source), IsNil)
		default:
			c.Fatalf("unexpected action %v to purge snapshot %v", a.Action, name)
		}
	}
}

func sectors(vals ...byte) []byte {
	var out []byte
	for _, v := range vals {
		out = append(out, bytes.Repeat([]byte{v}, b)...)
	}
	return out
}

// TestBackupSnapshotChanged tests longhorn/longhorn#14724: the backup of
// snapshot 002 fails when the snapshot changes after OpenSnapshot, and passes
// with the data of the snapshot when it does not.
func (s *TestSuite) TestBackupSnapshotChanged(c *C) {
	const (
		volume    = "test"
		snap      = "002"
		blockSize = 4 * b
	)
	snapshotPath := `.*volume-snap-002\.img of the backup chain changed during the backup`

	testCases := []struct {
		name string
		// withChild creates snapshot 003, the child of 002, before the backup.
		withChild bool
		// change runs after the read of the first block, or before
		// CompareSnapshot when beforeCompare is set, or before OpenSnapshot
		// when beforeOpen is set.
		change        func(r *Replica)
		beforeCompare bool
		beforeOpen    bool
		wantErr       string
	}{
		{
			name:   "no change",
			change: func(r *Replica) {},
		},
		{
			name:   "purge of the oldest snapshot, which the backup does not read",
			change: func(r *Replica) { purgeSnapshot(c, r, "000") },
		},
		{
			name:          "purge of the oldest snapshot before CompareSnapshot",
			change:        func(r *Replica) { purgeSnapshot(c, r, "000") },
			beforeCompare: true,
		},
		{
			name:      "purge of the child",
			withChild: true,
			change:    func(r *Replica) { purgeSnapshot(c, r, "003") },
		},
		// Without the check, the purges of the snapshot and the trim make the
		// backup read wrong data in the second block.
		{
			name:    "snapshot marked as removed",
			change:  func(r *Replica) { c.Assert(r.MarkDiskAsRemoved(snap), IsNil) },
			wantErr: snapshotPath + ` \(the metadata file changed\).*`,
		},
		{
			name: "snapshot file written",
			change: func(r *Replica) {
				c.Assert(os.Chtimes(r.diskPath(diskutil.GenerateSnapshotDiskName(snap)), time.Time{}, time.Now().Add(time.Hour)), IsNil)
			},
			wantErr: snapshotPath + ` \(the mtime changed from .* to .*\).*`,
		},
		{
			name:    "purge of the snapshot prunes it",
			change:  func(r *Replica) { purgeSnapshot(c, r, snap) },
			wantErr: snapshotPath + `.*`,
		},
		{
			name:      "purge of the snapshot coalesces its child into it",
			withChild: true,
			change:    func(r *Replica) { purgeSnapshot(c, r, snap) },
			wantErr:   snapshotPath + `.*`,
		},
		{
			name:          "purge of the snapshot before CompareSnapshot",
			withChild:     true,
			change:        func(r *Replica) { purgeSnapshot(c, r, snap) },
			beforeCompare: true,
			wantErr:       snapshotPath + `.*`,
		},
		{
			// The data that the backup reads does not change, but the purge
			// rewrites the metadata file of the snapshot.
			name:    "purge of the parent",
			change:  func(r *Replica) { purgeSnapshot(c, r, "001") },
			wantErr: snapshotPath + ` \(the metadata file changed\).*`,
		},
		{
			name:      "purge of the parent and then of the snapshot",
			withChild: true,
			change: func(r *Replica) {
				purgeSnapshot(c, r, "001")
				purgeSnapshot(c, r, snap)
			},
			wantErr: snapshotPath + ` \(the metadata file does not exist\).*`,
		},
		{
			name: "trim marks the snapshot as removed and punches it",
			change: func(r *Replica) {
				r.SetUnmapMarkDiskChainRemoved(true)
				_, err := r.UnmapAt(uint32(4*b), int64(4*b))
				c.Assert(err, IsNil)
			},
			wantErr: snapshotPath + `.*`,
		},
		{
			name:       "purge of the snapshot before OpenSnapshot",
			change:     func(r *Replica) { purgeSnapshot(c, r, snap) },
			beforeOpen: true,
			wantErr:    snapshotPath + ` \(the snapshot is marked as removed\).*`,
		},
		{
			name: "trim before OpenSnapshot",
			change: func(r *Replica) {
				r.SetUnmapMarkDiskChainRemoved(true)
				_, err := r.UnmapAt(uint32(4*b), int64(4*b))
				c.Assert(err, IsNil)
			},
			beforeOpen: true,
			wantErr:    snapshotPath + ` \(the snapshot is marked as removed\).*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		dir := c.MkDir()
		c.Assert(os.Chdir(dir), IsNil)
		r, err := New(context.Background(), 8*b, bs, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 8*b, "")
		c.Assert(err, IsNil)

		// 000 and 001 have sectors 0-7, 002 has sectors 2-5, and 003 and the
		// volume head have sectors 4-7. The backup reads 001 and 002, not 000.
		for _, w := range []struct {
			val           byte
			first, number int
			snapshot      string
		}{
			{1, 0, 8, "000"},
			{2, 0, 8, "001"},
			{3, 2, 4, "002"},
			{4, 4, 4, "003"},
		} {
			if w.snapshot == "003" && !tc.withChild {
				break
			}
			_, err = r.WriteAt(sectors(bytes.Repeat([]byte{w.val}, w.number)...), int64(w.first*b))
			c.Assert(err, IsNil)
			c.Assert(r.Snapshot(w.snapshot, true, util.Now(), nil), IsNil)
		}
		_, err = r.WriteAt(sectors(5, 5, 5, 5), int64(4*b))
		c.Assert(err, IsNil)

		rb := NewBackup("", volume, snap, nil)
		if tc.beforeOpen {
			tc.change(r)
			c.Assert(rb.OpenSnapshot(snap, volume), ErrorMatches, tc.wantErr)
			c.Assert(r.Close(), IsNil)
			continue
		}
		c.Assert(rb.OpenSnapshot(snap, volume), IsNil)

		if tc.beforeCompare {
			tc.change(r)
		}
		mappings, err := rb.CompareSnapshot(snap, "", volume, blockSize)
		if tc.beforeCompare && tc.wantErr != "" {
			c.Assert(err, ErrorMatches, tc.wantErr)
		} else {
			c.Assert(err, IsNil)
			c.Assert(mappings.Mappings, HasLen, 2)

			data := make([]byte, blockSize)
			c.Assert(rb.ReadSnapshot(snap, volume, mappings.Mappings[0].Offset, data), IsNil)
			c.Assert(data, DeepEquals, sectors(2, 2, 3, 3))

			if !tc.beforeCompare {
				tc.change(r)
			}
			err = rb.ReadSnapshot(snap, volume, mappings.Mappings[1].Offset, data)
			if tc.wantErr != "" {
				c.Assert(err, ErrorMatches, tc.wantErr)
			} else {
				c.Assert(err, IsNil)
				c.Assert(data, DeepEquals, sectors(3, 3, 2, 2))
			}
		}

		c.Assert(rb.CloseSnapshot(snap, volume), IsNil)
		c.Assert(r.Close(), IsNil)
	}
}

// TestBackupOldestSnapshotPurged: the backup of snapshot A of the chain
// A -> B -> C -> O reads data of O, and the purges of O and then of the
// coalesced C during the backup do not fail it or change its data.
func (s *TestSuite) TestBackupOldestSnapshotPurged(c *C) {
	const volume = "test"
	dir := c.MkDir()
	c.Assert(os.Chdir(dir), IsNil)
	r, err := New(context.Background(), 8*b, bs, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 8*b, "")
	c.Assert(err, IsNil)
	defer func() { c.Assert(r.Close(), IsNil) }()

	// O (000) has sectors 4-5, C (001) has sectors 0-3, B (002) has no data,
	// A (003) has sectors 0-1, and the volume head has sectors 0-7. The backup
	// reads sectors 4-5 from O, and no file has data at sectors 6-7.
	for _, w := range []struct {
		val           byte
		first, number int
		snapshot      string
	}{
		{1, 4, 2, "000"},
		{2, 0, 4, "001"},
		{0, 0, 0, "002"},
		{3, 0, 2, "003"},
	} {
		if w.number > 0 {
			_, err = r.WriteAt(sectors(bytes.Repeat([]byte{w.val}, w.number)...), int64(w.first*b))
			c.Assert(err, IsNil)
		}
		c.Assert(r.Snapshot(w.snapshot, true, util.Now(), nil), IsNil)
	}
	_, err = r.WriteAt(sectors(5, 5, 5, 5, 5, 5, 5, 5), 0)
	c.Assert(err, IsNil)

	rb := NewBackup("", volume, "003", nil)
	c.Assert(rb.OpenSnapshot("003", volume), IsNil)
	defer func() { c.Assert(rb.CloseSnapshot("003", volume), IsNil) }()
	mappings, err := rb.CompareSnapshot("003", "", volume, 4*b)
	c.Assert(err, IsNil)
	c.Assert(mappings.Mappings, HasLen, 2)

	data := make([]byte, 4*b)
	c.Assert(rb.ReadSnapshot("003", volume, mappings.Mappings[0].Offset, data), IsNil)
	c.Assert(data, DeepEquals, sectors(3, 3, 2, 2))

	// The purge of O coalesces C into the file of O. The purge of C, which is
	// now the oldest snapshot, coalesces B into that file again.
	purgeSnapshot(c, r, "000")
	purgeSnapshot(c, r, "001")

	c.Assert(rb.ReadSnapshot("003", volume, mappings.Mappings[1].Offset, data), IsNil)
	c.Assert(data, DeepEquals, sectors(1, 1, 0, 0))
}

// TestCompareSnapshotEmptyDelta tests longhorn/longhorn#14724: CompareSnapshot
// of an incremental backup with an empty delta fails when the snapshot changes
// after OpenSnapshot.
func (s *TestSuite) TestCompareSnapshotEmptyDelta(c *C) {
	const (
		volume    = "test"
		snap      = "002"
		compare   = "001"
		blockSize = 4 * b
	)
	snapshotPath := `.*volume-snap-002\.img of the backup chain changed during the backup`

	testCases := []struct {
		name string
		// withChild creates snapshot 003, the child of 002, before the backup.
		withChild bool
		// change runs after OpenSnapshot and before CompareSnapshot.
		change  func(r *Replica)
		wantErr string
	}{
		{
			name:   "no change",
			change: func(r *Replica) {},
		},
		{
			name:   "purge of the oldest snapshot, which the backup does not read",
			change: func(r *Replica) { purgeSnapshot(c, r, "000") },
		},
		{
			name:    "purge of the snapshot prunes it",
			change:  func(r *Replica) { purgeSnapshot(c, r, snap) },
			wantErr: snapshotPath + `.*`,
		},
		// Without the check, the coalesce makes CompareSnapshot return the
		// blocks of the child as the delta of the snapshot.
		{
			name:      "purge of the snapshot coalesces its child into it",
			withChild: true,
			change:    func(r *Replica) { purgeSnapshot(c, r, snap) },
			wantErr:   snapshotPath + `.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		func() {
			dir := c.MkDir()
			c.Assert(os.Chdir(dir), IsNil)
			r, err := New(context.Background(), 8*b, bs, dir, nil, true, false, 250, 0, false, false, types.ReplicaStateInitial, 8*b, "")
			c.Assert(err, IsNil)
			defer func() { c.Assert(r.Close(), IsNil) }()

			// 000 has sectors 0-3, 001 has sectors 4-7, and 002 has no data.
			// 003 and the volume head have sectors 0-7.
			for _, w := range []struct {
				val           byte
				first, number int
				snapshot      string
			}{
				{1, 0, 4, "000"},
				{2, 4, 4, "001"},
				{0, 0, 0, "002"},
				{3, 0, 8, "003"},
			} {
				if w.snapshot == "003" && !tc.withChild {
					break
				}
				if w.number > 0 {
					_, err = r.WriteAt(sectors(bytes.Repeat([]byte{w.val}, w.number)...), int64(w.first*b))
					c.Assert(err, IsNil)
				}
				c.Assert(r.Snapshot(w.snapshot, true, util.Now(), nil), IsNil)
			}
			_, err = r.WriteAt(sectors(5, 5, 5, 5, 5, 5, 5, 5), 0)
			c.Assert(err, IsNil)

			rb := NewBackup("", volume, snap, nil)
			c.Assert(rb.OpenSnapshot(snap, volume), IsNil)
			defer func() { c.Assert(rb.CloseSnapshot(snap, volume), IsNil) }()

			// 002 has no data, so CompareSnapshot with its parent 001 returns no
			// mapping, and no ReadSnapshot runs.
			tc.change(r)
			mappings, err := rb.CompareSnapshot(snap, compare, volume, blockSize)
			if tc.wantErr != "" {
				c.Assert(err, ErrorMatches, tc.wantErr)
			} else {
				c.Assert(err, IsNil)
				c.Assert(mappings.Mappings, HasLen, 0)
			}
		}()
	}
}

// TestReadSnapshotWithBackingFile tests longhorn/longhorn#14724: ReadSnapshot
// returns the backing file data for the sectors without data in any snapshot.
// A purge of the oldest snapshot does not fail the backup or change its data,
// but a purge of the snapshot fails the backup.
func (s *TestSuite) TestReadSnapshotWithBackingFile(c *C) {
	const (
		volume    = "test"
		snap      = "002"
		blockSize = 4 * b
	)
	snapshotPath := `.*volume-snap-002\.img of the backup chain changed during the backup`

	testCases := []struct {
		name string
		// withChild creates snapshot 003, the child of 002, before the backup.
		withChild bool
		// change runs after the read of the first block.
		change  func(r *Replica)
		wantErr string
	}{
		{
			name:   "no change",
			change: func(r *Replica) {},
		},
		{
			name:   "purge of the oldest snapshot",
			change: func(r *Replica) { purgeSnapshot(c, r, "000") },
		},
		{
			name:    "purge of the snapshot prunes it",
			change:  func(r *Replica) { purgeSnapshot(c, r, snap) },
			wantErr: snapshotPath + `.*`,
		},
		{
			name:      "purge of the snapshot coalesces its child into it",
			withChild: true,
			change:    func(r *Replica) { purgeSnapshot(c, r, snap) },
			wantErr:   snapshotPath + `.*`,
		},
	}
	for _, tc := range testCases {
		c.Logf("case: %v", tc.name)
		func() {
			backingDir := c.MkDir()
			f, err := NewTestBackingFile(path.Join(backingDir, "backing"))
			c.Assert(err, IsNil)
			defer func() { c.Assert(f.Close(), IsNil) }()
			buf := make([]byte, 8*b)
			fill(buf, 9)
			_, err = f.Write(buf)
			c.Assert(err, IsNil)
			backing := &backingfile.BackingFile{
				Path: "backing",
				Disk: f,
			}

			dir := c.MkDir()
			c.Assert(os.Chdir(dir), IsNil)
			r, err := New(context.Background(), 8*b, bs, dir, backing, true, false, 250, 0, false, false, types.ReplicaStateInitial, 8*b, "")
			c.Assert(err, IsNil)
			defer func() { c.Assert(r.Close(), IsNil) }()

			// The backing file has sectors 0-7, 000 has sectors 0-1, 001 has
			// sectors 4-5, and 002 has sectors 2 and 6. 003 and the volume head
			// have sectors 0-7. The backup reads sectors 3 and 7 from the
			// backing file.
			for _, w := range []struct {
				val      byte
				sectors  []int
				snapshot string
			}{
				{1, []int{0, 1}, "000"},
				{2, []int{4, 5}, "001"},
				{3, []int{2, 6}, "002"},
				{4, []int{0, 1, 2, 3, 4, 5, 6, 7}, "003"},
			} {
				if w.snapshot == "003" && !tc.withChild {
					break
				}
				for _, sector := range w.sectors {
					_, err = r.WriteAt(sectors(w.val), int64(sector*b))
					c.Assert(err, IsNil)
				}
				c.Assert(r.Snapshot(w.snapshot, true, util.Now(), nil), IsNil)
			}
			_, err = r.WriteAt(sectors(5, 5, 5, 5, 5, 5, 5, 5), 0)
			c.Assert(err, IsNil)

			rb := NewBackup("", volume, snap, backing)
			c.Assert(rb.OpenSnapshot(snap, volume), IsNil)
			defer func() { c.Assert(rb.CloseSnapshot(snap, volume), IsNil) }()

			mappings, err := rb.CompareSnapshot(snap, "", volume, blockSize)
			c.Assert(err, IsNil)
			c.Assert(mappings.Mappings, HasLen, 2)

			data := make([]byte, blockSize)
			c.Assert(rb.ReadSnapshot(snap, volume, mappings.Mappings[0].Offset, data), IsNil)
			c.Assert(data, DeepEquals, sectors(1, 1, 3, 9))

			tc.change(r)
			data = make([]byte, blockSize)
			err = rb.ReadSnapshot(snap, volume, mappings.Mappings[1].Offset, data)
			if tc.wantErr != "" {
				c.Assert(err, ErrorMatches, tc.wantErr)
			} else {
				c.Assert(err, IsNil)
				c.Assert(data, DeepEquals, sectors(2, 2, 3, 9))
			}
		}()
	}
}
