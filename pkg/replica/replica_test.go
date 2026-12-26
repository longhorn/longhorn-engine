package replica

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"testing"
	"time"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"

	diskutil "github.com/longhorn/longhorn-engine/pkg/util/disk"
	. "gopkg.in/check.v1"
)

const (
	b  = 4096
	bs = 512
)

type TestBackingFile struct {
	*os.File
}

func (f *TestBackingFile) UnmapAt(length uint32, offset int64) (int, error) {
	return int(length), nil
}

func NewTestBackingFile(path string) (*TestBackingFile, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &TestBackingFile{
		f,
	}, nil
}

func (f *TestBackingFile) Size() (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func Test(t *testing.T) { TestingT(t) }

type TestSuite struct{}

var _ = Suite(&TestSuite{})

func (s *TestSuite) TestCreate(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()
}

func (s *TestSuite) TestExpandSnapshotNameUsesVolumeName(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	const volumeName = "test-vol"
	const initialSize = int64(diskutil.VolumeSectorSize)
	const expandedSize = int64(2 * diskutil.VolumeSectorSize)

	r, err := New(context.Background(), initialSize, diskutil.ReplicaSectorSize, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, initialSize, volumeName)
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	err = r.Expand(expandedSize)
	c.Assert(err, IsNil)

	// The expansion snapshot name must include the volume name so that all
	// replicas of the same volume agree on it while different volumes differ.
	expectedSnapName := diskutil.GenerateExpansionSnapshotName(volumeName, expandedSize)
	expectedSnapDiskName := diskutil.GenerateSnapshotDiskName(expectedSnapName)
	c.Assert(r.info.Parent, Equals, expectedSnapDiskName)
	_, ok := r.diskData[expectedSnapDiskName]
	c.Assert(ok, Equals, true)
}

func getNow() string {
	// Make sure timestamp is unique
	time.Sleep(1 * time.Second)
	return util.Now()
}

func (s *TestSuite) TestSnapshot(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	createdTime0 := getNow()

	labels := map[string]string{"name": "000", "key": "value"}
	err = r.Snapshot("000", true, createdTime0, labels)
	c.Assert(err, IsNil)

	createdTime1 := getNow()
	err = r.Snapshot("001", true, createdTime1, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].UserCreated, Equals, false)
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[3].Created, Equals, createdTime1)

	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].UserCreated, Equals, true)
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[2].Created, Equals, createdTime1)

	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].UserCreated, Equals, true)
	c.Assert(r.activeDiskData[1].Parent, Equals, "")
	c.Assert(r.activeDiskData[1].Created, Equals, createdTime0)
	c.Assert(r.activeDiskData[1].Labels, DeepEquals, labels)

	c.Assert(len(r.diskData), Equals, 3)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-000.img"].UserCreated, Equals, true)
	c.Assert(r.diskData["volume-snap-000.img"].Created, Equals, createdTime0)
	c.Assert(r.diskData["volume-snap-000.img"].Labels, DeepEquals, labels)
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-001.img"].UserCreated, Equals, true)
	c.Assert(r.diskData["volume-snap-001.img"].Created, Equals, createdTime1)
	c.Assert(r.diskData["volume-head-002.img"].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.diskData["volume-head-002.img"].UserCreated, Equals, false)
	c.Assert(r.diskData["volume-head-002.img"].Created, Equals, createdTime1)

	c.Assert(len(r.diskChildrenMap), Equals, 3)
	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-001.img"], Equals, true)
	c.Assert(len(r.diskChildrenMap["volume-snap-001.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-001.img"]["volume-head-002.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-head-002.img"], IsNil)

	disks := r.ListDisks()
	c.Assert(len(disks), Equals, 3)
	c.Assert(disks["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(disks["volume-snap-000.img"].UserCreated, Equals, true)
	c.Assert(disks["volume-snap-000.img"].Removed, Equals, false)
	c.Assert(len(disks["volume-snap-000.img"].Children), Equals, 1)
	c.Assert(disks["volume-snap-000.img"].Children["volume-snap-001.img"], Equals, true)
	c.Assert(disks["volume-snap-000.img"].Created, Equals, createdTime0)
	c.Assert(disks["volume-snap-000.img"].Size, Equals, "0")
	c.Assert(disks["volume-snap-000.img"].Labels, DeepEquals, labels)

	c.Assert(disks["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(disks["volume-snap-001.img"].UserCreated, Equals, true)
	c.Assert(disks["volume-snap-001.img"].Removed, Equals, false)
	c.Assert(len(disks["volume-snap-001.img"].Children), Equals, 1)
	c.Assert(disks["volume-snap-001.img"].Children["volume-head-002.img"], Equals, true)
	c.Assert(disks["volume-snap-001.img"].Created, Equals, createdTime1)
	c.Assert(disks["volume-snap-001.img"].Size, Equals, "0")

	c.Assert(disks["volume-head-002.img"].Parent, Equals, "volume-snap-001.img")
	c.Assert(disks["volume-head-002.img"].UserCreated, Equals, false)
	c.Assert(disks["volume-head-002.img"].Removed, Equals, false)
	c.Assert(len(disks["volume-head-002.img"].Children), Equals, 0)
	c.Assert(disks["volume-head-002.img"].Created, Equals, createdTime1)
	c.Assert(disks["volume-head-002.img"].Size, Equals, "0")
}

func (s *TestSuite) TestSnapshotDiskMetaName(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	err = r.Snapshot("000", true, getNow(), nil)
	c.Assert(err, IsNil)
	err = r.Snapshot("001", false, getNow(), nil)
	c.Assert(err, IsNil)

	sourceHeads := map[string]string{
		"volume-snap-000.img": "volume-head-000.img",
		"volume-snap-001.img": "volume-head-001.img",
		"volume-head-002.img": "",
	}
	for name, sourceHead := range sourceHeads {
		c.Assert(r.diskData[name].Name, Equals, name)
		c.Assert(r.diskData[name].SourceHead, Equals, sourceHead)

		var d disk
		err = r.unmarshalFile(name+diskutil.DiskMetadataSuffix, &d)
		c.Assert(err, IsNil)
		c.Assert(d.Name, Equals, name)
		c.Assert(d.SourceHead, Equals, sourceHead)
	}
}

func (s *TestSuite) TestSnapshotDiskMetaEmptySourceHead(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)

	err = r.Snapshot("000", true, getNow(), nil)
	c.Assert(err, IsNil)
	err = r.Snapshot("001", false, getNow(), nil)
	c.Assert(err, IsNil)
	head := r.info.Head
	c.Assert(head, Equals, "volume-head-002.img")

	// The head has no source head, so its meta file must not carry the field at all
	headMeta := map[string]interface{}{}
	err = r.unmarshalFile(head+diskutil.DiskMetadataSuffix, &headMeta)
	c.Assert(err, IsNil)
	_, exists := headMeta["SourceHead"]
	c.Assert(exists, Equals, false)

	// Meta files written before SourceHead existed do not have the field. Rewrite a snapshot's
	// meta file in that format and make sure it loads with an empty SourceHead.
	legacy := "volume-snap-000.img"
	legacyMeta := map[string]interface{}{}
	err = r.unmarshalFile(legacy+diskutil.DiskMetadataSuffix, &legacyMeta)
	c.Assert(err, IsNil)
	c.Assert(legacyMeta["SourceHead"], Equals, "volume-head-000.img")
	delete(legacyMeta, "SourceHead")

	err = r.Close()
	c.Assert(err, IsNil)
	data, err := json.Marshal(legacyMeta)
	c.Assert(err, IsNil)
	err = os.WriteFile(r.diskPath(legacy+diskutil.DiskMetadataSuffix), data, 0644)
	c.Assert(err, IsNil)

	r, err = New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	c.Assert(r.info.Head, Equals, head)
	c.Assert(r.diskData[legacy].Name, Equals, legacy)
	c.Assert(r.diskData[legacy].SourceHead, Equals, "")
	c.Assert(r.diskData["volume-snap-001.img"].SourceHead, Equals, "volume-head-001.img")
	c.Assert(r.diskData[head].SourceHead, Equals, "")
}

func (s *TestSuite) TestSnapshotMetaWriteFailureRollback(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	err = r.Snapshot("000", true, getNow(), nil)
	c.Assert(err, IsNil)
	head := r.info.Head
	c.Assert(head, Equals, "volume-head-001.img")
	headDisk := *r.diskData[head]

	// encodeToFile() writes <file>.tmp first; a directory in its place makes the snapshot meta write fail
	failedSnap := "volume-snap-001.img"
	err = os.Mkdir(r.diskPath(failedSnap+diskutil.DiskMetadataSuffix+tmpFileSuffix), 0755)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, getNow(), map[string]string{"key": "value"})
	c.Assert(err, ErrorMatches, "(?s).*failed to create the tmp file.*")

	// The head must be left exactly as it was before the failed snapshot
	c.Assert(r.info.Head, Equals, head)
	c.Assert(*r.diskData[head], DeepEquals, headDisk)
	c.Assert(r.activeDiskData[len(r.activeDiskData)-1].Name, Equals, head)
	_, exists := r.diskData[failedSnap]
	c.Assert(exists, Equals, false)
	_, err = os.Stat(r.diskPath(failedSnap))
	c.Assert(os.IsNotExist(err), Equals, true)
	_, err = os.Stat(r.diskPath(failedSnap + diskutil.DiskMetadataSuffix))
	c.Assert(os.IsNotExist(err), Equals, true)

	disks := r.ListDisks()
	c.Assert(len(disks), Equals, 2)
	c.Assert(disks[head].Parent, Equals, "volume-snap-000.img")
	c.Assert(len(disks["volume-snap-000.img"].Children), Equals, 1)
	c.Assert(disks["volume-snap-000.img"].Children[head], Equals, true)

	// The next snapshot succeeds and every meta file carries its own name and source head
	err = r.Snapshot("002", false, getNow(), nil)
	c.Assert(err, IsNil)
	sourceHeads := map[string]string{
		"volume-snap-000.img": "volume-head-000.img",
		"volume-snap-002.img": "volume-head-001.img",
		"volume-head-002.img": "",
	}
	for name, sourceHead := range sourceHeads {
		c.Assert(r.diskData[name].Name, Equals, name)
		c.Assert(r.diskData[name].SourceHead, Equals, sourceHead)

		var d disk
		err = r.unmarshalFile(name+diskutil.DiskMetadataSuffix, &d)
		c.Assert(err, IsNil)
		c.Assert(d.Name, Equals, name)
		c.Assert(d.SourceHead, Equals, sourceHead)
	}
}

func (s *TestSuite) TestEncodeToFile(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()
	r := &Replica{dir: dir}

	writeOldFile := func(file string) error { return os.WriteFile(file, []byte(`{"Name":"old"}`), 0644) }

	testCases := []struct {
		file         string
		prepare      func(file string) error
		failed       bool
		expectedName string
	}{
		{file: "new.meta", expectedName: "new.meta"},
		{file: "existing.meta", prepare: writeOldFile, expectedName: "existing.meta"},
		{
			// os.Rename() cannot replace a directory with a file
			file:    "dir.meta",
			prepare: func(file string) error { return os.Mkdir(file, 0755) },
			failed:  true,
		},
		{
			// The tmp file is a symlink to /dev/null, which takes the write but cannot be synced.
			// The existing file must not be replaced then.
			file: "unsynced.meta",
			prepare: func(file string) error {
				if err := writeOldFile(file); err != nil {
					return err
				}
				return os.Symlink(os.DevNull, file+tmpFileSuffix)
			},
			failed:       true,
			expectedName: "old",
		},
	}
	for _, tc := range testCases {
		if tc.prepare != nil {
			c.Assert(tc.prepare(r.diskPath(tc.file)), IsNil)
		}

		rollbackFunc, err := r.encodeToFile(&disk{Name: tc.file}, tc.file)
		c.Assert(err != nil, Equals, tc.failed, Commentf("file %v: %v", tc.file, err))
		c.Assert(rollbackFunc == nil, Equals, tc.failed)

		_, err = os.Lstat(r.diskPath(tc.file + tmpFileSuffix))
		c.Assert(os.IsNotExist(err), Equals, true)

		if tc.expectedName != "" {
			var d disk
			c.Assert(r.unmarshalFile(tc.file, &d), IsNil)
			c.Assert(d.Name, Equals, tc.expectedName)
		}
	}

	c.Assert(syncDir(r.diskPath("missing")), ErrorMatches, ".*failed to open directory.*")
}

func (s *TestSuite) TestRevert(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	createdTime0 := getNow()
	err = r.Snapshot("000", true, createdTime0, nil)
	c.Assert(err, IsNil)

	createdTime1 := getNow()
	err = r.Snapshot("001", true, createdTime1, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	chain, err := r.Chain()
	c.Assert(err, IsNil)
	c.Assert(len(chain), Equals, 3)
	c.Assert(chain[0], Equals, "volume-head-002.img")
	c.Assert(chain[1], Equals, "volume-snap-001.img")
	c.Assert(chain[2], Equals, "volume-snap-000.img")

	revertTime1 := getNow()
	r, err = r.Revert("volume-snap-000.img", revertTime1)
	c.Assert(err, IsNil)

	chain, err = r.Chain()
	c.Assert(err, IsNil)
	c.Assert(len(chain), Equals, 2)
	c.Assert(chain[0], Equals, "volume-head-003.img")
	c.Assert(chain[1], Equals, "volume-snap-000.img")

	c.Assert(len(r.diskData), Equals, 3)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-head-003.img"].Parent, Equals, "volume-snap-000.img")

	c.Assert(r.diskData["volume-head-003.img"].Created, Equals, revertTime1)

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 2)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-001.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-head-003.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-001.img"], IsNil)
	c.Assert(r.diskChildrenMap["volume-head-002.img"], IsNil)
	c.Assert(r.diskChildrenMap["volume-head-003.img"], IsNil)

	createdTime3 := getNow()
	err = r.Snapshot("003", true, createdTime3, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.diskData), Equals, 4)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-003.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-head-004.img"].Parent, Equals, "volume-snap-003.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 2)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-001.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-003.img"], Equals, true)
	c.Assert(len(r.diskChildrenMap["volume-snap-003.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-003.img"]["volume-head-004.img"], Equals, true)

	revertTime2 := getNow()
	r, err = r.Revert("volume-snap-001.img", revertTime2)
	c.Assert(err, IsNil)

	chain, err = r.Chain()
	c.Assert(err, IsNil)
	c.Assert(len(chain), Equals, 3)
	c.Assert(chain[0], Equals, "volume-head-005.img")
	c.Assert(chain[1], Equals, "volume-snap-001.img")
	c.Assert(chain[2], Equals, "volume-snap-000.img")

	c.Assert(len(r.diskData), Equals, 4)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-000.img"].UserCreated, Equals, true)
	c.Assert(r.diskData["volume-snap-000.img"].Created, Equals, createdTime0)
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-001.img"].UserCreated, Equals, true)
	c.Assert(r.diskData["volume-snap-001.img"].Created, Equals, createdTime1)
	c.Assert(r.diskData["volume-snap-003.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-003.img"].UserCreated, Equals, true)
	c.Assert(r.diskData["volume-snap-003.img"].Created, Equals, createdTime3)
	c.Assert(r.diskData["volume-head-005.img"].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.diskData["volume-head-005.img"].UserCreated, Equals, false)
	c.Assert(r.diskData["volume-head-005.img"].Created, Equals, revertTime2)

	disks := r.ListDisks()
	c.Assert(len(disks), Equals, 4)
	verifyDisks := map[string]bool{
		"volume-snap-000.img": false,
		"volume-snap-001.img": false,
		"volume-snap-003.img": false,
		"volume-head-005.img": false,
	}
	for name := range disks {
		value, exists := verifyDisks[name]
		c.Assert(exists, Equals, true)
		c.Assert(value, Equals, false)
		verifyDisks[name] = true
	}

	c.Assert(len(r.diskChildrenMap["volume-snap-001.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-001.img"]["volume-head-005.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-003.img"], IsNil)
}

func (s *TestSuite) TestRemoveLeafNode(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("002", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 5)
	c.Assert(len(r.volume.files), Equals, 5)

	c.Assert(r.info.Head, Equals, "volume-head-003.img")
	c.Assert(r.activeDiskData[4].Name, Equals, "volume-head-003.img")
	c.Assert(r.activeDiskData[4].Parent, Equals, "volume-snap-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-snap-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	c.Assert(len(r.diskData), Equals, 4)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-002.img"].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.diskData["volume-head-003.img"].Parent, Equals, "volume-snap-002.img")

	r, err = r.Revert("volume-snap-000.img", getNow())
	c.Assert(err, IsNil)

	c.Assert(len(r.diskData), Equals, 4)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-002.img"].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.diskData["volume-head-004.img"].Parent, Equals, "volume-snap-000.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 2)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-head-004.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-001.img"], Equals, true)
	c.Assert(len(r.diskChildrenMap["volume-snap-001.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-001.img"]["volume-snap-002.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-002.img"], IsNil)

	err = r.RemoveDiffDisk("volume-snap-002.img", false)
	c.Assert(err, IsNil)

	c.Assert(len(r.diskData), Equals, 3)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-head-004.img"].Parent, Equals, "volume-snap-000.img")

	c.Assert(r.diskChildrenMap["volume-snap-001.img"], IsNil)

	err = r.RemoveDiffDisk("volume-snap-001.img", false)
	c.Assert(err, IsNil)

	c.Assert(len(r.diskData), Equals, 2)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-head-004.img"].Parent, Equals, "volume-snap-000.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-head-004.img"], Equals, true)
}

func (s *TestSuite) TestRemoveLast(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	err = r.RemoveDiffDisk("volume-snap-000.img", false)
	c.Assert(err, IsNil)
	c.Assert(len(r.activeDiskData), Equals, 3)
	c.Assert(len(r.volume.files), Equals, 3)
	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	c.Assert(len(r.diskData), Equals, 2)
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-head-002.img"].Parent, Equals, "volume-snap-001.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-001.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-001.img"]["volume-head-002.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-head-002.img"], IsNil)
}

func (s *TestSuite) TestRemoveMiddle(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	err = r.RemoveDiffDisk("volume-snap-001.img", false)
	c.Assert(err, IsNil)
	c.Assert(len(r.activeDiskData), Equals, 3)
	c.Assert(len(r.volume.files), Equals, 3)
	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	c.Assert(len(r.diskData), Equals, 2)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-head-002.img"].Parent, Equals, "volume-snap-000.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-head-002.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-head-002.img"], IsNil)
}

func (s *TestSuite) TestRemoveFirst(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	err = r.RemoveDiffDisk("volume-head-002.img", false)
	c.Assert(err, NotNil)
}

func (s *TestSuite) TestReplaceDiskRemovesStaleChecksum(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	parentChecksum := path.Join(dir, "volume-snap-000.img"+diskutil.DiskChecksumSuffix)
	childChecksum := path.Join(dir, "volume-snap-001.img"+diskutil.DiskChecksumSuffix)
	for _, checksumFile := range []string{parentChecksum, childChecksum} {
		err = os.WriteFile(checksumFile, []byte(`{"method":"crc64","checksum":"17f13af45475f134"}`), 0644)
		c.Assert(err, IsNil)
	}

	// Simulate the snapshot purge: the parent is coalesced with the child, then replaces the child.
	err = r.ReplaceDisk("volume-snap-001.img", "volume-snap-000.img")
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 3)
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	_, err = os.Stat(path.Join(dir, "volume-snap-001.img"))
	c.Assert(err, IsNil)
	_, err = os.Stat(path.Join(dir, "volume-snap-000.img"))
	c.Assert(os.IsNotExist(err), Equals, true)

	// The checksum recorded for the replaced child disk is stale, and must be removed
	_, err = os.Stat(childChecksum)
	c.Assert(os.IsNotExist(err), Equals, true)
	_, err = os.Stat(parentChecksum)
	c.Assert(os.IsNotExist(err), Equals, true)
}

func (s *TestSuite) TestRemoveOutOfChain(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("002", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 5)
	c.Assert(len(r.volume.files), Equals, 5)

	c.Assert(r.info.Head, Equals, "volume-head-003.img")
	c.Assert(r.activeDiskData[4].Name, Equals, "volume-head-003.img")
	c.Assert(r.activeDiskData[4].Parent, Equals, "volume-snap-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-snap-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	r, err = r.Revert("volume-snap-000.img", getNow())
	c.Assert(err, IsNil)
	c.Assert(len(r.activeDiskData), Equals, 3)
	c.Assert(len(r.volume.files), Equals, 3)
	c.Assert(r.info.Head, Equals, "volume-head-004.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-head-004.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	c.Assert(len(r.diskData), Equals, 4)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-head-004.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-001.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-002.img"].Parent, Equals, "volume-snap-001.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 2)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-head-004.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-001.img"], Equals, true)
	c.Assert(len(r.diskChildrenMap["volume-snap-001.img"]), Equals, 1)
	c.Assert(r.diskChildrenMap["volume-snap-001.img"]["volume-snap-002.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-002.img"], IsNil)

	err = r.RemoveDiffDisk("volume-snap-001.img", false)
	c.Assert(err, IsNil)
	c.Assert(len(r.activeDiskData), Equals, 3)
	c.Assert(len(r.volume.files), Equals, 3)
	c.Assert(r.info.Head, Equals, "volume-head-004.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-head-004.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	c.Assert(len(r.diskData), Equals, 3)
	c.Assert(r.diskData["volume-snap-000.img"].Parent, Equals, "")
	c.Assert(r.diskData["volume-head-004.img"].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.diskData["volume-snap-002.img"].Parent, Equals, "volume-snap-000.img")

	c.Assert(len(r.diskChildrenMap["volume-snap-000.img"]), Equals, 2)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-head-004.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-000.img"]["volume-snap-002.img"], Equals, true)
	c.Assert(r.diskChildrenMap["volume-snap-002.img"], IsNil)
}

func (s *TestSuite) TestPrepareRemove(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	/*
		volume-snap-000.img
		volume-snap-001.img
		volume-head-002.img
	*/

	err = r.MarkDiskAsRemoved("001")
	c.Assert(err, IsNil)
	c.Assert(r.activeDiskData[2].Removed, Equals, true)

	actions, err := r.PrepareRemoveDisk("001")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 1)

	err = r.MarkDiskAsRemoved("volume-snap-000.img")
	c.Assert(err, IsNil)
	c.Assert(r.activeDiskData[1].Removed, Equals, true)

	actions, err = r.PrepareRemoveDisk("volume-snap-000.img")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(actions[0].Action, Equals, OpCoalesce)
	c.Assert(actions[0].Source, Equals, "volume-snap-000.img")
	c.Assert(actions[0].Target, Equals, "volume-snap-001.img")
	c.Assert(actions[1].Action, Equals, OpReplace)
	c.Assert(actions[1].Source, Equals, "volume-snap-000.img")
	c.Assert(actions[1].Target, Equals, "volume-snap-001.img")

	err = r.Snapshot("002", true, now, nil)
	c.Assert(err, IsNil)

	/*
		volume-snap-000.img (r)
		volume-snap-001.img (r)
		volume-snap-002.img
		volume-head-003.img
	*/

	c.Assert(len(r.activeDiskData), Equals, 5)
	c.Assert(len(r.volume.files), Equals, 5)

	/* https://github.com/longhorn/longhorn-engine/pkg/issues/184 */
	err = r.MarkDiskAsRemoved("002")
	c.Assert(err, IsNil)
	c.Assert(r.activeDiskData[3].Removed, Equals, true)

	actions, err = r.PrepareRemoveDisk("002")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 1)

	err = r.Snapshot("003", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("004", true, now, nil)
	c.Assert(err, IsNil)

	/*
		volume-snap-000.img (r)
		volume-snap-001.img (r)
		volume-snap-002.img (r)
		volume-snap-003.img
		volume-snap-004.img
		volume-head-005.img
	*/

	c.Assert(len(r.activeDiskData), Equals, 7)
	c.Assert(len(r.volume.files), Equals, 7)

	err = r.MarkDiskAsRemoved("003")
	c.Assert(err, IsNil)
	c.Assert(r.activeDiskData[4].Removed, Equals, true)

	actions, err = r.PrepareRemoveDisk("002")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(actions[0].Action, Equals, OpCoalesce)
	c.Assert(actions[0].Source, Equals, "volume-snap-002.img")
	c.Assert(actions[0].Target, Equals, "volume-snap-003.img")
	c.Assert(actions[1].Action, Equals, OpReplace)
	c.Assert(actions[1].Source, Equals, "volume-snap-002.img")
	c.Assert(actions[1].Target, Equals, "volume-snap-003.img")

	actions, err = r.PrepareRemoveDisk("003")
	c.Assert(err, IsNil)
	c.Assert(actions, HasLen, 2)
	c.Assert(actions[0].Action, Equals, OpCoalesce)
	c.Assert(actions[0].Source, Equals, "volume-snap-003.img")
	c.Assert(actions[0].Target, Equals, "volume-snap-004.img")
	c.Assert(actions[1].Action, Equals, OpReplace)
	c.Assert(actions[1].Source, Equals, "volume-snap-003.img")
	c.Assert(actions[1].Target, Equals, "volume-snap-004.img")
}

func byteEquals(c *C, expected, obtained []byte) {
	c.Assert(len(expected), Equals, len(obtained))

	for i := range expected {
		l := fmt.Sprintf("%d=%x", i, expected[i])
		r := fmt.Sprintf("%d=%x", i, obtained[i])
		c.Assert(r, Equals, l)
	}
}

func md5Equals(c *C, expected, obtained []byte) {
	c.Assert(len(expected), Equals, len(obtained))

	expectedMd5 := md5.Sum(expected)
	obtainedMd5 := md5.Sum(obtained)
	for i := range expectedMd5 {
		l := fmt.Sprintf("%d=%x", i, expectedMd5[i])
		r := fmt.Sprintf("%d=%x", i, obtainedMd5[i])
		c.Assert(r, Equals, l)
	}
}

func fill(buf []byte, val byte) {
	for i := 0; i < len(buf); i++ {
		buf[i] = val
	}
}

func (s *TestSuite) TestRead(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9*b, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, 3*b)
	_, err = r.ReadAt(buf, 0)
	c.Assert(err, IsNil)
	byteEquals(c, buf, make([]byte, 3*b))
}

func (s *TestSuite) TestReadBackingFileSmallerThanVolume(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	// Test read from BackingImage which is smaller than Volume
	// BackinImage: [0:3b], Volume: [0:5b]
	buf := make([]byte, 3*b)
	fill(buf, 3)

	f, err := NewTestBackingFile(path.Join(dir, "backing"))
	c.Assert(err, IsNil)
	defer func() {
		errClose := f.Close()
		c.Assert(errClose, IsNil)
	}()
	_, err = f.Write(buf)
	c.Assert(err, IsNil)

	backing := &backingfile.BackingFile{
		Path: "backing",
		Disk: f,
	}

	r, err := New(context.Background(), 5*b, b, dir, backing, false, false, 250, 0, false, false, types.ReplicaStateInitial, 5*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	// Test Case 1: read within BackingImage boundary (read [1b:3b])
	expectedData := make([]byte, 2*b)
	fill(expectedData, 3)

	data := make([]byte, 2*b)
	n, err := r.ReadAt(data, 1*b)
	c.Assert(err, IsNil)
	c.Assert(n, Equals, 2*b)
	byteEquals(c, expectedData, data)

	// Test Case 2: read half within BackingImage boundary (read [2b:4b])
	expectedData = make([]byte, 2*b)
	fill(expectedData[0:b], 3)

	data = make([]byte, 2*b)
	n, err = r.ReadAt(data, 2*b)
	c.Assert(err, IsNil)
	c.Assert(n, Equals, 2*b)
	byteEquals(c, expectedData, data)

	// Test Case 3: read out of BackingImage boundary but within Volume boundary (read [3b:5b])
	expectedData = make([]byte, 2*b)
	fill(expectedData, 0)

	data = make([]byte, 2*b)
	n, err = r.ReadAt(data, 3*b)
	c.Assert(err, IsNil)
	c.Assert(n, Equals, 2*b)
	byteEquals(c, expectedData, data)

	// Test Case 4: read half within Volume boundary (read [4b:6b])
	expectedData = make([]byte, 2*b)
	fill(expectedData, 0)

	data = make([]byte, 2*b)
	n, err = r.ReadAt(data, 4*b)
	c.Assert(err, Equals, io.ErrUnexpectedEOF)
	c.Assert(n, Equals, b)
	byteEquals(c, expectedData, data)

	// Test Case 5: read out of Volume boundary (read [5b:7b])
	expectedData = make([]byte, 2*b)
	fill(expectedData, 0)

	data = make([]byte, 2*b)
	n, err = r.ReadAt(data, 5*b)
	c.Assert(err, Equals, io.ErrUnexpectedEOF)
	c.Assert(n, Equals, 0)
	byteEquals(c, expectedData, data)

	// Test Case 6: read [2b:6b]
	expectedData = make([]byte, 4*b)
	fill(expectedData[0:b], 3)
	fill(expectedData[b:4*b], 0)

	data = make([]byte, 4*b)
	n, err = r.ReadAt(data, 2*b)
	c.Assert(err, Equals, io.ErrUnexpectedEOF)
	c.Assert(n, Equals, 3*b)
	byteEquals(c, expectedData, data)

	// Test Case 6: read [3b:6b]
	expectedData = make([]byte, 3*b)
	fill(expectedData[b:3*b], 0)

	data = make([]byte, 3*b)
	n, err = r.ReadAt(data, 3*b)
	c.Assert(err, Equals, io.ErrUnexpectedEOF)
	c.Assert(n, Equals, 2*b)
	byteEquals(c, expectedData, data)
}

func (s *TestSuite) TestWrite(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9*b, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, 9*b)
	fill(buf, 1)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	readBuf := make([]byte, 9*b)
	_, err = r.ReadAt(readBuf, 0)
	c.Assert(err, IsNil)

	byteEquals(c, readBuf, buf)
}

func (s *TestSuite) TestSnapshotReadWrite(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Logf("Volume: %s", dir)
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 3*b, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 3*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, 3*b)
	fill(buf, 3)
	count, err := r.WriteAt(buf, 0)
	c.Assert(err, IsNil)
	c.Assert(count, Equals, 3*b)
	err = r.Snapshot("000", true, getNow(), nil)
	c.Assert(err, IsNil)

	fill(buf[b:2*b], 2)
	count, err = r.WriteAt(buf[b:2*b], b)
	c.Assert(count, Equals, b)
	c.Assert(err, IsNil)
	err = r.Snapshot("001", true, getNow(), nil)
	c.Assert(err, IsNil)

	fill(buf[:b], 1)
	count, err = r.WriteAt(buf[:b], 0)
	c.Assert(err, IsNil)
	c.Assert(count, Equals, b)
	err = r.Snapshot("002", true, getNow(), nil)
	c.Assert(err, IsNil)

	readBuf := make([]byte, 3*b)
	_, err = r.ReadAt(readBuf, 0)
	c.Logf("%v", r.volume.location)
	c.Assert(err, IsNil)
	byteEquals(c, readBuf, buf)
	byteEquals(c, r.volume.location, []byte{3, 2, 1})

	r, err = r.Reload()
	c.Assert(err, IsNil)

	_, err = r.ReadAt(readBuf, 0)
	c.Assert(err, IsNil)
	byteEquals(c, readBuf, buf)
	byteEquals(c, r.volume.location, []byte{3, 2, 1})
}

func (s *TestSuite) TestBackingFile(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Logf("Volume: %s", dir)
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	buf := make([]byte, 3*b)
	fill(buf, 3)

	f, err := NewTestBackingFile(path.Join(dir, "backing"))
	c.Assert(err, IsNil)
	defer func() {
		errClose := f.Close()
		c.Assert(errClose, IsNil)
	}()
	_, err = f.Write(buf)
	c.Assert(err, IsNil)

	backing := &backingfile.BackingFile{
		Path: "backing",
		Disk: f,
	}

	r, err := New(context.Background(), 3*b, b, dir, backing, false, false, 250, 0, false, false, types.ReplicaStateInitial, 3*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	chain, err := r.Chain()
	c.Assert(err, IsNil)
	c.Assert(len(chain), Equals, 1)
	c.Assert(chain[0], Equals, "volume-head-000.img")

	newBuf := make([]byte, 1*b)
	_, err = r.WriteAt(newBuf, b)
	c.Assert(err, IsNil)

	newBuf2 := make([]byte, 3*b)
	fill(newBuf2, 3)
	fill(newBuf2[b:2*b], 0)

	_, err = r.ReadAt(buf, 0)
	c.Assert(err, IsNil)

	byteEquals(c, buf, newBuf2)
}

func (s *TestSuite) partialWriteRead(c *C, totalLength, writeLength, writeOffset int64) {
	fmt.Println("Starting partialWriteRead")
	dir, err := os.MkdirTemp("", "replica")
	c.Logf("Volume: %s", dir)
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	buf := make([]byte, totalLength)
	fill(buf, 3)

	r, err := New(context.Background(), totalLength, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, totalLength, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	err = r.Snapshot("000", true, getNow(), nil)
	c.Assert(err, IsNil)

	buf = make([]byte, writeLength)
	fill(buf, 1)

	_, err = r.WriteAt(buf, writeOffset)
	c.Assert(err, IsNil)

	buf = make([]byte, totalLength)
	_, err = r.ReadAt(buf, 0)
	c.Assert(err, IsNil)

	expected := make([]byte, totalLength)
	fill(expected, 3)
	fill(expected[writeOffset:writeOffset+writeLength], 1)

	byteEquals(c, expected, buf)
}

func (s *TestSuite) TestPartialWriteRead(c *C) {
	s.partialWriteRead(c, 3*b, 3*bs, 2*bs)
	s.partialWriteRead(c, 3*b, 3*bs, 21*bs)

	s.partialWriteRead(c, 3*b, 11*bs, 7*bs)
	s.partialWriteRead(c, 4*b, 19*bs, 7*bs)

	s.partialWriteRead(c, 3*b, 19*bs, 5*bs)
	s.partialWriteRead(c, 3*b, 19*bs, 0*bs)
}

func (s *TestSuite) testPartialRead(c *C, totalLength int64, readBuf []byte, offset int64) (int, error) {
	fmt.Println("Filling data for partialRead")
	dir, err := os.MkdirTemp("", "replica")
	fmt.Printf("Volume: %s\n", dir)
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	buf := make([]byte, totalLength)
	fill(buf, 3)

	r, err := New(context.Background(), totalLength, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, totalLength, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	for i := int64(0); i < totalLength; i += b {
		buf := make([]byte, totalLength-i)
		fill(buf, byte(i/b+1))
		err := r.Snapshot(strconv.Itoa(int(i)), true, getNow(), nil)
		c.Assert(err, IsNil)
		_, err = r.WriteAt(buf, i)
		c.Assert(err, IsNil)
	}

	fmt.Println("Starting partialRead", string(r.volume.location))
	return r.ReadAt(readBuf, offset)
}

func (s *TestSuite) TestPartialRead(c *C) {
	buf := make([]byte, b)
	_, err := s.testPartialRead(c, 3*b, buf, b/2)
	c.Assert(err, IsNil)

	expected := make([]byte, b)
	fill(expected[:b/2], 1)
	fill(expected[b/2:], 2)

	byteEquals(c, expected, buf)
}

func (s *TestSuite) TestPartialReadZeroStartOffset(c *C) {
	buf := make([]byte, b+b/2)
	_, err := s.testPartialRead(c, 3*b, buf, 0)
	c.Assert(err, IsNil)

	expected := make([]byte, b+b/2)
	fill(expected[:b], 1)
	fill(expected[b:], 2)

	byteEquals(c, expected, buf)
}

func (s *TestSuite) TestPartialFullRead(c *C) {
	// Sanity test that filling data works right
	buf := make([]byte, 2*b)
	_, err := s.testPartialRead(c, 2*b, buf, 0)
	c.Assert(err, IsNil)

	expected := make([]byte, 2*b)
	fill(expected[:b], 1)
	fill(expected[b:], 2)

	byteEquals(c, expected, buf)
}

func (s *TestSuite) TestPartialReadZeroEndOffset(c *C) {
	buf := make([]byte, b+b/2)
	_, err := s.testPartialRead(c, 2*b, buf, b/2)
	c.Assert(err, IsNil)

	expected := make([]byte, b+b/2)
	fill(expected[:b/2], 1)
	fill(expected[b/2:], 2)

	byteEquals(c, expected, buf)
}

func (s *TestSuite) TestForceRemoveDiffDisk(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001a", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001a.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001a.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	err = r.RemoveDiffDisk("volume-head-002.img", true)
	c.Assert(err, NotNil)

	revertTime := getNow()
	r, err = r.Revert("volume-snap-000.img", revertTime)
	c.Assert(err, IsNil)

	err = r.Snapshot("001b", true, now, nil)
	c.Assert(err, IsNil)

	err = r.RemoveDiffDisk("volume-snap-000.img", false)
	c.Assert(err, NotNil)

	err = r.RemoveDiffDisk("volume-snap-000.img", true)
	c.Assert(err, IsNil)
}

func (s *TestSuite) TestUnmapMarkDiskRemoved(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 9, 3, dir, nil, false, true, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("001a", true, now, nil)
	c.Assert(err, IsNil)

	c.Assert(len(r.activeDiskData), Equals, 4)
	c.Assert(len(r.volume.files), Equals, 4)

	c.Assert(r.info.Head, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Name, Equals, "volume-head-002.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001a.img")
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001a.img")
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	revertTime := getNow()
	r, err = r.Revert("volume-snap-000.img", revertTime)
	c.Assert(err, IsNil)

	err = r.Snapshot("001b", true, now, nil)
	c.Assert(err, IsNil)

	err = r.Snapshot("002b", true, now, nil)
	c.Assert(err, IsNil)

	_, err = r.UnmapAt(0, 0)
	c.Assert(err, IsNil)

	c.Assert(r.activeDiskData[3].Name, Equals, "volume-snap-002b.img")
	c.Assert(r.activeDiskData[3].Parent, Equals, "volume-snap-001b.img")
	c.Assert(r.activeDiskData[3].Removed, Equals, true)
	c.Assert(r.activeDiskData[2].Name, Equals, "volume-snap-001b.img")
	c.Assert(r.activeDiskData[2].Removed, Equals, true)
	c.Assert(r.activeDiskData[2].Parent, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Name, Equals, "volume-snap-000.img")
	c.Assert(r.activeDiskData[1].Removed, Equals, false)
	c.Assert(r.activeDiskData[1].Parent, Equals, "")

	// Another unmap must not rewrite the meta files of the disks that are already marked as removed
	removedDiskMetaFiles := map[string]os.FileInfo{}
	for _, name := range []string{"volume-snap-002b.img", "volume-snap-001b.img"} {
		removedDiskMetaFiles[name], err = os.Stat(r.diskPath(name + diskutil.DiskMetadataSuffix))
		c.Assert(err, IsNil)
	}

	_, err = r.UnmapAt(0, 0)
	c.Assert(err, IsNil)

	for name, before := range removedDiskMetaFiles {
		after, err := os.Stat(r.diskPath(name + diskutil.DiskMetadataSuffix))
		c.Assert(err, IsNil)
		c.Assert(os.SameFile(before, after), Equals, true)
		c.Assert(r.diskData[name].Removed, Equals, true)
	}
}

func (s *TestSuite) TestUnmapMarkDiskRemovedFailure(c *C) {
	snap := "volume-snap-000.img"

	testCases := []struct {
		name string
		mark func(r *Replica) error
	}{
		{
			name: "mark by unmap",
			mark: func(r *Replica) error {
				_, err := r.UnmapAt(0, 0)
				return err
			},
		},
		{
			name: "mark by MarkDiskAsRemoved",
			mark: func(r *Replica) error {
				return r.MarkDiskAsRemoved(snap)
			},
		},
	}
	for _, tc := range testCases {
		c.Logf("Test case: %s", tc.name)

		dir, err := os.MkdirTemp("", "replica")
		c.Assert(err, IsNil)

		// The revision counter is disabled, because a failed unmap does not wait for the revision counter update it requested
		r, err := New(context.Background(), 9, 3, dir, nil, true, true, 250, 0, false, false, types.ReplicaStateInitial, 9, "")
		c.Assert(err, IsNil)

		err = r.Snapshot("000", true, getNow(), nil)
		c.Assert(err, IsNil)

		// encodeToFile() writes <file>.tmp first; a directory in its place makes the meta write fail
		err = os.Mkdir(r.diskPath(snap+diskutil.DiskMetadataSuffix+tmpFileSuffix), 0755)
		c.Assert(err, IsNil)

		err = tc.mark(r)
		c.Assert(err, ErrorMatches, "(?s).*failed to create the tmp file.*")
		c.Assert(r.diskData[snap].Removed, Equals, false)

		// The mark is not on the disk, so the next unmap must write it instead of taking the disk as removed
		_, err = r.UnmapAt(0, 0)
		c.Assert(err, IsNil)
		c.Assert(r.diskData[snap].Removed, Equals, true)

		var d disk
		err = r.unmarshalFile(snap+diskutil.DiskMetadataSuffix, &d)
		c.Assert(err, IsNil)
		c.Assert(d.Removed, Equals, true)

		err = r.Close()
		c.Assert(err, IsNil)
		err = os.RemoveAll(dir)
		c.Assert(err, IsNil)
	}
}

func (s *TestSuite) TestUnmap(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	r, err := New(context.Background(), 8*b, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 8*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, 8*b)
	fill(buf, 1)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	// default sector size is 4096, we follow this assumption in the test
	// offset = 0, unmap length = 0: 0 sectors can be unmapped
	ret, err := r.UnmapAt(0, 0)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 0)

	// offset = 0, unmap length = 512: 0 sectors can be unmapped
	ret, err = r.UnmapAt(512, 0)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 0)

	// offset = 0, unmap length = 4096: 1 sector can be unmapped
	ret, err = r.UnmapAt(b, 0)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 4096)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	// offset = 0, unmap length = 4097: 1 sector can be unmapped
	ret, err = r.UnmapAt(b+1, 0)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 4096)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	// offset = 1, unmap length = 512: 0 sectors can be unmapped
	ret, err = r.UnmapAt(512, 1)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 0)

	// offset = 1, unmap length = 4096: 0 sector can be unmapped
	ret, err = r.UnmapAt(b, 1)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 0)

	// offset = 2048, unmap length = 8192: 1 sector can be unmapped
	ret, err = r.UnmapAt(2*b, 2048)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 4096)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	// offset = 2048, unmap length = 3072: 0 sector can be unmapped
	ret, err = r.UnmapAt(b+1024, 2048)
	c.Assert(err, IsNil)
	c.Assert(ret, Equals, 0)
}

func (s *TestSuite) TestUnmapDoesNotPunchLiveSnapshot(c *C) {
	dir, err := os.MkdirTemp("", "replica")
	c.Assert(err, IsNil)
	defer func() {
		errRemove := os.RemoveAll(dir)
		c.Assert(errRemove, IsNil)
	}()

	// Snapshot removal during unmap is disabled (the default).
	r, err := New(context.Background(), 8*b, b, dir, nil, false, false, 250, 0, false, false, types.ReplicaStateInitial, 8*b, "")
	c.Assert(err, IsNil)
	defer func() {
		errClose := r.Close()
		c.Assert(errClose, IsNil)
	}()

	buf := make([]byte, b)
	fill(buf, 1)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)
	now := getNow()
	err = r.Snapshot("000", true, now, nil)
	c.Assert(err, IsNil)

	fill(buf, 2)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)
	err = r.Snapshot("001", true, now, nil)
	c.Assert(err, IsNil)

	fill(buf, 3)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)
	err = r.Snapshot("002", true, now, nil)
	c.Assert(err, IsNil)

	fill(buf, 4)
	_, err = r.WriteAt(buf, 0)
	c.Assert(err, IsNil)

	err = r.MarkDiskAsRemoved("000")
	c.Assert(err, IsNil)
	err = r.MarkDiskAsRemoved("002")
	c.Assert(err, IsNil)
	c.Assert(r.diskData["volume-snap-000.img"].Removed, Equals, true)
	c.Assert(r.diskData["volume-snap-001.img"].Removed, Equals, false)
	c.Assert(r.diskData["volume-snap-002.img"].Removed, Equals, true)

	_, err = r.UnmapAt(uint32(b), 0)
	c.Assert(err, IsNil)

	got := make([]byte, b)
	expected := make([]byte, b)

	// Live snap-001 must still contain value 2. A hole punched into this
	// file is the data-corruption bug: the unmap path list skipped this
	// live disk but still appended the older removed snap-000, so
	// diffDisk.UnmapAt punched by chain position into snap-001.
	readReplicaDiskPrefix(c, r, "volume-snap-001.img", got)
	fill(expected, 2)
	byteEquals(c, expected, got)

	readReplicaDiskPrefix(c, r, "volume-snap-000.img", got)
	fill(expected, 1)
	byteEquals(c, expected, got)
}

func readReplicaDiskPrefix(c *C, r *Replica, name string, buf []byte) {
	f, err := os.Open(r.diskPath(name))
	c.Assert(err, IsNil)
	defer func() {
		c.Assert(f.Close(), IsNil)
	}()
	n, err := f.ReadAt(buf, 0)
	c.Assert(err, IsNil)
	c.Assert(n, Equals, len(buf))
}
