package replica

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	btypes "github.com/longhorn/backupstore/types"
	butil "github.com/longhorn/backupstore/util"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"
	"github.com/longhorn/longhorn-engine/pkg/types"

	diskutil "github.com/longhorn/longhorn-engine/pkg/util/disk"
)

type BackupStatus struct {
	lock          sync.Mutex
	Name          string
	backingFile   *backingfile.BackingFile
	replica       *Replica
	volumeID      string
	SnapshotID    string
	Error         string
	Progress      int
	BackupURL     string
	State         ProgressState
	IsIncremental bool
	IsOpened      bool

	// The baseline of the backed-up snapshot that OpenSnapshot records and
	// checkSnapshotUnchanged compares: the descriptor of the snapshot file
	// that the backup reads, its mtime, and the status of the metadata file.
	snapshotFile  types.DiffDisk
	snapshotMtime syscall.Timespec
	snapshotMeta  os.FileInfo
}

func NewBackup(name, volumeID, snapID string, backingFile *backingfile.BackingFile) *BackupStatus {
	backupName := name
	if backupName == "" {
		backupName = butil.GenerateName("backup")
	}
	return &BackupStatus{
		Name:        backupName,
		backingFile: backingFile,
		State:       ProgressStateInProgress,
		volumeID:    volumeID,
		SnapshotID:  diskutil.GenerateSnapshotDiskName(snapID),
	}
}

// UpdateBackupStatus updates the backup status. The state is first-respected, but if
// - The errString is not empty, the state will be set to error.
// - The progress is 100, the state will be set to complete.
func (rb *BackupStatus) UpdateBackupStatus(snapID, volumeID string, state string, progress int, url string, errString string) error {
	id := diskutil.GenerateSnapshotDiskName(snapID)
	rb.lock.Lock()
	defer rb.lock.Unlock()

	if !rb.isVolumeSnapshotMatched(id, volumeID) {
		return fmt.Errorf("invalid volume [%s] and snapshot [%s], not volume [%s], snapshot [%s]", rb.volumeID, rb.SnapshotID, volumeID, id)
	}

	if rb.State == ProgressStateComplete || rb.State == ProgressStateError {
		logrus.Warnf("backup of volume [%s] and snapshot [%s] already completed or failed, skip the status update", rb.volumeID, rb.SnapshotID)
		return nil
	}

	rb.State = ProgressState(state)
	rb.Progress = progress
	rb.BackupURL = url
	rb.Error = errString

	if rb.Progress == 100 {
		rb.State = ProgressStateComplete
	} else if rb.Error != "" {
		rb.State = ProgressStateError
	}
	return nil
}

func (rb *BackupStatus) HasSnapshot(snapID, volumeID string) bool {
	rb.lock.Lock()
	defer rb.lock.Unlock()
	if rb.volumeID != volumeID {
		logrus.Warnf("Invalid state volume [%s] are open, not [%s]", rb.volumeID, volumeID)
		return false
	}
	id := diskutil.GenerateSnapshotDiskName(snapID)
	to := rb.findIndex(id)
	return to >= 0
}

func (rb *BackupStatus) OpenSnapshot(snapID, volumeID string) (err error) {
	id := diskutil.GenerateSnapshotDiskName(snapID)
	rb.lock.Lock()
	defer rb.lock.Unlock()
	if rb.IsOpened {
		return nil
	}

	dir, err := os.Getwd()
	if err != nil {
		return errors.Wrap(err, "cannot get working directory")
	}
	// The metadata file is checked before the open, so that a change of the
	// snapshot during the open is not taken into the baseline.
	snapshotMeta, err := os.Stat(filepath.Join(dir, id+diskutil.DiskMetadataSuffix))
	if err != nil {
		return errors.Wrapf(err, "failed to get the status of the metadata file of snapshot %v", id)
	}
	r, err := NewReadOnly(context.Background(), dir, id, rb.backingFile)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if errClose := r.Close(); errClose != nil {
				logrus.WithError(errClose).Warnf("Failed to close snapshot %v", id)
			}
		}
	}()
	// A snapshot that is already marked as removed can have been pruned or
	// trimmed before the baseline, which the checks then cannot see.
	if disk, ok := r.diskData[id]; ok && disk.Removed {
		return snapshotChangedError(r.diskPath(id), "the snapshot is marked as removed")
	}

	var snapshotFile types.DiffDisk
	if index := r.findDisk(id); index > 0 {
		snapshotFile = r.volume.files[index]
	}
	snapshotMtime, err := getFileMtime(snapshotFile)
	if err != nil {
		return errors.Wrapf(err, "failed to get the mtime of snapshot file %v", r.diskPath(id))
	}

	rb.replica = r
	rb.volumeID = volumeID
	rb.SnapshotID = id
	rb.IsOpened = true
	rb.snapshotFile = snapshotFile
	rb.snapshotMtime = snapshotMtime
	rb.snapshotMeta = snapshotMeta

	return nil
}

func getFileMtime(file types.DiffDisk) (syscall.Timespec, error) {
	if file == nil {
		return syscall.Timespec{}, fmt.Errorf("the file is not open")
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(int(file.Fd()), &st); err != nil {
		return syscall.Timespec{}, err
	}
	return st.Mtim, nil
}

// checkSnapshotUnchanged returns an error when the backed-up snapshot changed
// after OpenSnapshot (longhorn/longhorn#14724), so that the backup fails
// instead of storing data that is not the data of the snapshot.
//
// A purge (coalesce or prune) or a trim of the snapshot writes into or punches
// the file that the backup reads, which changes its mtime. Before that, the
// purge or trim marks the snapshot as removed, which rewrites its metadata
// file. A purge of the parent also rewrites it. The files of the chain that
// are older than the snapshot can change the data that the backup reads only
// after the snapshot is marked as removed.
func (rb *BackupStatus) checkSnapshotUnchanged() error {
	snapshotPath := rb.replica.diskPath(rb.SnapshotID)

	mtime, err := getFileMtime(rb.snapshotFile)
	if err != nil {
		return errors.Wrapf(err, "failed to get the mtime of snapshot file %v", snapshotPath)
	}
	if mtime != rb.snapshotMtime {
		return snapshotChangedError(snapshotPath, fmt.Sprintf("the mtime changed from %v to %v",
			formatTimespec(rb.snapshotMtime), formatTimespec(mtime)))
	}

	meta, err := os.Stat(snapshotPath + diskutil.DiskMetadataSuffix)
	if os.IsNotExist(err) {
		return snapshotChangedError(snapshotPath, "the metadata file does not exist")
	}
	if err != nil {
		return errors.Wrapf(err, "failed to get the status of the metadata file of snapshot file %v", snapshotPath)
	}
	if !os.SameFile(meta, rb.snapshotMeta) || !meta.ModTime().Equal(rb.snapshotMeta.ModTime()) {
		return snapshotChangedError(snapshotPath, "the metadata file changed")
	}

	return nil
}

func snapshotChangedError(snapshotPath, reason string) error {
	return fmt.Errorf("snapshot file %v of the backup chain changed during the backup (%v); "+
		"a snapshot deletion, purge, or trim during the backup is the possible cause, run the backup again",
		snapshotPath, reason)
}

func formatTimespec(ts syscall.Timespec) string {
	return time.Unix(ts.Unix()).UTC().Format(time.RFC3339Nano)
}

func (rb *BackupStatus) assertOpen(id, volumeID string) error {
	if rb.volumeID != volumeID || rb.SnapshotID != id {
		return fmt.Errorf("invalid volume [%s] and snapshot [%s], not volume [%s], snapshot [%s]", rb.volumeID, rb.SnapshotID, volumeID, id)
	}
	if !rb.IsOpened {
		return fmt.Errorf("volume [%s] and snapshot [%s] are not opened", volumeID, id)
	}
	return nil
}

func (rb *BackupStatus) isVolumeSnapshotMatched(id, volumeID string) bool {
	if rb.volumeID != volumeID || rb.SnapshotID != id {
		return false
	}
	return true
}

func (rb *BackupStatus) ReadSnapshot(snapID, volumeID string, start int64, data []byte) error {
	id := diskutil.GenerateSnapshotDiskName(snapID)
	rb.lock.Lock()
	defer rb.lock.Unlock()
	if err := rb.assertOpen(id, volumeID); err != nil {
		return err
	}

	if _, err := rb.replica.ReadAt(data, start); err != nil {
		return err
	}
	// The backupstore saves the backup right after the last read.
	return rb.checkSnapshotUnchanged()
}

func (rb *BackupStatus) CloseSnapshot(snapID, volumeID string) error {
	id := diskutil.GenerateSnapshotDiskName(snapID)
	rb.lock.Lock()
	defer rb.lock.Unlock()
	if err := rb.assertOpen(id, volumeID); err != nil {
		return err
	}

	if rb.volumeID == "" {
		return nil
	}

	err := rb.replica.Close()

	rb.replica = nil
	rb.IsOpened = false

	return err
}

func (rb *BackupStatus) CompareSnapshot(snapID, compareSnapID, volumeID string, blockSize int64) (*btypes.Mappings, error) {
	id := diskutil.GenerateSnapshotDiskName(snapID)
	compareID := ""
	if compareSnapID != "" {
		compareID = diskutil.GenerateSnapshotDiskName(compareSnapID)
	}
	rb.lock.Lock()
	if err := rb.assertOpen(id, volumeID); err != nil {
		rb.lock.Unlock()
		return nil, err
	}
	rb.lock.Unlock()

	rb.replica.Lock()
	defer rb.replica.Unlock()

	from := rb.findIndex(id)
	if from < 0 {
		return nil, fmt.Errorf("failed to find snapshot %s in chain", id)
	}

	to := rb.findIndex(compareID)
	if to < 0 {
		return nil, fmt.Errorf("failed to find snapshot %s in chain", compareID)
	}

	mappings := &btypes.Mappings{
		BlockSize: blockSize,
	}
	mapping := btypes.Mapping{
		Offset: -1,
	}

	if err := rb.replica.Preload(false); err != nil {
		return nil, err
	}

	for i, val := range rb.replica.volume.location {
		if val <= byte(from) && val > byte(to) {
			offset := int64(i) * rb.replica.volume.sectorSize
			// align
			offset -= (offset % blockSize)
			if mapping.Offset != offset {
				mapping = btypes.Mapping{
					Offset: offset,
					Size:   blockSize,
				}
				mappings.Mappings = append(mappings.Mappings, mapping)
			}
		}
	}

	// A purge or a trim of the snapshot after OpenSnapshot can have changed
	// the mappings, and an empty delta has no read to check.
	if err := rb.checkSnapshotUnchanged(); err != nil {
		return nil, err
	}

	return mappings, nil
}

func (rb *BackupStatus) findIndex(id string) int {
	if id == "" {
		if rb.backingFile == nil {
			return 0
		}
		return 1
	}

	for i, disk := range rb.replica.activeDiskData {
		if i == 0 {
			continue
		}
		if disk.Name == id {
			return i
		}
	}
	logrus.Warnf("Cannot find snapshot %s in activeDiskData list of volume %s", id, rb.volumeID)
	return -1
}
