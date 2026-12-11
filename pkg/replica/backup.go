package replica

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"

	btypes "github.com/longhorn/backupstore/types"
	butil "github.com/longhorn/backupstore/util"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"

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

	// snapshotChain is the baseline of the snapshot files of the opened
	// chain. It is set in OpenSnapshot and does not change until
	// CloseSnapshot.
	snapshotChain []snapshotChainFile
}

// snapshotChainFile is the identity of one snapshot file of the backup chain
// (longhorn/longhorn#14724). The baseline comes from fstat on the descriptor
// that the backup reads, so it describes the file that gives the data. The
// check uses stat on the path, so it also finds a file that was removed or
// replaced by another inode at that path.
type snapshotChainFile struct {
	path  string
	inode uint64
	mtime unix.Timespec
}

// recordSnapshotChain returns the baseline of each snapshot file of the chain
// of r, from the head (the backed-up snapshot) down to the oldest snapshot.
// The backing file is not included.
func recordSnapshotChain(r *Replica) ([]snapshotChainFile, error) {
	first := 1
	if r.info.BackingFile != nil {
		first = 2
	}

	chain := make([]snapshotChainFile, 0, max(len(r.activeDiskData)-first, 0))
	for i := len(r.activeDiskData) - 1; i >= first; i-- {
		filePath := r.diskPath(r.activeDiskData[i].Name)
		var st unix.Stat_t
		if err := unix.Fstat(int(r.volume.files[i].Fd()), &st); err != nil {
			return nil, errors.Wrapf(err, "failed to get the status of snapshot file %v", filePath)
		}
		chain = append(chain, snapshotChainFile{path: filePath, inode: st.Ino, mtime: st.Mtim})
	}
	return chain, nil
}

// checkSnapshotChain returns an error when a snapshot file of the chain does
// not exist at its path, has another inode, or has another mtime than in the
// baseline.
func checkSnapshotChain(chain []snapshotChainFile) error {
	for _, f := range chain {
		var st unix.Stat_t
		err := unix.Stat(f.path, &st)

		var change string
		switch {
		case errors.Is(err, unix.ENOENT):
			change = "the file does not exist"
		case err != nil:
			return errors.Wrapf(err, "failed to check snapshot file %v of the backup chain", f.path)
		case st.Ino != f.inode:
			change = fmt.Sprintf("the inode changed from %v to %v", f.inode, st.Ino)
		case st.Mtim != f.mtime:
			change = fmt.Sprintf("the mtime changed from %v to %v", formatTimespec(f.mtime), formatTimespec(st.Mtim))
		default:
			continue
		}
		return fmt.Errorf("snapshot file %v of the backup chain changed during the backup (%v); "+
			"a snapshot deletion, purge, or trim during the backup is the possible cause, run the backup again", f.path, change)
	}
	return nil
}

func formatTimespec(ts unix.Timespec) string {
	return time.Unix(ts.Unix()).UTC().Format(time.RFC3339Nano)
}

// checkSnapshotNotRemoved returns an error when the backed-up snapshot id of r
// is marked as removed in its metadata file on the disk.
//
// The baseline of recordSnapshotChain describes the files after the backup
// opened them, so it cannot show a change that occurred before that. A writer
// changes the data of a snapshot file only after it marks the snapshot as
// removed and saves the mark in the metadata file: a purge (coalesce or prune)
// and a trim (UnmapAt, which can also set the mark itself) all do this. For
// this reason, the mark is read again from the disk after the baseline, not
// taken from the metadata that NewReadOnly read before the baseline. When the
// snapshot is not marked as removed now, its data did not change before the
// baseline, and checkSnapshotChain finds every later change.
//
// The older files of the chain need no such check: a prune or a trim changes
// only the removed files above the newest file that is not removed, and a
// coalesce into an older removed file keeps the data that the snapshot shows.
func checkSnapshotNotRemoved(r *Replica, id string) error {
	var meta disk
	if err := r.unmarshalFile(id+diskutil.DiskMetadataSuffix, &meta); err != nil {
		return errors.Wrapf(err, "failed to read the metadata of snapshot file %v", r.diskPath(id))
	}
	if meta.Removed {
		return fmt.Errorf("cannot back up snapshot file %v: the snapshot is marked as removed, "+
			"so a purge or trim can have changed its data before the backup started", r.diskPath(id))
	}
	return nil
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

func (rb *BackupStatus) OpenSnapshot(snapID, volumeID string) error {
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
	r, err := NewReadOnly(context.Background(), dir, id, rb.backingFile)
	if err != nil {
		return err
	}

	chain, err := recordSnapshotChain(r)
	if err == nil {
		err = checkSnapshotNotRemoved(r, id)
	}
	if err != nil {
		if errClose := r.Close(); errClose != nil {
			logrus.WithError(errClose).Warnf("Failed to close snapshot %v after the failure to check the backup chain", id)
		}
		return err
	}

	rb.replica = r
	rb.volumeID = volumeID
	rb.SnapshotID = id
	rb.IsOpened = true
	rb.snapshotChain = chain

	return nil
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
	return checkSnapshotChain(rb.snapshotChain)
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
	rb.snapshotChain = nil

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
	chain := rb.snapshotChain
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

	if err := checkSnapshotChain(chain); err != nil {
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
