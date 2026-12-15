package replica

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"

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

	// snapshotChain is the baseline of the snapshot files of the opened
	// chain. It is set in OpenSnapshot and does not change until
	// CloseSnapshot.
	snapshotChain []snapshotChainFile
	// readFiles holds the files of snapshotChain that the mapped blocks of the
	// last successful CompareSnapshot read, and the backed-up snapshot.
	// ReadSnapshot checks these files. It is nil until the first successful
	// CompareSnapshot.
	readFiles atomic.Pointer[[]snapshotChainFile]
}

// snapshotChainFile is the baseline of one snapshot file of the backup chain
// (longhorn/longhorn#14724): the descriptor that the backup reads and its
// mtime.
type snapshotChainFile struct {
	index byte
	path  string
	file  types.DiffDisk
	mtime unix.Timespec
}

// recordSnapshotChain records the mtime of each snapshot file of the chain of
// r, from the backed-up snapshot to the oldest snapshot. The backing file is
// not included.
func recordSnapshotChain(r *Replica) ([]snapshotChainFile, error) {
	first := 1
	if r.isBackingFile(int(backingFileIndex)) {
		first = int(backingFileIndex) + 1
	}

	chain := make([]snapshotChainFile, 0, len(r.activeDiskData)-first)
	for i := len(r.activeDiskData) - 1; i >= first; i-- {
		filePath := r.diskPath(r.activeDiskData[i].Name)
		file := r.volume.files[i]
		var st unix.Stat_t
		if err := unix.Fstat(int(file.Fd()), &st); err != nil {
			return nil, errors.Wrapf(err, "failed to get the status of snapshot file %v", filePath)
		}
		// Only the mtime is recorded. A fold writes data with pwrite. A prune
		// and a trim punch holes. An extension uses truncate. These operations
		// set the mtime. Two changes in the same clock tick can have the same
		// mtime.
		//
		// The ctime is not used, because it also changes when a purge removes
		// a name of a file and the data stays the same.
		chain = append(chain, snapshotChainFile{index: byte(i), path: filePath, file: file, mtime: st.Mtim})
	}
	return chain, nil
}

// checkSnapshotChain returns an error when a file of chain has another mtime
// than in the baseline.
func checkSnapshotChain(chain []snapshotChainFile) error {
	for _, f := range chain {
		var st unix.Stat_t
		if err := unix.Fstat(int(f.file.Fd()), &st); err != nil {
			return errors.Wrapf(err, "failed to check snapshot file %v of the backup chain", f.path)
		}
		if st.Mtim != f.mtime {
			return fmt.Errorf("snapshot file %v of the backup chain changed during the backup (the mtime changed from %v to %v); "+
				"a snapshot deletion, purge, or trim during the backup is the possible cause, run the backup again",
				f.path, formatTimespec(f.mtime), formatTimespec(st.Mtim))
		}
	}
	return nil
}

func formatTimespec(ts unix.Timespec) string {
	return time.Unix(ts.Unix()).UTC().Format(time.RFC3339Nano)
}

// pinReadFiles returns the files of chain that the mapped blocks read, and the
// file of the backed-up snapshot at snapshotIndex. It sets the location of each
// sector without data in a mapped block.
func (r *Replica) pinReadFiles(mappings *btypes.Mappings, chain []snapshotChainFile, snapshotIndex byte) []snapshotChainFile {
	// After Preload(false), location 0 means that no snapshot file has data.
	// For location 0, diffDisk.lookup searches the files above index 1 again
	// at read time. If it finds no data, it uses index 1. Thus it can read
	// data that a purge wrote later into a file that is not checked. The pin
	// keeps the current content: a hole of the backed-up snapshot, or the
	// backing file data. The backup stores a whole block, so the block must
	// hold the backing file data.
	emptySectorIndex := snapshotIndex
	if r.isBackingFile(int(backingFileIndex)) {
		emptySectorIndex = backingFileIndex
	}

	volume := &r.volume
	read := map[byte]bool{snapshotIndex: true}
	for _, m := range mappings.Mappings {
		last := min((m.Offset+m.Size+volume.sectorSize-1)/volume.sectorSize, int64(len(volume.location)))
		for sector := m.Offset / volume.sectorSize; sector < last; sector++ {
			if volume.location[sector] == nilFileIndex {
				volume.location[sector] = emptySectorIndex
			}
			read[volume.location[sector]] = true
		}
	}

	files := []snapshotChainFile{}
	for _, f := range chain {
		if read[f.index] {
			files = append(files, f)
		}
	}
	return files
}

// checkSnapshotNotRemoved returns an error when the backed-up snapshot id of r
// is marked as removed in its metadata file on the disk.
func checkSnapshotNotRemoved(r *Replica, id string) error {
	// A purge (coalesce or prune) and a trim set the removed mark of a
	// snapshot before they change its data. UnmapAt can set the mark itself.
	// A prune or a trim changes only the removed files above the newest file
	// that is not removed. A coalesce into an older file keeps the data that
	// the snapshot shows. If the replica saved every mark successfully, an
	// unmarked snapshot is safe from purge and trim before this check. For
	// this reason, the mark is read from the disk, not from the metadata that
	// NewReadOnly read.
	//
	// This covers only purge and trim. An incremental restore and the receiver
	// of a volume clone write snapshot files without the mark. Also,
	// markDiskAsRemoved sets the mark in memory before it saves the mark. When
	// the save fails, a purge or a trim can change the file without the mark
	// on the disk.
	var meta disk
	if err := r.unmarshalFile(diskutil.GenerateSnapshotDiskMetaName(id), &meta); err != nil {
		return errors.Wrapf(err, "failed to read the metadata of snapshot file %v", r.diskPath(id))
	}
	if meta.Removed {
		return fmt.Errorf("cannot back up snapshot file %v: the snapshot is marked as removed, "+
			"so a snapshot purge or trim can have changed its data", r.diskPath(id))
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
	// A purge step can remove the .img file of a chain file before it links
	// the replacement file. NewReadOnly then fails.
	r, err := NewReadOnly(context.Background(), dir, id, rb.backingFile)
	if err != nil {
		return err
	}

	chain, err := recordSnapshotChain(r)
	if err == nil {
		// The baseline cannot show a change before the open, so the removed
		// mark is read after the baseline.
		err = checkSnapshotNotRemoved(r, id)
	}
	if err != nil {
		// A read-only replica writes no metadata, so this closes the same
		// files as r.Close and has no error to return.
		r.CloseWithoutWritingMetaData()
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

	read := rb.readFiles.Load()
	if read == nil {
		return fmt.Errorf("cannot read snapshot %v of volume %v before CompareSnapshot: the files that the backup reads are not known yet", id, volumeID)
	}
	if _, err := rb.replica.ReadAt(data, start); err != nil {
		return err
	}
	return checkSnapshotChain(*read)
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
	rb.readFiles.Store(nil)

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

	// The location map comes from the files as they are now. A coalesce into
	// an unread ancestor cannot change the data of the backup. It writes only
	// the sectors where its child has data. When the child belongs to the
	// opened chain, these sectors map to the child or to a newer file. A purge
	// or a trim that changes the backed-up snapshot, or that punches an older
	// file, first marks the snapshot as removed.
	//
	// The backed-up snapshot is always checked, also when no sector maps to
	// it. A punch of the snapshot before Preload removes its sectors from the
	// map. Its removed mark is read again, because a trim must set it to punch
	// an older file. On btrfs, a hole punch on a hole of the snapshot does not
	// change its mtime. checkSnapshotNotRemoved tells what this does not cover.
	readFiles := rb.replica.pinReadFiles(mappings, chain, byte(from))
	if err := checkSnapshotChain(readFiles); err != nil {
		return nil, err
	}
	if err := checkSnapshotNotRemoved(rb.replica, id); err != nil {
		return nil, err
	}
	rb.readFiles.Store(&readFiles)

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
