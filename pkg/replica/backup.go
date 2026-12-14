package replica

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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
	// readFiles holds the files of snapshotChain that the blocks of the last
	// CompareSnapshot read. ReadSnapshot checks these files, or every file of
	// snapshotChain before the first CompareSnapshot.
	readFiles atomic.Pointer[[]snapshotChainFile]
}

// snapshotChainFile is the baseline of one snapshot file of the backup chain
// (longhorn/longhorn#14724): the descriptor that the backup reads, with its
// mtime and ctime.
type snapshotChainFile struct {
	index byte
	path  string
	file  types.DiffDisk
	dev   uint64
	inode uint64
	mtime unix.Timespec
	ctime unix.Timespec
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
		chain = append(chain, snapshotChainFile{index: byte(i), path: filePath, file: r.volume.files[i],
			dev: st.Dev, inode: st.Ino, mtime: st.Mtim, ctime: st.Ctim})
	}
	return chain, nil
}

// checkSnapshotChain returns an error when a file of chain has another mtime
// or another ctime than in the baseline. It reports a changed mtime first,
// because a data change shows there; the ctime also changes when a purge
// removes a name of the file.
func checkSnapshotChain(chain []snapshotChainFile) error {
	stats := make([]unix.Stat_t, len(chain))
	for i, f := range chain {
		if err := unix.Fstat(int(f.file.Fd()), &stats[i]); err != nil {
			return errors.Wrapf(err, "failed to check snapshot file %v of the backup chain", f.path)
		}
	}
	for i, f := range chain {
		if stats[i].Mtim != f.mtime {
			return snapshotChainChangedError(f.path, "mtime", f.mtime, stats[i].Mtim)
		}
	}
	for i, f := range chain {
		if stats[i].Ctim != f.ctime {
			return snapshotChainChangedError(f.path, "ctime", f.ctime, stats[i].Ctim)
		}
	}
	return nil
}

func snapshotChainChangedError(path, field string, from, to unix.Timespec) error {
	return fmt.Errorf("snapshot file %v of the backup chain changed during the backup (the %v changed from %v to %v); "+
		"a snapshot deletion, purge, or trim during the backup is the possible cause, run the backup again",
		path, field, formatTimespec(from), formatTimespec(to))
}

func formatTimespec(ts unix.Timespec) string {
	return time.Unix(ts.Unix()).UTC().Format(time.RFC3339Nano)
}

// pinReadFiles returns the files of chain that the mapped blocks read, and
// sets each sector of a mapped block that has no data to index 1 in the
// location map. Index 1 is the backing file or the oldest snapshot, where
// diffDisk.lookup resolves such a sector now. In the location map,
// nilFileIndex means that the location is not known yet, so lookup searches
// every file again at read time. After Preload, it means that no file had
// data, and a new search can read data that a purge wrote into a file that is
// not in the result.
func pinReadFiles(volume *diffDisk, mappings *btypes.Mappings, chain []snapshotChainFile) []snapshotChainFile {
	read := map[byte]bool{}
	for _, m := range mappings.Mappings {
		last := min((m.Offset+m.Size+volume.sectorSize-1)/volume.sectorSize, int64(len(volume.location)))
		for sector := m.Offset / volume.sectorSize; sector < last; sector++ {
			if volume.location[sector] == nilFileIndex {
				volume.location[sector] = backingFileIndex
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
//
// The baseline of recordSnapshotChain describes the files after the backup
// opened them, so it cannot show a change that occurred before that. A writer
// changes the data of a snapshot file only after it marks the snapshot as
// removed and saves the mark in the metadata file: a purge (coalesce or prune)
// and a trim (UnmapAt, which can also set the mark itself) all do this. For
// this reason, the mark is read again from the disk after the baseline, not
// taken from the metadata that NewReadOnly read before the baseline. When the
// snapshot is not marked as removed now, its data did not change before the
// baseline, and checkSnapshotChain checks it from then on.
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

// snapshotFileID is the device and the inode of a file.
type snapshotFileID struct {
	dev   uint64
	inode uint64
}

// recordSnapshotFileIDs returns the device and the inode of each snapshot
// file in dir, by file name.
func recordSnapshotFileIDs(dir string) (map[string]snapshotFileID, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to list the snapshot files in %v", dir)
	}
	ids := map[string]snapshotFileID{}
	for _, e := range entries {
		name := e.Name()
		if _, err := diskutil.GetSnapshotNameFromDiskName(name); err != nil {
			continue
		}
		var st unix.Stat_t
		err := unix.Stat(filepath.Join(dir, name), &st)
		if errors.Is(err, unix.ENOENT) {
			// A purge removed the file after the listing. A file of the
			// chain that is not in the result fails the identity check.
			continue
		}
		if err != nil {
			return nil, errors.Wrapf(err, "failed to get the status of snapshot file %v before the open", name)
		}
		ids[name] = snapshotFileID{dev: st.Dev, inode: st.Ino}
	}
	return ids, nil
}

// checkSnapshotFileIdentity returns an error when an opened file of chain is
// not the file that its name named before the open (before), or when the
// opened file of the backed-up snapshot, chain[0], is not the file that its
// name names now. A purge and a new snapshot with the same name during the
// open or before the baseline give an opened file with metadata that does not
// belong to it, so OpenSnapshot calls this check after the baseline and after
// the removed mark was read.
func checkSnapshotFileIdentity(chain []snapshotChainFile, before map[string]snapshotFileID) error {
	for _, f := range chain {
		id, ok := before[filepath.Base(f.path)]
		if !ok {
			return fmt.Errorf("cannot back up snapshot file %v: the file did not exist before the backup opened it, "+
				"so a purge can have changed the snapshot chain before the backup started", f.path)
		}
		if id.dev != f.dev || id.inode != f.inode {
			return fmt.Errorf("cannot back up snapshot file %v: the file changed while the backup opened it, "+
				"so a purge can have changed the snapshot chain before the backup started", f.path)
		}
	}

	x := chain[0]
	var now unix.Stat_t
	if err := unix.Stat(x.path, &now); err != nil {
		return errors.Wrapf(err, "failed to get the status of the path of snapshot file %v after the open", x.path)
	}
	if now.Dev != x.dev || now.Ino != x.inode {
		return fmt.Errorf("cannot back up snapshot file %v: the path names another file than the opened file, "+
			"so a purge can have changed the snapshot before the backup started", x.path)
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
	before, err := recordSnapshotFileIDs(dir)
	if err != nil {
		return err
	}
	// NewReadOnly creates a missing file of the chain, so a missing snapshot
	// file is refused before the open.
	if _, ok := before[id]; !ok {
		return fmt.Errorf("cannot back up snapshot file %v: the file does not exist", filepath.Join(dir, id))
	}
	r, err := NewReadOnly(context.Background(), dir, id, rb.backingFile)
	if err != nil {
		return err
	}

	chain, err := recordSnapshotChain(r)
	if err == nil {
		err = checkSnapshotNotRemoved(r, id)
	}
	if err == nil {
		err = checkSnapshotFileIdentity(chain, before)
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
	files := rb.snapshotChain
	if read := rb.readFiles.Load(); read != nil {
		files = *read
	}
	return checkSnapshotChain(files)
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

	// The location map comes from the files as they are now, so every file
	// of the chain is checked here, also for an empty delta.
	if err := checkSnapshotChain(chain); err != nil {
		return nil, err
	}
	readFiles := pinReadFiles(&rb.replica.volume, mappings, chain)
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
