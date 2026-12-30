package sync

import (
	"sort"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	replicaClient "github.com/longhorn/longhorn-engine/pkg/replica/client"
	"github.com/longhorn/longhorn-engine/pkg/types"
)

// foldTargetOnlySnapshots replays on the replica to rebuild (toClient) the snapshot purges that the healthy replicas did  while it was away,
// instead of letting the rebuild delete its disks and send the data again (longhorn/longhorn#11113).
// See types.GetFoldableExtraSnapshots for the snapshots that are folded.
//
// It is best effort: a disk that is not folded is deleted and synced as before, so a failure that is known to have left the sync agent idle is only logged.
// A failure whose outcome is unknown (see foldDisks) is returned, because the fold may still be running and the rebuild must not delete or sync the disk it is writing.
// It runs before the controller prepares the rebuild, so it does not hold the controller lock while the data is written.
func (t *Task) foldTargetOnlySnapshots(toClient *replicaClient.ReplicaClient, fromAddressMap map[string]bool, localSync *types.FileLocalSync, grpcTimeoutSeconds int64) error {
	// The local file sync copies every listed snapshot in full without comparing it with the file of the replica to
	// rebuild, so the data written by a fold would be written again by the copy.
	if localSync != nil {
		return nil
	}

	log := logrus.WithField("volume", t.client.VolumeName)

	fromAddresses := make([]string, 0, len(fromAddressMap))
	for address := range fromAddressMap {
		fromAddresses = append(fromAddresses, address)
	}
	sort.Strings(fromAddresses)
	if len(fromAddresses) == 0 {
		return nil
	}

	// All RW replicas have the same chain, so one of them is enough.
	fromClient, err := replicaClient.NewReplicaClient(fromAddresses[0], t.client.VolumeName, "")
	if err != nil {
		log.WithError(err).Warnf("Failed to get replica client of %v to check the disks to fold", fromAddresses[0])
		return nil
	}
	defer func() {
		if errClose := fromClient.Close(); errClose != nil {
			log.WithError(errClose).Warnf("Failed to close replica client of %v", fromAddresses[0])
		}
	}()

	fromSourceSnaps, err := getSnapshotDisks(fromClient)
	if err != nil {
		log.WithError(err).Warnf("Failed to get the snapshots of replica %v to check the snapshots to fold", fromAddresses[0])
		return nil
	}
	toTargetSnaps, err := getSnapshotDisks(toClient)
	if err != nil {
		log.WithError(err).Warn("Failed to get the snapshots of the replica to rebuild to check the snapshots to fold")
		return nil
	}

	return foldSnaps(log, toClient, types.GetFoldableExtraSnapshots(fromSourceSnaps, toTargetSnaps), grpcTimeoutSeconds)
}

// localSnapshotRemover removes a snapshot of a replica by folding it into its child.
type localSnapshotRemover interface {
	SnapshotRemoveLocal(name string, grpcTimeoutSeconds int64) error
}

// foldSnaps folds the snapshots in order. It stops at the first failure.
//
// It returns nil when the snapshots are folded, or when a failure left nothing running on the replica,
// so the caller can fall back to deleting the extra snapshots: the replica does not know the RPC (older engine image),
// or the sync agent started the removal and ended it with an error (codes.Aborted, which only the sync agent sends).
// Any other failure does not tell if the fold is still running on the sync agent, which keeps going after the caller gave up:
// a deadline, a lost connection, a busy sync agent, and also codes.Unknown, which the gRPC transport reports for a stream reset that it cannot map.
// It is returned, so the rebuild fails and is retried later instead of deleting the snapshot that the fold is writing;
// the retry is refused by the sync agent until the fold ends.
func foldSnaps(log *logrus.Entry, remover localSnapshotRemover, names []string, grpcTimeoutSeconds int64) error {
	for _, name := range names {
		err := remover.SnapshotRemoveLocal(name, grpcTimeoutSeconds)
		if err == nil {
			log.Infof("Folded the extra snapshot %v of the replica to rebuild into its child instead of deleting it", name)
			continue
		}

		switch status.Code(err) {
		case codes.Unimplemented:
			log.Info("The replica to rebuild does not support removing a snapshot locally, the extra snapshots will be deleted")
			return nil
		case codes.Aborted:
			log.WithError(err).Warnf("Failed to fold the extra snapshot %v of the replica to rebuild, the extra snapshots will be deleted", name)
			return nil
		default:
			return errors.Wrapf(err, "cannot tell if the fold of the extra snapshot %v of the replica to rebuild is still running, "+
				"not deleting it", name)
		}
	}
	return nil
}

// getSnapshotDisks returns the snapshot disks info of a replica, without the volume head and the backing file.
// The backing file is below the oldest snapshot and is never folded, so the fold of a volume with a backing image is the same as the fold of any other volume.
func getSnapshotDisks(client *replicaClient.ReplicaClient) (map[string]types.DiskInfo, error) {
	rep, err := client.GetReplica()
	if err != nil {
		return nil, err
	}

	disks := map[string]types.DiskInfo{}
	if len(rep.Chain) == 0 {
		return disks, nil
	}
	head := rep.Chain[0]
	for name, info := range rep.Disks {
		if name == head || name == rep.BackingFile {
			continue
		}
		disks[name] = info
	}
	return disks, nil
}
