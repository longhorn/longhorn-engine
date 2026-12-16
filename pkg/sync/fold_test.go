package sync

import (
	"context"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/longhorn/types/pkg/generated/enginerpc"

	replicaClient "github.com/longhorn/longhorn-engine/pkg/replica/client"
	"github.com/longhorn/longhorn-engine/pkg/sync/rpc"
	"github.com/longhorn/longhorn-engine/pkg/types"
)

// TestFoldTargetOnlyDisksSkippedForLocalSync checks that nothing is folded when the files are synced locally: the local
// sync copies every listed snapshot in full without comparing it, so a fold would only add writes. The task has no
// controller client, so the function would panic if it went on to look at the disks.
func TestFoldTargetOnlyDisksSkippedForLocalSync(t *testing.T) {
	task := &Task{}
	if err := task.foldTargetOnlySnapshots(nil, map[string]bool{"tcp://127.0.0.1:1": true}, &types.FileLocalSync{}, 0); err != nil {
		t.Fatalf("a skipped fold must not return an error, got %v", err)
	}
}

type fakeRemover struct {
	errs  map[string]error
	calls []string
}

func (f *fakeRemover) SnapshotRemoveLocal(name string, _ int64) error {
	f.calls = append(f.calls, name)
	return f.errs[name]
}

// TestFoldDisks covers the outcomes of a fold that the rebuild must tell apart. The sync agent keeps folding after the
// caller gave up (a deadline or a lost connection), so deleting the extra disk then would race with the fold, and the
// rebuild has to fail instead. When the sync agent ended the fold, or never knew it, deleting the disk is safe.
func TestFoldDisks(t *testing.T) {
	wrap := func(err error) error { return errors.Wrap(err, "failed to remove snapshot locally") }

	tests := []struct {
		name      string
		errs      map[string]error
		wantErr   bool
		wantCalls []string
	}{
		{name: "all disks are folded in order", wantCalls: []string{"a", "b", "c"}},
		{
			name:      "an older replica without the RPC falls back to deleting the disks",
			errs:      map[string]error{"a": wrap(status.Error(codes.Unimplemented, "unknown method"))},
			wantCalls: []string{"a"},
		},
		{
			name:      "a fold that the sync agent started and ended with an error falls back, nothing is running",
			errs:      map[string]error{"a": wrap(status.Error(codes.Aborted, "cannot coalesce"))},
			wantCalls: []string{"a"},
		},
		{
			// The gRPC transport reports a stream reset that it cannot map as Unknown, with no answer of the sync agent.
			name:      "an unknown code, as of a transport reset, does not say that the fold has stopped",
			errs:      map[string]error{"a": wrap(status.Error(codes.Unknown, "stream reset"))},
			wantErr:   true,
			wantCalls: []string{"a"},
		},
		{
			name:      "a deadline does not say that the fold has stopped",
			errs:      map[string]error{"a": wrap(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))},
			wantErr:   true,
			wantCalls: []string{"a"},
		},
		{
			name:      "a lost connection does not say that the fold has stopped",
			errs:      map[string]error{"a": wrap(status.Error(codes.Unavailable, "connection reset by peer"))},
			wantErr:   true,
			wantCalls: []string{"a"},
		},
		{
			name:      "a sync agent that is already purging may be writing the disk",
			errs:      map[string]error{"a": wrap(status.Error(codes.FailedPrecondition, "replica is already purging snapshots"))},
			wantErr:   true,
			wantCalls: []string{"a"},
		},
		{
			name:      "a failure of a later disk stops the fold of the next ones",
			errs:      map[string]error{"b": wrap(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))},
			wantErr:   true,
			wantCalls: []string{"a", "b"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			remover := &fakeRemover{errs: tc.errs}

			err := foldSnaps(logrus.WithField("test", tc.name), remover, []string{"a", "b", "c"}, 0)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want error: %v", err, tc.wantErr)
			}
			if !reflect.DeepEqual(remover.calls, tc.wantCalls) {
				t.Fatalf("folded %v, want %v", remover.calls, tc.wantCalls)
			}
		})
	}
}

// blockingReplica is a replica service whose DiskMarkAsRemoved, the first step of a fold, waits until it is released.
type blockingReplica struct {
	enginerpc.UnimplementedReplicaServiceServer
	release chan struct{}
}

func (r *blockingReplica) DiskMarkAsRemoved(ctx context.Context, _ *enginerpc.DiskMarkAsRemovedRequest) (*enginerpc.DiskMarkAsRemovedResponse, error) {
	select {
	case <-r.release:
	case <-ctx.Done():
	}
	return nil, errors.New("fold stopped by the test")
}

// TestFoldDisksAfterDeadlineWhileFoldKeepsRunning holds a fold on a real sync agent past the client deadline. The
// caller must get an error and must not be told to delete the disk (that would race with the fold, which keeps going
// after the caller gave up), a retry must be refused while the fold runs, and only after it ended may the rebuild
// fall back to deleting the disk.
func TestFoldDisksAfterDeadlineWhileFoldKeepsRunning(t *testing.T) {
	const volume, instance = "volume", "instance"

	replicaListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	blocking := &blockingReplica{release: make(chan struct{})}
	replicaServer := grpc.NewServer()
	enginerpc.RegisterReplicaServiceServer(replicaServer, blocking)
	go func() { _ = replicaServer.Serve(replicaListener) }()
	t.Cleanup(replicaServer.Stop)

	syncAgentListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	syncAgentServer := rpc.NewSyncAgentServer(context.Background(), 10000, 10010, replicaListener.Addr().String(), volume, instance)
	go func() { _ = syncAgentServer.Serve(syncAgentListener) }()
	t.Cleanup(syncAgentServer.Stop)

	client, err := replicaClient.NewReplicaClient(replicaAddress(syncAgentListener), volume, instance)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	log := logrus.WithField("test", t.Name())

	// The deadline of one second ends while the fold still waits for the replica.
	if err := foldSnaps(log, client, []string{"volume-snap-000.img"}, 1); err == nil {
		t.Fatal("a deadline during the fold must be returned, so the rebuild does not delete the disk that is being folded")
	}
	purgeStatus, err := client.SnapshotPurgeStatus()
	if err != nil {
		t.Fatal(err)
	}
	if !purgeStatus.IsPurging {
		t.Fatal("the fold must still be running on the sync agent after the caller gave up")
	}

	// A retry while the fold runs is refused and must not fall back to deleting the disk either.
	if err := foldSnaps(log, client, []string{"volume-snap-000.img"}, 1); err == nil {
		t.Fatal("a retry while the fold is still running must be returned")
	}

	// Once the fold ended with an error, the sync agent is idle and the rebuild may delete the disk.
	close(blocking.release)
	deadline := time.Now().Add(10 * time.Second)
	for {
		purgeStatus, err = client.SnapshotPurgeStatus()
		if err != nil {
			t.Fatal(err)
		}
		if !purgeStatus.IsPurging {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the fold did not end")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if purgeStatus.State != string(types.ProcessStateError) || purgeStatus.Error == "" {
		t.Fatalf("the purge status of the ended fold is state %q error %q, want the state error and a message", purgeStatus.State, purgeStatus.Error)
	}
	if err := foldSnaps(log, client, []string{"volume-snap-000.img"}, 1); err != nil {
		t.Fatalf("after the fold ended with an error the rebuild may fall back to deleting the disk, got %v", err)
	}
}

// unknownSyncAgent answers SnapshotRemoveLocal with a plain error, which gRPC sends as codes.Unknown, as it does for a
// transport failure that it cannot map.
type unknownSyncAgent struct {
	enginerpc.UnimplementedSyncAgentServiceServer
}

func (unknownSyncAgent) SnapshotRemoveLocal(context.Context, *enginerpc.SnapshotRemoveLocalRequest) (*emptypb.Empty, error) {
	return nil, errors.New("an answer that does not come from the removal")
}

// TestFoldDisksFailsClosedOnUnknownCode runs the Unknown case through a real gRPC connection, apart from the case of a
// removal that the sync agent started and ended with an error (the live test above, which gets codes.Aborted).
func TestFoldDisksFailsClosedOnUnknownCode(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	enginerpc.RegisterSyncAgentServiceServer(server, unknownSyncAgent{})
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)

	client, err := replicaClient.NewReplicaClient(replicaAddress(l), "volume", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if err := foldSnaps(logrus.WithField("test", t.Name()), client, []string{"volume-snap-000.img"}, 1); err == nil {
		t.Fatal("an answer with the code Unknown must be returned, so the rebuild does not delete the disk")
	}
}
