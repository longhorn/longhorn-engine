package controller

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/longhorn/longhorn-engine/pkg/types"
)

type snapshotLifecycleTestFrontend struct {
	types.Frontend
	endpoint func() string
	shutdown func() error
}

func (f *snapshotLifecycleTestFrontend) FrontendName() string {
	return types.EngineFrontendBlockDev
}

func (f *snapshotLifecycleTestFrontend) Endpoint() string {
	return f.endpoint()
}

func (f *snapshotLifecycleTestFrontend) Shutdown() error {
	return f.shutdown()
}

func TestSnapshotHoldsFrontendLifecycleLock(t *testing.T) {
	c := &Controller{backend: &replicator{}}
	called := false
	c.frontend = &snapshotLifecycleTestFrontend{
		endpoint: func() string {
			called = true
			// With no competing goroutines, TryLock proves whether Snapshot
			// owns the lifecycle lock at endpoint discovery.
			if c.frontendLifecycleLock.TryLock() {
				c.frontendLifecycleLock.Unlock()
				t.Error("snapshot inspected endpoint without frontend lifecycle lock")
			}
			return ""
		},
	}
	// An empty replicator fails preflight before any host sync or mount.
	if _, err := c.Snapshot("test", nil, true); err == nil {
		t.Fatal("expected snapshot preflight to reject empty replicator")
	}
	if !called {
		t.Fatal("snapshot did not inspect frontend endpoint")
	}
	if !c.frontendLifecycleLock.TryLock() {
		t.Fatal("snapshot did not release frontend lifecycle lock on error")
	}
	c.frontendLifecycleLock.Unlock()
}

func TestSnapshotWaitsForFrontendShutdown(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	endpointRead := make(chan struct{})
	c := &Controller{
		backend: &replicator{},
		frontend: &snapshotLifecycleTestFrontend{
			endpoint: func() string {
				close(endpointRead)
				return ""
			},
			shutdown: func() error {
				close(entered)
				<-release
				return nil
			},
		},
	}

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- c.ShutdownFrontend() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("frontend shutdown did not start")
	}

	snapshotDone := make(chan error, 1)
	go func() {
		_, err := c.Snapshot("test", nil, true)
		snapshotDone <- err
	}()
	select {
	case <-endpointRead:
		t.Error("snapshot inspected frontend endpoint during shutdown")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("frontend shutdown did not complete")
	}
	select {
	case err := <-snapshotDone:
		if err == nil {
			t.Fatal("expected snapshot preflight to reject empty replicator")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not complete after shutdown")
	}
	select {
	case <-endpointRead:
	default:
		t.Fatal("snapshot did not inspect frontend endpoint")
	}
}

type lifecycleSnapshotBackend struct {
	startupTestBackend
	snapshots int
}

func (*lifecycleSnapshotBackend) GetSnapshotCountAndSizeUsage() (int, int, int64, error) {
	return 0, 0, 0, nil
}

func (b *lifecycleSnapshotBackend) Snapshot(string, bool, string, map[string]string) error {
	b.snapshots++
	return nil
}

func newLifecycleSnapshotController() (*Controller, *lifecycleSnapshotBackend) {
	b := &lifecycleSnapshotBackend{}
	r := &replicator{}
	r.AddBackend("test", b, types.RW)
	return &Controller{
		backend: r, snapshotMaxCount: 10,
		replicas: []types.Replica{{Address: "test", Mode: types.RW}},
	}, b
}

func TestSnapshotHostSyncDoesNotHoldLifecycleLock(t *testing.T) {
	c, backend := newLifecycleSnapshotController()
	shutdownCalled := false
	c.frontend = &snapshotLifecycleTestFrontend{
		endpoint: func() string { return "" },
		shutdown: func() error { shutdownCalled = true; return nil },
	}
	called := false
	name, err := c.snapshot("test", nil, false, func() error {
		called = true
		// The synthetic sync must not own lifecycle coordination.
		if !c.frontendLifecycleLock.TryLock() {
			t.Error("host sync held frontend lifecycle lock")
			return nil
		}
		c.frontendLifecycleLock.Unlock()
		return c.ShutdownFrontend()
	})
	if err != nil || name != "test" || !called || !shutdownCalled || backend.snapshots != 1 {
		t.Errorf("unexpected result: name=%q err=%v sync=%v shutdown=%v snapshots=%d", name, err, called, shutdownCalled, backend.snapshots)
	}
}

func TestSnapshotRevalidatesEndpointAfterSync(t *testing.T) {
	c, backend := newLifecycleSnapshotController()
	endpoint := "/dev/synthetic-original"
	c.frontend = &snapshotLifecycleTestFrontend{endpoint: func() string { return endpoint }}
	_, err := c.snapshot("test", nil, false, func() error {
		endpoint = "/dev/synthetic-changed"
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "frontend changed") || backend.snapshots != 0 {
		t.Fatalf("expected stale endpoint rejection, err=%v snapshots=%d", err, backend.snapshots)
	}
}

func TestSnapshotSyncErrorRemainsBestEffort(t *testing.T) {
	c, backend := newLifecycleSnapshotController()
	name, err := c.snapshot("test", nil, false, func() error { return errors.New("mock sync failure") })
	if err != nil || name != "test" || backend.snapshots != 1 {
		t.Fatalf("expected successful snapshot after sync error, name=%q err=%v snapshots=%d", name, err, backend.snapshots)
	}
}

func TestShutdownFrontendReleasesControllerReadLock(t *testing.T) {
	c := &Controller{}
	called := false
	c.frontend = &snapshotLifecycleTestFrontend{
		shutdown: func() error {
			called = true
			if !c.TryLock() {
				return errors.New("shutdown callback could not acquire controller write lock")
			}
			c.Unlock()
			return nil
		},
	}
	if err := c.ShutdownFrontend(); err != nil || !called {
		t.Fatalf("shutdown did not release controller read lock: %v", err)
	}
}
