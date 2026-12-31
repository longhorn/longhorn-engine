package controller

import (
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
