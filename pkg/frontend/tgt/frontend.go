package tgt

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/longhorn/go-iscsi-helper/iscsidev"
	"github.com/longhorn/go-iscsi-helper/longhorndev"

	lhnet "github.com/longhorn/go-common-libs/net"

	"github.com/longhorn/longhorn-engine/pkg/frontend/socket"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"
)

const (
	DevPath = "/dev/longhorn/"

	DefaultTargetID = 1
)

type Tgt struct {
	s *socket.Socket

	isUp atomic.Bool
	// devLock protects the dev reference only, never a call on the device.
	// Endpoint() runs without the controller locks that serialize Init() and
	// Upgrade(), which replace the device.
	devLock                   sync.RWMutex
	dev                       longhorndev.DeviceService
	frontendName              string
	scsiTimeout               time.Duration
	iscsiAbortTimeout         time.Duration
	iscsiTargetRequestTimeout time.Duration
	deviceOptions             iscsidev.DeviceOptions
}

// New creates the tgt frontend. Init and Upgrade use the family for the new
// device.
func New(frontendName string, scsiTimeout, iscsiAbortTimeout, iscsiTargetRequestTimeout time.Duration, family lhnet.IPFamily) types.Frontend {
	s := socket.New()
	t := &Tgt{
		s:                         s,
		frontendName:              frontendName,
		scsiTimeout:               scsiTimeout,
		iscsiAbortTimeout:         iscsiAbortTimeout,
		iscsiTargetRequestTimeout: iscsiTargetRequestTimeout,
		deviceOptions:             iscsidev.DeviceOptions{IPFamily: family},
	}
	t.isUp.Store(false)
	return t
}

func (t *Tgt) getDevice() longhorndev.DeviceService {
	t.devLock.RLock()
	defer t.devLock.RUnlock()
	return t.dev
}

func (t *Tgt) setDevice(dev longhorndev.DeviceService) {
	t.devLock.Lock()
	defer t.devLock.Unlock()
	t.dev = dev
}

func (t *Tgt) FrontendName() string {
	return t.frontendName
}

func (t *Tgt) Init(name string, size, sectorSize int64) error {
	if err := t.s.Init(name, size, sectorSize); err != nil {
		return err
	}

	dev, err := t.newDevice(name, size)
	if err != nil {
		return err
	}
	t.setDevice(dev)
	if err := dev.InitDevice(); err != nil {
		return err
	}

	t.isUp.Store(false)

	return nil
}

func (t *Tgt) Startup(rwu types.ReaderWriterUnmapperAt) error {
	if err := t.s.Startup(rwu); err != nil {
		return err
	}

	if err := t.getDevice().Start(); err != nil {
		return err
	}

	// The block frontend is not reported as up until the iSCSI device is
	// discovered and /dev/longhorn/<volume> is created.
	if t.frontendName != types.EngineFrontendBlockDev {
		t.isUp.Store(true)
	}

	return nil
}

func (t *Tgt) StartInitiatorAndWaitForDeviceReady() error {
	dev := t.getDevice()
	if dev == nil {
		return fmt.Errorf("cannot wait for frontend device readiness: device is not initialized")
	}
	if err := dev.StartInitiatorAndWaitForDeviceReady(); err != nil {
		return err
	}
	// Report the block frontend as up only after the deferred readiness wait
	// succeeds outside the controller lock.
	t.isUp.Store(true)
	return nil
}

func (t *Tgt) Shutdown() error {
	// If the engine is shutting down during a snapshot (in the preparation phase, before the snapshot operation obtains
	// a lock) we may have left a frozen filesystem. This is a good opportunity to unfreeze it.
	if err := util.UnfreezeFilesystemForDevice(t.Endpoint()); err != nil {
		logrus.WithError(err).Errorf("Failed to clean up frozen file system; will continue tgt shutdown")
	}

	if dev := t.getDevice(); dev != nil {
		if err := dev.Shutdown(); err != nil {
			return err
		}
	}
	if err := t.s.Shutdown(); err != nil {
		return err
	}
	t.isUp.Store(false)

	return nil
}

func (t *Tgt) State() types.State {
	if t.isUp.Load() {
		return types.StateUp
	}
	return types.StateDown
}

func (t *Tgt) Endpoint() string {
	if t.isUp.Load() {
		return t.getDevice().GetEndpoint()
	}
	return ""
}

func (t *Tgt) Upgrade(name string, size, sectorSize int64, rwu types.ReaderWriterUnmapperAt) error {
	dev, err := t.newDevice(name, size)
	if err != nil {
		return err
	}
	t.setDevice(dev)

	if err := dev.PrepareUpgrade(); err != nil {
		return err
	}

	if err := t.s.Init(name, size, sectorSize); err != nil {
		return err
	}
	if err := t.s.Startup(rwu); err != nil {
		return err
	}

	if err := dev.FinishUpgrade(); err != nil {
		return err
	}
	if t.frontendName != types.EngineFrontendBlockDev {
		t.isUp.Store(true)
	}
	logrus.Infof("engine: Finish upgrading for %v", name)

	return nil
}

// newDevice is shared by Init and Upgrade so neither loses attachment options.
func (t *Tgt) newDevice(name string, size int64) (longhorndev.DeviceService, error) {
	ldc := longhorndev.LonghornDeviceCreator{}
	return ldc.NewDeviceWithOptions(name, size, t.frontendName,
		int64(t.scsiTimeout.Seconds()),
		int64(t.iscsiAbortTimeout.Seconds()),
		int64(t.iscsiTargetRequestTimeout.Seconds()), t.deviceOptions)
}

func (t *Tgt) Expand(size int64) error {
	if dev := t.getDevice(); dev != nil {
		return dev.Expand(size)
	}
	return nil
}
