package iscsidev

import (
	"fmt"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	lhnet "github.com/longhorn/go-common-libs/net"
	lhns "github.com/longhorn/go-common-libs/ns"
	lhtypes "github.com/longhorn/go-common-libs/types"

	"github.com/longhorn/go-iscsi-helper/iscsi"
	"github.com/longhorn/go-iscsi-helper/types"
	"github.com/longhorn/go-iscsi-helper/util"
)

var (
	LockFile    = "/var/run/longhorn-iscsi.lock"
	LockTimeout = 120 * time.Second

	TargetLunID = 1

	RetryCounts           = 5
	RetryIntervalSCSI     = 3 * time.Second
	RetryIntervalTargetID = 500 * time.Millisecond
)

type ScsiDeviceParameters struct {
	ScsiTimeout int64
}

type IscsiDeviceParameters struct {
	IscsiAbortTimeout int64
}

// DeviceOptions configures a new iSCSI attachment. An empty IPFamily means no
// preference. A volume that is already attached keeps its portal.
type DeviceOptions struct {
	IPFamily lhnet.IPFamily
}

type Device struct {
	Target       string
	KernelDevice *lhtypes.BlockDeviceInfo

	ScsiDeviceParameters
	IscsiDeviceParameters

	BackingFile string
	BSType      string
	BSOpts      string

	options DeviceOptions

	targetID int

	nsexec *lhns.Executor
}

// NewDevice creates a device with no IP family preference.
//
// Deprecated: use NewDeviceWithOptions.
func NewDevice(name, backingFile, bsType, bsOpts string, scsiTimeout, iscsiAbortTimeout int64) (*Device, error) {
	return NewDeviceWithOptions(name, backingFile, bsType, bsOpts, scsiTimeout, iscsiAbortTimeout, DeviceOptions{})
}

// NewDeviceWithOptions creates a device with an explicit attachment policy.
// It rejects an invalid IP family.
func NewDeviceWithOptions(name, backingFile, bsType, bsOpts string, scsiTimeout, iscsiAbortTimeout int64, options DeviceOptions) (*Device, error) {
	family, err := lhnet.ParseIPFamily(string(options.IPFamily))
	if err != nil {
		return nil, err
	}
	options.IPFamily = family

	namespaces := []lhtypes.Namespace{lhtypes.NamespaceMnt, lhtypes.NamespaceNet}
	nsexec, err := lhns.NewNamespaceExecutor(util.ISCSIdProcess, lhtypes.HostProcDirectory, namespaces)
	if err != nil {
		return nil, err
	}

	dev := &Device{
		Target: GetTargetName(name),
		ScsiDeviceParameters: ScsiDeviceParameters{
			ScsiTimeout: scsiTimeout,
		},
		IscsiDeviceParameters: IscsiDeviceParameters{
			IscsiAbortTimeout: iscsiAbortTimeout,
		},
		BackingFile: backingFile,
		BSType:      bsType,
		BSOpts:      bsOpts,
		nsexec:      nsexec,
		options:     options,
	}
	return dev, nil
}

func Volume2ISCSIName(name string) string {
	return strings.ReplaceAll(name, "_", ":")
}

func GetTargetName(volumeName string) string {
	return "iqn.2019-10.io.longhorn:" + Volume2ISCSIName(volumeName)
}

func (dev *Device) ReloadTargetID() error {
	tid, err := iscsi.GetTargetTid(dev.Target)
	if err != nil {
		return err
	}
	dev.targetID = tid
	return nil
}

func (dev *Device) CreateTarget() (err error) {
	// Start tgtd daemon if it's not already running
	if err := iscsi.StartDaemon(false); err != nil {
		return err
	}

	tid := 0
	for i := 0; i < RetryCounts; i++ {
		if tid, err = iscsi.FindNextAvailableTargetID(); err != nil {
			return err
		}
		logrus.Infof("go-iscsi-helper: found available target id %v", tid)
		err = iscsi.CreateTarget(tid, dev.Target)
		if err == nil {
			dev.targetID = tid
			break
		}
		logrus.Infof("go-iscsi-helper: failed to use target id %v, retrying with a new target ID: err %v", tid, err)
		time.Sleep(RetryIntervalTargetID)
		continue
	}
	if err != nil {
		return err
	}

	if err := iscsi.AddLun(dev.targetID, TargetLunID, dev.BackingFile, dev.BSType, dev.BSOpts); err != nil {
		return err
	}
	// Cannot modify the parameters for the LUNs during the adding stage
	if err := iscsi.SetLunThinProvisioning(dev.targetID, TargetLunID); err != nil {
		return err
	}
	// Longhorn reads and writes data with direct io rather than buffer io, so
	// the write cache is actually disabled in the implementation.
	// Explicitly disable the write cache for meeting the SCSI specification.
	if err := iscsi.DisableWriteCache(dev.targetID, TargetLunID); err != nil {
		return err
	}
	if err := iscsi.BindInitiator(dev.targetID, "ALL"); err != nil {
		return err
	}
	return nil
}

// StartInitator starts the initiator and waits for SCSI device discovery
// under the same file lock. Callers must release locks that prevent frontend I/O
// so scan READs from synchronous login and manual rescan can be served.
func (dev *Device) StartInitator() error {
	lock := lhns.NewLock(LockFile, LockTimeout)
	if err := lock.Lock(); err != nil {
		return errors.Wrap(err, "failed to lock")
	}
	defer lock.Unlock()

	localIP, err := dev.startInitiatorNoLock()
	if err != nil {
		return err
	}
	logrus.Infof("Logged in to target %v on portal %v (requested IP family %q)", dev.Target, localIP, dev.options.IPFamily)

	kernelDev, err := iscsi.ScanAndGetDevice(localIP, dev.Target, TargetLunID, dev.ScsiTimeout, dev.nsexec)
	if err != nil {
		return err
	}
	dev.KernelDevice = kernelDev

	return nil
}

// startInitiatorNoLock requires LockFile to keep discovery, configuration, and
// login serialized with other initiator operations on the node. It returns the
// local IP of the portal that it logged in to.
func (dev *Device) startInitiatorNoLock() (string, error) {
	if err := iscsi.CheckForInitiatorExistence(dev.nsexec); err != nil {
		return "", err
	}

	localIP, err := util.GetIPToHostByFamily(dev.options.IPFamily)
	if err != nil {
		return "", err
	}

	// Setup initiator
	for i := 0; i < RetryCounts; i++ {
		err := iscsi.DiscoverTarget(localIP, dev.Target, dev.nsexec)
		if iscsi.IsTargetDiscovered(localIP, dev.Target, dev.nsexec) {
			break
		}

		logrus.WithError(err).Warnf("Failed to discover")
		// This is a trick to recover from the case. Remove the
		// empty entries in /etc/iscsi/nodes/<target_name>. If one of the entry
		// is empty it will triggered the issue.
		if err := iscsi.CleanupScsiNodes(dev.Target); err != nil {
			logrus.WithError(err).Warnf("Failed to clean up nodes for %v", dev.Target)
		} else {
			logrus.Warnf("Nodes cleaned up for %v", dev.Target)
		}

		time.Sleep(RetryIntervalSCSI)
	}
	if err := iscsi.UpdateIscsiDeviceAbortTimeout(dev.Target, dev.IscsiAbortTimeout, dev.nsexec); err != nil {
		return "", err
	}
	if err := iscsi.LoginTarget(localIP, dev.Target, dev.nsexec); err != nil {
		return "", err
	}
	return localIP, nil
}

// ReloadInitiator does nothing for the iSCSI initiator/target except for
// updating the timeout. It is mainly responsible for initializing the struct
// field `dev.KernelDevice`.
func (dev *Device) ReloadInitiator() error {
	lock := lhns.NewLock(LockFile, LockTimeout)
	if err := lock.Lock(); err != nil {
		return errors.Wrap(err, "failed to lock")
	}
	defer lock.Unlock()

	if err := iscsi.CheckForInitiatorExistence(dev.nsexec); err != nil {
		return err
	}

	// Reuse the portal of the existing session instead of selecting a new one.
	// On a live upgrade, the new engine takes over an attached volume without
	// logging in again, and the kernel device is looked up by portal below. If
	// the current selection policy picks a different address, for example IPv6
	// for a volume attached through IPv4 by an older engine, discovery adds a
	// second portal and the attached device is not found. A target without a
	// single identifiable session portal uses the current selection policy.
	localIP, err := dev.getInitiatorIP()
	if err != nil {
		return err
	}

	if err := iscsi.DiscoverTarget(localIP, dev.Target, dev.nsexec); err != nil {
		return err
	}

	if !iscsi.IsTargetDiscovered(localIP, dev.Target, dev.nsexec) {
		return fmt.Errorf("failed to discover target %v for the initiator", dev.Target)
	}

	if err := iscsi.UpdateIscsiDeviceAbortTimeout(dev.Target, dev.IscsiAbortTimeout, dev.nsexec); err != nil {
		return err
	}
	if dev.KernelDevice, err = iscsi.GetDevice(localIP, dev.Target, TargetLunID, dev.nsexec); err != nil {
		return err
	}

	return iscsi.UpdateScsiDeviceTimeout(dev.KernelDevice.Name, dev.ScsiTimeout, dev.nsexec)
}

func (dev *Device) StopInitiator() error {
	lock := lhns.NewLock(LockFile, LockTimeout)
	if err := lock.Lock(); err != nil {
		return errors.Wrap(err, "failed to lock")
	}
	defer lock.Unlock()

	if err := LogoutTarget(dev.Target, dev.nsexec); err != nil {
		return errors.Wrapf(err, "failed to logout target")
	}
	return nil
}

func (dev *Device) RefreshInitiator() error {
	lock := lhns.NewLock(LockFile, LockTimeout)
	if err := lock.Lock(); err != nil {
		return errors.Wrap(err, "failed to lock")
	}
	defer lock.Unlock()

	if err := iscsi.CheckForInitiatorExistence(dev.nsexec); err != nil {
		return err
	}

	ip, err := dev.getInitiatorIP()
	if err != nil {
		return err
	}

	return iscsi.RescanTarget(ip, dev.Target, dev.nsexec)
}

// getInitiatorIP returns the portal IP the attached volume already uses, or a
// new one if that cannot be found.
func (dev *Device) getInitiatorIP() (string, error) {
	sessionPortalIP := func(target string) (string, error) {
		return iscsi.GetTargetSessionIP(target, dev.nsexec)
	}
	newPortalIP := func() (string, error) {
		return util.GetIPToHostByFamily(dev.options.IPFamily)
	}
	return getInitiatorIP(dev.Target, sessionPortalIP, newPortalIP)
}

func getInitiatorIP(target string, sessionIP func(string) (string, error), newAttachmentPortalIP func() (string, error)) (string, error) {
	ip, err := sessionIP(target)
	if err == nil && ip != "" {
		return ip, nil
	}
	fallbackIP, fallbackErr := newAttachmentPortalIP()
	if err != nil {
		logrus.WithError(err).Warnf("Cannot determine the session portal of target %v, using %v instead", target, fallbackIP)
	}
	return fallbackIP, fallbackErr
}

func LogoutTarget(target string, nsexec *lhns.Executor) error {
	if err := iscsi.CheckForInitiatorExistence(nsexec); err != nil {
		return err
	}
	if iscsi.IsTargetLoggedIn("", target, nsexec) {
		var err error
		loggingOut := false

		logrus.Infof("Shutting down iSCSI device for target %v", target)
		for i := 0; i < RetryCounts; i++ {
			// New IP may be different from the IP in the previous record.
			// https://github.com/longhorn/longhorn/issues/1920
			err = iscsi.LogoutTarget("", target, nsexec)
			// Ignore Not Found error
			if err == nil || strings.Contains(err.Error(), "exit status 21") {
				err = nil
				break
			}
			// The timeout for response may return in the future,
			// check session to know if it's logged out or not
			if strings.Contains(err.Error(), "Timeout executing: ") {
				loggingOut = true
				break
			}
			time.Sleep(RetryIntervalSCSI)
		}
		// Wait for device to logout
		if loggingOut {
			logrus.Infof("Logging out iSCSI device timeout, waiting for logout complete")
			for i := 0; i < RetryCounts; i++ {
				if !iscsi.IsTargetLoggedIn("", target, nsexec) {
					err = nil
					break
				}
				time.Sleep(RetryIntervalSCSI)
			}
		}
		if err != nil {
			return errors.Wrapf(err, "failed to logout target")
		}
		/*
		 * Immediately delete target after logout may result in error:
		 *
		 * "Could not execute operation on all records: encountered
		 * iSCSI database failure" in iscsiadm
		 *
		 * This happens especially there are other iscsiadm db
		 * operations go on at the same time.
		 * Retry to workaround this issue. Also treat "exit status
		 * 21"(no record found) as valid result
		 */
		for i := 0; i < RetryCounts; i++ {
			if !iscsi.IsTargetDiscovered("", target, nsexec) {
				err = nil
				break
			}

			err = iscsi.DeleteDiscoveredTarget("", target, nsexec)
			// Ignore Not Found error
			if err == nil || strings.Contains(err.Error(), "exit status 21") {
				err = nil
				break
			}
			time.Sleep(RetryIntervalSCSI)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (dev *Device) DeleteTarget() error {
	if tid, err := iscsi.GetTargetTid(dev.Target); err == nil && tid != -1 {
		if tid != dev.targetID && dev.targetID != 0 {
			logrus.Errorf("BUG: Invalid TID %v found for %v, was %v", tid, dev.Target, dev.targetID)
		}

		logrus.Infof("Shutting down iSCSI target %v", dev.Target)

		// UnbindInitiator can return tgtadmSuccess, tgtadmAclNoexist or tgtadmNoTarget
		// Target is deleted in the last step, so tgtadmNoTarget error should not occur here.
		// Just ignore tgtadmAclNoexist and continue working on the remaining tasks.
		if err := iscsi.UnbindInitiator(tid, "ALL"); err != nil {
			if !strings.Contains(err.Error(), types.TgtadmAclNoexist) {
				return err
			}
			logrus.WithError(err).Warnf("failed to unbind initiator target id %v", tid)
		}

		sessionConnectionsMap, err := iscsi.GetTargetConnections(tid)
		if err != nil {
			return err
		}
		for sid, cidList := range sessionConnectionsMap {
			for _, cid := range cidList {
				if err := iscsi.CloseConnection(tid, sid, cid); err != nil {
					return err
				}
			}
		}

		// All connections closed, and it is possible for tgtd to have stale LUNs if tgtd crashed before.
		// Try to delete LUN here and continue on target deletion if tgtd thinks the LUN still active.
		if err := iscsi.DeleteLun(tid, TargetLunID); err != nil {
			if strings.Contains(err.Error(), types.TgtadmLunActive) {
				logrus.WithError(err).Warnf("LUN %d still active, continuing with target deletion", TargetLunID)
			} else {
				return err
			}
		}

		if err := iscsi.DeleteTarget(tid); err != nil {
			return err
		}
	}
	return nil
}

func (dev *Device) UpdateScsiBackingStore(bsType, bsOpts string) error {
	dev.BSType = bsType
	dev.BSOpts = bsOpts
	return nil
}

func (dev *Device) ExpandTarget(size int64) error {
	return iscsi.ExpandLun(dev.targetID, TargetLunID, size)
}
