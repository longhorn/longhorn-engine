package cmd

import (
	"context"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/docker/go-units"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v3"

	lhnet "github.com/longhorn/go-common-libs/net"

	"github.com/longhorn/longhorn-engine/pkg/backend/dynamic"
	"github.com/longhorn/longhorn-engine/pkg/backend/file"
	"github.com/longhorn/longhorn-engine/pkg/backend/remote"
	"github.com/longhorn/longhorn-engine/pkg/controller"
	"github.com/longhorn/longhorn-engine/pkg/controller/client"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"

	controllerrpc "github.com/longhorn/longhorn-engine/pkg/controller/rpc"
)

func ControllerCmd() *cli.Command {
	return &cli.Command{
		Name: "controller",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "listen",
				Value: "localhost:9501",
			},
			&cli.StringFlag{
				Name:  "size",
				Usage: "Volume nominal size in bytes or human readable 42kb, 42mb, 42gb",
			},
			&cli.StringFlag{
				Name:  "current-size",
				Usage: "Volume current size in bytes or human readable 42kb, 42mb, 42gb",
			},
			&cli.StringFlag{
				Name:  "frontend",
				Value: "",
			},
			&cli.StringFlag{
				Name:  "ip-family",
				Usage: "IP family for new iSCSI attachments: ipv4, ipv6, or empty for the default",
			},
			&cli.StringSliceFlag{
				Name:  "enable-backend",
				Value: []string{"tcp"},
			},
			&cli.StringSliceFlag{
				Name: "replica",
			},
			&cli.BoolFlag{
				Name: "upgrade",
			},
			&cli.BoolFlag{
				Name:   "disableRevCounter",
				Hidden: false,
				Usage:  "To disable revision counter checking",
			},
			&cli.BoolFlag{
				Name:   "salvageRequested",
				Hidden: false,
				Usage:  "Start engine controller in a special mode only to get best replica candidate for salvage",
			},
			&cli.Int64Flag{
				Name:   "engine-replica-timeout",
				Hidden: false,
				Value:  int64(controller.DefaultEngineReplicaTimeout.Seconds()),
				Usage:  "In seconds. Timeout between engine and replica(s)",
			},
			&cli.StringFlag{
				Name:  "data-server-protocol",
				Value: "tcp",
				Usage: "Specify the data-server protocol. Available options are \"tcp\" and \"unix\"",
			},
			&cli.BoolFlag{
				Name:   "unmap-mark-snap-chain-removed",
				Hidden: false,
				Usage:  "To enable marking snapshot chain as removed during unmap",
			},
			&cli.IntFlag{
				Name:     "file-sync-http-client-timeout",
				Required: false,
				Value:    5,
				Usage:    "HTTP client timeout for replica file sync server",
			},
			&cli.IntFlag{
				Name:  "snapshot-max-count",
				Value: types.MaximumTotalSnapshotCount,
				Usage: "Maximum number of snapshots to keep",
			},
			&cli.StringFlag{
				Name:  "snapshot-max-size",
				Usage: "Maximum total snapshot size in bytes or human readable 42kb, 42mb, 42gb",
			},
			&cli.IntFlag{
				Name:  "rebuild-sync-concurrent-limit",
				Value: types.DefaultRebuildSyncConcurrentLimit,
				Usage: "Maximum number of concurrent syncing files for one rebuilding",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			if err := startController(c); err != nil {
				logrus.WithError(err).Fatalf("Error running controller command")
				return err
			}
			return nil
		},
	}
}

func startController(c *cli.Command) error {
	if c.NArg() == 0 {
		return errors.New("volume name is required")
	}
	volumeName := c.Args().Slice()[0]
	// The global "--volume-name" flag is ignored here. It is redundant with the above required positional argument.

	if !util.ValidVolumeName(volumeName) {
		return errors.New("invalid target name")
	}

	listen := c.String("listen")
	backends := c.StringSlice("enable-backend")
	replicas := c.StringSlice("replica")
	frontendName := c.String("frontend")
	isUpgrade := c.Bool("upgrade")
	disableRevCounter := c.Bool("disableRevCounter")
	salvageRequested := c.Bool("salvageRequested")
	unmapMarkSnapChainRemoved := c.Bool("unmap-mark-snap-chain-removed")
	dataServerProtocol := c.String("data-server-protocol")
	fileSyncHTTPClientTimeout := c.Int("file-sync-http-client-timeout")
	engineInstanceName := c.String("engine-instance-name")

	ipFamily, err := lhnet.ParseIPFamily(c.String("ip-family"))
	if err != nil {
		return errors.Wrap(err, "invalid --ip-family")
	}

	size := c.String("size")
	if size == "" {
		return errors.New("size is required")
	}
	volumeSize, err := units.RAMInBytes(size)
	if err != nil {
		return err
	}

	size = c.String("current-size")
	if size == "" {
		return errors.New("current-size is required")
	}
	volumeCurrentSize, err := units.RAMInBytes(size)
	if err != nil {
		return err
	}

	timeout := c.Int64("engine-replica-timeout")
	engineReplicaTimeoutShort := time.Duration(timeout) * time.Second
	engineReplicaTimeoutShort = controller.DetermineEngineReplicaTimeout(engineReplicaTimeoutShort)
	// In https://github.com/longhorn/longhorn/issues/8711 we decided to allow the last replica twice as long as the
	// others before a timeout. We can optionally adjust this strategy (e.g. to a fixed sixty seconds or some
	// configurable value) in the future.
	engineReplicaTimeoutLong := 2 * engineReplicaTimeoutShort
	iscsiTargetRequestTimeout := controller.DetermineIscsiTargetRequestTimeout(engineReplicaTimeoutLong)

	snapshotMaxCount := c.Int("snapshot-max-count")
	snapshotMaxSize := int64(0)
	snapshotMaxSizeString := c.String("snapshot-max-size")
	if snapshotMaxSizeString != "" {
		snapshotMaxSize, err = units.RAMInBytes(snapshotMaxSizeString)
		if err != nil {
			return err
		}
	}

	rebuildSyncConcurrentLimit := c.Int("rebuild-sync-concurrent-limit")
	if rebuildSyncConcurrentLimit <= 0 {
		return errors.New("rebuild-sync-concurrent-limit must be a positive integer")
	}

	factories := map[string]types.BackendFactory{}
	for _, backend := range backends {
		switch backend {
		case "file":
			factories[backend] = file.New()
		case "tcp":
			factories[backend] = remote.New()
		default:
			logrus.Fatalf("Unsupported backend: %s", backend)
		}
	}

	var frontend types.Frontend
	if frontendName != "" {
		f, err := controller.NewFrontend(frontendName, iscsiTargetRequestTimeout, ipFamily)
		if err != nil {
			return errors.Wrapf(err, "failed to find frontend: %s", frontendName)
		}
		frontend = f
	}

	// If the engine failed during a snapshot, we may have left a frozen filesystem. We attempt to unfreeze here because
	// we may not reach frontend startup (e.g. if there are no available backends). An unfreeze command may get stuck
	// here for reasons unrelated to a frozen filesystem (e.g. there are outstanding I/Os to a crashed volume). Log a
	// failure (e.g. a timeout), but continue.
	if err := util.UnfreezeFilesystemForDevice(util.GetDevicePathFromVolumeName(volumeName)); err != nil {
		logrus.WithError(err).Warn("Failed to unfreeze filesystem")
	}

	logFamily := string(ipFamily)
	if ipFamily == lhnet.IPFamilyUnspecified {
		logFamily = "default"
	}
	logrus.Infof("Creating volume %v controller with iSCSI target request timeout %v, engine to replica(s) timeout %v, and IP family %v",
		volumeName, iscsiTargetRequestTimeout, engineReplicaTimeoutShort, logFamily)
	control := controller.NewController(volumeName, dynamic.New(factories), frontend, isUpgrade, disableRevCounter,
		salvageRequested, unmapMarkSnapChainRemoved, iscsiTargetRequestTimeout, engineReplicaTimeoutShort,
		engineReplicaTimeoutLong, types.DataServerProtocol(dataServerProtocol), fileSyncHTTPClientTimeout,
		snapshotMaxCount, snapshotMaxSize, rebuildSyncConcurrentLimit, ipFamily)

	// need to wait for Shutdown() completion
	control.ShutdownWG.Add(1)
	addShutdown(func() (err error) {
		defer control.ShutdownWG.Done()
		logrus.Debugf("Starting to execute shutdown function for the engine controller of volume %v", volumeName)
		return control.Shutdown()
	})

	if len(replicas) > 0 {
		logrus.Infof("Starting with replicas %q", replicas)
		if err := control.Start(volumeSize, volumeCurrentSize, replicas...); err != nil {
			exitCode := 1
			// Most of the time, 1 is the exit code when there's an error.
			// The exit code will be ENODATA (61) if there is no backend.
			// The engine controller will then catch the ENODATA.
			if strings.Contains(err.Error(), controller.ControllerErrorNoBackendReplicaError) {
				exitCode = int(syscall.ENODATA)
			}
			logrus.Error(err.Error())
			os.Exit(exitCode)
		}
	}

	control.GRPCAddress = util.GetGRPCAddress(listen)
	control.GRPCServer = controllerrpc.GetControllerGRPCServer(volumeName, engineInstanceName, control)

	if err = control.StartGRPCServer(); err != nil {
		logrus.WithError(err).Warn("Failed to start GRPC server")
	}
	return control.WaitForShutdown()
}

func getControllerClient(c *cli.Command) (*client.ControllerClient, error) {
	url := c.String("url")
	volumeName := c.String("volume-name")
	engineInstanceName := c.String("engine-instance-name")
	return client.NewControllerClient(url, volumeName, engineInstanceName)
}
