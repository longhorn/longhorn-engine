package cmd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	"github.com/docker/go-units"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v3"

	"github.com/longhorn/longhorn-engine/pkg/backingfile"
	"github.com/longhorn/longhorn-engine/pkg/replica"
	replicarpc "github.com/longhorn/longhorn-engine/pkg/replica/rpc"
	"github.com/longhorn/longhorn-engine/pkg/types"
	"github.com/longhorn/longhorn-engine/pkg/util"
	diskutil "github.com/longhorn/longhorn-engine/pkg/util/disk"
)

func ReplicaCmd() *cli.Command {
	return &cli.Command{
		Name:      "replica",
		UsageText: "longhorn replica DIRECTORY",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "listen",
				Value: "localhost:9502",
			},
			&cli.StringFlag{
				Name:  "backing-file",
				Usage: "qcow file or encapsulating directory to use as the base image of this disk",
			},
			&cli.BoolFlag{
				Name:  "sync-agent",
				Value: true,
			},
			&cli.StringFlag{
				Name:  "size",
				Usage: "Volume size in bytes or human readable 42kb, 42mb, 42gb",
			},
			&cli.StringFlag{
				Name:  "restore-from",
				Usage: "specify backup to be restored, must be used with --restore-name",
			},
			&cli.StringFlag{
				Name:  "restore-name",
				Usage: "specify the snapshot name for restore, must be used with --restore-from",
			},
			&cli.IntFlag{
				Name:  "sync-agent-port-count",
				Value: 10,
			},
			&cli.BoolFlag{
				Name:   "disableRevCounter",
				Hidden: false,
				Usage:  "To disable revision counter for every write",
			},
			&cli.StringFlag{
				Name:  "data-server-protocol",
				Value: "tcp",
				Usage: "Specify the data-server protocol. Available options are \"tcp\" and \"unix\"",
			},
			&cli.BoolFlag{
				Name:   "unmap-mark-disk-chain-removed",
				Hidden: false,
				Usage:  "To mark the current disk chain as removed before starting unmap",
			},
			&cli.StringFlag{
				Name:  "replica-instance-name",
				Value: "",
				Usage: "Name of the replica instance (for validation purposes)",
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
			&cli.BoolFlag{
				Name:   "encrypted",
				Hidden: false,
				Usage:  "Volume is encrypted",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			if err := startReplica(c); err != nil {
				logrus.WithError(err).Fatalf("Error running start replica command")
				return err
			}
			return nil
		},
	}
}

func startReplica(c *cli.Command) (err error) {
	if c.NArg() != 1 {
		return errors.New("directory name is required")
	}

	dir := c.Args().Slice()[0]
	backingFile, err := backingfile.OpenBackingFile(c.String("backing-file"))
	if err != nil {
		return err
	}

	disableRevCounter := c.Bool("disableRevCounter")
	unmapMarkDiskChainRemoved := c.Bool("unmap-mark-disk-chain-removed")

	snapshotMaxCount := c.Int("snapshot-max-count")
	snapshotMaxSize := int64(0)
	snapshotMaxSizeString := c.String("snapshot-max-size")
	if snapshotMaxSizeString != "" {
		snapshotMaxSize, err = units.RAMInBytes(snapshotMaxSizeString)
		if err != nil {
			return err
		}
	}

	encrypted := c.Bool("encrypted")

	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		if err != nil {
			cancel()
		}
	}()

	volumeName := c.String("volume-name")

	s := replica.NewServer(ctx, dir, backingFile, diskutil.ReplicaSectorSize, disableRevCounter, unmapMarkDiskChainRemoved, snapshotMaxCount, snapshotMaxSize, encrypted, volumeName)

	address := c.String("listen")

	size := c.String("size")
	if size != "" {
		size, err := units.RAMInBytes(size)
		if err != nil {
			return err
		}
		if backingFile != nil && size < backingFile.VirtualSize {
			return fmt.Errorf("replica size %v < backing image virtual size %v", size, backingFile.VirtualSize)
		}

		if err := s.Create(size); err != nil {
			return err
		}
	}

	replicaInstanceName := c.String("replica-instance-name")
	dataServerProtocol := c.String("data-server-protocol")

	controlAddress, dataAddress, syncAddress, syncPort, err :=
		util.GetAddresses(volumeName, address, types.DataServerProtocol(dataServerProtocol))
	if err != nil {
		return err
	}

	resp := make(chan error)

	go func() {
		defer cancel()

		listen, err := net.Listen("tcp", controlAddress)
		if err != nil {
			logrus.WithError(err).Warnf("Failed to listen %v", controlAddress)
			resp <- err
			return
		}

		server := replicarpc.NewReplicaServer(volumeName, replicaInstanceName, s)

		logrus.Infof("Listening on gRPC Replica server %s", controlAddress)
		err = server.Serve(listen)
		logrus.WithError(err).Warnf("gRPC Replica server at %v is down", controlAddress)
		resp <- err
	}()

	go func() {
		defer cancel()

		rpcServer := replicarpc.NewDataServer(types.DataServerProtocol(dataServerProtocol), dataAddress, s)
		logrus.Infof("Listening on data server %s", dataAddress)
		err := rpcServer.ListenAndServe()
		logrus.WithError(err).Warnf("Replica rest server at %v is down", dataAddress)
		resp <- err
	}()

	if c.Bool("sync-agent") {
		exe, err := exec.LookPath(os.Args[0])
		if err != nil {
			return err
		}

		exe, err = filepath.Abs(exe)
		if err != nil {
			return err
		}

		go func() {
			defer cancel()

			cmd := exec.Command(exe, "--volume-name", volumeName, "sync-agent", "--listen", syncAddress,
				"--replica", replicaDialAddress(controlAddress),
				"--listen-port-range",
				fmt.Sprintf("%v-%v", syncPort+1, syncPort+c.Int("sync-agent-port-count")),
				"--replica-instance-name", replicaInstanceName)
			cmd.SysProcAttr = &syscall.SysProcAttr{
				Pdeathsig: syscall.SIGKILL,
			}
			cmd.Dir = dir
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			logrus.Infof("Listening on sync agent server %s", syncAddress)
			err := cmd.Run()
			logrus.WithError(err).Warnf("Replica sync agent at %v is down", syncAddress)
			resp <- err
		}()
	}

	// empty shutdown hook for signal message
	addShutdown(func() (err error) { return nil })

	return <-resp
}

// replicaDialAddress returns the address the sync agent uses to dial the
// replica in the same network namespace. A wildcard or empty listen host is
// replaced with localhost: connect() to an unspecified address can be
// redirected by a socket-level load balancer (e.g. a Cilium NodePort on the
// same port) before the kernel maps it to loopback.
func replicaDialAddress(controlAddress string) string {
	host, port, err := net.SplitHostPort(controlAddress)
	if err != nil {
		return controlAddress
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		return net.JoinHostPort("localhost", port)
	}
	return controlAddress
}
