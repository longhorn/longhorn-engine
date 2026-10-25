package tgt

import (
	"reflect"
	"testing"
	"time"

	"github.com/longhorn/go-iscsi-helper/iscsidev"
	"github.com/longhorn/go-iscsi-helper/longhorndev"

	lhnet "github.com/longhorn/go-common-libs/net"

	"github.com/longhorn/longhorn-engine/pkg/types"
)

// TestNew checks that the tgt frontend keeps the IP family and gives it to the
// device that Init and Upgrade create.
func TestNew(t *testing.T) {
	for _, family := range []lhnet.IPFamily{lhnet.IPFamilyUnspecified, lhnet.IPFamilyIPv4, lhnet.IPFamilyIPv6} {
		for _, frontend := range []string{types.EngineFrontendBlockDev, types.EngineFrontendISCSI} {
			service := New(frontend, 60*time.Second, 15*time.Second, 542*time.Second, family)
			target := service.(*Tgt)
			if target.deviceOptions.IPFamily != family {
				t.Fatalf("tgt family = %q, want %q", target.deviceOptions.IPFamily, family)
			}
			// Init and Upgrade both use this device creation path. It does not
			// call InitDevice/PrepareUpgrade or execute real iSCSI operations.
			dev, err := target.newDevice("volume", 4096)
			if err != nil {
				t.Fatal(err)
			}
			creator := &longhorndev.LonghornDeviceCreator{}
			want, err := creator.NewDeviceWithOptions("volume", 4096, frontend, 60, 15, 542, iscsidev.DeviceOptions{IPFamily: family})
			if err != nil || !reflect.DeepEqual(dev, want) {
				t.Fatalf("tgt lost helper device options for %q: %v", family, err)
			}
		}
	}
}
