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
	tests := []struct {
		name     string
		frontend string
		family   lhnet.IPFamily
		want     iscsidev.DeviceOptions
	}{
		{name: "blockdev default", frontend: types.EngineFrontendBlockDev, family: lhnet.IPFamilyUnspecified, want: iscsidev.DeviceOptions{}},
		{name: "blockdev ipv4", frontend: types.EngineFrontendBlockDev, family: lhnet.IPFamilyIPv4, want: iscsidev.DeviceOptions{IPFamily: lhnet.IPFamilyIPv4}},
		{name: "blockdev ipv6", frontend: types.EngineFrontendBlockDev, family: lhnet.IPFamilyIPv6, want: iscsidev.DeviceOptions{IPFamily: lhnet.IPFamilyIPv6}},
		{name: "iscsi ipv6", frontend: types.EngineFrontendISCSI, family: lhnet.IPFamilyIPv6, want: iscsidev.DeviceOptions{IPFamily: lhnet.IPFamilyIPv6}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := New(tt.frontend, 60*time.Second, 15*time.Second, 542*time.Second, tt.family).(*Tgt)
			if target.deviceOptions != tt.want {
				t.Fatalf("device options = %+v, want %+v", target.deviceOptions, tt.want)
			}
			// Init and Upgrade both use this device creation path. It does not
			// call InitDevice/PrepareUpgrade or execute real iSCSI operations.
			dev, err := target.newDevice("volume", 4096)
			if err != nil {
				t.Fatal(err)
			}
			creator := &longhorndev.LonghornDeviceCreator{}
			want, err := creator.NewDeviceWithOptions("volume", 4096, tt.frontend, 60, 15, 542, tt.want)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(dev, want) {
				t.Fatalf("device = %+v, want %+v", dev, want)
			}
		})
	}
}
