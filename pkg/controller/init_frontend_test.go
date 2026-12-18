package controller

import (
	"reflect"
	"testing"
	"time"

	lhnet "github.com/longhorn/go-common-libs/net"

	"github.com/longhorn/longhorn-engine/pkg/frontend/rest"
	"github.com/longhorn/longhorn-engine/pkg/frontend/socket"
	"github.com/longhorn/longhorn-engine/pkg/frontend/tgt"
	"github.com/longhorn/longhorn-engine/pkg/types"
)

func TestNewFrontend(t *testing.T) {
	timeout := 542 * time.Second
	tgtFrontend := func(name string, family lhnet.IPFamily) types.Frontend {
		return tgt.New(name, defaultScsiTimeout, defaultIscsiAbortTimeout, timeout, family)
	}

	tests := []struct {
		name     string
		frontend string
		family   lhnet.IPFamily
		want     types.Frontend
		wantErr  bool
	}{
		{name: "tgt-blockdev unspecified", frontend: types.EngineFrontendBlockDev, family: lhnet.IPFamilyUnspecified, want: tgtFrontend(types.EngineFrontendBlockDev, lhnet.IPFamilyUnspecified)},
		{name: "tgt-blockdev ipv4", frontend: types.EngineFrontendBlockDev, family: lhnet.IPFamilyIPv4, want: tgtFrontend(types.EngineFrontendBlockDev, lhnet.IPFamilyIPv4)},
		{name: "tgt-blockdev ipv6", frontend: types.EngineFrontendBlockDev, family: lhnet.IPFamilyIPv6, want: tgtFrontend(types.EngineFrontendBlockDev, lhnet.IPFamilyIPv6)},
		{name: "tgt-iscsi unspecified", frontend: types.EngineFrontendISCSI, family: lhnet.IPFamilyUnspecified, want: tgtFrontend(types.EngineFrontendISCSI, lhnet.IPFamilyUnspecified)},
		{name: "tgt-iscsi ignores ipv4", frontend: types.EngineFrontendISCSI, family: lhnet.IPFamilyIPv4, want: tgtFrontend(types.EngineFrontendISCSI, lhnet.IPFamilyUnspecified)},
		{name: "tgt-iscsi ignores ipv6", frontend: types.EngineFrontendISCSI, family: lhnet.IPFamilyIPv6, want: tgtFrontend(types.EngineFrontendISCSI, lhnet.IPFamilyUnspecified)},
		{name: "rest unspecified", frontend: "rest", family: lhnet.IPFamilyUnspecified, want: rest.New()},
		{name: "rest ignores ipv4", frontend: "rest", family: lhnet.IPFamilyIPv4, want: rest.New()},
		{name: "rest ignores ipv6", frontend: "rest", family: lhnet.IPFamilyIPv6, want: rest.New()},
		{name: "socket unspecified", frontend: "socket", family: lhnet.IPFamilyUnspecified, want: socket.New()},
		{name: "socket ignores ipv4", frontend: "socket", family: lhnet.IPFamilyIPv4, want: socket.New()},
		{name: "socket ignores ipv6", frontend: "socket", family: lhnet.IPFamilyIPv6, want: socket.New()},
		{name: "unsupported frontend", frontend: "invalid", family: lhnet.IPFamilyIPv6, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewFrontend(tt.frontend, timeout, tt.family)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("frontend %q accepted, want an error", tt.frontend)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("NewFrontend(%q, %q) = %#v, want %#v", tt.frontend, tt.family, got, tt.want)
			}
		})
	}
}
