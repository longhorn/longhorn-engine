package cmd

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/urfave/cli/v3"

	lhnet "github.com/longhorn/go-common-libs/net"
)

// TestControllerCmdIPFamilyFlag checks only the parsing and validation of the
// --ip-family flag of the controller command. The test replaces the command
// action, so startController does not run.
func TestControllerCmdIPFamilyFlag(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want lhnet.IPFamily
		bad  bool
	}{
		{name: "omitted"},
		{name: "empty", args: []string{"--ip-family="}},
		{name: "ipv4", args: []string{"--ip-family", "ipv4"}, want: lhnet.IPFamilyIPv4},
		{name: "ipv6", args: []string{"--ip-family", "ipv6"}, want: lhnet.IPFamilyIPv6},
		{name: "invalid", args: []string{"--ip-family", "ip4"}, bad: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			command := ControllerCmd()
			called := false
			command.Action = func(_ context.Context, c *cli.Command) error {
				called = true
				if got := lhnet.IPFamily(c.String("ip-family")); got != tt.want {
					t.Fatalf("ip-family = %q, want %q", got, tt.want)
				}
				return nil
			}
			app := &cli.Command{Name: "engine", Commands: []*cli.Command{command}, Writer: io.Discard, ErrWriter: io.Discard}
			args := append([]string{"engine", "controller", "volume"}, tt.args...)
			err := app.Run(t.Context(), args)
			if tt.bad {
				if err == nil || !strings.Contains(err.Error(), "invalid IP family") || called {
					t.Fatalf("invalid family: error/action = %v/%v", err, called)
				}
			} else if err != nil || !called {
				t.Fatalf("valid family: error/action = %v/%v", err, called)
			}
		})
	}
}
