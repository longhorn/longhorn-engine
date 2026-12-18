package cmd

import (
	"io"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v3"
)

// TestControllerCmdIPFamilyFlag runs the real controller command action. A
// valid family passes the parse, so startController stops at the next check
// ("size is required") before it does any work.
func TestControllerCmdIPFamilyFlag(t *testing.T) {
	// The action calls logrus.Fatalf on an error. Keep the test process alive
	// and the test output clean.
	logger := logrus.StandardLogger()
	exitFunc, out := logger.ExitFunc, logger.Out
	logger.ExitFunc = func(int) {}
	logger.SetOutput(io.Discard)
	t.Cleanup(func() {
		logger.ExitFunc = exitFunc
		logger.SetOutput(out)
	})

	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "omitted", wantErr: "size is required"},
		{name: "empty", args: []string{"--ip-family="}, wantErr: "size is required"},
		{name: "ipv4", args: []string{"--ip-family", "ipv4"}, wantErr: "size is required"},
		{name: "ipv6", args: []string{"--ip-family", "ipv6"}, wantErr: "size is required"},
		{name: "invalid", args: []string{"--ip-family", "ip4"}, wantErr: `invalid --ip-family: invalid IP family "ip4"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := &cli.Command{Name: "engine", Commands: []*cli.Command{ControllerCmd()}, Writer: io.Discard, ErrWriter: io.Discard}
			args := append([]string{"engine", "controller"}, tt.args...)
			err := app.Run(t.Context(), append(args, "volume"))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want %q", err, tt.wantErr)
			}
		})
	}
}
