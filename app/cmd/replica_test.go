package cmd

import "testing"

func TestReplicaDialAddress(t *testing.T) {
	testCases := []struct {
		name           string
		controlAddress string
		expected       string
	}{
		{name: "empty host", controlAddress: ":10000", expected: "localhost:10000"},
		{name: "IPv4 wildcard", controlAddress: "0.0.0.0:10000", expected: "localhost:10000"},
		{name: "IPv6 wildcard", controlAddress: "[::]:10000", expected: "localhost:10000"},
		{name: "IPv4 loopback", controlAddress: "127.0.0.1:10000", expected: "127.0.0.1:10000"},
		{name: "IPv6 loopback", controlAddress: "[::1]:10000", expected: "[::1]:10000"},
		{name: "concrete IPv4", controlAddress: "10.42.1.5:10000", expected: "10.42.1.5:10000"},
		{name: "concrete IPv6", controlAddress: "[fd00::5]:10000", expected: "[fd00::5]:10000"},
		{name: "hostname", controlAddress: "localhost:10000", expected: "localhost:10000"},
		{name: "missing port", controlAddress: "0.0.0.0", expected: "0.0.0.0"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := replicaDialAddress(tc.controlAddress); got != tc.expected {
				t.Errorf("replicaDialAddress(%q) = %q, expected %q", tc.controlAddress, got, tc.expected)
			}
		})
	}
}
