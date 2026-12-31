package main

import (
	"strings"
	"testing"
)

func TestMetricsListenNeedsTheStatusServer(t *testing.T) {
	args := append(phase150RequiredBlockvolumeArgs(), "--metrics-listen=:9403")
	if _, err := parseFlags(args); err == nil || !strings.Contains(err.Error(), "--status-addr") {
		t.Errorf("without --status-addr: %v, want a refusal that names it", err)
	}
	f, err := parseFlags(append(args, "--status-addr=127.0.0.1:9203"))
	if err != nil || f.metricsListen != ":9403" {
		t.Errorf("%q, %v", f.metricsListen, err)
	}
}
