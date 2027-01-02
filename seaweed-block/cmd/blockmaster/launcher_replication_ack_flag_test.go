package main

import (
	"strings"
	"testing"
)

// The promotion gate reads every frontier rule from
// --launcher-replication-ack, so blockmaster refuses to start on a profile it
// does not know (as blockvolume refuses its own --replication-ack).
func TestBlockmasterRefusesAnUnknownLauncherReplicationAck(t *testing.T) {
	for _, bad := range []string{"bogus", "sync_quorum", ""} {
		_, err := parseFlags([]string{"--authority-store", t.TempDir(), "--launcher-replication-ack=" + bad})
		if err == nil || !strings.Contains(err.Error(), "--launcher-replication-ack") {
			t.Fatalf("--launcher-replication-ack=%q: err=%v; want a refusal naming the flag", bad, err)
		}
	}
	for _, good := range []string{"best-effort", "sync-quorum", "sync-all"} {
		if _, err := parseFlags([]string{"--authority-store", t.TempDir(), "--launcher-replication-ack=" + good}); err != nil {
			t.Fatalf("--launcher-replication-ack=%q refused: %v", good, err)
		}
	}
}

// blockvolume refuses --write-through with best-effort, so blockmaster does too:
// otherwise no replica of a new volume would start.
func TestBlockmasterRefusesWriteThroughWithBestEffort(t *testing.T) {
	for ack, refused := range map[string]bool{"best-effort": true, "sync-quorum": false, "sync-all": false} {
		f, err := parseFlags([]string{"--authority-store", t.TempDir(), "--launcher-write-through", "--launcher-replication-ack=" + ack})
		if got := err != nil && strings.Contains(err.Error(), "--launcher-write-through requires"); got != refused || !refused && (err != nil || !f.launcherWriteThrough) {
			t.Errorf("with %s: %v", ack, err)
		}
	}
}
