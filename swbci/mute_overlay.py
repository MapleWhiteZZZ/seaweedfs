"""mute_overlay.py <seaweed-block directory> <output directory>: a go build overlay for a blockvolume that answers nothing any more once it has taken SWB_MUTE_AFTER base blocks
of a rebuild: the rebuild, the replication port and the heartbeat all stop, and the connections stay open. The tree is not touched."""
import json, sys
W, M = sys.argv[1:]
def patch(path, pairs):
    s = open(W + '/' + path).read()
    for a, b in pairs:
        assert s.count(a) == 1, (path, s.count(a), a); s = s.replace(a, b)
    out = M + '/' + path.replace('/', '_'); open(out, 'w').write(s); return {W + '/' + path: out}
r = {}
r.update(patch('core/recovery/receiver.go', [
    ('\t\tswitch ft {\n\t\tcase frameSessionStart:\n\t\t\ts, decErr := decodeSessionStart(payload)', '\t\tMutePoint()\n\t\tswitch ft {\n\t\tcase frameSessionStart:\n\t\t\ts, decErr := decodeSessionStart(payload)'),
    ('\t\t\tbaseCount++\n', '\t\t\tbaseCount++\n\t\t\tmuteAt(baseCount)\n')]))
r.update(patch('core/transport/replica.go', [('\t\tmsgType, payload, err := ReadMsg(conn)\n\t\tif err != nil {\n\t\t\treturn // connection closed\n\t\t}\n', '\t\tmsgType, payload, err := ReadMsg(conn)\n\t\tif err != nil {\n\t\t\treturn // connection closed\n\t\t}\n\t\trecovery.MutePoint()\n')]))
r.update(patch('core/host/volume/host.go', [('\t\t_, err := h.obsCli.ReportHeartbeat(rpcCtx, h.buildReport())\n', '\t\trecovery.MutePoint()\n\t\t_, err := h.obsCli.ReportHeartbeat(rpcCtx, h.buildReport())\n')]))
for p in ('core/transport/replica.go', 'core/host/volume/host.go'):
    f = r[W + '/' + p]; s = open(f).read()
    if '"github.com/seaweedfs/seaweed-block/core/recovery"' not in s:
        a = '\t"github.com/seaweedfs/seaweed-block/core/storage"\n'
        if s.count(a) != 1: a = [x for x in s.splitlines(True) if x.startswith('\t"github.com/seaweedfs/seaweed-block/')][0]
        s = s.replace(a, a + '\t"github.com/seaweedfs/seaweed-block/core/recovery"\n', 1); open(f, 'w').write(s)
open(M + '/mute.go', 'w').write('''package recovery

import (
	"log"
	"os"
	"strconv"
	"sync/atomic"
)

var (
	muteAfter = func() uint64 { n, _ := strconv.ParseUint(os.Getenv("SWB_MUTE_AFTER"), 10, 64); return n }()
	mute      atomic.Bool
)

// MutePoint blocks for good once the process has gone mute.
func MutePoint() {
	if mute.Load() {
		select {}
	}
}

func muteAt(n uint64) {
	if muteAfter == 0 || n < muteAfter {
		return
	}
	mute.Store(true)
	log.Printf("swb-mute: nothing is answered any more, after %d base blocks", n)
	select {}
}
''')
r[W + '/core/recovery/mute_swb.go'] = M + '/mute.go'
json.dump({'Replace': r}, open(M + '/overlay.json', 'w'))
