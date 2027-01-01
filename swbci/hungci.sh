#!/bin/bash
# hungci.sh <rounds> [arguments]: hung.py on the binaries of before (bin-base) and of after (bin-head) the change, on a throwaway machine.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret bin-mute mute; cp swbci/ret1.py swbci/nvt.py $T/tools/
(cd seaweed-block && go build -tags m01verify -o ../bin-head/m01verify ./cmd/m01verify) || exit 1
python3 swbci/mute_overlay.py $PWD/swbbase $PWD/mute && (cd swbbase && CGO_ENABLED=0 go build -overlay ../mute/overlay.json -o ../bin-mute/blockvolume ./cmd/blockvolume) || exit 1
rounds=$1; shift
for n in $(seq $rounds); do for b in ${BINS:-bin-base bin-head}; do
  echo "== hung $* $b round $n, load $(cut -d' ' -f1 /proc/loadavg)"; timeout 900 python3 swbci/hung.py $b bin-head/m01verify bin-mute "$@" 2>&1; echo "$b ends with $?"
done; done
for d in $T/runs/ret/*/; do n=$(basename $d); for f in $d*.log; do [ -f "$f" ] && tail -c 3000000 "$f" | gzip > $OUT/$n-$(basename $f).gz; done; done
true
