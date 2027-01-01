#!/bin/bash
# e2e.sh <script> <rounds> [arguments]: one of the end-to-end scripts, on the binaries of before (bin-base) and of after (bin-head) the change.
# Runs on a throwaway machine: everything is a process of its own, no kernel part.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret; cp swbci/ret1.py swbci/nvt.py $T/tools/
(cd seaweed-block && go build -tags m01verify -o ../bin-head/m01verify ./cmd/m01verify) || exit 1
what=$1 rounds=$2; shift 2; nproc; free -m | sed -n 2p; df -h $HOME | tail -1
for n in $(seq $rounds); do for b in ${BINS:-bin-base bin-head}; do
  echo "== $what $* $b round $n, load $(cut -d' ' -f1 /proc/loadavg)"; timeout 900 python3 swbci/$what.py $b bin-head/m01verify "$@" 2>&1; echo "$b ends with $?"
done; done
for d in $T/runs/ret/*/; do n=$(basename $d); for f in $d*.log; do [ -f "$f" ] && tail -c 3000000 "$f" | gzip > $OUT/$n-$(basename $f).gz; done; done
true
