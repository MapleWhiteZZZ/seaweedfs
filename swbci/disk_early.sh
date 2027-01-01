#!/bin/bash
# disk_early.sh: the disk of the primary fails right after the volume was made, old code only: how often is the primary replaced, and why?
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
for i in $(seq 25); do timeout 100 python3 swbci/disk.py $PWD/bin-base secs=3 logs=$i early=1 > r.txt 2>&1; cat r.txt; grep -q 'NO write' r.txt && rm -f $T/runs/agents/durable/out/disk-bin-base-$i-*.txt; done
cp $T/runs/agents/durable/out/*.txt $OUT/ 2>/dev/null; exit 0
