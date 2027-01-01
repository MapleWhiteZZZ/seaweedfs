#!/bin/bash
# disk_case.sh <rounds>: the disk of the primary fails while nobody can take over at once; bin-head/ has the change, bin-base/ not.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
for i in $(seq ${1:-3}); do for c in late lone two; do for b in base head; do timeout 200 python3 swbci/disk_case.py $PWD/bin-$b $c logs=$i; done; done; done
cp $T/runs/agents/durable/out/*.txt $OUT/ 2>/dev/null; exit 0
