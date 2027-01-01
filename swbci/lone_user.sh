#!/bin/bash
# lone_user.sh: a primary and blockmaster restart together: does the primary acknowledge a write that only it has? User space only. bin-head/ has the change, bin-base/ not.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
for b in bin-base bin-head; do for c in "cut=1" "cut=0"; do for i in 1 2; do echo "== $b $c"; timeout 200 python3 swbci/lone2.py $PWD/$b $c logs=$b-${c#*=}-$i; done; done; done
cp $T/runs/agents/durable/out/*.txt $OUT/ 2>/dev/null; exit 0
