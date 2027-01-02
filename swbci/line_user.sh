#!/bin/bash
# line_user.sh <rounds>: a primary and blockmaster restart together while the other two replicas are cut off. bin-head/ has the change, bin-base/ not.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
for i in $(seq ${1:-3}); do for b in bin-base bin-head; do for c in "cut=1" "cut=1 back=1" "cut=0"; do
	echo "== round $i $b $c"; timeout 200 python3 swbci/lone2.py $PWD/$b $c logs=$b-$(echo $c | tr -d ' =')-$i 2>&1 | tail -12
done; done; done
cp $T/runs/agents/durable/out/*.txt $OUT/ 2>/dev/null; exit 0
