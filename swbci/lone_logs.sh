#!/bin/bash
# lone_logs.sh: one round of lone2.py for each of the two, with the logs.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
for b in bin-base bin-head; do echo "== $b"; timeout 200 python3 swbci/lone2.py $PWD/$b cut=1 logs=$b; done
cp $T/runs/agents/durable/out/*.txt $T/runs/agents/durable/out/*.log $OUT/ 2>/dev/null; exit 0
