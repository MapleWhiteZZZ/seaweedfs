#!/bin/bash
# resume.sh: a primary that restarts with one (or both) of the other replicas away: lone.py before and after the change, a few rounds each.
# needs bins=1 and add=tools/ret1.py add=tools/nvt.py add=runs/agents/durable/lone.py
R=~/.cache/gotmp/swblock; mkdir -p $R/tools $R/runs/ret $R/runs/agents/durable/out; cp swbci/ret1.py swbci/nvt.py swbci/lone.py $R/tools/
for i in 1 2 3; do for b in base head; do for away in 1 2; do
  [ $away = 2 ] && [ $i != 1 ] && continue
  echo "== $b away=$away round $i"; timeout 240 python3 $R/tools/lone.py $PWD/bin-$b away=$away 2>&1 | tail -12
done; done; done
