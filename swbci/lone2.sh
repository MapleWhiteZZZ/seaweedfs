#!/bin/bash
# lone2.sh <base|head>: two rounds of lone2.py (a restarted primary gets its line before its peers).
# needs bins=1 and add=tools/ret1.py add=tools/nvt.py add=runs/agents/durable/lone2.py
R=~/.cache/gotmp/swblock; mkdir -p $R/tools $R/runs/ret $R/runs/agents/durable/out; cp swbci/ret1.py swbci/nvt.py swbci/lone2.py $R/tools/
for i in 1 2; do echo "== $1 round $i"; timeout 240 python3 $R/tools/lone2.py $PWD/bin-$1 2>&1 | tail -8 | cut -c1-400; done
