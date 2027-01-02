#!/bin/bash
# resume2.sh <base|head>: one round of resume.sh with one replica away; what the next primary has is read for up to 90 s, and the logs are shown.
# needs bins=1 and add=tools/ret1.py add=tools/nvt.py add=runs/agents/durable/lone.py
R=~/.cache/gotmp/swblock; mkdir -p $R/tools $R/runs/ret $R/runs/agents/durable/out; cp swbci/ret1.py swbci/nvt.py swbci/lone.py $R/tools/
echo "== $1 away=1"; timeout 300 python3 $R/tools/lone.py $PWD/bin-$1 away=1 logs=1 2>&1 | tail -12
for f in m s1 s2 s3; do echo "--- $f"; grep -v "g7-debug" $R/runs/agents/durable/out/lone-$f.log | tail -150 | cut -c1-420; done
