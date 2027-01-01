#!/bin/bash
# measure.sh <rounds> <versions, comma> <arguments of reload.py>: the versions (bin-<name>; base is the code before the change) take turns. Needs add=tools/gha/measure.sh add=tools/reload.py add=tools/nvt.py add=tools/ret1.py TOOL=<script> runs another one of the same form.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret; cp swbci/*.py $W/tools/; [ -e $W/tools/reload.py ] || { echo 'no reload.py: see the head of measure.sh for the add= it needs'; exit 2; }
n=$1 v=${2//,/ }; shift 2; nproc; free -m | sed -n 2p
for i in $(seq $n); do for b in $v; do
  echo "== $b, round $i: $*"; timeout 300 python3 -u $W/tools/${TOOL:-reload.py} $PWD/bin-$b "$@" 2>&1 | cut -c1-700; rm -rf $W/runs/ret/*
done; done
