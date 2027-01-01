#!/bin/bash
# dbio.sh <rounds> <versions, comma> <arguments of ioq.py>: the versions (bin-<name>; base is the code before the change) take turns on one machine.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret $W/runs/ut; cp swbci/*.py $W/tools/
n=$1 v=${2//,/ }; shift 2; nproc; free -m | sed -n 2p; df --output=fstype $HOME | tail -1
for i in $(seq $n); do for b in $v; do
  echo "== bin-$b, round $i"; timeout 600 python3 -u $W/tools/ioq.py $PWD/bin-$b "$@" 2>&1 | cut -c1-400 || exit 1; rm -rf $W/runs/ret/*
done; done
