#!/bin/bash
# diag.sh <rounds> <version> <arguments of reload.py>: after each round, the rebuild and catch-up lines of each process.
W=$HOME/.cache/gotmp/swblock; mkdir -p $W/tools $W/runs/ret; cp swbci/*.py $W/tools/
n=$1 b=$2; shift 2
for i in $(seq $n); do
  echo "== $b, round $i: $*"; timeout 300 python3 -u $W/tools/reload.py $PWD/bin-$b "$@" 2>&1 | cut -c1-500
  for f in $W/runs/ret/*/s*.log; do echo "-- $(basename $f): $(grep -c 'rebuild start' $f) rebuilds started, $(grep -c 'rebuild complete' $f) complete"; grep -E 'rebuild|catch-up|recycl|WAL|[Ff]ail|error' $f | cut -c1-300 | head -14; done
  rm -rf $W/runs/ret/*
done
