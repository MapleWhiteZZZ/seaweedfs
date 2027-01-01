#!/bin/bash
# disk_user.sh <base rounds> <head rounds>: the disk of the primary fails under a writing NVMe/TCP client in user space; bin-head/ has the change, bin-base/ not.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
for i in $(seq ${1:-5}); do timeout 200 python3 swbci/disk.py $PWD/bin-base secs=20 logs=$i; done
for i in $(seq ${2:-5}); do timeout 200 python3 swbci/disk.py $PWD/bin-head logs=$i; done
cp $T/runs/agents/durable/out/*.txt $OUT/ 2>/dev/null; exit 0
