#!/bin/bash
# disk_user.sh: the disk of the primary fails under a writing NVMe/TCP client in user space; bin-head/ has the change, bin-base/ not.
T=$HOME/.cache/gotmp/swblock; mkdir -p $T/tools $T/runs/ret $T/runs/agents/durable/out; cp swbci/*.py $T/tools/
timeout 200 python3 swbci/disk.py $PWD/bin-base secs=30 logs=1
for i in 1 2 3; do timeout 200 python3 swbci/disk.py $PWD/bin-head logs=1; done
cp $T/runs/agents/durable/out/*.txt $OUT/ 2>/dev/null; exit 0
