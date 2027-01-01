#!/bin/bash
# disk_kernel.sh: ext4 on the kernel's NVMe/TCP client with native multipath, connected to the three replicas; the disk of the primary fails. bin-head/ has the change, bin-base/ not.
set -u; export DEBIAN_FRONTEND=noninteractive GITHUB_ACTIONS=true
( sudo apt-get -qq update; sudo apt-get -y -qq install nvme-cli open-iscsi ) > $OUT/apt.log 2>&1
command -v nvme || { tail -5 $OUT/apt.log; exit 1; }
sudo systemctl stop multipathd multipathd.socket 2>/dev/null; sudo modprobe nvme-tcp
echo "kernel $(uname -r), $(nproc) CPUs, nvme_core.multipath=$(cat /sys/module/nvme_core/parameters/multipath)"
T=$PWD/t; mkdir -p $T/bin $T/tools $T/runs/csi; cp swbci/*.py $T/tools/; (cd swbci && go build -o $T/bin/csidrive main.go) || exit 1
go1() { echo "== $* $(date -u +%T)"; sudo -E env "PATH=$PATH:/usr/sbin:/sbin" SWB=$T timeout 420 python3 $T/tools/csi_follow.py "$1" "$1/blockcsi" proto=nvme paths=3 "${@:2}" 2>&1 | tee -a $OUT/all.txt | tail -n 60; }
for i in 1 2; do go1 $PWD/bin-base how=disk wait=40; done
for i in 1 2 3; do go1 $PWD/bin-head how=disk; done
echo "== results"; grep -h -E '^RESULT' $OUT/all.txt; grep -q '^RESULT' $OUT/all.txt
