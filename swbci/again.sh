#!/bin/bash
# again.sh <proto> <how> <rounds in one volume> <times> [bin-head|bin-base|bin-<also>]: csi_follow.py several times, with the logs of the processes.
set -u; export DEBIAN_FRONTEND=noninteractive GITHUB_ACTIONS=true
( sudo apt-get -qq update; sudo apt-get -y -qq install nvme-cli open-iscsi; sudo apt-get -y -qq install "linux-modules-extra-$(uname -r)" ) > $OUT/apt.log 2>&1
command -v nvme iscsiadm || { tail -5 $OUT/apt.log; exit 1; }
sudo systemctl stop multipathd multipathd.socket 2>/dev/null
for m in nvme-tcp iscsi_tcp scsi_dh_alua; do sudo modprobe $m || echo "no $m"; done; sudo systemctl start iscsid
echo "kernel $(uname -r), $(nproc) CPUs"
T=$PWD/t; mkdir -p $T/bin $T/tools $T/runs/csi; cp swbci/*.py $T/tools/; (cd swbci && go build -o $T/bin/csidrive main.go) || exit 1
B=$PWD/${5:-bin-head}
for i in $(seq $4); do
  echo "== $i $(date -u +%T)"; sudo -E env "PATH=$PATH:/usr/sbin:/sbin" SWB=$T timeout $((300 + 200 * $3)) python3 $T/tools/csi_follow.py $B $B/blockcsi vargs=--write-through proto=$1 how=$2 rounds=$3 dmesg=12 2>&1 | tee -a $OUT/all.txt | tail -n 40
done
echo "== results"; grep -h -E '^RESULT' $OUT/all.txt; grep -q '^RESULT' $OUT/all.txt
