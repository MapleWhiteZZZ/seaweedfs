#!/bin/bash
# follow.sh <set>: a filesystem on the kernel's own NVMe/TCP or iSCSI client, attached at one address that follows the primary, while the primary changes.
# bin-head/ has the change, bin-base/ not. Sets: nvme, nvmeold, iscsi, iscsiold, single (nvme_core.multipath=N).
set -u; export DEBIAN_FRONTEND=noninteractive GITHUB_ACTIONS=true; N=${2:-3}
( sudo apt-get -qq update; sudo apt-get -y -qq install nvme-cli open-iscsi xfsprogs "linux-modules-extra-$(uname -r)" ) > $OUT/apt.log 2>&1 || tail -3 $OUT/apt.log
sudo systemctl stop multipathd multipathd.socket 2>/dev/null
if [ "$1" = single ]; then sudo modprobe -r nvme_tcp nvme_fabrics nvme nvme_core 2>&1 | head -3; echo "options nvme_core multipath=N" | sudo tee /etc/modprobe.d/nvme-single.conf > /dev/null; fi
for m in nvme-tcp iscsi_tcp scsi_dh_alua; do sudo modprobe $m || echo "no $m"; done
echo "kernel $(uname -r), $(nproc) CPUs, nvme_core.multipath=$(cat /sys/module/nvme_core/parameters/multipath)"; sudo systemctl start iscsid
T=$PWD/t; mkdir -p $T/bin $T/tools $T/runs/csi; cp swbci/*.py $T/tools/; (cd swbci && go build -o $T/bin/csidrive main.go) || exit 1
ok=0; go1() { echo "== $* $(date -u +%T)"; sudo -E env "PATH=$PATH:/usr/sbin:/sbin" SWB=$T timeout 420 python3 $T/tools/csi_follow.py "$@" 2>&1 | tee -a $OUT/all.txt | tail -n 60; }
new="$PWD/bin-head $PWD/bin-head/blockcsi vargs=--write-through" old="$PWD/bin-base $PWD/bin-base/blockcsi vargs=--write-through wait=60"
case $1 in
nvme) go1 $new proto=nvme rounds=$N; go1 $new proto=nvme how=forget; go1 $new proto=nvme how=quorum; go1 $new proto=nvme how=cut back=60; go1 $new proto=nvme how=cut guest=idle ;;
nvmeold) go1 $old proto=nvme; go1 $old proto=nvme how=forget; go1 $old proto=nvme how=quorum; go1 $old proto=nvme how=cut back=60 ;;
iscsi) go1 $new proto=iscsi rounds=$N; go1 $new proto=iscsi how=quorum; go1 $new proto=iscsi how=cut back=60; go1 $new proto=iscsi how=cut guest=idle ;;
iscsiold) go1 $old proto=iscsi; go1 $old proto=iscsi how=quorum; go1 $old proto=iscsi how=cut guest=idle ;;
single) go1 $new proto=nvme rounds=$N; go1 $new proto=nvme how=forget; go1 $new proto=nvme how=quorum; go1 $old proto=nvme; go1 $old proto=nvme how=forget; go1 $old proto=nvme how=quorum ;;
disk) go1 $new proto=nvme how=disk; go1 $new proto=iscsi how=disk; go1 $new proto=nvme how=disk; go1 $old proto=nvme how=disk ;;
esac
echo "== results"; grep -h -E '^RESULT' $OUT/all.txt; grep -c '^RESULT' $OUT/all.txt | grep -q '^0$' && exit 1; exit 0
