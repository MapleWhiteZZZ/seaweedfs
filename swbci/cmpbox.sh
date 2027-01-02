# cmpbox.sh <order: swb,ceph or ceph,swb> [GiB] [seconds] [rate] [plain]: three replicas of seaweed-block and of Ceph on the same throw-away machine, one after the other. Needs bins=1 add=kern.py add=cmpbox.py
set -e -o pipefail
[ "$GITHUB_ACTIONS" = true ] || exit 1
sudo apt-get update -q >/dev/null; sudo apt-get install -y -q open-iscsi fio >/dev/null
for m in iscsi_tcp rbd; do sudo modprobe $m 2>/dev/null || { sudo apt-get install -y -q "linux-modules-extra-$(uname -r)" >/dev/null; sudo modprobe $m; }; done
echo InitiatorName=iqn.2026-01.io.example:first-host | sudo tee /etc/iscsi/initiatorname.iscsi >/dev/null; sudo systemctl restart iscsid; sudo systemctl stop multipathd.socket multipathd || true
for i in 1 2 3 9; do sudo ip addr add 198.18.0.$i/32 dev lo; done
nproc; free -m | sed -n 2p; df -h / /mnt | cat; lsblk | cat; uname -r; fio --version
sudo docker pull -q quay.io/ceph/ceph:v19.2.3
sudo env GITHUB_ACTIONS=true OUT="$OUT" python3 -u swbci/cmpbox.py bin-head "$@" 2>&1 | tee "$OUT/cmpbox.log"
