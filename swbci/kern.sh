# kern.sh [multipathd|excluded] [case...]: kern.py with the storage in the network namespace "st" and the iSCSI initiator of this machine
set -e -o pipefail
[ "$GITHUB_ACTIONS" = true ] || exit 1
sudo modprobe iscsi_tcp 2>/dev/null || { sudo apt-get update -q >/dev/null; sudo apt-get install -y -q "linux-modules-extra-$(uname -r)" >/dev/null; sudo modprobe iscsi_tcp; }
command -v iscsiadm >/dev/null || { sudo apt-get update -q >/dev/null; sudo apt-get install -y -q open-iscsi >/dev/null; }
echo InitiatorName=iqn.2026-01.io.example:first-host | sudo tee /etc/iscsi/initiatorname.iscsi >/dev/null
sudo systemctl restart iscsid
case "$1" in
  multipathd) shift; sudo systemctl start multipathd ;;
  excluded) shift; printf 'blacklist {\n  device {\n    vendor "SeaweedF"\n    product ".*"\n  }\n}\n' | sudo tee -a /etc/multipath.conf >/dev/null; sudo systemctl restart multipathd ;;
  *) sudo systemctl stop multipathd.socket multipathd || true ;;
esac
sudo ip netns add st
sudo ip link add vhost type veth peer name vst netns st
sudo ip addr add 198.18.1.1/24 dev vhost; sudo ip link set vhost up; sudo ip route add 198.18.0.0/24 via 198.18.1.2
sudo ip -n st link set lo up; sudo ip -n st addr add 198.18.1.2/24 dev vst; sudo ip -n st link set vst up
for i in 1 2 3 9; do sudo ip -n st addr add 198.18.0.$i/32 dev lo; done
sudo env GITHUB_ACTIONS=true OUT="$OUT" nsenter --net=/run/netns/st python3 -u swbci/kern.py bin-head "$@" 2>&1 | tee "$OUT/kern.log" | tail -n 150
