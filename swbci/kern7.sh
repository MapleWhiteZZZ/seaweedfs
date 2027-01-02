# kern7.sh [case...]: kern.sh in a machine with the user land of CentOS 7 and kernel 4.19 (tools/gha/vm.sh). The storage runs in that machine too.
set -e
[ "$GITHUB_ACTIONS" = true ] || exit 1
vm="bash swbci/vm.sh"
$vm image el7; $vm up a el7 4000 4
$vm ssh a 'mkfs.xfs -q /dev/vdb && mkdir -p /mnt/w && mount /dev/vdb /mnt/w && mkdir -p /mnt/w/out; uname -r; cat /etc/redhat-release; rpm -q iscsi-initiator-utils; systemctl is-active systemd-udevd; systemctl --failed --no-legend'
$vm put a swbci/kern.sh swbci/kern.py /mnt/w/swbci; $vm put a bin-head/blockmaster bin-head/blockvolume /mnt/w/bin-head
timeout 2400 $vm ssh a "cd /mnt/w && export GITHUB_ACTIONS=true OUT=/mnt/w/out; sudo() { \"\$@\"; }; export -f sudo; bash swbci/kern.sh $*" || rc=$?
$vm get a /mnt/w/out "$OUT"
exit ${rc:-0}
