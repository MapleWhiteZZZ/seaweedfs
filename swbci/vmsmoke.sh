#!/bin/bash
# vmsmoke.sh: do both machines boot, how long does it take, and do they have the initiators.
vm="bash swbci/vm.sh"; s=$SECONDS
$vm image el7 el9 || exit 1; echo "images ready after $((SECONDS - s)) s"; df -h / | tail -1
bad=0; $vm up a el7 3000 2 || bad=1; $vm up b el9 3000 2 || bad=1; [ $bad = 0 ] || exit 1
for n in a b; do echo "== $n"; $vm ssh $n 'uname -r; cat /etc/redhat-release; cat /etc/iscsi/initiatorname.iscsi; free -m | sed -n 2p; for m in iscsi_tcp nvme-tcp xfs ext4 scsi_debug; do modprobe $m 2>/dev/null && echo "$m ok" || echo "$m no"; done; systemctl --failed --no-legend; systemctl is-system-running; mkfs.xfs -q /dev/vdb && mount /dev/vdb /mnt && dd if=/dev/zero of=/mnt/x bs=4k count=2000 oflag=dsync 2>&1 | tail -1; for c in redis-server mysqld nvme iscsiadm python3 fio; do printf "%s " $c; command -v $c || echo no; done; python3 --version; curl -sS -m 5 -o /dev/null -w "internet %{http_code}\n" https://github.com'; done
$vm ssh a 'ping -c 2 -q 192.168.77.12 | tail -2'; echo "== power cut"; $vm ssh b 'echo kept > /mnt/kept; sync'; $vm cut b; $vm boot b && $vm ssh b 'mount /dev/vdb /mnt; cat /mnt/kept; uptime'
echo "all in $((SECONDS - s)) s"
