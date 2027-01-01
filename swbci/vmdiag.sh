#!/bin/bash
# why does a machine not answer: its journal goes to the console
vm="bash swbci/vm.sh"; V=$HOME/swbvm
$vm image el9 || exit 1
m=$V/look; mkdir -p $m; sudo mount -o loop,ro $V/el9.img $m; echo "wants: $(ls $m/etc/systemd/system/multi-user.target.wants | tr '\n' ' ')"; ls -l $m/usr/sbin/swb-start; sudo grep -c . $m/root/.ssh/authorized_keys; sudo umount $m
BOOT=45 APPEND="systemd.journald.forward_to_console=1" $vm up b el9 3000 2 > $OUT/up.log 2>&1; echo "up rc=$?"
c=$V/vm-b/console; cp $c $OUT/console.log
grep -a -E 'swb-start|sshd|eth0|virtio_net|Failed|FAILED|ordering cycle|denied' $c | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-200 | head -50
ip -br addr | grep -E 'swb0|tap-'; ip -br link | grep -E 'swb0|tap-'; ip neigh show dev swb0; ping -c 2 -W 2 192.168.77.11 | tail -2
timeout 6 ssh -v -i $V/key -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 root@$($vm ip b) true 2>&1 | grep -v '^debug1: identity' | tail -8
sudo iptables -S FORWARD | head -8; sudo iptables -S INPUT | head -5
