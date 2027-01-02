#!/bin/bash
# what is left on the root disk of a test VM after "cut": files written, sync, 60 s, kill -9 of QEMU, boot
export V=$HOME/swbvm; vm="bash $PWD/swbci/vm.sh"; $vm image el9 2>&1 | tail -2
for i in 1 2 3; do for k in qcow2 raw; do
	n=$k$i; s=$SECONDS; ROOTDISK=$k $vm up $n el9 2048 2 5 | tail -1; echo "up took $((SECONDS - s)) s"
	$vm ssh $n 'mkdir -p /root/t; cd /root/t; for d in $(seq 40); do mkdir d$d; for f in $(seq 50); do head -c $((RANDOM * 4)) /dev/urandom > d$d/f$f; done; done; find . -type f | sort | xargs sha256sum > /dev/shm/sums; sync; cat /dev/shm/sums' > sums.$n
	sleep 60; $vm cut $n; BOOT=60 $vm boot $n > boot.$n 2>&1; rc=$?; tail -1 boot.$n | cut -c1-200
	if [ $rc = 0 ]; then $vm ssh $n 'cd /root/t 2>/dev/null && find . -type f | sort | xargs -r sha256sum' > after.$n; $vm ssh $n 'dmesg | grep -c "EXT4-fs error"' > err.$n; else : > after.$n; echo "no boot" > err.$n; fi
	echo "RESULT $k round $i: $(wc -l < sums.$n) files written and synced, $(comm -12 <(sort sums.$n) <(sort after.$n) | wc -l) are as written, $(wc -l < after.$n) are there, boot rc=$rc, EXT4 errors $(cat err.$n)"
	$vm down $n
done; done
