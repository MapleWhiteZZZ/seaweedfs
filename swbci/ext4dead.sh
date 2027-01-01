#!/bin/bash
# ext4dead.sh: how ext4 and XFS look on el9 (5.14) and el7 (4.19) after their disk has failed, and after it is back. Only on one of GitHub's machines.
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only on one of GitHub's machines"; exit 1; }
export V=$HOME/swbvm; vm="bash $PWD/swbci/vm.sh"
$vm image el9 el7 > out/img.log 2>&1 || { tail out/img.log; exit 1; }
cat > guest.sh <<'G'
uname -r; command -v dmsetup > /dev/null || { echo no dmsetup; }
S=$(blockdev --getsz /dev/vdb); H=$((S/2))
look() {
	echo "--- $1"; grep " $M " /proc/self/mountinfo | cut -c1-200
	d=$(basename $(readlink -f /dev/mapper/t)); echo "stat: $(stat -c ok $M 2>&1); statvfs+access: $(python3 -c 'import os,sys; m=sys.argv[1]; print(hex(os.statvfs(m).f_flag), os.access(m,os.W_OK))' $M 2>&1 | tail -1); now=$(date +%s) sysfs=$(stat -c %i /sys/fs/ext4/$d 2>/dev/null)"
	for f in errors_count first_error_time last_error_time first_error_func last_error_func first_error_errcode last_error_errcode; do [ -e /sys/fs/ext4/$d/$f ] && echo -n "$f=$(cat /sys/fs/ext4/$d/$f) "; done; echo
	[ -e /proc/fs/ext4/$d/options ] && echo "options: $(tr '\n' ' ' < /proc/fs/ext4/$d/options)"
	ls /proc/fs/jbd2/ 2>/dev/null | tr '\n' ' '; echo; }
for fs in ext4 xfs; do for how in sync buffered idle; do
	M=/mnt/$fs-$how; mkdir -p $M
	dmsetup create t --table "0 $H linear /dev/vdb 0" || exit 1; mkfs.$fs $( [ $fs = ext4 ] && echo -q -F || echo -q -f ) /dev/mapper/t; mount /dev/mapper/t $M; dmesg -C
	echo; echo "===== $fs $how"; dd if=/dev/zero of=$M/a bs=4k count=100 conv=fsync 2>/dev/null; look healthy
	dmsetup suspend --noflush --nolockfs t; dmsetup load t --table "0 $H error"; dmsetup resume t
	case $how in
	sync) for i in 1 2 3; do dd if=/dev/zero of=$M/b$i bs=4k count=10 oflag=dsync 2>&1 | tail -1; done ;;
	buffered) timeout 20 dd if=/dev/zero of=$M/b bs=4k count=10 2>&1 | tail -1; sleep 40 ;;
	idle) sleep 40 ;;
	esac
	look "disk gone"; dmesg | grep -E "abort|read-only|emergency|hut" | tail -3
	dmsetup suspend --noflush --nolockfs t; dmsetup load t --table "0 $H linear /dev/vdb 0"; dmsetup resume t
	echo "write after it is back: $(dd if=/dev/zero of=$M/c bs=4k count=1 oflag=dsync 2>&1 | tail -1)"; look "disk back"
	dmesg | grep -v dm- | tail -2; dmesg | tail -8 | cut -c1-160
	umount $M; mount /dev/mapper/t $M && look "mounted again" && umount $M
	dmsetup remove t
done; done
G
for s in el9 el7; do $vm up v$s $s 2048 2 4 > out/up-$s.log 2>&1 || cat out/up-$s.log; $vm ip v$s; done
for s in el9 el7; do ( $vm put v$s guest.sh /root && timeout 900 $vm ssh v$s 'bash /root/guest.sh' > out/$s.txt 2>&1 ) & done; wait
cat out/el9.txt out/el7.txt
