#!/bin/bash
# gonevm.sh: gone.sh's look on the kernel of Rocky 9.7, in a VM
set -eu
export V=$HOME/swbvm; vm="bash $PWD/swbci/vm.sh"; mkdir -p out
cp "$(find . -name zz_gone_disk_test.go | head -1)" seaweed-block/core/csi/
( cd seaweed-block && CGO_ENABLED=0 go test -c -o ../csi.test ./core/csi )
$vm image el9 > out/img.log 2>&1 || { tail out/img.log; exit 1; }
$vm up v1 el9 2048 2 4 > out/up.log 2>&1 || { cat out/up.log; exit 1; }
cat > guest.sh <<'G'
set -eu
export PATH=$PATH:/usr/sbin; sudo() { "$@"; }
W() { WANT=$1 /root/csi.test -test.run TestRealGoneDisk -test.v; }
uname -r
sudo modprobe nvmet; sudo modprobe nvme-loop; sudo modprobe scsi_debug dev_size_mb=300 add_host=1 2>/dev/null || echo "no scsi_debug"
D=/var/lib/kubelet; DRV=block.csi.seaweedfs.com
m() { # disk fs name
  sudo mkfs.$2 -q $([ $2 = xfs ] && echo -f || echo -F) $1
  sudo mkdir -p $D/plugins/kubernetes.io/csi/$DRV/$3/globalmount "$D/pods/uid-$3/volumes/kubernetes.io~csi/pv/mount"
  sudo mount $1 $D/plugins/kubernetes.io/csi/$DRV/$3/globalmount
  sudo mount --bind $D/plugins/kubernetes.io/csi/$DRV/$3/globalmount "$D/pods/uid-$3/volumes/kubernetes.io~csi/pv/mount"; }
u() { sudo umount "$D/pods/uid-$1/volumes/kubernetes.io~csi/pv/mount" $D/plugins/kubernetes.io/csi/$DRV/$1/globalmount; }
look() { W $1 | grep -v "^===" ; }
truncate -s 400M /tmp/stay.img; L=$(sudo losetup -f --show /tmp/stay.img); m $L ext4 stays
rc=0
for fs in ext4 xfs; do
  echo "== nvme $fs"
  truncate -s 400M /tmp/$fs.img; B=$(sudo losetup -f --show /tmp/$fs.img)
  S=/sys/kernel/config/nvmet/subsystems/t$fs; P=/sys/kernel/config/nvmet/ports/1
  sudo mkdir -p $S/namespaces/1 $P; echo 1 | sudo tee $S/attr_allow_any_host >/dev/null
  echo $B | sudo tee $S/namespaces/1/device_path >/dev/null; echo 1 | sudo tee $S/namespaces/1/enable >/dev/null
  echo loop | sudo tee $P/addr_trtype >/dev/null; sudo ln -s $S $P/subsystems/
  echo "transport=loop,nqn=t$fs" | sudo tee /dev/nvme-fabrics >/dev/null; sleep 2
  C=$(grep -l "^t$fs$" /sys/class/nvme/nvme*/subsysnqn | xargs dirname); N=$(ls -d /sys/class/nvme-subsystem/*/nvme*n1 $C/nvme*n1 2>/dev/null | xargs -n1 basename | sort -u | while read n; do [ -b /dev/$n ] && [ "$(cat /sys/block/$n/device/subsysnqn 2>/dev/null)" = t$fs ] && echo $n; done | head -1)
  echo "controller $(basename $C) disk $N"; m /dev/$N $fs gone; DEV=$(cat /sys/block/$N/dev)
  look healthy || rc=1
  echo 1 | sudo tee $C/delete_controller >/dev/null; sleep 2
  ls -d /sys/dev/block/$DEV 2>&1 | tail -1; grep "uid-gone" /proc/self/mountinfo | cut -c1-200
  look gone || rc=1
  u gone; sudo rm $P/subsystems/t$fs
done
SD=$(basename "$(ls -d /sys/bus/pseudo/drivers/scsi_debug/adapter*/host*/target*/*/block/* 2>/dev/null | head -1)")
if [ -n "$SD" ]; then echo "== scsi $SD"; m /dev/$SD ext4 gone; look healthy || rc=1; echo 1 | sudo tee /sys/block/$SD/device/delete >/dev/null; sleep 1; look gone || rc=1; u gone; fi
echo "rc=$rc"; exit $rc
G
$vm put v1 guest.sh csi.test /root; $vm ssh v1 'bash /root/guest.sh' 2>&1 | tee out/guest.txt; exit ${PIPESTATUS[0]}
