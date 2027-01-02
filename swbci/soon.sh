#!/bin/bash
# container images imported by k3s, 4 minutes, "cut", boot: which files of the images are not as they were
export V=$HOME/swbvm; vm="bash $PWD/swbci/vm.sh"; W=$PWD/rdw; mkdir -p $W; K3S=v1.28.15%2Bk3s1
$vm image el9 2>&1 | tail -2
for f in k3s k3s-airgap-images-amd64.tar.zst; do curl -fsSL --retry 3 -o $W/$f https://github.com/k3s-io/k3s/releases/download/$K3S/$f; done
curl -fsSL --retry 3 -o $W/install.sh https://raw.githubusercontent.com/k3s-io/k3s/$K3S/install.sh
for i in mysql:8.0 redis:7.2-alpine busybox:1.36; do docker pull -q $i; done; docker save -o $W/images.tar mysql:8.0 redis:7.2-alpine busybox:1.36
sudo e2fsck -fy $V/el9.img > /dev/null 2>&1; truncate -s 30G $V/el9.img; sudo resize2fs $V/el9.img > /dev/null 2>&1
S='cd /var/lib/rancher/k3s/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots 2>/dev/null && find . -type f -path "*/fs/*" -print0 | sort -z | xargs -0 -r sha256sum'
go() { # kind sync
	local n=$1$2 k=$1 y=$2
	$vm ssh $n "set -e; printf 'overlay\nbr_netfilter\n' > /etc/modules-load.d/k8s.conf; modprobe -a overlay br_netfilter nf_conntrack xt_comment xt_multiport xt_statistic xt_mark xt_conntrack xt_addrtype vxlan || true; echo \"\$(ip -4 -o addr show eth0 | awk '{print \$4}' | cut -d/ -f1) $n\" >> /etc/hosts" > /dev/null 2>&1
	$vm put $n $W/k3s $W/k3s-airgap-images-amd64.tar.zst $W/install.sh $W/images.tar /root/files
	$vm ssh $n "install -m755 /root/files/k3s /usr/local/bin/k3s; mkdir -p /var/lib/rancher/k3s/agent/images; mv /root/files/*.zst /root/files/images.tar /var/lib/rancher/k3s/agent/images/
INSTALL_K3S_SKIP_DOWNLOAD=true INSTALL_K3S_SKIP_SELINUX_RPM=true INSTALL_K3S_SELINUX_WARN=true INSTALL_K3S_EXEC='server --cluster-init --flannel-iface eth0 --disable traefik --disable servicelb --disable metrics-server --disable local-storage' sh /root/files/install.sh" > inst.$n 2>&1 || tail -5 inst.$n
	for i in $(seq 60); do [ "$($vm ssh $n "k3s ctr -n k8s.io images ls -q 2>/dev/null | grep -c -E 'mysql:|redis:|busybox:'" 2>/dev/null)" -ge 3 ] 2>/dev/null && break; sleep 3; done
	$vm ssh $n 'rm -f /var/lib/rancher/k3s/agent/images/*'; t=$SECONDS
	sleep 60; echo "before the first container of mysql on $n: $($vm ssh $n "find /var/lib/rancher/k3s/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots -name mysqld -type f | wc -l") mysqld files unpacked" > mem.$n
	$vm ssh $n 'timeout 60 k3s ctr -n k8s.io run --rm docker.io/library/mysql:8.0 first mysqld --version 2>&1 | tail -1' > /dev/null; t=$SECONDS
	if [ $y = ref ]; then $vm ssh $n "$S" > sums; touch ref.done; return; fi
	w=${y#s}; while [ $((SECONDS - t)) -lt $w ]; do sleep 0.2; done; $vm ssh $n 'grep -E "^Dirty:" /proc/meminfo | tr -s " "' >> mem.$n; [ $y != $w ] && $vm ssh $n 'sync -f /'
	$vm cut $n > /dev/null; BOOT=90 $vm boot $n > boot.$n 2>&1; rc=$?
	$vm ssh $n "$S" > after.$n; $vm ssh $n 'dmesg | grep -E "EXT4-fs.*(vda|error)|JBD2" | head -5' > dm.$n
	sleep 20; r=$($vm ssh $n 'timeout 60 k3s ctr -n k8s.io run --rm docker.io/library/mysql:8.0 x$RANDOM docker-entrypoint.sh mysqld --version 2>&1 | tail -1' 2>&1 | tail -1)
	while [ ! -e ref.done ]; do sleep 1; done
	strip() { sed -E 's, \./[0-9]+/fs/, ,' "$1" | sort; }; strip sums > want.$n; strip after.$n > have.$n
	comm -23 want.$n have.$n > bad.$n; E=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
	echo "RESULT $k, cut $w s after the first container$([ $y != $w ] && echo ', synced'): of $(wc -l < want.$n) files $(wc -l < bad.$n) are not as they should be, $(grep $E have.$n | wc -l) are empty (in the image: $(grep $E want.$n | wc -l)); entrypoint: $(grep docker-entrypoint have.$n | sort -u | cut -c1-12 | tr '\n' ' ')want $(grep docker-entrypoint want.$n | sort -u | cut -c1-12 | tr '\n' ' '); mysqld: $r; $(tr '\n' ' ' < mem.$n)"
}
for x in "raw ref" "raw $1" "qcow2 $1"; do k=${x% *} y=${x#* }; ROOTDISK=$k $vm up $k$y el9 4096 2 5 | tail -1; done
for x in "raw ref" "raw $1" "qcow2 $1"; do go $x & done; wait
