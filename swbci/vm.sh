#!/bin/bash
# vm.sh: machines with the kernels and the user land of CentOS 7 (4.19.113) and Rocky Linux 9.7 (5.14), with KVM, on one of GitHub's machines. Never on a workstation.
#   vm.sh image <el7|el9>...                            builds the root disks (once a job; kept in $V)
#   vm.sh up <name> <el7|el9> [MiB] [cpus] [data GiB]   boots a machine on 192.168.77.0/24; /dev/vdb is its data disk
#   vm.sh ip <name>                                     its address
#   vm.sh ssh <name> <command...>                       runs a command as root
#   vm.sh put <name> <local>... <dir>                   copies files in
#   vm.sh get <name> <path>... <dir>                    copies files out
#   vm.sh cut <name>                                    the machine loses its power
#   vm.sh boot <name>                                   it starts again from its disks as they are
#   vm.sh down <name>
set -u
v=$(cat /sys/class/dmi/id/sys_vendor)   # Amazon EC2 is also the vendor of the workstation: only with what GitHub's image has, and nothing of ours
case "$v" in "Microsoft Corporation") ok=1;; "Amazon EC2") [ -d /opt/hostedtoolcache ] && [ "$(id -un)" = runner ] && ! getent passwd | grep -q "^ec2" && ok=1;; esac
[ "${ok:-}" = 1 ] && [ "${GITHUB_ACTIONS:-}" = true ] || { echo "only on one of GitHub's machines (this one: vendor '$v', GITHUB_ACTIONS '${GITHUB_ACTIONS:-}')"; exit 1; }
[ -e /dev/kvm ] || { echo "this machine has no KVM"; exit 1; }
V=${V:-$HOME/swbvm}; mkdir -p $V; cmd=${1:-}; shift
SSH="-i $V/key -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=3 -o ServerAliveInterval=5 -o ServerAliveCountMax=3"

tools() {
	[ -e $V/tools.ok ] && return
	sudo chmod 666 /dev/kvm; command -v qemu-system-x86_64 > /dev/null || { sudo apt-get -qq update && sudo apt-get -qq -y install --no-install-recommends qemu-system-x86 qemu-utils > $V/apt.log 2>&1 || { tail -5 $V/apt.log; exit 1; }; }
	[ -e $V/key ] || ssh-keygen -q -t ed25519 -N '' -C swb -f $V/key
	sudo ip link add swb0 type bridge && sudo ip addr add 192.168.77.1/24 dev swb0 && sudo ip link set swb0 up
	sudo sysctl -qw net.ipv4.ip_forward=1; sudo iptables -t nat -A POSTROUTING -s 192.168.77.0/24 ! -d 192.168.77.0/24 -j MASQUERADE
	sudo iptables -I FORWARD -i swb0 -j ACCEPT; sudo iptables -I FORWARD -o swb0 -j ACCEPT
	: > $V/tools.ok; }

# What the machine does at each start: its name and address from the kernel's command line, and names of its own for iSCSI and NVMe.
common() { cat <<'X'
cat > /usr/sbin/swb-start <<'S'
#!/bin/bash
for x in $(cat /proc/cmdline); do case $x in swb.ip=*) a=${x#*=};; swb.name=*) n=${x#*=};; esac; done
hostname $n; echo $n > /etc/hostname; ip link set lo up
modprobe virtio_net 2>/dev/null; udevadm settle -t 30
e=; for i in $(seq 100); do for d in /sys/class/net/*; do [ -e $d/device ] && e=${d##*/}; done; [ -n "$e" ] && break; sleep 0.1; done
ip link set $e up; ip addr add $a/24 dev $e; ip route add default via 192.168.77.1
echo "swb-start: $n $a: $(ip -o -4 addr show 2>&1 | tr '\n' ' '); links: $(ls /sys/class/net | tr '\n' ' ')" > /dev/console
[ -e /etc/swb-named ] || { mkdir -p /etc/iscsi /etc/nvme; echo InitiatorName=iqn.2026-01.io.example:$n > /etc/iscsi/initiatorname.iscsi; u=$(cat /proc/sys/kernel/random/uuid); echo nqn.2014-08.org.nvmexpress:uuid:$u > /etc/nvme/hostnqn; echo $u > /etc/nvme/hostid; : > /etc/swb-named; }
echo 1048576 > /proc/sys/fs/nr_open; exit 0
S
chmod 755 /usr/sbin/swb-start
cat > /etc/systemd/system/swb-start.service <<'S'
[Unit]
DefaultDependencies=no
After=local-fs.target systemd-remount-fs.service systemd-udev-trigger.service
Before=network.target sshd.service iscsid.service
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/swb-start
[Install]
WantedBy=multi-user.target
S
mkdir -p /etc/systemd/network; ln -sf /dev/null /etc/systemd/network/99-default.link   # the card keeps the name eth0
ssh-keygen -A > /dev/null; mkdir -p /root/.ssh; chmod 700 /root/.ssh; cp /key.pub /root/.ssh/authorized_keys; chmod 600 /root/.ssh/authorized_keys
echo "root:$(head -c 18 /dev/urandom | base64)" | chpasswd
sed -i 's/^#*PermitRootLogin.*/PermitRootLogin yes/; s/^#*UseDNS.*/UseDNS no/; s/^GSSAPIAuthentication.*/GSSAPIAuthentication no/' /etc/ssh/sshd_config
systemctl enable sshd swb-start > /dev/null 2>&1; systemctl set-default multi-user.target > /dev/null 2>&1
for u in network firewalld NetworkManager-wait-online dnf-makecache.timer kdump chronyd auditd; do systemctl mask $u > /dev/null 2>&1; done
: > /etc/machine-id; : > /etc/fstab; echo 'LANG=C.UTF-8' > /etc/locale.conf
dracut -f --no-hostonly --no-hostonly-cmdline -o 'plymouth multipath dm lvm mdraid crypt nfs network' --add-drivers 'virtio_blk virtio_pci virtio_net ext4' /boot/swb-initrd $K 2>&1 | tail -15
cp /lib/modules/$K/vmlinuz /boot/swb-vmlinuz 2>/dev/null || cp /boot/vmlinuz-$K /boot/swb-vmlinuz
depmod $K; rm -rf /var/cache/yum /var/cache/dnf
[ -s /boot/swb-vmlinuz ] && [ -s /boot/swb-initrd ] || { echo "no kernel or no initrd for $K"; ls -l /boot /lib/modules/$K; exit 1; }
X
}
script() {
	case $1 in
	el7) cat <<'X'
set -e; rm -f /etc/yum.repos.d/*.repo
r() { printf '[%s]\nname=%s\nbaseurl=%s\ngpgcheck=0\n' $1 $1 $2 >> /etc/yum.repos.d/swb.repo; }
r base https://vault.centos.org/7.9.2009/os/x86_64/; r updates https://vault.centos.org/7.9.2009/updates/x86_64/; r kernel https://vault.centos.org/altarch/7.7.1908/kernel/x86_64/; r epel https://archives.fedoraproject.org/pub/archive/epel/7/x86_64/
K=4.19.113-300.el7.x86_64
yum -q -y install kernel-core-${K%.x86_64} kernel-modules-${K%.x86_64} dracut openssh-server iscsi-initiator-utils xfsprogs e2fsprogs python3 iproute iptables util-linux procps-ng hostname kmod lsof fio psmisc redis tar 2>&1 | grep -v -i 'nokey\|^$' | tail -5
set +e
[ -e /lib/modules/$K/vmlinuz ] || { echo "no kernel $K"; exit 1; }
X
	;;
	el9) cat <<'X'
set -e; rm -f /etc/yum.repos.d/*.repo
r() { printf '[%s]\nname=%s\nbaseurl=%s\ngpgcheck=0\n' $1 $1 $2 >> /etc/yum.repos.d/swb.repo; }
for x in BaseOS AppStream; do r $x https://dl.rockylinux.org/vault/rocky/9.7/$x/x86_64/os/; done
K=5.14.0-611.55.1.el9_7.x86_64
dnf -q -y install --setopt=install_weak_deps=False kernel-core-${K%.x86_64} kernel-modules-core-${K%.x86_64} kernel-modules-${K%.x86_64} dracut openssh-server iscsi-initiator-utils nvme-cli xfsprogs e2fsprogs python3 iproute iptables-nft util-linux procps-ng hostname kmod lsof fio psmisc redis mysql-server tar container-selinux 2>&1 | tail -5
set +e
X
	;; esac; common; }

case $cmd in
image) tools
	for k in "$@"; do [ -e $V/$k.img ] && continue
		( s=$SECONDS; case $k in el7) from=quay.io/centos/centos:7 ;; el9) from=quay.io/rockylinux/rockylinux:9.7 ;; esac
		docker rm -f swb-$k > /dev/null 2>&1; script $k > $V/$k.sh
		docker run --name swb-$k -v $V/key.pub:/key.pub:ro -v $V/$k.sh:/b.sh:ro $from bash /b.sh > $V/$k.log 2>&1 || { echo "image $k failed"; tail -30 $V/$k.log; exit 1; }
		m=$V/mnt-$k; mkdir -p $m; truncate -s 12G $V/$k.tmp; mkfs.ext4 -q -F -O ^orphan_file,^metadata_csum_seed $V/$k.tmp; sudo mount -o loop $V/$k.tmp $m
		( set -o pipefail; docker export swb-$k | sudo tar -x -C $m ) && [ -e $m/usr/lib/systemd/systemd ] && [ -x $m/usr/bin/bash ] || { echo "image $k: the copy of the root disk is not complete"; df -h $V | tail -1; exit 1; }; echo nameserver 8.8.8.8 | sudo tee $m/etc/resolv.conf > /dev/null; printf '127.0.0.1 localhost\n' | sudo tee $m/etc/hosts > /dev/null
		sudo cp $m/boot/swb-vmlinuz $V/$k.vmlinuz; sudo cp $m/boot/swb-initrd $V/$k.initrd; sudo chown $USER $V/$k.vmlinuz $V/$k.initrd; chmod 644 $V/$k.initrd; sudo rm -f $m/boot/*.img
		sudo umount $m; docker rm -f swb-$k > /dev/null; mv $V/$k.tmp $V/$k.img; echo "image $k: $(du -h $V/$k.img | cut -f1), $((SECONDS - s)) s" ) &
	done; wait; for k in "$@"; do [ -e $V/$k.img ] || exit 1; done ;;
up) n=$1 k=$2 mem=${3:-2048} cpu=${4:-2} gb=${5:-10}; tools; D=$V/vm-$n; mkdir -p $D; i=$(ls -d $V/vm-* | wc -l); [ -e $D/ip ] || echo 192.168.77.$((10 + i)) > $D/ip; a=$(cat $D/ip)
	sudo ip tuntap add dev tap-$n mode tap user $USER && sudo ip link set tap-$n master swb0 up
	# raw: a qcow2 keeps its tables in the memory of QEMU, and with cache=unsafe not even a sync in the guest writes them out: "cut" lost files of the root disk
	R=${ROOTDISK:-raw}; if [ $R = raw ]; then cp --sparse=always $V/$k.img $D/root.raw; else qemu-img create -q -f qcow2 -b $V/$k.img -F raw $D/root.qcow2; fi; truncate -s ${gb}G $D/data.img
	cat > $D/boot.sh <<X
exec qemu-system-x86_64 -name $n -enable-kvm -cpu host -M q35 -smp $cpu -m $mem -kernel $V/$k.vmlinuz -initrd $V/$k.initrd -append "root=/dev/vda rw console=ttyS0 net.ifnames=0 biosdevname=0 selinux=0 audit=0 panic=5 swb.ip=$a swb.name=$n \${APPEND:-}" \\
 -drive file=$D/root.$R,if=none,id=d0,format=$R,cache=unsafe -device virtio-blk-pci,drive=d0 -drive file=$D/data.img,if=none,id=d1,format=raw,cache=writeback -device virtio-blk-pci,drive=d1 \\
 -netdev tap,id=n0,ifname=tap-$n,script=no,downscript=no -device virtio-net-pci,netdev=n0,mac=52:54:00:77:00:$(printf %02x ${a##*.}) -device virtio-rng-pci -display none -serial file:$D/console -no-reboot -daemonize -pidfile $D/pid
X
	exec bash "$0" boot $n ;;
boot) n=$1 D=$V/vm-$1; s=$(date +%s%N); bash $D/boot.sh || exit 1
	end=$((SECONDS + ${BOOT:-90})); while [ $SECONDS -lt $end ]; do ssh $SSH root@$(cat $D/ip) true 2> /dev/null && { echo "$n up in $(( ($(date +%s%N) - s) / 1000000 )) ms, $(cat $D/ip)"; exit 0; }; kill -0 $(cat $D/pid) 2> /dev/null || break; sleep 0.25; done
	echo "$n does not answer"; tail -n 30 $D/console; grep -a -i -E 'swb-start|eth0|virtio_net|failed|ssh' $D/console | tail -n 20; ip -br addr | grep -E 'swb0|tap-'; ip neigh show dev swb0; exit 1 ;;
ip) cat $V/vm-$1/ip ;;
ssh) n=$1; shift; exec ssh $SSH root@$(cat $V/vm-$n/ip) "$@" ;;
put) n=$1; shift; d=${!#}; set -- "${@:1:$#-1}"; tar -cf - --transform 's,.*/,,' "$@" 2> /dev/null | ssh $SSH root@$(cat $V/vm-$n/ip) "mkdir -p $d && tar -xf - -C $d --no-same-owner" ;;
get) n=$1; shift; d=${!#}; set -- "${@:1:$#-1}"; mkdir -p $d; for f in "$@"; do scp -q -r $SSH root@$(cat $V/vm-$n/ip):"$f" $d/; done ;;
cut) kill -9 $(cat $V/vm-$1/pid); while kill -0 $(cat $V/vm-$1/pid) 2> /dev/null; do sleep 0.05; done; echo "$1 has no power" ;;
down) kill -9 $(cat $V/vm-$1/pid) 2> /dev/null; sudo ip link del tap-$1; rm -rf $V/vm-$1 ;;
*) sed -n 2,12p "$0"; exit 2 ;;
esac
