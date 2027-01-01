#!/bin/bash
# What this machine offers for tests with a real kernel.
echo "== cpu"; nproc; grep -m1 'model name' /proc/cpuinfo; grep -o -w -m1 'svm\|vmx' /proc/cpuinfo | head -1; free -m | head -2; df -h / /mnt 2>/dev/null
echo "== kernel"; uname -r; cat /etc/os-release | head -3
echo "== kvm"; ls -l /dev/kvm; sudo chmod 666 /dev/kvm; ls -l /dev/kvm
echo "== modules"; for m in nvme-tcp iscsi_tcp nbd xfs ublk_drv dm-multipath null_blk scsi_debug; do sudo modprobe $m && echo "$m ok" || echo "$m no"; done
echo "== tools"; for t in qemu-system-x86_64 docker podman nvme iscsiadm mkfs.xfs fio skopeo virt-make-fs; do printf '%s: ' $t; command -v $t || echo no; done; docker --version
echo "== kernels"
get() { curl -sS -L -o /dev/null -r 0-0 -w "%{http_code} %{url_effective}\n" "$1"; }
get https://vault.centos.org/altarch/7.9.2009/kernel/x86_64/Packages/kernel-4.19.113-300.el7.x86_64.rpm
get https://vault.centos.org/altarch/7.8.2003/kernel/x86_64/Packages/kernel-4.19.113-300.el7.x86_64.rpm
get https://vault.centos.org/altarch/7/kernel/x86_64/Packages/kernel-4.19.113-300.el7.x86_64.rpm
get https://dl.rockylinux.org/pub/rocky/9.7/BaseOS/x86_64/os/Packages/k/kernel-core-5.14.0-611.55.1.el9_7.x86_64.rpm
get https://dl.rockylinux.org/vault/rocky/9.7/BaseOS/x86_64/os/Packages/k/kernel-core-5.14.0-611.55.1.el9_7.x86_64.rpm
echo "== disk speed"; sudo dd if=/dev/zero of=/mnt/t bs=4k count=2000 oflag=dsync 2>&1 | tail -1; dd if=/dev/zero of=$HOME/t bs=1M count=1024 oflag=direct 2>&1 | tail -1
echo "== apt"; time (sudo apt-get update -qq && sudo apt-get install -y -qq qemu-system-x86 >/dev/null 2>&1); qemu-system-x86_64 --version | head -1
