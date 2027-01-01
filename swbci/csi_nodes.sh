#!/bin/bash
# csi_nodes.sh <node> <proto[+proto]> <limit> <test>…: the driver's calls of seq_test.go and sanity_test.go in a container with the packages of the CSI image, beside another
# container that is the node: the iscsid and iscsiadm of a distribution, process 1 of the plugin's PID namespace (as with hostPID), and /etc/iscsi shared (as in the chart).
set -u
NODE=$1 PROTO=${2//+/ } LIMIT=$3; shift 3
TOP=$PWD W=$(mktemp -d) D="sudo docker"
echo "kernel $(uname -r), node $NODE"
for m in iscsi_tcp nvme-tcp; do
  sudo modprobe $m 2>/dev/null && continue
  sudo apt-get update -qq >/dev/null; sudo apt-get install -y -qq "linux-modules-extra-$(uname -r)" >/dev/null 2>&1; sudo modprobe $m || { echo "no $m"; exit 1; }
done
sudo systemctl stop iscsid.socket iscsid.service open-iscsi.service multipathd.socket multipathd.service 2>/dev/null
cp swbci/seq_test.go seaweed-block/core/csi/zz_seq_test.go; cp swbci/sanity_test.go seaweed-block/core/csi/zz_sanity_test.go
mkdir -p "$W"/{plugin,node,seq,iscsi}
(cd seaweed-block && CGO_ENABLED=0 go test -c -o "$W/plugin/csi.test" ./core/csi) || exit 1
GOBIN=$W/seq CGO_ENABLED=0 go install github.com/kubernetes-csi/csi-test/v5/cmd/csi-sanity@v5.7.0 2>&1 | grep -v downloading
{ sed -n '/^FROM debian/,/rm -rf/p' seaweed-block/deploy/k8s/g15b/Dockerfile.blockcsi; echo 'COPY csi.test /usr/local/bin/csi.test'; } > "$W/plugin/Dockerfile"
case $NODE in
  el9) printf 'FROM rockylinux/rockylinux:9\nRUN dnf -y -q install iscsi-initiator-utils util-linux procps-ng\n' ;;
  el7) printf 'FROM centos:7\nRUN sed -i -e "s|^mirrorlist=|#&|" -e "s|^#baseurl=http://mirror.centos.org|baseurl=http://vault.centos.org|" /etc/yum.repos.d/CentOS-*.repo && yum -y -q install iscsi-initiator-utils util-linux\n' ;;
  ubuntu24) printf 'FROM ubuntu:24.04\nRUN apt-get update -qq && apt-get install -y -qq open-iscsi >/dev/null\n' ;;
  debian12) printf 'FROM debian:bookworm\nRUN apt-get update -qq && apt-get install -y -qq open-iscsi >/dev/null\n' ;;
esac > "$W/node/Dockerfile"
for i in plugin node; do $D build -q -t $i "$W/$i" > "$W/$i.log" 2>&1 || { echo "image $i:"; tail -n 20 "$W/$i.log"; exit 1; }; done
$D run --rm -v "$W/iscsi:/out" node cp -a /etc/iscsi/. /out/
echo "InitiatorName=iqn.2026-05.example:node" | sudo tee "$W/iscsi/initiatorname.iscsi" >/dev/null
$D run -d --name node --privileged --net=host -v /dev:/dev -v "$W/iscsi:/etc/iscsi" node sh -c 'mkdir -p /run/lock /var/lock; iscsid -f -d 3 > /iscsid.log 2>&1 & exec sleep infinity' >/dev/null
sleep 3
echo "open-iscsi of the node: $($D exec node sh -c 'rpm -q iscsi-initiator-utils 2>/dev/null || dpkg-query -W open-iscsi'); $($D exec node iscsiadm --version)"
echo "open-iscsi of the CSI image: $($D run --rm plugin dpkg-query -W open-iscsi); node.startup of the node: $(sudo grep -E '^ *node.startup' "$W/iscsi/iscsid.conf")"
bad=0
for t in "$@"; do
  echo "== $t ($PROTO)"
  $D run --rm --privileged --net=host --pid=container:node -v /dev:/dev -v /run/udev:/run/udev:ro -v "$W/iscsi:/etc/iscsi" -v "$W/seq:/data/seq:rshared" \
    -e SWB_SEQ=/data/seq -e "SWB_PROTO=$PROTO" plugin /usr/local/bin/csi.test -test.v -test.timeout "$LIMIT" -test.run "^$t\$" 2>&1 | grep -v '^=== '
  rc=${PIPESTATUS[0]}; echo "$t rc=$rc"; [ "$rc" = 0 ] || { bad=1; echo "iscsid says:"; $D exec node tail -n 12 /iscsid.log; }
  echo "sessions in the kernel: $(ls /sys/class/iscsi_session 2>/dev/null | wc -l)"
done
$D exec node cat /iscsid.log > "$OUT/iscsid.log" 2>/dev/null; sudo dmesg | tail -n 60 > "$OUT/dmesg.log"
exit $bad
