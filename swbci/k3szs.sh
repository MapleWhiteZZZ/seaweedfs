#!/bin/bash
# k3s.sh <nvme|iscsi> <stage>...: three el9 machines, each a k3s server and a storage node with a data disk of its own, the images built from this
# tree, the chart installed as docs/quickstart-kubernetes.md says, then the stages of k3stest.sh: pvc db kill drain cut master. Only on one of GitHub's machines.
#   python3 tools/gha.py run <name> <worktree> add=tools/gha/vm.sh add=tools/gha/k3s.sh add=tools/gha/k3stest.sh "sh name=nvme script=k3s.sh args='nvme pvc db'"
set -u
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only on one of GitHub's machines"; exit 1; }
PROTO=$1; shift
TOP=$PWD; OUT=${OUT:-$TOP/out}; W=$TOP/k3swork; mkdir -p $W/bin $W/files $OUT/logs
export V=$HOME/swbvm
vm="bash $TOP/swbci/vm.sh"
K3S=v1.28.15%2Bk3s1
NODES="n1 n2 n3"; ip_of() { echo 192.168.77.1${1#n}; }
t0=$SECONDS; say() { echo "[$((SECONDS - t0))s] $*"; }
die() { say "FAILED: $*"; collect; exit 1; }
on() { local n=$1; shift; $vm ssh $n "$@"; }
collect() {
	kubectl get nodes,sc,pvc,pv,volumeattachments -o wide > $OUT/logs/objects.txt 2>&1
	kubectl get pods,deploy,ds,sts -A -o wide > $OUT/logs/pods.txt 2>&1
	kubectl get events -A --sort-by=.lastTimestamp > $OUT/logs/events.txt 2>&1
	kubectl -n kube-system describe pods -l app.kubernetes.io/instance=sw-block > $OUT/logs/describe.txt 2>&1
	for p in $(kubectl -n kube-system get pods -o name 2>/dev/null | grep sw-); do
		f=$OUT/logs/${p#pod/}; timeout 30 kubectl -n kube-system logs $p --all-containers --prefix --tail=20000 > $f.log 2>&1
		timeout 30 kubectl -n kube-system logs $p --all-containers --prefix --previous --tail=3000 > $f.previous.log 2>/dev/null || rm -f $f.previous.log
	done
	for n in $NODES; do
		timeout 40 $vm ssh $n 'dmesg -T | tail -n 1500' > $OUT/logs/$n-dmesg.txt 2>&1
		timeout 40 $vm ssh $n 'journalctl -u k3s --no-pager | tail -n 3000' > $OUT/logs/$n-k3s.txt 2>&1
	done
	gzip -f $OUT/logs/*.log $OUT/logs/*-k3s.txt $OUT/logs/*-dmesg.txt 2>/dev/null
}

say "== images"
bash $TOP/swbci/vm.sh image el9 > $OUT/logs/vmimage.log 2>&1 & vmjob=$!
(
	set -e; cd $W/files
	for f in k3s k3s-airgap-images-amd64.tar.zst sha256sum-amd64.txt; do curl -fsSL --retry 3 -o $f https://github.com/k3s-io/k3s/releases/download/$K3S/$f; done
	grep -E ' (k3s|k3s-airgap-images-amd64.tar.zst)$' sha256sum-amd64.txt | sha256sum -c --quiet
	curl -fsSL --retry 3 -o install.sh https://raw.githubusercontent.com/k3s-io/k3s/$K3S/install.sh
) || die "k3s download"
( cd $TOP/seaweed-block && bash scripts/build-alpha-images.sh "$PWD" ) > $OUT/logs/build-images.log 2>&1 || { tail -20 $OUT/logs/build-images.log; die "image build (scripts/build-alpha-images.sh)"; }
others="registry.k8s.io/sig-storage/csi-provisioner:v5.2.0 registry.k8s.io/sig-storage/csi-attacher:v4.8.1 registry.k8s.io/sig-storage/csi-node-driver-registrar:v2.13.0 mysql:8.0 redis:7.2-alpine busybox:1.36"
for i in $others; do docker pull -q $i > /dev/null || die "pull $i"; done
docker save -o $W/files/images.tar sw-block:local sw-block-csi:local $others || die "docker save"
c=$(docker create sw-block:local) && docker cp $c:/usr/local/bin/sw-block $W/bin/sw-block && docker rm $c > /dev/null || die "no sw-block CLI"
cp $W/files/k3s $W/bin/k3s; chmod 755 $W/bin/k3s; ln -sf k3s $W/bin/kubectl; export PATH=$W/bin:$PATH
docker system prune -af > /dev/null 2>&1
wait $vmjob || { tail -20 $OUT/logs/vmimage.log; die "vm image"; }
sudo e2fsck -fy $V/el9.img > /dev/null 2>&1; truncate -s 30G $V/el9.img; sudo resize2fs $V/el9.img > /dev/null 2>&1 || die "resize2fs"
say "images ready; $(du -h $W/files/images.tar | cut -f1) of container images"

say "== three machines"
for n in $NODES; do $vm up $n el9 4096 2 20 > $OUT/logs/up-$n.log 2>&1 || { tail -30 $OUT/logs/up-$n.log; die "up $n"; }; done
# a node as the quick start asks for it: iscsid, and the data disk mounted on the durable root before the first volume
node_prep='set -e
mkfs.ext4 -q -F /dev/vdb; mkdir -p /var/lib/sw-block; echo "/dev/vdb /var/lib/sw-block ext4 defaults 0 0" >> /etc/fstab; systemctl daemon-reload; mount /var/lib/sw-block
systemctl enable --now iscsid > /dev/null 2>&1
printf "%s\n" overlay br_netfilter > /etc/modules-load.d/k8s.conf
for m in overlay br_netfilter nf_conntrack xt_comment xt_multiport xt_statistic xt_mark xt_conntrack xt_addrtype vxlan; do modprobe $m || echo "no module $m"; done
printf "%s\n" "192.168.77.11 n1" "192.168.77.12 n2" "192.168.77.13 n3" >> /etc/hosts'
for n in $NODES; do
	on $n "$node_prep" > $OUT/logs/prep-$n.log 2>&1 || { tail $OUT/logs/prep-$n.log; die "prepare $n"; }
	grep 'no module' $OUT/logs/prep-$n.log | head -3
	$vm put $n $W/files/k3s $W/files/k3s-airgap-images-amd64.tar.zst $W/files/install.sh $W/files/images.tar /root/files || die "copy to $n"
done
say "== k3s"
for n in $NODES; do
	[ $n = n1 ] && join=--cluster-init || join="--server https://$(ip_of n1):6443"
	on $n "set -e; install -m755 /root/files/k3s /usr/local/bin/k3s; mkdir -p /var/lib/rancher/k3s/agent/images; mv /root/files/k3s-airgap-images-amd64.tar.zst /root/files/images.tar /var/lib/rancher/k3s/agent/images/
INSTALL_K3S_SKIP_DOWNLOAD=true INSTALL_K3S_SKIP_SELINUX_RPM=true INSTALL_K3S_SELINUX_WARN=true K3S_TOKEN=swb-throwaway INSTALL_K3S_EXEC='server $join --node-ip $(ip_of $n) --flannel-iface eth0 --disable traefik --disable servicelb --disable metrics-server --disable local-storage' sh /root/files/install.sh" > $OUT/logs/k3s-$n.log 2>&1 || { tail -20 $OUT/logs/k3s-$n.log; on $n 'journalctl -u k3s --no-pager | tail -30'; die "k3s on $n"; }
done
mkdir -p $HOME/.kube; on n1 cat /etc/rancher/k3s/k3s.yaml | sed "s/127.0.0.1/$(ip_of n1)/" > $HOME/.kube/config; chmod 600 $HOME/.kube/config; export KUBECONFIG=$HOME/.kube/config
for i in $(seq 60); do [ "$(kubectl get nodes --no-headers 2>/dev/null | grep -c ' Ready ')" = 3 ] && break; sleep 3; done
[ "$(kubectl get nodes --no-headers | grep -c ' Ready ')" = 3 ] || { kubectl get nodes; die "3 nodes are not Ready"; }
# k3s imports what is in its images directory at every start: once is enough, and a node that boots again is not slowed by it
for n in $NODES; do
	on $n "k3s ctr -n k8s.io images ls -q | grep -c -E 'sw-block|mysql:|redis:|busybox:|sig-storage' ; rm -f /var/lib/rancher/k3s/agent/images/*" > $OUT/logs/images-$n.log 2>&1
	[ "$(head -1 $OUT/logs/images-$n.log)" -ge 8 ] || { cat $OUT/logs/images-$n.log; die "images on $n"; }
done
# two DNS replicas, as a cluster of three would have: the volumes find blockmaster by name
kubectl -n kube-system rollout status deploy/coredns --timeout=120s > /dev/null || die "coredns"
kubectl -n kube-system scale deploy coredns --replicas=2 > /dev/null
say "k3s $(kubectl get nodes --no-headers | awk '{print $1"="$2"/"$5}' | tr '\n' ' ')"

say "== chart, as the quick start says ($PROTO, 3 replicas, sync-quorum)"
cd $TOP/seaweed-block
p=; [ $PROTO = nvme ] && p="--protocol nvme"
case " $* " in *" three "*) p="$p --blockmasters 3"; say "three blockmasters" ;; esac
sw-block ops generate-helm-values --out $OUT/values.day1.yaml --replication-factor 3 --ack-profile sync-quorum $p --image sw-block:local --csi-image sw-block-csi:local > $OUT/logs/generate.log 2>&1 || { cat $OUT/logs/generate.log; die "generate-helm-values"; }
# without --pool-size generate-helm-values writes totalBytes of 1 GiB, and a larger claim is not placed. The pvc stage shows that; the others need room.
case " $* " in *" pvc "*) ;; *) sed -i -e 's/^\( *\)totalBytes: 1073741824$/\1totalBytes: 10737418240/' -e 's/^\( *\)pool: default$/&\n\1totalBytes: 10737418240\n\1freeBytes: 10737418240/' $OUT/values.day1.yaml; say "totalBytes of 10 GiB for $(grep -c 'totalBytes: 10737418240' $OUT/values.day1.yaml) blockNodes" ;; esac
ids=$(awk '/^blockNodes:/{f=1; next} f && /^[^ -]/{f=0} f && /^ *- name:/{print $3}' $OUT/values.day1.yaml)
say "the quick start's awk line reads the server ids: '$(echo $ids)'"
[ -n "$ids" ] || { ids=$(grep -E '^ *-? *name: n[0-9]' $OUT/values.day1.yaml | awk '{print $NF}'); say "read by hand instead: $(echo $ids)"; }
bash scripts/k8s-alpha-certs.sh kube-system $W/tls $ids > $OUT/logs/certs.log 2>&1 || { tail $OUT/logs/certs.log; die "certificates"; }
# heal: the node plugin deletes the pods whose filesystem stopped
heal=; case " $* " in *" heal "*) heal="--set csiNode.deleteDeadFilesystemPods=true"; say "csiNode.deleteDeadFilesystemPods is on" ;; esac
cat > $OUT/values.zs.yaml <<'Y'
blockmaster: {iscsiPortalPort: 3259}
network: {externalISCSI: true, rejectLoopbackPublishTargets: true}
replication: {ackProfile: sync-quorum, expectedSlotsPerVolume: 3, writeThrough: true}
compat: {launcherReplicationAckFlag: true}
chap: {enabled: true, username: zstack, secret: a-secret-of-16-or-more}
Y
helm install sw-block charts/seaweed-block --namespace kube-system --create-namespace -f $OUT/values.day1.yaml -f $OUT/values.zs.yaml $heal --wait --timeout 6m > $OUT/logs/helm.log 2>&1 || { tail -15 $OUT/logs/helm.log; kubectl -n kube-system get pods -o wide; die "helm install"; }
kubectl -n kube-system get deploy,ds,pods -l app.kubernetes.io/instance=sw-block -o wide > $OUT/logs/ready.txt 2>&1
say "installed: $(kubectl -n kube-system get pods -o wide --no-headers | grep -E 'sw-|coredns' | awk '{print $1":"$3"@"$7}' | sed 's/-[a-z0-9]\{8,10\}-[a-z0-9]\{5\}:/:/' | tr '\n' ' ')"
cp $OUT/values.day1.yaml $OUT/logs/values.day1.yaml; sed -i 's/^\( *secret: \).*/\1hidden/' $OUT/logs/values.day1.yaml

cd $TOP
export TOP OUT W PROTO
/usr/bin/python3 -c 'import pymysql' 2>/dev/null || { sudo apt-get -qq update > /dev/null 2>&1; sudo apt-get -qq -y install --no-install-recommends python3-pymysql > /dev/null 2>&1 || die "pymysql"; }
rc=0; /usr/bin/python3 -u $TOP/swbci/zstest.py "$@" || rc=1
say "== logs"; collect
rm -f $OUT/values.day1.yaml
say "done, rc=$rc"
exit $rc
