#!/bin/bash
# gm.sh <rounds> <variants,comma> : the store on ext4 on a device whose flushes take 8 ms; variants in turn.
set -u
T=$PWD; n=$1; v=${2//,/ }; W=$T/w; mkdir -p $W
nproc; uname -r
sudo modprobe dm-delay || sudo apt-get install -y -q linux-modules-extra-$(uname -r) >/dev/null 2>&1; sudo modprobe dm-delay; sudo dmsetup targets | grep delay
build() { # name tree patches...
  local name=$1 tree=$2; shift 2
  rm -rf $W/t; cp -a $T/$tree $W/t
  for p in "$@"; do (cd $W/t && patch -s -p2 < $T/swbci/$p) || { echo "patch $p failed"; exit 1; }; done
  cp $T/swbci/zz_measure_test.go.txt $W/t/core/storage/zz_measure_test.go
  (cd $W/t && go test -c -o $W/$name.bin ./core/storage) || exit 1
}
for b in $v; do case $b in
  base) build base swbbase ;; pr) build pr seaweed-block ;; *) build $b seaweed-block $(echo $b | sed 's/+/.patch /g;s/$/.patch/') ;;
esac; done
sudo truncate -s 6G /mnt/img 2>/dev/null; L=$(sudo losetup -f --show --direct-io=on /mnt/img); S=$(sudo blockdev --getsz $L)
echo "0 $S delay $L 0 0 $L 0 0 $L 0 8" | sudo dmsetup create slow || { echo no-delay; exit 1; }
sudo mkfs.ext4 -q /dev/mapper/slow; sudo mkdir -p /slow; sudo mount /dev/mapper/slow /slow; sudo chmod 777 /slow
run() { MDIR=/slow WHICH=$1 timeout 200 env ${@:2} $W/$1.bin -test.run '^TestZZMeasure$' 2>&1 | grep -E "^(RES|DUMP)|FAIL|panic|flusher|sync=" ; }
run base SECS=1 SYNCERS=1 MIX=0 DUMP=3
while read -r c; do [ -z "$c" ] && continue; echo "## $c"
  for i in $(seq $n); do for b in $v; do run $b $c | grep RES; done; done
done <<< "$CASES"
