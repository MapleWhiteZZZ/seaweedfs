#!/bin/bash
# rest.sh <slow|fast> <rounds> <case set>: the store on ext4, two builds in turn, the order changes each round.
# slow: a device that holds each flush for 8 ms; fast: the disk of the machine.
set -u
T=$PWD; kind=$1; n=$2; set=$3; W=$T/w; mkdir -p $W; nproc; uname -r
for p in "base swbbase" "head seaweed-block"; do set -- $p
  cp $T/swbci/zz_rest_test.go.txt $T/$2/core/storage/zz_rest_test.go
  (cd $T/$2 && go test -c -o $W/$1.bin ./core/storage) || exit 1
  rm $T/$2/core/storage/zz_rest_test.go
done
# a third build: the rest ends at an eighth of the log
V="base head"
if [ "${EIGHTH:-}" = 1 ] || [ $set -ge 5 ] 2>/dev/null; then V="base head eighth"
  sed -i 's/restBelow = 0.25/restBelow = 0.125/' seaweed-block/core/storage/flusher.go; cp $T/swbci/zz_rest_test.go.txt seaweed-block/core/storage/zz_rest_test.go
  (cd seaweed-block && go test -c -o $W/eighth.bin ./core/storage) || exit 1
fi
if [ $kind = slow ]; then
  sudo modprobe dm-delay 2>/dev/null || { sudo apt-get update -q >/dev/null 2>&1; sudo apt-get install -y -q linux-modules-extra-$(uname -r) >/dev/null 2>&1; sudo modprobe dm-delay; }
  sudo truncate -s 6G /mnt/img; L=$(sudo losetup -f --show --direct-io=on /mnt/img); S=$(sudo blockdev --getsz $L)
  echo "0 $S delay $L 0 0 $L 0 0 $L 0 8" | sudo dmsetup create slow || { echo no-delay; exit 1; }
  sudo mkfs.ext4 -q /dev/mapper/slow; sudo mkdir -p /slow; sudo mount /dev/mapper/slow /slow; sudo chmod 777 /slow; D=/slow
else D=$W/d; mkdir -p $D; fi
df -T $D | tail -1
case $set in
1) C="SYNCERS=1 PLAIN=1 READS=1 PACE=500us
SYNCERS=8 PLAIN=1 READS=1 PACE=500us
SYNCERS=1
SYNCERS=8" ;;
2) C="PLAIN=1
PLAIN=8
PLAIN=1 READS=1 PACE=1ms
SYNCERS=1 BULK=1 BULKPACE=2ms" ;;
3) C="SYNCERS=1 PLAIN=1 READS=1 PACE=500us BURST=32
SYNCERS=1 BULK=1 BULKPACE=2ms BURST=32
SYNCERS=8 BURST=48" ;;
4) C="SYNCERS=1 PLAIN=1 READS=1 PACE=500us SECS=60
SYNCERS=8 SECS=60" ;;
5) C="SYNCERS=1 PLAIN=1 READS=1 PACE=500us BURST=32
SYNCERS=1 PLAIN=1 READS=1 PACE=500us" ;;
6) C="SYNCERS=8 BURST=32
SYNCERS=8 BURST=40
SYNCERS=8 BURST=48" ;;
7) C="SYNCERS=1 BULK=1 BULKPACE=2ms BURST=40
SYNCERS=1 BULK=1 BULKPACE=2ms BURST=48" ;;
8) C="SYNCERS=1 PLAIN=1 READS=1 PACE=500us
SYNCERS=8 PLAIN=1 READS=1 PACE=500us
SYNCERS=8
SYNCERS=1 BULK=1 BULKPACE=2ms" ;;
kill) C="SYNCERS=8
SYNCERS=1 PLAIN=1 READS=1 PACE=500us
SYNCERS=1 BULK=1 BULKPACE=2ms
FILL=10
FILL=250" ;;
esac
t='^TestZZRest$'; [ $set = kill ] && t='^TestZZKill$'
while read -r c; do echo "## $kind $c"
  for i in $(seq $n); do
    [ $((i % 2)) = 1 ] && o=$V || o=$(echo $V | tr ' ' '\n' | tac | tr '\n' ' ')
    for b in $o; do env MDIR=$D WHICH=$b SECS=4 $c timeout 200 $W/$b.bin -test.run $t 2>&1 | grep -E '^(RES|KILL)|FAIL|panic|_test.go'; done
  done
done <<< "$C"
