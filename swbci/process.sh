#!/bin/bash
# The process-level tests as the "process" suite of block-test.yml runs them, on the change.
# With red=NAME in $1, that test then runs on the code before the change with the test file of the change.
set -u
TOP=$PWD
cd seaweed-block
export RUNNER_TEMP=$(mktemp -d) CI_EVIDENCE_DIR=$TOP/out SWBLOCK_TEST_LOG_DIR=$TOP/out/daemon-logs KZ_RUN=1 KZ_SIZE=1G F1_RUN=1 TEST_TIMEOUT=15m
bins=$RUNNER_TEMP/swblock-bins; mkdir -p "$bins" "$SWBLOCK_TEST_LOG_DIR"
for b in blockmaster blockvolume sw-block; do go build -o "$bins/$b" "./cmd/$b" || exit 1; done
go test -c -tags 'subprocess chunkstore_integration' -o "$bins/blockvolume.test" ./cmd/blockvolume || exit 1
go test -c -o "$bins/blockcsi.test" ./cmd/blockcsi || exit 1
go build -tags kzhold -o "$RUNNER_TEMP/blockvolume-kzhold" ./cmd/blockvolume || exit 1
export SWBLOCK_TEST_BINS=$bins KZ_HOLD_BIN=$RUNNER_TEMP/blockvolume-kzhold
# The pinned SeaweedFS release of block-test.yml, checked against its sha256.
weed=$RUNNER_TEMP/weed.tar.gz
curl -fsSL --retry 3 -o "$weed" https://github.com/seaweedfs/seaweedfs/releases/download/4.58/linux_amd64.tar.gz
echo "3cb3b788cd8fee3405599af32ac06a47f19d9087b4beed57239befe765f2b7d7  $weed" | sha256sum -c - || exit 1
tar -xzf "$weed" -C "$RUNNER_TEMP" weed
export CHUNKSTORE_WEED=$RUNNER_TEMP/weed CHUNKSTORE_WEED_DEGRADED_GROWTH=1 CHUNKSTORE_WEED_PLACEMENT_ONLY=1
(
set -euo pipefail
# SHARDS parallel shards, balanced by their last measured times
# (.github/process-level-seconds.txt). Each shard is its own sequence
# of test processes with its own slice of the test port ranges
# (SWBLOCK_TEST_PORT_SHARD) and its own TMPDIR; the gate judges every
# named test from all the shards together.
names=.github/process-level-tests.txt
# The manifest tags CSI entries; every other name uses blockvolume.test.
# The final checker still requires the complete, unsplit manifest.
awk '!/# package=blockcsi/' "$names" > "$RUNNER_TEMP/blockvolume-names.txt"
awk '/# package=blockcsi/ {sub(/#.*/, ""); if ($0 ~ /[^[:space:]]/) print}' "$names" > "$RUNNER_TEMP/blockcsi-names.txt"
test -s "$RUNNER_TEMP/blockcsi-names.txt"
shards=4
python3 -I .github/scripts/shard-named-tests.py "$RUNNER_TEMP/blockvolume-names.txt" .github/process-level-seconds.txt "$shards" "$RUNNER_TEMP/shard"
pids=()
for k in $(seq 1 "$shards"); do
  mkdir -p "$RUNNER_TEMP/tmp-$k"
  SWBLOCK_TEST_PORT_SHARD=$k SWBLOCK_TEST_PORT_SHARDS=$shards TMPDIR="$RUNNER_TEMP/tmp-$k" \
    bash .github/scripts/run-named-tests.sh "$SWBLOCK_TEST_BINS/blockvolume.test" "$RUNNER_TEMP/shard/$k.txt" \
    "$RUNNER_TEMP/process-level-$k.json" "$RUNNER_TEMP/process-level-$k.status" "$TEST_TIMEOUT" cmd/blockvolume \
    >"$RUNNER_TEMP/process-level-$k.log" 2>&1 &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p" || true; done
for k in $(seq 1 "$shards"); do sed "s/^/[shard $k] /" "$RUNNER_TEMP/process-level-$k.log"; done
# CSI uses the same per-case isolation, timeout and verdict as the shards.
TEST_PKG=github.com/seaweedfs/seaweed-block/cmd/blockcsi \
  bash .github/scripts/run-named-tests.sh "$SWBLOCK_TEST_BINS/blockcsi.test" "$RUNNER_TEMP/blockcsi-names.txt" \
  "$RUNNER_TEMP/process-level-csi.json" "$RUNNER_TEMP/process-level-csi.status" "$TEST_TIMEOUT" cmd/blockcsi \
  >"$RUNNER_TEMP/process-level-csi.log" 2>&1 || true
cat "$RUNNER_TEMP/process-level-csi.log"
cat "$RUNNER_TEMP"/process-level-*.status >"$RUNNER_TEMP/process-level.status"
python3 -I .github/scripts/required-tests-check.py --status "$RUNNER_TEMP/process-level.status" \
  "$names" "$RUNNER_TEMP"/process-level-*.json
)
suite=$?
echo "process suite rc=$suite"
rc=$suite
if [ $# -ge 2 ]; then
  name=$1 file=$2
  unset SWBLOCK_TEST_BINS KZ_HOLD_BIN
  go test -tags subprocess -count=1 -v -timeout 10m -run "^$name\$" ./cmd/blockvolume > "$TOP/out/red-head.log" 2>&1; h=$?
  grep -E '^(=== RUN|--- |PASS|FAIL|ok)|_test\.go:[0-9]+:' "$TOP/out/red-head.log" | tail -n 12
  cp "$file" "$TOP/swbbase/$file"
  (cd "$TOP/swbbase" && go test -tags subprocess -count=1 -v -timeout 10m -run "^$name\$" ./cmd/blockvolume) > "$TOP/out/red-base.log" 2>&1; b=$?
  grep -E '^(=== RUN|--- |PASS|FAIL|ok)|_test\.go:[0-9]+:' "$TOP/out/red-base.log" | tail -n 12
  echo "with the change rc=$h (must be 0), without it rc=$b (must not be 0)"
  [ $h = 0 ] && [ $b != 0 ] && grep -q -- "--- FAIL: $name" "$TOP/out/red-base.log" || rc=1
fi
exit $rc
