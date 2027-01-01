#!/bin/bash
# disk_red.sh: the new tests on the code before the change. Nobody there asks the replication whether the store stopped, so the stub that answers it needs no store.
f=core/host/volume/store_stopped_test.go
sed 's/LocalStoreStopped() error { return r.volume.LocalStoreStopped() }/LocalStoreStopped() error { return nil }/' seaweed-block/$f > swbbase/$f; grep -n 'LocalStoreStopped() error' swbbase/$f
cd swbbase && go test ./core/host/volume -count=1 -v -timeout 4m -run DiskFailed 2>&1 | grep -E '^\s*--- |_test\.go:[0-9]+:|^(ok|FAIL|panic)|\.go:[0-9]+:[0-9]+:' | head -60
[ "${PIPESTATUS[0]}" != 0 ] && echo "red: the tests fail before the change"
