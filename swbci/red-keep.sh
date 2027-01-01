# The rule taken out, as on master: what the test says then.
cd seaweed-block || exit 1
sed -i 's/if !unknown {/if !unknown || unknown {/' cmd/blockmaster/launcher_replicas.go
git diff --stat
go test -vet=off -count=1 -run TestG15e_BlockmasterLauncherTickRemovesManifestAfterVolumeDelete ./cmd/blockmaster > red.log 2>&1 && exit 1
grep '_test.go:' red.log
