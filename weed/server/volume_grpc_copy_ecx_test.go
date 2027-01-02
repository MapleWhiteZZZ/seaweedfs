package weed_server

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func ecxOfNeedles(count types.NeedleId, deleted ...types.NeedleId) (content []byte) {
	for id := types.NeedleId(1); id <= count; id++ {
		content = append(content, needle_map.ToBytes(id, types.ToOffset(int64(id)*128), 100)...)
	}
	for _, id := range deleted {
		copy(content[(id-1)*types.NeedleMapEntrySize:], needle_map.ToBytes(id, types.ToOffset(int64(id)*128), types.TombstoneFileSize))
	}
	return content
}

func copyEcFileOf(vs *VolumeServer, ext string, stopOffset uint64) ([]byte, error) {
	server := &fakeCopyFileServer{}
	err := vs.CopyFile(&volume_server_pb.CopyFileRequest{
		VolumeId:                 7,
		Collection:               "c",
		Ext:                      ext,
		CompactionRevision:       math.MaxUint32,
		StopOffset:               stopOffset,
		IsEcVolume:               true,
		IgnoreSourceFileNotFound: true,
	}, server)
	return server.sent, err
}

// A delete that came with a shard is in the journal of one disk only, and a rebuild
// moves it into the index of that disk.
func TestCopyFileReturnsADeleteThatWasRebuiltIntoOneIndex(t *testing.T) {
	for _, rebuiltDisk := range []int{0, 1} {
		srcDir := filepath.Join(t.TempDir(), "src")
		source := startEcCopySource(t, srcDir)
		srcBase := erasure_coding.EcShardFileName("c", srcDir, 7)
		writeFile(t, srcBase+".ecx", ecxOfNeedles(5))
		writeFile(t, srcBase+".ecj", []byte{0, 0, 0, 0, 0, 0, 0, 2})
		writeFile(t, srcBase+".ec02", []byte("s"))
		writeFile(t, srcBase+".vif", []byte("{}"))

		dirs := []string{t.TempDir(), t.TempDir()}
		store := newMultiDiskEcScrubStore(t, dirs...)
		for i, location := range store.Locations {
			location.IdxDirectory = location.Directory
			seedEcShardOnDisk(t, store, 7, "c", dirs[i], i, 0, 10, 4, 0)
			writeFile(t, erasure_coding.EcShardFileName("c", dirs[i], 7)+".ecx", ecxOfNeedles(5))
		}
		vs := &VolumeServer{store: store, grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), AllowUntrustedRemoteEndpoints: true}
		_, err := vs.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
			VolumeId: 7, Collection: "c", ShardIds: []uint32{2}, CopyEcxFile: true, CopyEcjFile: true,
			SourceDataNode: source, DiskId: uint32(rebuiltDisk),
		})
		require.NoError(t, err)
		require.NoError(t, erasure_coding.RebuildEcxFile(erasure_coding.EcShardFileName("c", dirs[rebuiltDisk], 7)))

		journal, err := copyEcFileOf(vs, ".ecj", math.MaxInt64)
		require.NoError(t, err)
		require.Empty(t, journal)
		index, err := copyEcFileOf(vs, ".ecx", math.MaxInt64)
		require.NoError(t, err)
		require.Equal(t, ecxOfNeedles(5, 2), index, "disk %d", rebuiltDisk)
	}
}

func TestCopyFileReturnsTheIndexDeletesOfAllDisks(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	store := newMultiDiskEcScrubStore(t, dirs...)
	var paths []string
	for i, location := range store.Locations {
		location.IdxDirectory = location.Directory
		seedEcShardOnDisk(t, store, 7, "c", dirs[i], i, 0, 10, 4, 0)
		paths = append(paths, erasure_coding.EcShardFileName("c", dirs[i], 7)+".ecx")
	}
	vs := &VolumeServer{store: store}
	requireIndex := func(want []byte, why string) {
		t.Helper()
		got, err := copyEcFileOf(vs, ".ecx", math.MaxInt64)
		require.NoError(t, err, why)
		require.Equal(t, want, got, why)
	}

	// Larger than one message, whose size is not a whole number of 17-byte rows.
	const count = BufferSizeLimit/types.NeedleMapEntrySize + 10
	writeFile(t, paths[0], ecxOfNeedles(count, 1, count-10))
	writeFile(t, paths[1], ecxOfNeedles(count, count-9, count))
	writeFile(t, paths[2], ecxOfNeedles(count, 3))
	requireIndex(ecxOfNeedles(count, 1, 3, count-10, count-9, count), "several messages")

	rewritten := ecxOfNeedles(5, 1)
	copy(rewritten[types.NeedleMapEntrySize:], needle_map.ToBytes(2, types.ToOffset(4096), types.TombstoneFileSize))
	writeFile(t, paths[0], rewritten)
	writeFile(t, paths[1], ecxOfNeedles(5, 4))
	writeFile(t, paths[2], ecxOfNeedles(5))
	requireIndex(ecxOfNeedles(5, 1, 4), "needle 2 is deleted at another offset")
	for _, stop := range []int{1, 4*types.NeedleMapEntrySize - 1} {
		got, err := copyEcFileOf(vs, ".ecx", uint64(stop))
		require.NoError(t, err)
		require.Equal(t, ecxOfNeedles(5, 1, 4)[:stop], got)
	}

	writeFile(t, paths[2], nil)
	requireIndex(ecxOfNeedles(5, 1, 4), "the last index is empty")

	// A directory can be opened, but not read.
	require.NoError(t, os.Remove(paths[0]))
	require.NoError(t, os.Mkdir(paths[0], 0o755))
	_, err := copyEcFileOf(vs, ".ecx", math.MaxInt64)
	require.Error(t, err, "the index of a healthy volume is unreadable")
	onFailedDisk, found := store.Locations[0].FindEcVolume(7)
	require.True(t, found)
	onFailedDisk.MarkIoQuarantined()
	requireIndex(ecxOfNeedles(5, 4), "the index of a quarantined volume is unreadable")
}

func TestCopyFileReadsASharedIndexUnlessAllItsDisksFailed(t *testing.T) {
	shared := t.TempDir()
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()}
	store := newMultiDiskEcScrubStore(t, dirs...)
	for i, location := range store.Locations {
		location.IdxDirectory = shared
		// The second disk does not have the volume.
		if i != 1 {
			seedEcShardOnDisk(t, store, 7, "c", dirs[i], i, 0, 10, 4, 0)
			require.NoError(t, os.Remove(erasure_coding.EcShardFileName("c", dirs[i], 7)+".ecx"))
		}
	}
	store.Locations[3].IdxDirectory = dirs[3]
	writeFile(t, erasure_coding.EcShardFileName("c", dirs[3], 7)+".ecx", ecxOfNeedles(5, 3))
	sharedIndex := erasure_coding.EcShardFileName("c", shared, 7) + ".ecx"
	vs := &VolumeServer{store: store}

	for _, failed := range [][]int{{}, {0}, {2}, {0, 2}} {
		for _, i := range []int{0, 2} {
			ev, found := store.Locations[i].FindEcVolume(7)
			require.True(t, found)
			ev.ResetIoErrorState()
			if slices.Contains(failed, i) {
				ev.MarkIoQuarantined()
			}
		}
		writeFile(t, sharedIndex, ecxOfNeedles(5, 2))
		index, err := copyEcFileOf(vs, ".ecx", math.MaxInt64)
		require.NoError(t, err)
		require.Equal(t, ecxOfNeedles(5, 2, 3), index, "failed disks %v", failed)

		// A directory can be opened, but not read.
		require.NoError(t, os.Remove(sharedIndex))
		require.NoError(t, os.Mkdir(sharedIndex, 0o755))
		index, err = copyEcFileOf(vs, ".ecx", math.MaxInt64)
		if len(failed) < 2 {
			require.Error(t, err, "failed disks %v", failed)
		} else {
			require.NoError(t, err)
			require.Equal(t, ecxOfNeedles(5, 3), index)
		}
		require.NoError(t, os.Remove(sharedIndex))
	}
}
