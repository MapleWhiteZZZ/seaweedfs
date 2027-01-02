package weed_server

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"math/rand"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
)

// A disk can still have a shard of an older encode, next to the current one on
// another disk. A copy and a decode must take the current one.
func TestEcShardOfAnOlderEncodeOnAnotherDisk(t *testing.T) {
	for name, current := range map[string]int{"on the last disk": 0, "on the first disk": 1} {
		t.Run(name, func(t *testing.T) {
			dirs := []string{t.TempDir(), t.TempDir()}
			store := newMultiDiskEcScrubStore(t, dirs...)
			idxDir := t.TempDir()
			for _, location := range store.Locations {
				location.IdxDirectory = idxDir
			}
			st, err := storage.NewState(t.TempDir())
			require.NoError(t, err)
			store.State = st

			vid, collection := needle.VolumeId(44), "c"
			v, err := storage.NewVolume(dirs[current], idxDir, collection, vid, storage.NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			require.NoError(t, err)
			v.Close()
			require.NoError(t, store.MountVolume(vid, &collection))
			data := make([]byte, 300_000)
			rand.New(rand.NewSource(1)).Read(data)
			_, err = store.WriteVolumeNeedle(vid, &needle.Needle{Id: 1, Cookie: 0x1234, Data: data, Checksum: needle.NewCRC(data)}, false, true)
			require.NoError(t, err)
			require.NoError(t, store.UnmountVolume(vid))

			base := storage.VolumeFileName(dirs[current], collection, int(vid))
			idxBase := storage.VolumeFileName(idxDir, collection, int(vid))
			datFile, err := os.Stat(base + ".dat")
			require.NoError(t, err)
			ecCtx := erasure_coding.NewDefaultECContext(collection, vid)
			prot, err := erasure_coding.WriteEcFiles(base, ecCtx)
			require.NoError(t, err)
			require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(base, 0), prot))
			require.NoError(t, erasure_coding.WriteSortedFileFromIdx(idxBase, ".ecx"))
			writeFile(t, idxBase+".ecj", nil)
			require.NoError(t, volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
				Version:     uint32(needle.GetCurrentVersion()),
				DatFileSize: datFile.Size(),
				EcShardConfig: &volume_server_pb.EcShardConfig{
					DataShards:   erasure_coding.DataShardsCount,
					ParityShards: erasure_coding.ParityShardsCount,
					BlockSize:    ecCtx.BlockSize,
					EncodeTsNs:   1,
				},
			}))
			require.NoError(t, os.Remove(base+".dat"))
			require.NoError(t, os.Remove(idxBase+".idx"))

			want, err := os.ReadFile(base + ".ec00")
			require.NoError(t, err)
			stale := storage.VolumeFileName(dirs[1-current], collection, int(vid)) + ".ec00"
			writeFile(t, stale, bytes.Repeat([]byte("old"), len(want))[:len(want)])
			for shardId := range erasure_coding.TotalShardsCount {
				_, err := store.Locations[current].LoadEcShard(collection, vid, erasure_coding.ShardId(shardId))
				require.NoError(t, err)
			}
			_, err = store.Locations[1-current].LoadEcShard(collection, vid, 0)
			require.NoError(t, err)
			vs := &VolumeServer{store: store, needleMapKind: storage.NeedleMapInMemory}

			// Each disk has the checksums of its own shard: neither is known to be the older.
			staleShard, err := os.ReadFile(stale)
			require.NoError(t, err)
			staleProt := proto.Clone(prot).(*volume_server_pb.EcBitrotProtection)
			staleProt.Shards[0].BlockCrc32C = binary.LittleEndian.AppendUint32(nil, uint32(needle.NewCRC(staleShard)))
			staleSidecar := erasure_coding.BitrotSidecarPath(storage.VolumeFileName(dirs[1-current], collection, int(vid)), 0)
			require.NoError(t, erasure_coding.SaveBitrotSidecar(staleSidecar, staleProt))
			copyRequest := &volume_server_pb.CopyFileRequest{VolumeId: uint32(vid), Collection: collection, Ext: ".ec00", IsEcVolume: true, CompactionRevision: math.MaxUint32, StopOffset: math.MaxInt64}
			require.Equal(t, codes.FailedPrecondition, status.Code(vs.CopyFile(copyRequest, nil)))
			_, err = vs.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{VolumeId: uint32(vid), Collection: collection})
			require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
			require.NoFileExists(t, base+".dat")
			require.NoError(t, os.Remove(staleSidecar))

			copyRequest.Ext = ".ec256"
			require.ErrorContains(t, vs.CopyFile(copyRequest, nil), "not found", "not shard 0")

			targetDir := t.TempDir()
			target := &VolumeServer{store: newRecoverTestStore(t, targetDir), grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), AllowUntrustedRemoteEndpoints: true}
			_, err = target.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
				VolumeId:       uint32(vid),
				Collection:     collection,
				ShardIds:       []uint32{0},
				SourceDataNode: serveEcCopySource(t, vs),
			})
			require.NoError(t, err)
			got, err := os.ReadFile(storage.VolumeFileName(targetDir, collection, int(vid)) + ".ec00")
			require.NoError(t, err)
			require.True(t, bytes.Equal(want, got), "the copied shard is not the current one")

			_, err = vs.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{VolumeId: uint32(vid), Collection: collection})
			require.NoError(t, err)
			require.NoError(t, store.MountVolume(vid, &collection))
			n := &needle.Needle{Id: types.Uint64ToNeedleId(1), Cookie: 0x1234}
			_, err = store.ReadVolumeNeedle(vid, n, nil, nil)
			require.NoError(t, err)
			require.True(t, bytes.Equal(data, n.Data))
		})
	}
}
