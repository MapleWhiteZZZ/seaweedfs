M = [
 ('the replica compares its store', 'core/recovery/receiver.go', 'got := storage.VolumeBlocks(r.store); got', 'got := r.store.NumBlocks(); got'),
 ('the primary sends its whole store', 'core/recovery/sender.go', 'numBlocks := storage.VolumeBlocks(s.primaryStore)', 'numBlocks := s.primaryStore.NumBlocks()'),
]
