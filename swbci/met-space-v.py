F='core/host/volume/metrics.go'
M=[
('each scrape asks the file system',F,'if p.asking.CompareAndSwap(false, true) {','if p.asking.Store(true); true {'),
('a scrape waits for the file system',F,'case <-time.After(20 * time.Millisecond):','case <-time.After(20 * time.Hour):'),
('an answer outlives a failure',F,'				p.last.Store(nil)\n',''),
('the growth is told as the free space',F,'store of the volume.", space.Free}','store of the volume.", space.Growth}'),
]
