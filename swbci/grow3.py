D='core/storage/data_sync_linux.go'; G='core/storage/grow_v3.go'
M=[
('the whole file is checked',D,'	covered, end := uint64(from), uint64(to)\n','	info, _ := f.Stat()\n	covered, end := uint64(from), uint64(info.Size())\n'),
('no progress is told',G,'WithRecoveryProgress(context.Background(), s.onProgress)','context.Background()'),
('another phase',G,'s.onProgress), RecoveryGrow)','s.onProgress), RecoveryCreate)'),
]
