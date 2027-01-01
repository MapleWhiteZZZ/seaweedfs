G, W, B = 'core/storage/grow_v3.go', 'core/storage/walstore.go', 'core/storage/base_install_v3.go'
M = [
 ('a hurried grow goes on with its prezero', G, 'if s.growHurried.Load() {', 'if false {'),
 ('a close waits for the prezero', W, '	s.growHurried.Store(true) // a grow holds', '	// a grow holds'),
 ('a hurried grow is refused', G, 'errors.Is(err, errGrowHurried) {', 'false {'),
]
