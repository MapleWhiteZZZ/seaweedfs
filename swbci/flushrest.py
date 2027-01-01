F='core/storage/flusher.go'
M=[
('a shorter rest',F,'	restShare = 7\n','	restShare = 3\n'),
('a longer rest at most',F,'	maxRest   = 500 * time.Millisecond\n','	maxRest   = time.Second\n'),
('a later end of the rest',F,'	restBelow = 0.125\n','	restBelow = 0.15\n'),
('an earlier end of the rest',F,'	restBelow = 0.125\n','	restBelow = 0.1\n'),
('the log does not count',F,'time.Since(ended) < rest && f.store.walUsedFraction() < restBelow','time.Since(ended) < rest'),
('no rest at all',F,'time.Since(ended) < rest && f.store.walUsedFraction() < restBelow','rest < 0'),
('no bound',F,'rest = min(took*restShare, maxRest)','rest = took * restShare'),
('a short cycle rests too',F,'took >= restFrom','took > 0'),
('only a longer cycle rests',F,'took >= restFrom','took > restFrom'),
('a wake-up waits too',F,'		case <-f.notifyCh:\n			cycle()\n','		case <-f.notifyCh:\n			if time.Since(ended) < rest {\n				continue\n			}\n			cycle()\n'),
]
