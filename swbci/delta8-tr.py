M=[
("the replica's own later writes count as held", 'core/recovery/base_held.go', '\t\tif held.At[i] = at; lsn > at {\n', '\t\tif held.At[i] = at; lsn > at+1000000 {\n'),
('held at the checkpoint, though the logs part before it', 'core/recovery/base_held.go', '\tat := min(image, shared)\n', '\tat := max(image, min(image, shared))\n'),
('held at the end of the common log, though the checkpoint is before it', 'core/recovery/base_held.go', '\tat := min(image, shared)\n', '\tat := max(shared, min(image, shared))\n'),
('the last write of the primary is left out', 'core/recovery/base_held.go', 'last.LSN[l] > at\n', 'last.LSN[l] > at+1\n'),
("the replica's next epoch does not end the common log", 'core/transport/epoch_table.go', '\t\t\tend = min(end, mine[i+1].FirstLSN-1)\n', '\t\t\t_ = mine[i+1]\n'),
('an install that did not complete counts as an image', 'core/storage/base_install_v3.go', 'imageHeld: d.BaseState == BaseNone}', 'imageHeld: true}'),
]
