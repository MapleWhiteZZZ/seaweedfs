B='core/recovery/base_held.go'; T='core/transport/epoch_table.go'; I='core/storage/base_install_v3.go'
M=[
("the last writes are those of the last checkpoint",'core/storage/held_image.go',"		w.LSN[i] = v.mapEntries.at(i).LSN\n","		w.LSN[i] = v.pub.mapCurrent.entries.at(i).LSN\n"),
("a base block does not count as a write",I,"	e.LSN = max(e.LSN, birth)\n","	e.LSN = max(e.LSN, min(birth, 0))\n"),
("no common log: never written counts as held",B,"!whole || at == 0 || lsn > at","!whole || lsn > at"),
("an install that did not complete counts as an image",I,"imageHeld: d.BaseState == BaseNone}","imageHeld: true}"),
("the replica's own later writes count as held",B,"at == 0 || lsn > at {","at == 0 || lsn > at+1000000 {"),
("held at the checkpoint, though the logs part before it",B,"	at := min(image, shared)\n","	at := max(image, min(image, shared))\n"),
("held at the end of the common log, though the checkpoint is before it",B,"	at := min(image, shared)\n","	at := max(shared, min(image, shared))\n"),
("the last write of the primary is left out",B,"last.LSN[l] > at\n","last.LSN[l] > at+1\n"),
]
