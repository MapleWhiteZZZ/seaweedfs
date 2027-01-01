S='core/recovery/sender.go'
M=[
("the wait has no bound",S,"_ = c.SetReadDeadline(time.Now().Add(s.heldWait)) // the answer is the first frame","_ = c"),
("the bound goes on after the answer",S,"_ = c.SetReadDeadline(time.Time{})","_ = c"),
("the question is told by its rows",'core/recovery/receiver.go',"if s.AsksHeld { //","if len(s.EpochRows) > 0 { //"),
("another byte than the question is taken",'core/recovery/wire.go',"p[sessionStartSize] != 1","p[sessionStartSize] > 1"),
("the wait does not end with the connection",S,"		case <-s.readerDone:\n","		case <-make(chan struct{}):\n"),
]
