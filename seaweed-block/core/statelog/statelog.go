// Package statelog lets a log that several blockmasters share take each
// change of blockmaster's files before it is made on this host's disk
// (package peers). Without one, its functions do nothing.
package statelog

import "sync/atomic"

// Sink takes changes by file path; nil content means the file is removed. It
// returns when the change cannot be lost any more, and otherwise not at all:
// what becomes of a change that it could not confirm is unknown.
type Sink func(changes map[string][]byte)

var sink atomic.Pointer[Sink]

// Use sets the sink, before the stores open; nil takes it away.
func Use(s Sink) {
	if s == nil {
		sink.Store(nil)
		return
	}
	sink.Store(&s)
}

// Write is called just before path gets its new content.
func Write(path string, content []byte) { Batch(map[string][]byte{path: content}) }

// Remove is called just before path is removed.
func Remove(path string) { Batch(map[string][]byte{path: nil}) }

// Batch is called just before all the files change; they change together.
func Batch(changes map[string][]byte) {
	if s := sink.Load(); s != nil && len(changes) > 0 {
		(*s)(changes)
	}
}
