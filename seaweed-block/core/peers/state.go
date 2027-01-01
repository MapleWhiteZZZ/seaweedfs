package peers

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"sync"

	"github.com/hashicorp/raft"
)

// state is what the peers agree on: the files of blockmaster's stores, by
// "<store>/<path in it>".
type state struct {
	// Formed: the first peer's files are in. Before that no peer serves.
	Formed bool              `json:"formed"`
	Serve  string            `json:"serve"` // where the blockmaster that leads listens
	Files  map[string][]byte `json:"files"`
}

// entry is one change of it. A nil file is removed.
type entry struct {
	Form  bool              `json:"form,omitempty"`
	Serve string            `json:"serve,omitempty"`
	Files map[string][]byte `json:"files,omitempty"`
}

// machine applies the log. The values in Files are never changed in place.
type machine struct {
	mu    sync.Mutex
	state state
	fatal func(format string, args ...any)
}

// Apply returns whether the entry formed the group. Only the first one can: the
// files of a peer that did not know of it yet are old.
func (m *machine) Apply(l *raft.Log) any {
	var e entry
	if err := json.Unmarshal(l.Data, &e); err != nil {
		m.fatal("entry %d of the peers' log cannot be read: %v", l.Index, err)
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.Files == nil {
		m.state.Files = map[string][]byte{}
	}
	formed := e.Form && !m.state.Formed
	if e.Form && !formed {
		e.Files = nil
	}
	m.state.Formed = m.state.Formed || formed
	if e.Serve != "" {
		m.state.Serve = e.Serve
	}
	for name, content := range e.Files {
		if content == nil {
			delete(m.state.Files, name)
		} else {
			m.state.Files[name] = content
		}
	}
	return formed
}

func (m *machine) now() state {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.state
	s.Files = maps.Clone(s.Files)
	return s
}

func (m *machine) Snapshot() (raft.FSMSnapshot, error) { return snapshot(m.now()), nil }

func (m *machine) Restore(r io.ReadCloser) error {
	defer r.Close()
	var s state
	if err := json.NewDecoder(r).Decode(&s); err != nil {
		return fmt.Errorf("peers: snapshot: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
	return nil
}

type snapshot state

func (s snapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(state(s)); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (snapshot) Release() {}
