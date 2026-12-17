package raft

import (
	"os"
	"path/filepath"
	"sync"
)

// MemPersister keeps state in memory. Tests "crash" a node by building a new
// Raft from a Copy() of its persister, so only what was saved survives.
type MemPersister struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewMemPersister() *MemPersister { return &MemPersister{} }

func (p *MemPersister) Save(state, snap []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.raftState = append([]byte(nil), state...)
	if snap != nil {
		p.snapshot = append([]byte(nil), snap...)
	}
	return nil
}

func (p *MemPersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.raftState...)
}

func (p *MemPersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]byte(nil), p.snapshot...)
}

func (p *MemPersister) RaftStateSize() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.raftState)
}

func (p *MemPersister) Copy() *MemPersister {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &MemPersister{raftState: append([]byte(nil), p.raftState...), snapshot: append([]byte(nil), p.snapshot...)}
}

// FilePersister writes to disk. Each file is written to a temp name, fsynced
// and renamed, so a crash leaves either the old or the new version, never a
// half-written one. Raft must not answer an RPC until its state is durable,
// otherwise it could vote twice in one term after a restart.
type FilePersister struct {
	mu        sync.Mutex
	dir       string
	stateSize int
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	p := &FilePersister{dir: dir}
	p.stateSize = len(p.read("raftstate"))
	return p, nil
}

func (p *FilePersister) write(name string, data []byte) error {
	tmp := filepath.Join(p.dir, name+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(p.dir, name))
}

func (p *FilePersister) read(name string) []byte {
	b, _ := os.ReadFile(filepath.Join(p.dir, name))
	return b
}

func (p *FilePersister) Save(state, snap []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if snap != nil {
		// Snapshot first: if we crash between the two writes, the old raft
		// state plus a newer snapshot is still consistent (the log simply
		// has entries the snapshot already covers).
		if err := p.write("snapshot", snap); err != nil {
			return err
		}
	}
	if err := p.write("raftstate", state); err != nil {
		return err
	}
	p.stateSize = len(state)
	return nil
}

func (p *FilePersister) ReadRaftState() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.read("raftstate")
}
func (p *FilePersister) ReadSnapshot() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.read("snapshot")
}
func (p *FilePersister) RaftStateSize() int { p.mu.Lock(); defer p.mu.Unlock(); return p.stateSize }
