// Package kv is a linearizable, fault-tolerant key-value store built on Raft.
//
// Every operation (including reads) is a Raft log entry. A server only
// answers a client after the entry is committed and applied, so the store
// behaves like a single machine even though it survives the loss of any
// minority of replicas.
package kv

import (
	"bytes"
	"encoding/gob"
	"errors"
	"sync"
	"time"

	"github.com/christmasboii/raft-kv/raft"
)

var (
	ErrWrongLeader = errors.New("not the leader")
	ErrTimeout     = errors.New("timed out waiting for commit")
)

type Op struct {
	Kind     string // get | put | append | delete
	Key      string
	Value    string
	ClientID int64
	Seq      int64 // per-client sequence number, for exactly-once semantics
}

type result struct {
	clientID, seq int64
	value         string
	found         bool
}

type Server struct {
	mu      sync.Mutex
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    chan struct{}

	data       map[string]string
	lastSeq    map[int64]int64  // highest Seq applied per client
	lastResult map[int64]result // its result, replayed for duplicates
	waiters    map[int]chan result
	lastIndex  int

	maxRaftState int // snapshot when the persisted Raft state exceeds this (bytes); -1 = never
	persister    raft.Persister
}

func NewServer(id int, peers []int, tr raft.Transport, p raft.Persister, maxRaftState int, cfg raft.Config) *Server {
	s := &Server{
		applyCh: make(chan raft.ApplyMsg, 256), dead: make(chan struct{}),
		data: map[string]string{}, lastSeq: map[int64]int64{}, lastResult: map[int64]result{},
		waiters: map[int]chan result{}, maxRaftState: maxRaftState, persister: p,
	}
	s.restore(p.ReadSnapshot())
	s.rf = raft.New(id, peers, tr, p, s.applyCh, cfg)
	go s.applier()
	return s
}

func (s *Server) Raft() *raft.Raft { return s.rf }

func (s *Server) Kill() {
	s.rf.Kill()
	close(s.dead)
}

// Submit runs one operation through Raft and waits for its result.
func (s *Server) Submit(op Op) (string, bool, error) {
	s.mu.Lock()
	// Fast path for a retry of something already applied.
	if op.Seq <= s.lastSeq[op.ClientID] && op.Kind != "get" {
		r := s.lastResult[op.ClientID]
		s.mu.Unlock()
		return r.value, r.found, nil
	}
	s.mu.Unlock()

	var buf bytes.Buffer
	gob.NewEncoder(&buf).Encode(op)
	// Hold s.mu across Start and registering the waiter. Otherwise the entry
	// can commit and be applied in between, nobody is waiting yet, and the
	// client sits out the full timeout. (Lock order is always s.mu then
	// rf.mu; Raft never calls back into the server while holding rf.mu.)
	s.mu.Lock()
	index, term, isLeader := s.rf.Start(buf.Bytes())
	if !isLeader {
		s.mu.Unlock()
		return "", false, ErrWrongLeader
	}
	ch := make(chan result, 1)
	s.waiters[index] = ch
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.waiters, index)
		s.mu.Unlock()
	}()

	select {
	case r := <-ch:
		// A different entry at our index means we lost leadership and a new
		// leader overwrote our uncommitted entry: the client must retry.
		if r.clientID != op.ClientID || r.seq != op.Seq {
			return "", false, ErrWrongLeader
		}
		return r.value, r.found, nil
	case <-time.After(2 * time.Second):
		if t, _ := s.rf.GetState(); t != term {
			return "", false, ErrWrongLeader
		}
		return "", false, ErrTimeout
	case <-s.dead:
		return "", false, ErrWrongLeader
	}
}

func (s *Server) applier() {
	for {
		select {
		case <-s.dead:
			return
		case m := <-s.applyCh:
			s.mu.Lock()
			if m.SnapshotValid {
				if m.SnapshotIndex > s.lastIndex {
					s.restore(m.Snapshot)
					s.lastIndex = m.SnapshotIndex
				}
				s.mu.Unlock()
				continue
			}
			if !m.CommandValid || m.CommandIndex <= s.lastIndex {
				s.mu.Unlock()
				continue
			}
			var op Op
			gob.NewDecoder(bytes.NewReader(m.Command)).Decode(&op)
			r := s.apply(op)
			s.lastIndex = m.CommandIndex
			if ch, ok := s.waiters[m.CommandIndex]; ok {
				ch <- r
			}
			needSnap := s.maxRaftState > 0 && s.persister.RaftStateSize() >= s.maxRaftState
			var snap []byte
			if needSnap {
				snap = s.encode()
			}
			idx := m.CommandIndex
			s.mu.Unlock()
			if needSnap {
				s.rf.Snapshot(idx, snap)
			}
		}
	}
}

// apply executes one op on the map. Duplicate writes (a client retrying
// after a lost reply) are detected by sequence number and not re-applied,
// so "append x" retried three times appends once.
func (s *Server) apply(op Op) result {
	r := result{clientID: op.ClientID, seq: op.Seq}
	if op.Kind != "get" && op.Seq <= s.lastSeq[op.ClientID] {
		return s.lastResult[op.ClientID]
	}
	switch op.Kind {
	case "get":
		r.value, r.found = s.data[op.Key]
	case "put":
		s.data[op.Key] = op.Value
		r.value, r.found = op.Value, true
	case "append":
		s.data[op.Key] += op.Value
		r.value, r.found = s.data[op.Key], true
	case "delete":
		_, r.found = s.data[op.Key]
		delete(s.data, op.Key)
	}
	if op.Kind != "get" {
		s.lastSeq[op.ClientID] = op.Seq
		s.lastResult[op.ClientID] = r
	}
	return r
}

type snapshot struct {
	Data       map[string]string
	LastSeq    map[int64]int64
	LastResult map[int64]snapResult
}

type snapResult struct {
	Seq   int64
	Value string
	Found bool
}

// The dedup table is part of the snapshot: otherwise a replica restored from
// a snapshot would re-apply a retried write.
func (s *Server) encode() []byte {
	sr := map[int64]snapResult{}
	for k, v := range s.lastResult {
		sr[k] = snapResult{v.seq, v.value, v.found}
	}
	var buf bytes.Buffer
	gob.NewEncoder(&buf).Encode(snapshot{s.data, s.lastSeq, sr})
	return buf.Bytes()
}

func (s *Server) restore(b []byte) {
	if len(b) == 0 {
		return
	}
	var snap snapshot
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&snap); err != nil {
		panic("kv: corrupt snapshot: " + err.Error())
	}
	s.data, s.lastSeq = snap.Data, snap.LastSeq
	if s.data == nil {
		s.data = map[string]string{}
	}
	if s.lastSeq == nil {
		s.lastSeq = map[int64]int64{}
	}
	s.lastResult = map[int64]result{}
	for k, v := range snap.LastResult {
		s.lastResult[k] = result{clientID: k, seq: v.Seq, value: v.Value, found: v.Found}
	}
}
