// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014): leader
// election, log replication, persistence and log compaction by snapshots.
//
// A group of peers agree on one ordered log of commands. As long as a
// majority can talk to each other, the group keeps accepting commands and
// every peer applies exactly the same commands in exactly the same order.
package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

const maxEntriesPerRPC = 512

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string { return [...]string{"follower", "candidate", "leader"}[s] }

type Config struct {
	ElectionTimeoutMin time.Duration // randomised in [min, max) so peers rarely time out together
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration // must be well below the election timeout
	RPCTimeout         time.Duration
}

func DefaultConfig() Config {
	return Config{
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		HeartbeatInterval:  60 * time.Millisecond,
		RPCTimeout:         200 * time.Millisecond,
	}
}

type Raft struct {
	mu        sync.Mutex
	me        int
	peers     []int // other peers' ids
	tr        Transport
	persister Persister
	cfg       Config
	applyCh   chan<- ApplyMsg
	applyCond *sync.Cond
	poke      chan struct{} // wake the leader to replicate immediately
	dead      atomic.Bool
	rng       *rand.Rand

	// Persistent state (saved before answering any RPC).
	currentTerm int
	votedFor    int        // -1 = none this term
	log         []LogEntry // log[0] is a sentinel: {Index, Term} of the last entry covered by the snapshot

	// Volatile state.
	state           State
	leaderID        int
	commitIndex     int
	lastApplied     int
	electionReset   time.Time
	electionTimeout time.Duration
	lastBroadcast   time.Time
	snapshot        []byte
	pendingSnapshot bool
	persistedIndex  int // last log index known to be durable on this peer

	// Leader only.
	nextIndex  map[int]int  // next log index to send to each peer
	matchIndex map[int]int  // highest index known to be replicated on each peer
	inflight   map[int]bool // one outstanding replication RPC per peer
}

// New creates a peer and starts its background goroutines. Committed
// commands (and installed snapshots) are sent to applyCh in order.
func New(me int, peers []int, tr Transport, p Persister, applyCh chan<- ApplyMsg, cfg Config) *Raft {
	rf := &Raft{
		me: me, peers: peers, tr: tr, persister: p, cfg: cfg, applyCh: applyCh,
		poke: make(chan struct{}, 1), votedFor: -1, leaderID: -1,
		log: []LogEntry{{Term: 0, Index: 0}},
		rng: rand.New(rand.NewSource(time.Now().UnixNano() + int64(me)*7919)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(p.ReadRaftState())
	rf.persistedIndex = rf.lastIndex()
	rf.snapshot = p.ReadSnapshot()
	// The service restores its state from the snapshot itself at startup.
	rf.commitIndex = rf.log[0].Index
	rf.lastApplied = rf.log[0].Index
	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

// ---------------------------------------------------------------- helpers

func (rf *Raft) baseIndex() int { return rf.log[0].Index }
func (rf *Raft) lastIndex() int { return rf.log[len(rf.log)-1].Index }
func (rf *Raft) lastTerm() int  { return rf.log[len(rf.log)-1].Term }
func (rf *Raft) entry(i int) LogEntry {
	return rf.log[i-rf.baseIndex()]
}
func (rf *Raft) majority() int { return (len(rf.peers)+1)/2 + 1 }

func (rf *Raft) resetElectionTimer() {
	rf.electionReset = time.Now()
	span := rf.cfg.ElectionTimeoutMax - rf.cfg.ElectionTimeoutMin
	rf.electionTimeout = rf.cfg.ElectionTimeoutMin + time.Duration(rf.rng.Int63n(int64(span)))
}

type persistent struct {
	Term     int
	VotedFor int
	Log      []LogEntry
}

func (rf *Raft) encodeState() []byte {
	var buf bytes.Buffer
	gob.NewEncoder(&buf).Encode(persistent{rf.currentTerm, rf.votedFor, rf.log})
	return buf.Bytes()
}

// persist must be called with mu held, before replying to any RPC that
// changed term, vote or log. Otherwise a crash could make a peer forget a
// vote and vote twice in the same term, electing two leaders.
func (rf *Raft) persist(withSnapshot bool) {
	var snap []byte
	if withSnapshot {
		snap = rf.snapshot
	}
	if err := rf.persister.Save(rf.encodeState(), snap); err != nil {
		panic("raft: cannot persist state: " + err.Error()) // continuing would risk safety
	}
	rf.persistedIndex = rf.lastIndex()
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistent
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		panic("raft: corrupt persisted state: " + err.Error())
	}
	rf.currentTerm, rf.votedFor, rf.log = ps.Term, ps.VotedFor, ps.Log
}

// becomeFollower is called whenever we see a higher term: our term is stale.
func (rf *Raft) becomeFollower(term int) {
	rf.state = Follower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist(false)
	}
}

// ---------------------------------------------------------------- public API

// Start proposes a command. It returns immediately; the command is
// committed later, if this peer remains leader long enough. The caller
// learns the outcome from applyCh at the returned index.
func (rf *Raft) Start(command []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.dead.Load() {
		return -1, rf.currentTerm, false
	}
	index = rf.lastIndex() + 1
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Index: index, Command: command})
	// Group commit: the leader does not persist here. broadcast() persists
	// once for every entry added since the last round, and advanceCommit only
	// counts the leader's own copy up to persistedIndex. Under load this
	// turns one disk write per command into one per batch.
	if len(rf.peers) == 0 {
		rf.persist(false)
		rf.advanceCommit()
	}
	select {
	case rf.poke <- struct{}{}:
	default:
	}
	return index, rf.currentTerm, true
}

func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// Leader returns the id of the peer this node believes is leader (-1 if unknown).
func (rf *Raft) Leader() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state == Leader {
		return rf.me
	}
	return rf.leaderID
}

// Snapshot is called by the service once it has saved its state up to and
// including index. Raft then discards those log entries (log compaction),
// which bounds memory and restart time.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.baseIndex() || index > rf.lastApplied {
		return
	}
	sentinel := LogEntry{Term: rf.entry(index).Term, Index: index}
	rest := rf.log[index-rf.baseIndex()+1:]
	rf.log = append([]LogEntry{sentinel}, rest...)
	rf.snapshot = snapshot
	rf.persist(true)
}

func (rf *Raft) Kill() {
	rf.dead.Store(true)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

// ---------------------------------------------------------------- timers

func (rf *Raft) ticker() {
	for !rf.dead.Load() {
		poked := false
		select {
		case <-rf.poke:
			poked = true
		case <-time.After(10 * time.Millisecond):
		}
		rf.mu.Lock()
		switch {
		case rf.state == Leader:
			// Heartbeat on schedule, or right away when Start added an entry.
			if poked || time.Since(rf.lastBroadcast) >= rf.cfg.HeartbeatInterval {
				rf.broadcast()
			}
		case time.Since(rf.electionReset) >= rf.electionTimeout:
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// ---------------------------------------------------------------- election

func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist(false)
	rf.resetElectionTimer()
	term := rf.currentTerm
	args := &RequestVoteArgs{Term: term, CandidateID: rf.me, LastLogIndex: rf.lastIndex(), LastLogTerm: rf.lastTerm()}
	votes := 1
	if votes >= rf.majority() {
		rf.becomeLeader()
		return
	}
	for _, p := range rf.peers {
		go func(peer int) {
			ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
			defer cancel()
			reply, err := rf.tr.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				return
			}
			// Ignore answers to an old election.
			if rf.state != Candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes >= rf.majority() {
				rf.becomeLeader()
			}
		}(p)
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.leaderID = rf.me
	rf.nextIndex = map[int]int{}
	rf.matchIndex = map[int]int{}
	rf.inflight = map[int]bool{}
	for _, p := range rf.peers {
		rf.nextIndex[p] = rf.lastIndex() + 1
		rf.matchIndex[p] = 0
	}
	rf.broadcast() // assert leadership right away
}

func (rf *Raft) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply := &RequestVoteReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		return reply
	}
	// Election restriction (§5.4.1): only vote for a candidate whose log is
	// at least as up to date as ours. This guarantees any elected leader
	// already holds every committed entry.
	upToDate := args.LastLogTerm > rf.lastTerm() ||
		(args.LastLogTerm == rf.lastTerm() && args.LastLogIndex >= rf.lastIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		rf.persist(false)
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
	return reply
}

// ---------------------------------------------------------------- replication

func (rf *Raft) broadcast() {
	rf.lastBroadcast = time.Now()
	if rf.persistedIndex < rf.lastIndex() {
		rf.persist(false)
	}
	term := rf.currentTerm
	for _, p := range rf.peers {
		go rf.replicateTo(p, term)
	}
}

func (rf *Raft) replicateTo(peer, term int) {
	rf.mu.Lock()
	if rf.state != Leader || rf.currentTerm != term || rf.dead.Load() {
		rf.mu.Unlock()
		return
	}
	// At most one RPC in flight per follower. New entries that arrive while
	// it is out are sent together when the reply comes back (pipelining
	// would be faster still, but needs more careful nextIndex handling).
	if rf.inflight[peer] {
		rf.mu.Unlock()
		return
	}
	rf.inflight[peer] = true
	next := rf.nextIndex[peer]
	if next <= rf.baseIndex() {
		// The entries this peer needs were compacted away: send the snapshot.
		args := &InstallSnapshotArgs{Term: term, LeaderID: rf.me, LastIncludedIndex: rf.baseIndex(),
			LastIncludedTerm: rf.log[0].Term, Data: rf.snapshot}
		rf.mu.Unlock()
		rf.sendSnapshot(peer, args)
		return
	}
	prev := next - 1
	end := min(len(rf.log), next-rf.baseIndex()+maxEntriesPerRPC) // bound message size
	entries := make([]LogEntry, end-(next-rf.baseIndex()))
	copy(entries, rf.log[next-rf.baseIndex():end])
	args := &AppendEntriesArgs{Term: term, LeaderID: rf.me, PrevLogIndex: prev, PrevLogTerm: rf.entry(prev).Term,
		Entries: entries, LeaderCommit: rf.commitIndex}
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
	defer cancel()
	reply, err := rf.tr.AppendEntries(ctx, peer, args)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.currentTerm == term {
		rf.inflight[peer] = false
	}
	if err != nil {
		return // retried on the next heartbeat
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}
	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommit()
		if rf.nextIndex[peer] <= rf.lastIndex() {
			go rf.replicateTo(peer, term) // more than one batch behind: keep going
		}
		return
	}
	// Log mismatch: jump back using the follower's hint.
	if reply.ConflictTerm == -1 {
		rf.nextIndex[peer] = reply.ConflictIndex
	} else {
		last := -1
		for i := rf.lastIndex(); i > rf.baseIndex(); i-- {
			if rf.entry(i).Term == reply.ConflictTerm {
				last = i
				break
			}
		}
		if last >= 0 {
			rf.nextIndex[peer] = last + 1
		} else {
			rf.nextIndex[peer] = reply.ConflictIndex
		}
	}
	if rf.nextIndex[peer] < 1 {
		rf.nextIndex[peer] = 1
	}
	go rf.replicateTo(peer, term) // retry now rather than waiting a heartbeat
}

func (rf *Raft) sendSnapshot(peer int, args *InstallSnapshotArgs) {
	ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout*4)
	defer cancel()
	reply, err := rf.tr.InstallSnapshot(ctx, peer, args)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.currentTerm == args.Term {
		rf.inflight[peer] = false
	}
	if err != nil {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
	}
	rf.nextIndex[peer] = rf.matchIndex[peer] + 1
}

// advanceCommit: an entry is committed once a majority stores it. A leader
// only counts replicas for entries from its OWN term (§5.4.2, Figure 8):
// an old-term entry on a majority can still be overwritten by a future
// leader, so it is committed only indirectly, by a later entry.
func (rf *Raft) advanceCommit() {
	for n := rf.lastIndex(); n > rf.commitIndex && n > rf.baseIndex(); n-- {
		if rf.entry(n).Term != rf.currentTerm {
			break // earlier entries are older terms too
		}
		count := 0
		if rf.persistedIndex >= n {
			count = 1 // the leader's own copy counts only once it is durable
		}
		for _, p := range rf.peers {
			if rf.matchIndex[p] >= n {
				count++
			}
		}
		if count >= rf.majority() {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
	}
}

func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &AppendEntriesReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		return reply // stale leader
	}
	rf.becomeFollower(args.Term) // also turns a candidate of the same term back into a follower
	reply.Term = rf.currentTerm
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()

	prev, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if prev < rf.baseIndex() {
		// Part of this is already covered by our snapshot; skip that part.
		skip := rf.baseIndex() - prev
		if skip >= len(entries) {
			reply.Success = true
			return reply
		}
		entries = entries[skip:]
		prev, prevTerm = rf.baseIndex(), rf.log[0].Term
	}
	if prev > rf.lastIndex() {
		reply.ConflictTerm, reply.ConflictIndex = -1, rf.lastIndex()+1
		return reply
	}
	if t := rf.entry(prev).Term; t != prevTerm {
		reply.ConflictTerm = t
		i := prev
		for i > rf.baseIndex()+1 && rf.entry(i-1).Term == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}
	// Append new entries, truncating only on a real conflict: a delayed,
	// shorter AppendEntries must not erase entries that a newer one added.
	changed := false
	for i, e := range entries {
		idx := prev + 1 + i
		if idx <= rf.lastIndex() {
			if rf.entry(idx).Term == e.Term {
				continue
			}
			rf.log = rf.log[:idx-rf.baseIndex()]
		}
		rf.log = append(rf.log, entries[i:]...)
		changed = true
		break
	}
	if changed {
		rf.persist(false)
	}
	if args.LeaderCommit > rf.commitIndex {
		lastNew := prev + len(entries)
		rf.commitIndex = min(args.LeaderCommit, lastNew)
		rf.applyCond.Broadcast()
	}
	reply.Success = true
	return reply
}

func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply := &InstallSnapshotReply{Term: rf.currentTerm}
	if args.Term < rf.currentTerm {
		return reply
	}
	rf.becomeFollower(args.Term)
	reply.Term = rf.currentTerm
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer()
	if args.LastIncludedIndex <= rf.commitIndex {
		return reply // we already have everything it contains
	}
	sentinel := LogEntry{Term: args.LastIncludedTerm, Index: args.LastIncludedIndex}
	if args.LastIncludedIndex < rf.lastIndex() && rf.entry(args.LastIncludedIndex).Term == args.LastIncludedTerm {
		rf.log = append([]LogEntry{sentinel}, rf.log[args.LastIncludedIndex-rf.baseIndex()+1:]...)
	} else {
		rf.log = []LogEntry{sentinel}
	}
	rf.snapshot = args.Data
	rf.commitIndex = args.LastIncludedIndex
	rf.pendingSnapshot = true
	rf.persist(true)
	rf.applyCond.Broadcast()
	return reply
}

// ---------------------------------------------------------------- apply

// applier is the only goroutine that sends on applyCh, so the service sees
// commands strictly in log order.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.dead.Load() {
		if rf.pendingSnapshot {
			msg := ApplyMsg{SnapshotValid: true, Snapshot: rf.snapshot, SnapshotIndex: rf.log[0].Index, SnapshotTerm: rf.log[0].Term}
			rf.pendingSnapshot = false
			if rf.lastApplied < msg.SnapshotIndex {
				rf.lastApplied = msg.SnapshotIndex
			}
			rf.mu.Unlock()
			rf.applyCh <- msg
			rf.mu.Lock()
			continue
		}
		if rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
			continue
		}
		var msgs []ApplyMsg
		for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
			e := rf.entry(i)
			msgs = append(msgs, ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: e.Index, CommandTerm: e.Term})
		}
		rf.lastApplied = rf.commitIndex
		rf.mu.Unlock()
		for _, m := range msgs {
			if rf.dead.Load() {
				break
			}
			rf.applyCh <- m
		}
		rf.mu.Lock()
	}
}
