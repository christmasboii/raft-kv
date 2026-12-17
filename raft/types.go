package raft

import "context"

type LogEntry struct {
	Term    int
	Index   int
	Command []byte
}

// ApplyMsg is delivered, in log order, to the state machine on the apply
// channel: either one committed command or a snapshot to install.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	// Fast log backtracking (Raft paper §5.3, "optimization"): instead of the
	// leader stepping back one entry per round trip, the follower says where
	// its log diverges so the leader can jump there in one step.
	ConflictTerm  int // term of the conflicting entry, or -1 if the log is too short
	ConflictIndex int // first index the follower has for ConflictTerm (or its log length)
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// Transport sends RPCs to other peers. The tests use an in-memory network
// that can drop, delay and partition messages; cmd/kvnode uses HTTP.
type Transport interface {
	RequestVote(ctx context.Context, peer int, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer int, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer int, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Persister stores the state Raft must not lose across crashes: current
// term, vote, log (together, "raft state") and the latest snapshot.
type Persister interface {
	Save(raftState []byte, snapshot []byte) error
	ReadRaftState() []byte
	ReadSnapshot() []byte
	RaftStateSize() int
}
