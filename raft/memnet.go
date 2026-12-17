package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

// Handler is the receiving side of the three Raft RPCs.
type Handler interface {
	HandleRequestVote(*RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(*AppendEntriesArgs) *AppendEntriesReply
	HandleInstallSnapshot(*InstallSnapshotArgs) *InstallSnapshotReply
}

// Network is an in-memory, deliberately unreliable network for tests. It can
// disconnect peers (partitions), drop a fraction of messages and add random
// delay, which is how the tests exercise failure cases deterministically
// and fast, without real sockets.
type Network struct {
	mu        sync.Mutex
	handlers  map[int]Handler
	connected map[int]bool
	dropRate  float64
	maxDelay  time.Duration
	rng       *rand.Rand
	rpcCount  int
}

var ErrUnreachable = errors.New("unreachable")

func NewNetwork() *Network {
	return &Network{handlers: map[int]Handler{}, connected: map[int]bool{}, rng: rand.New(rand.NewSource(1))}
}

func (n *Network) Register(id int, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
	n.connected[id] = true
}

// Connect/Disconnect a peer from everyone else.
func (n *Network) Connect(id int)    { n.mu.Lock(); n.connected[id] = true; n.mu.Unlock() }
func (n *Network) Disconnect(id int) { n.mu.Lock(); n.connected[id] = false; n.mu.Unlock() }
func (n *Network) IsConnected(id int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.connected[id]
}

// SetUnreliable drops `drop` (0..1) of messages and delays the rest by up to maxDelay.
func (n *Network) SetUnreliable(drop float64, maxDelay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate, n.maxDelay = drop, maxDelay
}

func (n *Network) RPCCount() int { n.mu.Lock(); defer n.mu.Unlock(); return n.rpcCount }

// deliver decides the fate of one message and returns the target handler.
func (n *Network) deliver(ctx context.Context, from, to int) (Handler, error) {
	n.mu.Lock()
	n.rpcCount++
	h := n.handlers[to]
	ok := n.connected[from] && n.connected[to] && h != nil
	drop := n.dropRate > 0 && n.rng.Float64() < n.dropRate
	var delay time.Duration
	if n.maxDelay > 0 {
		delay = time.Duration(n.rng.Int63n(int64(n.maxDelay)))
	}
	n.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if !ok || drop {
		<-ctx.Done() // looks like a timeout to the caller
		return nil, ErrUnreachable
	}
	return h, nil
}

// replyOK re-checks connectivity so a reply can also be "lost".
func (n *Network) replyOK(from, to int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.connected[from] && n.connected[to] && !(n.dropRate > 0 && n.rng.Float64() < n.dropRate)
}

// Endpoint returns the Transport used by peer `from`.
func (n *Network) Endpoint(from int) Transport { return &endpoint{n: n, from: from} }

type endpoint struct {
	n    *Network
	from int
}

func (e *endpoint) RequestVote(ctx context.Context, to int, a *RequestVoteArgs) (*RequestVoteReply, error) {
	h, err := e.n.deliver(ctx, e.from, to)
	if err != nil {
		return nil, err
	}
	r := h.HandleRequestVote(a)
	if !e.n.replyOK(e.from, to) {
		return nil, ErrUnreachable
	}
	return r, nil
}

func (e *endpoint) AppendEntries(ctx context.Context, to int, a *AppendEntriesArgs) (*AppendEntriesReply, error) {
	h, err := e.n.deliver(ctx, e.from, to)
	if err != nil {
		return nil, err
	}
	// Copy entries: a real network would serialize them.
	cp := *a
	cp.Entries = append([]LogEntry(nil), a.Entries...)
	r := h.HandleAppendEntries(&cp)
	if !e.n.replyOK(e.from, to) {
		return nil, ErrUnreachable
	}
	return r, nil
}

func (e *endpoint) InstallSnapshot(ctx context.Context, to int, a *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	h, err := e.n.deliver(ctx, e.from, to)
	if err != nil {
		return nil, err
	}
	r := h.HandleInstallSnapshot(a)
	if !e.n.replyOK(e.from, to) {
		return nil, ErrUnreachable
	}
	return r, nil
}
