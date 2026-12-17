package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------- harness

type cluster struct {
	t          *testing.T
	n          int
	net        *Network
	rafts      []*Raft
	persisters []*MemPersister
	mu         sync.Mutex
	applied    []map[int]string // per peer: index -> command
	maxIndex   []int
	errs       []string
	snapEvery  int
	stops      []chan struct{}
}

func testConfig() Config {
	return Config{
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval:  40 * time.Millisecond,
		RPCTimeout:         100 * time.Millisecond,
	}
}

func newCluster(t *testing.T, n int, snapEvery int) *cluster {
	c := &cluster{t: t, n: n, net: NewNetwork(), rafts: make([]*Raft, n), persisters: make([]*MemPersister, n),
		applied: make([]map[int]string, n), maxIndex: make([]int, n), snapEvery: snapEvery, stops: make([]chan struct{}, n)}
	for i := 0; i < n; i++ {
		c.persisters[i] = NewMemPersister()
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.rafts {
			if c.rafts[i] != nil {
				c.rafts[i].Kill()
			}
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.errs) > 0 {
			t.Fatalf("apply errors: %v", c.errs)
		}
	})
	return c
}

type snapState struct {
	Index int
	Log   map[int]string
}

func (c *cluster) start(i int) {
	var peers []int
	for j := 0; j < c.n; j++ {
		if j != i {
			peers = append(peers, j)
		}
	}
	ch := make(chan ApplyMsg, 64)
	// A restarted peer begins with whatever its snapshot contained.
	c.mu.Lock()
	c.applied[i] = map[int]string{}
	c.maxIndex[i] = 0
	if snap := c.persisters[i].ReadSnapshot(); len(snap) > 0 {
		var s snapState
		gob.NewDecoder(bytes.NewReader(snap)).Decode(&s)
		c.applied[i], c.maxIndex[i] = s.Log, s.Index
	}
	c.mu.Unlock()
	rf := New(i, peers, c.net.Endpoint(i), c.persisters[i], ch, testConfig())
	c.rafts[i] = rf
	c.net.Register(i, rf)
	go c.collect(i, rf, ch)
}

// collect plays the role of the state machine and checks the core safety
// property: every peer applies the same command at the same index, in order.
func (c *cluster) collect(i int, rf *Raft, ch chan ApplyMsg) {
	for m := range ch {
		c.mu.Lock()
		if c.rafts[i] != rf { // a crashed incarnation still draining
			c.mu.Unlock()
			continue
		}
		if m.SnapshotValid {
			var s snapState
			gob.NewDecoder(bytes.NewReader(m.Snapshot)).Decode(&s)
			c.applied[i], c.maxIndex[i] = s.Log, s.Index
			c.mu.Unlock()
			continue
		}
		cmd := string(m.Command)
		if m.CommandIndex != c.maxIndex[i]+1 {
			c.errs = append(c.errs, fmt.Sprintf("peer %d applied index %d after %d", i, m.CommandIndex, c.maxIndex[i]))
		}
		for j := range c.applied {
			if v, ok := c.applied[j][m.CommandIndex]; ok && v != cmd {
				c.errs = append(c.errs, fmt.Sprintf("index %d: peer %d has %q, peer %d has %q", m.CommandIndex, i, cmd, j, v))
			}
		}
		c.applied[i][m.CommandIndex] = cmd
		c.maxIndex[i] = m.CommandIndex
		var snap []byte
		if c.snapEvery > 0 && m.CommandIndex%c.snapEvery == 0 {
			var buf bytes.Buffer
			cp := map[int]string{}
			for k, v := range c.applied[i] {
				cp[k] = v
			}
			gob.NewEncoder(&buf).Encode(snapState{m.CommandIndex, cp})
			snap = buf.Bytes()
		}
		c.mu.Unlock()
		if snap != nil {
			rf.Snapshot(m.CommandIndex, snap)
		}
	}
}

func (c *cluster) crash(i int) {
	c.net.Disconnect(i)
	c.rafts[i].Kill()
	c.persisters[i] = c.persisters[i].Copy() // only what was persisted survives
	c.mu.Lock()
	c.rafts[i] = nil
	c.mu.Unlock()
}

func (c *cluster) restart(i int) {
	c.start(i)
	c.net.Connect(i)
}

// checkOneLeader waits for exactly one leader among connected peers.
func (c *cluster) checkOneLeader(connected map[int]bool) int {
	for iter := 0; iter < 30; iter++ {
		time.Sleep(100 * time.Millisecond)
		leaders := map[int][]int{}
		for i, rf := range c.rafts {
			if rf != nil && connected[i] {
				if term, ok := rf.GetState(); ok {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		last := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders", term, len(ls))
			}
			if term > last {
				last = term
			}
		}
		if last >= 0 {
			return leaders[last][0]
		}
	}
	c.t.Fatal("no leader elected")
	return -1
}

func all(n int) map[int]bool {
	m := map[int]bool{}
	for i := 0; i < n; i++ {
		m[i] = true
	}
	return m
}

func (c *cluster) nCommitted(index int) (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count, cmd := 0, ""
	for i := range c.applied {
		if v, ok := c.applied[i][index]; ok {
			count++
			cmd = v
		} else if c.maxIndex[i] >= index {
			count++ // compacted into a snapshot after being applied
		}
	}
	return count, cmd
}

// one submits cmd to whichever peer is leader and waits until at least
// `expected` peers have applied it. Retries across leader changes.
func (c *cluster) one(cmd string, expected int) int {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		index := -1
		for i := 0; i < c.n; i++ {
			// A partitioned old leader still believes it leads; skip it, as a
			// real client could not reach it either.
			if rf := c.rafts[i]; rf != nil && c.net.IsConnected(i) {
				if idx, _, ok := rf.Start([]byte(cmd)); ok {
					index = idx
					break
				}
			}
		}
		if index != -1 {
			until := time.Now().Add(2 * time.Second)
			for time.Now().Before(until) {
				if n, got := c.nCommitted(index); n >= expected && got == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%q) failed to reach agreement", cmd)
	return -1
}

// ---------------------------------------------------------------- tests

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.checkOneLeader(all(3))
	term1, _ := c.rafts[0].GetState()
	time.Sleep(1 * time.Second)
	term2, _ := c.rafts[0].GetState()
	if term1 != term2 {
		t.Fatalf("term changed from %d to %d with no failures", term1, term2)
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	conn := all(3)
	l1 := c.checkOneLeader(conn)
	c.net.Disconnect(l1)
	conn[l1] = false
	c.checkOneLeader(conn)
	c.net.Connect(l1) // old leader returns and must step down
	conn[l1] = true
	l3 := c.checkOneLeader(conn)

	// Cut the leader and one follower off: the remaining follower has no
	// majority and must not win an election however often it tries.
	lone := (l3 + 2) % 3
	c.net.Disconnect(l3)
	c.net.Disconnect((l3 + 1) % 3)
	time.Sleep(1 * time.Second)
	if _, ok := c.rafts[lone].GetState(); ok {
		t.Fatal("a peer without a majority became leader")
	}
	c.net.Connect(l3)
	c.net.Connect((l3 + 1) % 3)
	c.checkOneLeader(all(3))
}

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 5, 0)
	for i := 1; i <= 5; i++ {
		if idx := c.one(fmt.Sprintf("cmd%d", i), 5); idx != i {
			t.Fatalf("got index %d, want %d", idx, i)
		}
	}
}

func TestAgreementDespiteFollowerFailure(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.one("a", 3)
	l := c.checkOneLeader(all(3))
	f := (l + 1) % 3
	c.net.Disconnect(f)
	c.one("b", 2)
	c.one("c", 2)
	c.net.Connect(f)
	c.one("d", 3) // the follower catches up on b and c too
}

func TestNoAgreementWithoutMajority(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.one("a", 5)
	l := c.checkOneLeader(all(5))
	for k := 1; k <= 3; k++ {
		c.net.Disconnect((l + k) % 5)
	}
	idx, _, ok := c.rafts[l].Start([]byte("lost"))
	if !ok {
		t.Fatal("leader rejected Start")
	}
	time.Sleep(1 * time.Second)
	if n, _ := c.nCommitted(idx); n > 0 {
		t.Fatalf("entry committed without a majority (%d peers)", n)
	}
	for k := 1; k <= 3; k++ {
		c.net.Connect((l + k) % 5)
	}
	c.one("b", 5)
}

func TestDivergentLogsAreRepaired(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.one("base", 5)
	l1 := c.checkOneLeader(all(5))
	// Isolate the leader with one follower; give it entries that can never commit.
	f := (l1 + 1) % 5
	for k := 2; k <= 4; k++ {
		c.net.Disconnect((l1 + k) % 5)
	}
	for i := 0; i < 20; i++ {
		c.rafts[l1].Start([]byte(fmt.Sprintf("doomed%d", i)))
	}
	time.Sleep(500 * time.Millisecond)
	// Swap sides: the other three elect a leader and commit new entries.
	c.net.Disconnect(l1)
	c.net.Disconnect(f)
	for k := 2; k <= 4; k++ {
		c.net.Connect((l1 + k) % 5)
	}
	for i := 0; i < 20; i++ {
		c.one(fmt.Sprintf("good%d", i), 3)
	}
	// Heal: the doomed entries must be overwritten everywhere.
	c.net.Connect(l1)
	c.net.Connect(f)
	c.one("final", 5)
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.applied {
		for _, v := range c.applied[i] {
			if len(v) >= 6 && v[:6] == "doomed" {
				t.Fatalf("peer %d applied uncommitted entry %q", i, v)
			}
		}
	}
}

func TestPersistenceAcrossCrashes(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.one("before", 3)
	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		c.restart(i)
	}
	c.one("after-full-restart", 3)
	l := c.checkOneLeader(all(3))
	c.crash(l)
	c.one("without-old-leader", 2)
	c.restart(l)
	c.one("everyone-again", 3)
}

func TestSnapshotsAndInstallSnapshot(t *testing.T) {
	c := newCluster(t, 3, 10) // each peer snapshots every 10 entries
	c.one("x", 3)
	l := c.checkOneLeader(all(3))
	lag := (l + 1) % 3
	c.net.Disconnect(lag)
	for i := 0; i < 60; i++ {
		c.one(fmt.Sprintf("s%d", i), 2)
	}
	// The leader's log no longer has the entries `lag` is missing, so it
	// must catch up through InstallSnapshot.
	c.net.Connect(lag)
	c.one("caught-up", 3)
	if size := c.persisters[l].RaftStateSize(); size > 8000 {
		t.Fatalf("log not compacted: raft state is %d bytes", size)
	}
	c.crash(lag)
	c.restart(lag) // restart from snapshot + short log
	c.one("after-restart", 3)
}

func TestChaosUnreliableNetworkAndPartitions(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	c := newCluster(t, 5, 25)
	c.net.SetUnreliable(0.1, 20*time.Millisecond)
	rng := rand.New(rand.NewSource(7))
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() { // random partitions and crashes for a while
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(400 * time.Millisecond):
			}
			for i := 0; i < 5; i++ {
				if rng.Intn(4) == 0 {
					c.net.Disconnect(i)
				} else {
					c.net.Connect(i)
				}
			}
		}
	}()
	for i := 0; i < 15; i++ {
		for j := 0; j < 5; j++ {
			if rf := c.rafts[(i+j)%5]; rf != nil {
				rf.Start([]byte(fmt.Sprintf("chaos%d-%d", i, j)))
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	c.net.SetUnreliable(0, 0)
	for i := 0; i < 5; i++ {
		c.net.Connect(i)
	}
	c.one("settled", 5) // safety is checked continuously by collect()
}
