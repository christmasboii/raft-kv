package kv

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/christmasboii/raft-kv/raft"
)

func testCfg() raft.Config {
	return raft.Config{ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
}

type kvCluster struct {
	n          int
	net        *raft.Network
	servers    []*Server
	persisters []*raft.MemPersister
	maxState   int
}

func newKV(t *testing.T, n, maxState int) *kvCluster {
	c := &kvCluster{n: n, net: raft.NewNetwork(), servers: make([]*Server, n), persisters: make([]*raft.MemPersister, n), maxState: maxState}
	for i := 0; i < n; i++ {
		c.persisters[i] = raft.NewMemPersister()
		c.start(i)
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			if s != nil {
				s.Kill()
			}
		}
	})
	return c
}

func (c *kvCluster) start(i int) {
	var peers []int
	for j := 0; j < c.n; j++ {
		if j != i {
			peers = append(peers, j)
		}
	}
	s := NewServer(i, peers, c.net.Endpoint(i), c.persisters[i], c.maxState, testCfg())
	c.servers[i] = s
	c.net.Register(i, s.Raft())
}

func (c *kvCluster) crash(i int) {
	c.net.Disconnect(i)
	c.servers[i].Kill()
	c.persisters[i] = c.persisters[i].Copy()
}

func (c *kvCluster) restart(i int) {
	c.start(i)
	c.net.Connect(i)
}

// backend wraps a server slot so a Clerk always reaches the current incarnation.
type backend struct {
	c *kvCluster
	i int
}

func (b backend) Submit(op Op) (string, bool, error) { return b.c.servers[b.i].Submit(op) }

func (c *kvCluster) clerk() *Clerk {
	var bs []Backend
	for i := 0; i < c.n; i++ {
		bs = append(bs, backend{c, i})
	}
	return NewClerk(bs)
}

func TestPutGetDelete(t *testing.T) {
	c := newKV(t, 3, -1)
	ck := c.clerk()
	ck.Put("a", "1")
	if v, ok := ck.Get("a"); !ok || v != "1" {
		t.Fatalf("get a = %q %v", v, ok)
	}
	ck.Append("a", "2")
	if v, _ := ck.Get("a"); v != "12" {
		t.Fatalf("after append: %q", v)
	}
	if !ck.Delete("a") {
		t.Fatal("delete reported missing key")
	}
	if _, ok := ck.Get("a"); ok {
		t.Fatal("key still present after delete")
	}
}

// Duplicate detection: the same (client, seq) submitted twice appends once.
func TestExactlyOnceAppend(t *testing.T) {
	c := newKV(t, 3, -1)
	ck := c.clerk()
	ck.Put("k", "")
	op := Op{Kind: "append", Key: "k", Value: "x", ClientID: 42, Seq: 1}
	for tries := 0; tries < 3; {
		for i := 0; i < 3; i++ {
			if _, _, err := c.servers[i].Submit(op); err == nil {
				tries++
			}
		}
	}
	if v, _ := ck.Get("k"); v != "x" {
		t.Fatalf("retried append applied more than once: %q", v)
	}
}

// Concurrent clients append to their own keys while the leader is
// repeatedly partitioned away. Every client's key must end up holding
// exactly its appends, in order: nothing lost, nothing duplicated.
func TestConcurrentClientsWithPartitions(t *testing.T) {
	c := newKV(t, 5, 4000) // small limit forces frequent snapshots
	const clients, ops = 5, 30
	var wg sync.WaitGroup
	stop := make(chan struct{})
	go func() {
		rng := rand.New(rand.NewSource(3))
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
			}
			for i := 0; i < 5; i++ {
				c.net.Connect(i)
			}
			// Cut off a random minority (often including the leader).
			for k := 0; k < 2; k++ {
				c.net.Disconnect(rng.Intn(5))
			}
		}
	}()
	for cl := 0; cl < clients; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			ck := c.clerk()
			key := fmt.Sprintf("client%d", cl)
			ck.Put(key, "")
			for j := 0; j < ops; j++ {
				ck.Append(key, fmt.Sprintf("[%d]", j))
			}
		}(cl)
	}
	wg.Wait()
	close(stop)
	for i := 0; i < 5; i++ {
		c.net.Connect(i)
	}
	ck := c.clerk()
	for cl := 0; cl < clients; cl++ {
		var want strings.Builder
		for j := 0; j < ops; j++ {
			fmt.Fprintf(&want, "[%d]", j)
		}
		if v, _ := ck.Get(fmt.Sprintf("client%d", cl)); v != want.String() {
			t.Fatalf("client%d: got %q want %q", cl, v, want.String())
		}
	}
}

func TestRestartFromSnapshot(t *testing.T) {
	c := newKV(t, 3, 2000)
	ck := c.clerk()
	for i := 0; i < 100; i++ {
		ck.Put(fmt.Sprintf("k%d", i), fmt.Sprint(i))
	}
	for i := 0; i < 3; i++ {
		c.crash(i)
	}
	for i := 0; i < 3; i++ {
		if len(c.persisters[i].ReadSnapshot()) == 0 {
			t.Fatalf("server %d never snapshotted", i)
		}
		c.restart(i)
	}
	ck = c.clerk()
	for i := 0; i < 100; i += 7 {
		if v, _ := ck.Get(fmt.Sprintf("k%d", i)); v != fmt.Sprint(i) {
			t.Fatalf("k%d = %q after restart", i, v)
		}
	}
}

// BenchmarkConcurrentPuts measures committed writes per second on a 3-node
// cluster over the in-memory network, with 16 concurrent clients, for
// several snapshot thresholds. Every persist re-encodes the whole log since
// the last snapshot, so a bigger threshold makes each write more expensive:
// the numbers show that trade-off directly.
func BenchmarkConcurrentPuts(b *testing.B) {
	for _, maxState := range []int{8 << 10, 64 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("snapshot=%dKB", maxState>>10), func(b *testing.B) {
			benchPuts(b, maxState)
		})
	}
}

func benchPuts(b *testing.B, maxState int) {
	c := &kvCluster{n: 3, net: raft.NewNetwork(), servers: make([]*Server, 3), persisters: make([]*raft.MemPersister, 3), maxState: maxState}
	for i := 0; i < 3; i++ {
		c.persisters[i] = raft.NewMemPersister()
		c.start(i)
	}
	defer func() {
		for _, s := range c.servers {
			s.Kill()
		}
	}()
	c.clerk().Put("warmup", "x")
	const workers = 16
	var next atomic.Int64
	var mu sync.Mutex
	var lat []time.Duration
	b.ResetTimer()
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ck := c.clerk()
			var mine []time.Duration
			for next.Add(1) <= int64(b.N) {
				t0 := time.Now()
				ck.Put(fmt.Sprintf("w%d", w), "v")
				mine = append(mine, time.Since(t0))
			}
			mu.Lock()
			lat = append(lat, mine...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "commits/s")
	b.ReportMetric(float64(lat[len(lat)/2].Microseconds()), "p50-us")
	b.ReportMetric(float64(lat[len(lat)*99/100].Microseconds()), "p99-us")
}
