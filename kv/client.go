package kv

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

// Backend is how a Clerk reaches one replica: in tests directly, in a
// deployment over HTTP.
type Backend interface {
	Submit(op Op) (value string, found bool, err error)
}

// Clerk is the client library. It remembers which replica was leader last
// time, retries on ErrWrongLeader / timeouts, and tags every write with
// (clientID, seq) so a retried write is applied exactly once.
type Clerk struct {
	servers  []Backend
	leader   int
	clientID int64
	seq      int64
}

func NewClerk(servers []Backend) *Clerk {
	var b [8]byte
	rand.Read(b[:])
	return &Clerk{servers: servers, clientID: int64(binary.LittleEndian.Uint64(b[:]) >> 1)}
}

func (c *Clerk) do(kind, key, value string) (string, bool) {
	c.seq++
	op := Op{Kind: kind, Key: key, Value: value, ClientID: c.clientID, Seq: c.seq}
	for {
		for i := 0; i < len(c.servers); i++ {
			s := (c.leader + i) % len(c.servers)
			v, found, err := c.servers[s].Submit(op)
			if err == nil {
				c.leader = s
				return v, found
			}
		}
		time.Sleep(50 * time.Millisecond) // probably mid-election
	}
}

func (c *Clerk) Get(key string) (string, bool) { return c.do("get", key, "") }
func (c *Clerk) Put(key, value string)         { c.do("put", key, value) }
func (c *Clerk) Append(key, value string)      { c.do("append", key, value) }
func (c *Clerk) Delete(key string) bool        { _, found := c.do("delete", key, ""); return found }
