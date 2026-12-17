// Package transport carries Raft RPCs between processes as JSON over HTTP.
// Simple and debuggable (you can curl a node); a production system would
// use a binary protocol with connection reuse and streaming snapshots.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/christmasboii/raft-kv/raft"
)

type HTTP struct {
	addrs  map[int]string // peer id -> base URL, e.g. http://127.0.0.1:9001
	client *http.Client
}

func NewHTTP(addrs map[int]string) *HTTP {
	return &HTTP{addrs: addrs, client: &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 16, IdleConnTimeout: 30 * time.Second},
	}}
}

func (t *HTTP) call(ctx context.Context, peer int, path string, args, reply any) error {
	base, ok := t.addrs[peer]
	if !ok {
		return fmt.Errorf("unknown peer %d", peer)
	}
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("peer %d: %s", peer, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(reply)
}

func (t *HTTP) RequestVote(ctx context.Context, peer int, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	r := new(raft.RequestVoteReply)
	return r, t.call(ctx, peer, "/raft/rv", a, r)
}

func (t *HTTP) AppendEntries(ctx context.Context, peer int, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	r := new(raft.AppendEntriesReply)
	return r, t.call(ctx, peer, "/raft/ae", a, r)
}

func (t *HTTP) InstallSnapshot(ctx context.Context, peer int, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	r := new(raft.InstallSnapshotReply)
	return r, t.call(ctx, peer, "/raft/is", a, r)
}

// Register mounts the receiving side of the RPCs on mux.
func Register(mux *http.ServeMux, h raft.Handler) {
	mux.HandleFunc("POST /raft/rv", serve(h.HandleRequestVote))
	mux.HandleFunc("POST /raft/ae", serve(h.HandleAppendEntries))
	mux.HandleFunc("POST /raft/is", serve(h.HandleInstallSnapshot))
}

func serve[A, R any](fn func(*A) *R) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		args := new(A)
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<20)).Decode(args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(fn(args))
	}
}
