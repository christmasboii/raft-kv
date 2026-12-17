// kvnode runs one replica of the replicated key-value store.
//
//	kvnode -id 0 -peers 0=http://127.0.0.1:9000,1=http://127.0.0.1:9001,2=http://127.0.0.1:9002 -data ./data/0
//
// Client API (any node; followers answer 421 with X-Raft-Leader):
//
//	PUT    /kv/{key}   body = value
//	GET    /kv/{key}
//	DELETE /kv/{key}
//	GET    /status
//
// Optional headers X-Client-ID and X-Seq make a write idempotent across retries.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/christmasboii/raft-kv/kv"
	"github.com/christmasboii/raft-kv/raft"
	"github.com/christmasboii/raft-kv/transport"
)

func main() {
	id := flag.Int("id", 0, "this node's id")
	peersFlag := flag.String("peers", "", "comma-separated id=url for every node, including this one")
	dataDir := flag.String("data", "./data", "directory for raft state and snapshots")
	maxState := flag.Int("snapshot-bytes", 1<<20, "snapshot once the raft log exceeds this many bytes")
	flag.Parse()

	addrs := map[int]string{}
	for _, kvp := range strings.Split(*peersFlag, ",") {
		k, v, ok := strings.Cut(kvp, "=")
		n, err := strconv.Atoi(k)
		if !ok || err != nil {
			log.Fatalf("bad -peers entry %q", kvp)
		}
		addrs[n] = v
	}
	self, ok := addrs[*id]
	if !ok {
		log.Fatalf("-peers must include this node (%d)", *id)
	}
	var peers []int
	for p := range addrs {
		if p != *id {
			peers = append(peers, p)
		}
	}

	persister, err := raft.NewFilePersister(*dataDir)
	if err != nil {
		log.Fatal(err)
	}
	srv := kv.NewServer(*id, peers, transport.NewHTTP(addrs), persister, *maxState, raft.DefaultConfig())

	mux := http.NewServeMux()
	transport.Register(mux, srv.Raft())
	var autoClient = rand.Int63()
	var autoSeq atomic.Int64

	mux.HandleFunc("/kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		op := kv.Op{Key: r.PathValue("key")}
		switch r.Method {
		case http.MethodGet:
			op.Kind = "get"
		case http.MethodPut:
			op.Kind = "put"
			b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			op.Value = string(b)
		case http.MethodDelete:
			op.Kind = "delete"
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		op.ClientID, op.Seq = autoClient, autoSeq.Add(1)
		if c, s := r.Header.Get("X-Client-ID"), r.Header.Get("X-Seq"); c != "" && s != "" {
			ci, e1 := strconv.ParseInt(c, 10, 64)
			si, e2 := strconv.ParseInt(s, 10, 64)
			if e1 != nil || e2 != nil {
				http.Error(w, "bad X-Client-ID / X-Seq", http.StatusBadRequest)
				return
			}
			op.ClientID, op.Seq = ci, si
		}
		value, found, err := srv.Submit(op)
		switch {
		case errors.Is(err, kv.ErrWrongLeader):
			if l := srv.Raft().Leader(); l >= 0 {
				if u, perr := url.Parse(addrs[l]); perr == nil {
					w.Header().Set("X-Raft-Leader", u.String())
				}
			}
			http.Error(w, "not leader", http.StatusMisdirectedRequest)
		case err != nil:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case op.Kind == "get" && !found:
			http.Error(w, "not found", http.StatusNotFound)
		default:
			io.WriteString(w, value)
		}
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		term, leader := srv.Raft().GetState()
		json.NewEncoder(w).Encode(map[string]any{"id": *id, "term": term, "is_leader": leader, "leader": srv.Raft().Leader()})
	})

	u, err := url.Parse(self)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("node %d listening on %s (peers %v)\n", *id, u.Host, peers)
	log.Fatal(http.ListenAndServe(u.Host, mux))
}
