#!/usr/bin/env bash
# End-to-end check against real processes: write, kill the leader, read back.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/kvnode${EXE:-} ./cmd/kvnode
rm -rf data
PEERS="0=http://127.0.0.1:9000,1=http://127.0.0.1:9001,2=http://127.0.0.1:9002"
declare -A PID
for i in 0 1 2; do ./bin/kvnode${EXE:-} -id $i -peers "$PEERS" -data "data/$i" & PID[$i]=$!; done
trap 'kill ${PID[@]} 2>/dev/null || true' EXIT

leader() {  # print the leader's id, waiting for an election
  for _ in $(seq 50); do
    for i in "$@"; do
      if curl -sf "http://127.0.0.1:900$i/status" | grep -q '"is_leader":true'; then echo $i; return; fi
    done
    sleep 0.2
  done
  echo "no leader" >&2; exit 1
}

L=$(leader 0 1 2); echo "leader is node $L"
curl -sf -X PUT --data-binary hello "http://127.0.0.1:900$L/kv/greeting" >/dev/null
kill ${PID[$L]}; unset "PID[$L]"; echo "killed node $L"
REST=(${!PID[@]})
L2=$(leader "${REST[@]}"); echo "new leader is node $L2"
GOT=$(curl -sf "http://127.0.0.1:900$L2/kv/greeting")
[ "$GOT" = hello ] && echo "PASS: value survived leader failure" || { echo "FAIL: got '$GOT'"; exit 1; }
