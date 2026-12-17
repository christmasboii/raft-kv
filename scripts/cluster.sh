#!/usr/bin/env bash
# Start a local 3-node cluster. Ctrl-C stops all nodes.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/kvnode ./cmd/kvnode
PEERS="0=http://127.0.0.1:9000,1=http://127.0.0.1:9001,2=http://127.0.0.1:9002"
trap 'kill $(jobs -p) 2>/dev/null' EXIT
for i in 0 1 2; do
  ./bin/kvnode -id $i -peers "$PEERS" -data "data/$i" &
done
wait
