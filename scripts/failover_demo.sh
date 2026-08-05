#!/usr/bin/env bash
# Scripted failover demo, recorded with asciinema for the README/portfolio.
# Starts a real 3-node cluster, writes through the leader, kills it, and
# proves the survivors elect a new leader and never lost the data.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAR="$ROOT/target/raft-kv-store-0.1.0-SNAPSHOT.jar"
LOGDIR="$(mktemp -d)"

step() { echo; echo "\$ $1"; sleep 0.6; }
narrate() { echo "# $1"; sleep 1.2; }

rm -rf "$ROOT/data"

narrate "Starting a real 3-node cluster — 3 separate JVM processes."
for i in 0 1 2; do
  case $i in
    0) peers="node1@localhost:9091,node2@localhost:9092" ;;
    1) peers="node0@localhost:9090,node2@localhost:9092" ;;
    2) peers="node0@localhost:9090,node1@localhost:9091" ;;
  esac
  java -DSERVER_PORT=$((8090+i)) -DNODE_ID=node$i \
    -Draftkv.grpc-port=$((9090+i)) -Draftkv.peers="$peers" \
    -jar "$JAR" > "$LOGDIR/node$i.log" 2>&1 &
  echo "$!" > "$LOGDIR/node$i.pid"
done
sleep 6

narrate "Cluster status — one node elected itself leader:"
for i in 0 1 2; do
  step "curl -s localhost:809$i/raft/status"
  curl -s localhost:809$i/raft/status | python3 -m json.tool
done

LEADER_PORT=""
for i in 0 1 2; do
  if curl -s localhost:809$i/raft/status | grep -q '"role":"LEADER"'; then
    LEADER_PORT="809$i"
    LEADER_NODE="node$i"
  fi
done

narrate "Writing a value through the leader ($LEADER_NODE)..."
step "curl -X PUT localhost:$LEADER_PORT/kv/foo -d '{\"value\":\"bar\"}'"
curl -s -X PUT localhost:$LEADER_PORT/kv/foo -H 'Content-Type: application/json' -d '{"value":"bar"}'
echo

sleep 1
narrate "Reading it back from a DIFFERENT node — never written to directly:"
OTHER_PORT="8090"; [ "$LEADER_PORT" = "8090" ] && OTHER_PORT="8091"
step "curl localhost:$OTHER_PORT/kv/foo"
curl -s localhost:$OTHER_PORT/kv/foo
echo

LEADER_PID=""
for i in 0 1 2; do
  if [ "809$i" = "$LEADER_PORT" ]; then LEADER_PID=$(cat "$LOGDIR/node$i.pid"); fi
done

narrate "Now force-killing the leader ($LEADER_NODE, pid $LEADER_PID) — no graceful shutdown:"
step "kill -9 $LEADER_PID"
kill -9 "$LEADER_PID"
sleep 5

narrate "Checking the survivors — a new leader should already be elected:"
for i in 0 1 2; do
  if [ "809$i" != "$LEADER_PORT" ]; then
    step "curl localhost:809$i/raft/status"
    curl -s localhost:809$i/raft/status | python3 -m json.tool
  fi
done

narrate "And the data is still there — nothing was lost:"
for i in 0 1 2; do
  if [ "809$i" != "$LEADER_PORT" ]; then
    step "curl localhost:809$i/kv/foo"
    curl -s localhost:809$i/kv/foo
    echo
  fi
done

narrate "Cleaning up."
for i in 0 1 2; do
  pid=$(cat "$LOGDIR/node$i.pid" 2>/dev/null)
  [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null
done
rm -rf "$ROOT/data"
echo "Done."
