#!/bin/bash
# =============================================================================
# AstraFS Local Cluster Helper
# =============================================================================
# Starts a 3-node cluster on a single machine for testing/demo.
#
# Usage:
#   ./scripts/start.sh <node_id>
#
# Examples:
#   Terminal 1: ./scripts/start.sh 1
#   Terminal 2: ./scripts/start.sh 2
#   Terminal 3: ./scripts/start.sh 3
#
# Multi-machine (each machine runs one node):
#   Machine 1: ./scripts/start.sh 1 8000 192.168.1.10 192.168.1.20:8000,192.168.1.30:8000
#   Machine 2: ./scripts/start.sh 2 8000 192.168.1.20 192.168.1.10:8000,192.168.1.30:8000
#   Machine 3: ./scripts/start.sh 3 8000 192.168.1.30 192.168.1.10:8000,192.168.1.20:8000
# =============================================================================

set -e

NODE_ID=${1:?"Usage: $0 <node_id> [port] [host] [peers] [data_dir]"}

# Default to 3-node local cluster
case $NODE_ID in
    1)
        PORT=${2:-8001}
        HOST=${3:-"0.0.0.0"}
        PEERS=${4:-"localhost:8002,localhost:8003"}
        DATA_DIR=${5:-"./data/node1"}
        ;;
    2)
        PORT=${2:-8002}
        HOST=${3:-"0.0.0.0"}
        PEERS=${4:-"localhost:8001,localhost:8003"}
        DATA_DIR=${5:-"./data/node2"}
        ;;
    3)
        PORT=${2:-8003}
        HOST=${3:-"0.0.0.0"}
        PEERS=${4:-"localhost:8001,localhost:8002"}
        DATA_DIR=${5:-"./data/node3"}
        ;;
    *)
        PORT=${2:-8000}
        HOST=${3:?"Provide host IP for node ID > 3"}
        PEERS=${4:?"Provide comma-separated peer addresses for node ID > 3"}
        DATA_DIR=${5:-"./data/node${NODE_ID}"}
        ;;
esac

echo "============================================"
echo "  AstraFS Node ${NODE_ID}"
echo "  Host: ${HOST}"
echo "  Port: ${PORT}"
echo "  Peers: ${PEERS}"
echo "  Data Dir: ${DATA_DIR}"
echo "============================================"

# Build from source so an older executable in the checkout cannot be started.
BUILD_DIR=$(mktemp -d "${TMPDIR:-/tmp}/astrafs-node.XXXXXX")
NODE_BIN="$BUILD_DIR/astrafs"
trap 'rm -f "$NODE_BIN"; rmdir "$BUILD_DIR"' EXIT
go build -o "$NODE_BIN" ./cmd/node

"$NODE_BIN" \
    --id="$NODE_ID" \
    --host="$HOST" \
    --port="$PORT" \
    --peers="$PEERS" \
    --data-dir="$DATA_DIR" &
NODE_PID=$!

stop_node() {
    kill -TERM "$NODE_PID" 2>/dev/null || true
    wait "$NODE_PID"
    exit 0
}
trap stop_node INT TERM
wait "$NODE_PID"
