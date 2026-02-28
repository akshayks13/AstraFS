#!/bin/bash
# =============================================================================
# AstraFS Multi-Machine Deployment Script
# =============================================================================
# Usage:
#   Run this script on EACH of the 3 machines with the appropriate NODE_ID.
#
#   Machine 1: ./scripts/start.sh 1 8000 <IP2>:8000,<IP3>:8000
#   Machine 2: ./scripts/start.sh 2 8000 <IP1>:8000,<IP3>:8000
#   Machine 3: ./scripts/start.sh 3 8000 <IP1>:8000,<IP2>:8000
#
# Example with real IPs:
#   Machine 1 (192.168.1.10): ./scripts/start.sh 1 8000 192.168.1.20:8000,192.168.1.30:8000
#   Machine 2 (192.168.1.20): ./scripts/start.sh 2 8000 192.168.1.10:8000,192.168.1.30:8000
#   Machine 3 (192.168.1.30): ./scripts/start.sh 3 8000 192.168.1.10:8000,192.168.1.20:8000
# =============================================================================

set -e

NODE_ID=${1:?"Usage: $0 <node_id> <port> <peers>"}
PORT=${2:-8000}
PEERS=${3:?"Provide comma-separated peer addresses (e.g., 192.168.1.20:8000,192.168.1.30:8000)"}
DATA_DIR=${4:-"/tmp/astrafs-node-${NODE_ID}"}

echo "============================================"
echo "  AstraFS Node ${NODE_ID}"
echo "  Port: ${PORT}"
echo "  Peers: ${PEERS}"
echo "  Data Dir: ${DATA_DIR}"
echo "============================================"

# Build if needed
if [ ! -f "./astrafs" ]; then
    echo "Building AstraFS..."
    go build -o astrafs ./cmd/node/main.go
fi

# Start the node
./astrafs \
    --id=${NODE_ID} \
    --port=${PORT} \
    --peers=${PEERS} \
    --data-dir=${DATA_DIR}
