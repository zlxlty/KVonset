#!/bin/bash

# Test script for latency SLO

set -e

echo "=== KVonset Latency SLO Test ==="
echo ""

# Cleanup any existing containers
echo "Cleaning up old containers..."
docker stop kvonset-server 2>/dev/null || true
docker rm kvonset-server 2>/dev/null || true

echo "Building Docker image..."
docker build -t kvonset . -q

echo ""
echo "Starting server in Docker (host network mode)..."
# Run server in background, limiting to 2 CPUs
# Use --network host so client can connect to 127.0.0.1:8080
docker run --name kvonset-server \
    --cpus=2 \
    --network host \
    -d \
    kvonset \
    /app/target/release/server --port 8080 --target latency-slo --runtime-secs 60 --outdir /tmp

# Wait for server to start and be ready
echo "Waiting for server to be ready..."
sleep 5

# Check if server is running
if ! docker ps | grep -q kvonset-server; then
    echo "ERROR: Server failed to start!"
    docker logs kvonset-server 2>&1 || true
    exit 1
fi

echo "Server is running!"
docker logs kvonset-server 2>&1 | head -3
echo ""

echo "Running client with Latency SLO workload..."
echo "Parameters:"
echo "  - Attempted load: ~200,000 keys/sec"
echo "  - Runtime: 30 seconds"
echo "  - Target p95 latency: <300μs"
echo ""

# For Latency SLO: 200,000 keys/sec attempted load
# Workload analysis:
#   - Client generates 1-128 keys per request (top 7 bits of u16, avg ~64)
#   - Geometric(0.5) requests per connection (avg 2 requests)
#   - Average keys per connection: 64 * 2 = 128 keys
#   - Need 200,000 / 128 ≈ 1,563 connections/sec
#   - Interarrival time = 1,000,000 / 1,563 ≈ 640 microseconds

docker run --rm --name kvonset-client \
    --network host \
    kvonset \
    /app/target/release/client \
    --runtime-secs 30 \
    --addr 127.0.0.1:8080 \
    --interarrival-us 640 \
    --outdir /tmp \
    | tee client_output.txt

echo ""
echo "=== Test Complete! ==="
echo ""
echo "Results saved to client_output.txt"
echo "Look for:"
echo "  - Total keys/sec (should be ~200,000)"
echo "  - p95 latency (should be <300μs)"
echo "  - Offered load % (should be ≥99.9%)"
