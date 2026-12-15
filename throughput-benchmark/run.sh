#!/usr/bin/env bash
# Compare the write throughput of three etcd nodes with three kv-node nodes
#
# The Haskell-side is designed to replicate etcd as much as reasonable, including using gRPC and TLS
set -euo pipefail
cd "$(dirname -- "${BASH_SOURCE[0]}")"

CLIENTS="${CLIENTS:-1000}"
TOTAL="${TOTAL:-100000}"
# Connections (etcd) and Raft sessions (kv-node) the clients are spread over
CONNECTIONS="${CONNECTIONS:-100}"

trap 'docker compose --profile etcd --profile kv --profile bench down --volumes >/dev/null 2>&1' EXIT

echo "=== etcd: $TOTAL puts, $CLIENTS clients, $CONNECTIONS connections ==="
docker compose --profile etcd up --detach --wait

leader="$(docker compose exec -T etcd1 etcdctl \
    --endpoints=https://etcd1:2379,https://etcd2:2379,https://etcd3:2379 --cacert=/certs/unsafe-cert.pem \
    endpoint status --write-out=table | awk -F'|' '$6 ~ /true/ { gsub(/ /, "", $2); print $2 }')"
docker compose --profile bench run --rm -T etcd-bench \
    --endpoints="$leader" --cacert=/certs/unsafe-cert.pem --conns="$CONNECTIONS" --clients="$CLIENTS" \
    put --key-size=8 --val-size=256 --sequential-keys --key-space-size="$TOTAL" --total="$TOTAL" \
    2>/dev/null
docker compose --profile etcd down --volumes

echo "=== kv: $TOTAL puts, $CLIENTS clients, $CONNECTIONS sessions ==="
# We don't need to find the leader here since requests aren't forwarded; the client
# will redirect and remember who the leader is. That's one of the advantages
# of sessions!
docker compose --profile kv up --detach
docker compose --profile bench run --rm -T kv-bench kv-bench \
    --server kv1:7000 --sessions "$CONNECTIONS" --clients "$CLIENTS" --total "$TOTAL"
docker compose --profile kv down --volumes
