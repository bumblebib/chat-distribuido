#!/usr/bin/env bash
# Sobe duas cópias do Flask (portas 5001 e 5002) apontando para o MESMO Redis,
# para validar o comportamento distribuído antes de ir ao Kubernetes.
#
#   ./scripts/run_local.sh            # usa REDIS_URL, ou sobe um Redis local em 6379
#   REDIS_URL=redis://host:6379/0 ./scripts/run_local.sh
set -euo pipefail
cd "$(dirname "$0")/.."

export REDIS_URL="${REDIS_URL:-redis://127.0.0.1:6379/0}"
PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT INT TERM

if ! redis-cli -u "$REDIS_URL" ping >/dev/null 2>&1; then
  if command -v redis-server >/dev/null; then
    echo ">> subindo redis-server local (porta 6379)"
    redis-server --port 6379 --save "" --appendonly no >/dev/null & PIDS+=($!)
  elif command -v docker >/dev/null; then
    echo ">> subindo Redis em container (porta 6379)"
    docker run -d --rm --name chat-redis -p 6379:6379 redis:7.4-alpine >/dev/null
    trap 'docker rm -f chat-redis >/dev/null 2>&1 || true; cleanup' EXIT INT TERM
  else
    echo "Redis não encontrado: instale redis-server, ou use Docker, ou defina REDIS_URL" >&2
    exit 1
  fi
  for _ in $(seq 1 50); do redis-cli -u "$REDIS_URL" ping >/dev/null 2>&1 && break; sleep 0.2; done
fi

REPLICA_NAME=replica-5001 python run.py --port 5001 & PIDS+=($!)
REPLICA_NAME=replica-5002 python run.py --port 5002 & PIDS+=($!)

for port in 5001 5002; do
  for _ in $(seq 1 50); do curl -sf "http://127.0.0.1:$port/healthz" >/dev/null 2>&1 && break; sleep 0.2; done
done
echo ">> prontas: http://127.0.0.1:5001  e  http://127.0.0.1:5002  (Redis: $REDIS_URL)"
echo ">> em outro terminal: ./demo.sh   |   Ctrl+C para encerrar"
wait
