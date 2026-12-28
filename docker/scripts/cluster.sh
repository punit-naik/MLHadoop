#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$DOCKER_DIR/docker-compose.yml"

dc() {
  docker compose -f "$COMPOSE_FILE" "$@"
}

wait_for_cluster() {
  local timeout="${1:-180}"
  local elapsed=0

  echo "Waiting for HDFS NameNode safe mode to clear and DataNodes to register..."
  until dc exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -F "Live datanodes (2)" >/dev/null; do
    if (( elapsed >= timeout )); then
      echo "Timed out waiting for 2 live DataNodes." >&2
      dc ps
      exit 1
    fi
    sleep 3
    elapsed=$((elapsed + 3))
  done

  echo "Waiting for YARN NodeManagers to register..."
  until dc exec -T resourcemanager yarn node -list -states RUNNING 2>/dev/null | grep -F "Total Nodes:2" >/dev/null; do
    if (( elapsed >= timeout )); then
      echo "Timed out waiting for 2 running YARN NodeManagers." >&2
      dc ps
      exit 1
    fi
    sleep 3
    elapsed=$((elapsed + 3))
  done

  echo "Ensuring base HDFS directories exist..."
  dc exec -T namenode hdfs dfs -mkdir -p /mlhadoop/input /mlhadoop/output /mlhadoop/tmp /rmstate /app-logs
  dc exec -T namenode hdfs dfs -chmod -R 777 /mlhadoop /app-logs

  echo "Cluster is READY (2 DataNodes, 2 NodeManagers)."
}

print_urls() {
  cat <<'URLS'
Web UIs:
  HDFS NameNode:       http://localhost:9870
  YARN ResourceManager: http://localhost:8088
  Timeline Server:     http://localhost:8188
  JobHistory Server:   http://localhost:19888

Client Endpoints (for Eclipse/HDT or local Hadoop clients):
  fs.defaultFS:                 hdfs://localhost:9000
  yarn.resourcemanager.address: localhost:8032
URLS
}

cmd="${1:-help}"
case "$cmd" in
  up)
    dc up -d
    wait_for_cluster "${2:-180}"
    print_urls
    ;;
  down)
    dc down
    ;;
  reset)
    dc down -v
    ;;
  status)
    dc ps
    echo
    dc exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|Name:|Configured Capacity|DFS Used%" || true
    echo
    dc exec -T resourcemanager yarn node -list -states RUNNING 2>/dev/null || true
    ;;
  wait)
    wait_for_cluster "${2:-180}"
    ;;
  urls)
    print_urls
    ;;
  logs)
    shift
    dc logs -f "$@"
    ;;
  *)
    echo "Usage: $0 {up [timeoutSec]|down|reset|status|wait [timeoutSec]|urls|logs [service]}"
    exit 1
    ;;
esac
