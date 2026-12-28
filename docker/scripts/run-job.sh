#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 3 ]]; then
  cat <<USAGE >&2
Usage: $0 <jarPathRelativeToRepo> <mainClass> <jobArgs...>

Example:
  $0 LineIndexer/target/line-indexer-1.0.0-SNAPSHOT.jar \\
     com.lineindexer.LineIndexerDriver \\
     /mlhadoop/input/data.txt /mlhadoop/tmp/lineindexer /mlhadoop/output/lineindexer true
USAGE
  exit 1
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$(cd -- "$SCRIPT_DIR/.." && pwd)/docker-compose.yml"

JAR_REL="$1"
MAIN_CLASS="$2"
shift 2

if [[ ! -f "$(cd -- "$SCRIPT_DIR/../.." && pwd)/$JAR_REL" ]]; then
  echo "JAR not found: $JAR_REL (run 'mvn package -DskipTests' first)" >&2
  exit 1
fi

echo "Submitting $MAIN_CLASS using /workspace/$JAR_REL..."
docker compose -f "$COMPOSE_FILE" exec -T resourcemanager \
  hadoop jar "/workspace/$JAR_REL" "$MAIN_CLASS" "$@"
