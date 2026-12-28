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
REPO_ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
COMPOSE_FILE="$(cd -- "$SCRIPT_DIR/.." && pwd)/docker-compose.yml"

JAR_REL="$1"
MAIN_CLASS="$2"
shift 2

JAR_ABS="$REPO_ROOT/$JAR_REL"
if [[ ! -f "$JAR_ABS" ]]; then
  echo "JAR not found: $JAR_REL (run 'mvn package -DskipTests' first)" >&2
  exit 1
fi

# Hadoop's `hadoop jar` uses the manifest Main-Class automatically when present,
# so passing the same class name again would shift it into args[0].
MANIFEST_MAIN="$(python3 -c '
import sys, zipfile
with zipfile.ZipFile(sys.argv[1]) as z:
    for line in z.read("META-INF/MANIFEST.MF").decode("utf-8", errors="ignore").splitlines():
        if line.startswith("Main-Class:"):
            print(line.split(":", 1)[1].strip())
            break
' "$JAR_ABS")"

echo "Submitting $MAIN_CLASS using /workspace/$JAR_REL..."
if [[ "$MANIFEST_MAIN" == "$MAIN_CLASS" ]]; then
  docker compose -f "$COMPOSE_FILE" exec -T resourcemanager \
    hadoop jar "/workspace/$JAR_REL" "$@"
else
  docker compose -f "$COMPOSE_FILE" exec -T resourcemanager \
    hadoop jar "/workspace/$JAR_REL" "$MAIN_CLASS" "$@"
fi
