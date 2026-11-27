#!/usr/bin/env bash
# Build the advanced-part binaries and the plugins together into bin/.
# The worker and the plugins must be built from the same source with the
# same flags (Go plugin rule), so always rebuild them together.
#   RACE=-race bash scripts/build.sh     # with the race detector
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/bin"
cd "$ROOT/src"
go build ${RACE:-} -o "$ROOT/bin/" ./cmd/...
for app in wc indexer; do
  go build ${RACE:-} -buildmode=plugin -o "$ROOT/bin/$app.so" "./mrapps/$app.go"
done
go build ${RACE:-} -o "$ROOT/bin/mrsequential" ./main/mrsequential.go
echo "built into $ROOT/bin: $(ls "$ROOT/bin" | tr '\n' ' ')"
