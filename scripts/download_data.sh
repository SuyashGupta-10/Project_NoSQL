#!/usr/bin/env bash
# Downloads the two official NASA HTTP traces and decompresses them into data/.
set -euo pipefail
data="$(cd "$(dirname "$0")/.." && pwd)/data"
mkdir -p "$data"
for m in Jul95 Aug95; do
  [ -f "$data/NASA_access_log_$m.gz" ] || curl -fSL -o "$data/NASA_access_log_$m.gz" "https://ita.ee.lbl.gov/traces/NASA_access_log_$m.gz"
  [ -f "$data/NASA_access_log_$m" ] || gzip -dk "$data/NASA_access_log_$m.gz"
  echo "ready: $data/NASA_access_log_$m"
done
