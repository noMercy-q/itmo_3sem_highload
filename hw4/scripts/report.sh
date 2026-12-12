#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

exec python3 "$ROOT/scripts/summary.py" "${1:?hdfs|clickhouse|redis}" "${2:?1|2|3}"
