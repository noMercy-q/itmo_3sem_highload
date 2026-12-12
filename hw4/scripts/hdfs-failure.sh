#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
compose=(
  docker compose --project-directory "$ROOT" -f "$ROOT/docker-compose.yml" --project-name hw4
)
mkdir -p reports/hdfs
restored=0

restore() {
  if [[ "$restored" != 1 ]]; then
    echo 'Restoring only hw4 datanode3...'
    "${compose[@]}" start datanode3
    "${compose[@]}" run --rm --no-deps -T hdfs-init bash -c '
      set -euo pipefail
      timeout 240s hdfs dfs -setrep -w 3 /hw4/input/events.csv
      bash /work/hadoop/check-state.sh 3 0 restored
    '
    restored=1
  fi
}

trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" run --rm --no-deps -T hdfs-init bash /work/hadoop/check-state.sh 3 0 before-failure
"${compose[@]}" stop datanode3
"${compose[@]}" run --rm --no-deps -T hdfs-init bash -c '
  set -euo pipefail
  bash /work/hadoop/check-state.sh 2 1 degraded
  hdfs dfs -cat /hw4/input/events.csv | sha256sum | tee /reports/hdfs/sha256-degraded.txt
  python3 - /reports/hdfs/manifest.json /reports/hdfs/sha256-degraded.txt <<"PY"
import json, sys

assert json.load(open(sys.argv[1]))["sha256"] == open(sys.argv[2]).read().split()[0]
PY
  bash /work/hadoop/run-job.sh failure
  cmp /reports/hdfs/combiner.tsv /reports/hdfs/failure.tsv
'

restore
trap - EXIT INT TERM

python3 scripts/summary.py hdfs 3 | tee reports/hdfs/failure-summary.txt
