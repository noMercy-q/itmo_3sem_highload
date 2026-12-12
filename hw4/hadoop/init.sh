#!/usr/bin/env bash
set -euo pipefail

mkdir -p /reports/hdfs
ready=0

for attempt in $(seq 1 90); do
  report=$(hdfs dfsadmin -report 2>/dev/null || true)
  if [[ "$report" == *'Live datanodes (3)'* ]]; then
    ready=1
    break
  fi

  sleep 2
done

[[ "$ready" == 1 ]] || {
  echo 'three DataNodes did not register' >&2
  exit 1
}

hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /hw4/input /hw4/output

reuse=0
if hdfs dfs -test -e /hw4/input/events.csv && hdfs dfs -test -e /hw4/input/manifest.json; then
  hdfs dfs -cat /hw4/input/manifest.json > /reports/hdfs/manifest.json
  actual_bytes=$(hdfs dfs -stat '%b' /hw4/input/events.csv)

  if python3 - "$actual_bytes" /reports/hdfs/manifest.json <<'PY'
import json, sys

m = json.load(open(sys.argv[2]))
assert m['generator_version'] == 1
assert m['target_bytes'] == 210 * 1024 * 1024
assert m['bytes'] == int(sys.argv[1]) >= m['target_bytes']
PY
  then
    reuse=1
  fi
fi

if [[ "$reuse" != 1 ]]; then
  python3 /work/hadoop/generate.py --manifest /reports/hdfs/manifest.json \
    | hdfs dfs -put -f - /hw4/input/events.csv.upload
  hdfs dfs -rm -f /hw4/input/events.csv
  hdfs dfs -mv /hw4/input/events.csv.upload /hw4/input/events.csv
  hdfs dfs -put -f /reports/hdfs/manifest.json /hw4/input/manifest.json
fi

hdfs dfs -setrep -w 3 /hw4/input/events.csv
hdfs fsck /hw4/input/events.csv -files -blocks -locations 2>&1 | tee /reports/hdfs/fsck-baseline.txt
hdfs dfsadmin -report > /reports/hdfs/dfsadmin-baseline.txt

hdfs dfs -cat /hw4/input/events.csv | sha256sum | tee /reports/hdfs/sha256-baseline.txt
python3 - /reports/hdfs/manifest.json /reports/hdfs/sha256-baseline.txt <<'PY'
import json, sys

assert json.load(open(sys.argv[1]))['sha256'] == open(sys.argv[2]).read().split()[0]
PY

bash /work/hadoop/run-job.sh plain
bash /work/hadoop/run-job.sh combiner
cmp /reports/hdfs/plain.tsv /reports/hdfs/combiner.tsv
printf 'HDFS upload, full SHA-256 read and both real MapReduce jobs verified.\n'
