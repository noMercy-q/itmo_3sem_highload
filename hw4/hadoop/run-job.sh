#!/usr/bin/env bash
set -euo pipefail

mode=${1:?usage: run-job.sh plain|combiner|failure}
case "$mode" in
  plain) combined=() ;;
  combiner|failure) combined=(-combiner 'python3 aggregate.py') ;;
  *) exit 2 ;;
esac

mkdir -p /reports/hdfs
output="/hw4/output/$mode"
hdfs dfs -rm -r -f "$output"
jar=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar

hadoop jar "$jar" \
  -D "mapreduce.job.name=hw4-$mode" \
  -D mapreduce.framework.name=local \
  -D mapreduce.job.reduces=1 \
  -D mapreduce.local.map.tasks.maximum=1 \
  -D mapreduce.local.reduce.tasks.maximum=1 \
  -D mapreduce.input.fileinputformat.split.maxsize=33554432 \
  -files /work/hadoop/mapper.py,/work/hadoop/aggregate.py,/work/hadoop/events.py \
  -input /hw4/input/events.csv \
  -output "$output" \
  -cmdenv PYTHONPATH=. \
  -mapper 'python3 mapper.py' \
  -reducer 'python3 aggregate.py' \
  "${combined[@]}" 2>&1 | tee "/reports/hdfs/$mode.log"

hdfs dfs -cat "$output/part-*" > "/reports/hdfs/$mode.tsv"

verify_args=()
if [[ "$mode" != plain ]]; then
  verify_args=(--combiner)
fi

python3 /work/hadoop/verify.py \
  --manifest /reports/hdfs/manifest.json \
  --result "/reports/hdfs/$mode.tsv" \
  --log "/reports/hdfs/$mode.log" \
  --summary "/reports/hdfs/$mode.json" "${verify_args[@]}"
