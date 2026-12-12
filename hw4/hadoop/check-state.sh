#!/usr/bin/env bash
set -euo pipefail

live=${1:?live count}
dead=${2:?dead count}
label=${3:?report label}
mkdir -p /reports/hdfs

for attempt in $(seq 1 90); do
  hdfs dfsadmin -report > "/reports/hdfs/dfsadmin-$label.txt"
  report=$(cat "/reports/hdfs/dfsadmin-$label.txt")

  if [[ "$report" == *"Live datanodes ($live)"* ]] && {
    [[ "$dead" == 0 && "$report" != *'Dead datanodes ('* ]] ||
      [[ "$report" == *"Dead datanodes ($dead)"* ]]
  }; then
    hdfs fsck /hw4/input/events.csv -files -blocks -locations > "/reports/hdfs/fsck-$label.txt" 2>&1
    under=zero
    if [[ "$live" == 2 ]]; then
      under=positive
    fi

    if python3 /work/hadoop/fsck.py "/reports/hdfs/fsck-$label.txt" --under "$under"; then
      cat "/reports/hdfs/dfsadmin-$label.txt" "/reports/hdfs/fsck-$label.txt"
      exit 0
    fi
  fi

  sleep 2
done

echo "timed out waiting for live=$live dead=$dead and expected replication" >&2
exit 1
