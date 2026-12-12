#!/usr/bin/env bash
set -euo pipefail

case "${1:?namenode or datanode}" in
  namenode)
    mkdir -p /data/name
    if [[ ! -f /data/name/current/VERSION ]]; then
      hdfs namenode -format -nonInteractive -clusterid hw4-cluster
    fi

    exec hdfs namenode
    ;;

  datanode)
    mkdir -p /data/data
    exec hdfs datanode
    ;;
  *) exit 2 ;;
esac
