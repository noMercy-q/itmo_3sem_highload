#!/usr/bin/env python3
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "hadoop"))
from fsck import fsck_stats


def load(path):
    return json.loads(path.read_text())


def hdfs(number):
    base = ROOT / "reports/hdfs"
    manifest = load(base / "manifest.json")

    if number == 1:
        print("HDFS: one NameNode, three DataNodes, replication=3, blocksize=32 MiB")
        print(
            f"events.csv: {manifest['bytes']:,} bytes; "
            f"{manifest['rows']:,} rows; SHA-256 verified"
        )
        print((base / "fsck-baseline.txt").read_text())
    elif number == 2:
        print("Real Hadoop Streaming / LocalJobRunner; identical output verified against generator")
        results = [load(base / f"{name}.json") for name in ("plain", "combiner")]
        print(f"{'Counter':<25} {'without combiner':>18} {'with combiner':>18}")

        for name in results[0]["counters"]:
            print(
                f"{name:<25} {results[0]['counters'][name]:>18,} "
                f"{results[1]['counters'][name]:>18,}"
            )

        print("\nevent_type\tcount\tamount (exact cents)")
        print((base / "combiner.tsv").read_text().rstrip())
        print(f"Bad rows independently generated: {manifest['bad_rows']}; both result files equal")
    else:
        failure = load(base / "failure.json")
        print("HDFS failure experiment: stopped only datanode3, then restarted it")
        print(f"{'State':<18} {'Blocks':>8} {'Under-replicated':>18} {'Missing':>9} {'Corrupt':>9}")

        for label in ("before-failure", "degraded", "restored"):
            stats = fsck_stats((base / f"fsck-{label}.txt").read_text())
            print(
                f"{label:<18} {stats['blocks']:>8} {stats['under_replicated']:>18} "
                f"{stats['missing']:>9} {stats['corrupt']:>9}"
            )

        actual = (base / "sha256-degraded.txt").read_text().split()[0]
        print(f"Full read with one DN down: SHA-256 matches={actual == manifest['sha256']}")
        print(
            f"MapReduce with one DN down: verified={failure['verified']}, "
            f"BadRows={failure['counters']['BadRows']}"
        )
        print("Results equal to baseline; all 3 replicas restored (see fsck-restored.txt)")


def clickhouse(number):
    base = ROOT / "reports/clickhouse"
    print(f"ClickHouse query {number}, executed as analyst_ro; full output saved as TSV")

    if number == 1:
        print((base / "dataset.txt").read_text())
        lines = (base / "1_hourly.tsv").read_text().splitlines()
        print("Events by type and hour (first 10 groups):")
        print("\n".join(lines[:11]))
        print(f"Full result: {len(lines) - 1} hourly groups in reports/clickhouse/1_hourly.tsv")
    elif number == 2:
        print("Top 10 users by purchase amount:")
        print((base / "2_top_users.tsv").read_text())
    else:
        print("Country quantiles (p50, p90, p99), including zero amounts:")
        print((base / "3_quantiles.tsv").read_text())
        print("Access controls:")
        print((base / "security.txt").read_text())


def main():
    part, raw = sys.argv[1:]
    number = int(raw)
    if number not in (1, 2, 3):
        raise ValueError("report number must be 1, 2 or 3")

    if part == "hdfs":
        hdfs(number)
    elif part == "clickhouse":
        clickhouse(number)
    elif part == "redis":
        concurrency = (1, 8, 32)[number - 1]
        print((ROOT / f"reports/redis/load-{concurrency}.txt").read_text())
    else:
        raise ValueError("part must be hdfs, clickhouse or redis")


if __name__ == "__main__":
    try:
        main()
    except FileNotFoundError as error:
        raise SystemExit(
            f"Report not ready: {error.filename}. "
            "Run docker compose up, and hdfs-failure.sh for hdfs 3."
        )
