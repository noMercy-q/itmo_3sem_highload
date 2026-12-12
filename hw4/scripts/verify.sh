#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"

docker compose ps -a
python3 - <<'PY'
import json
from pathlib import Path

for label in ('plain', 'combiner'):
    result = json.loads(Path(f'reports/hdfs/{label}.json').read_text())
    assert result['verified'], result

assert Path('reports/hdfs/plain.tsv').read_bytes() == Path('reports/hdfs/combiner.tsv').read_bytes()

for concurrency in (1, 8, 32):
    result = json.loads(Path(f'reports/redis/load-{concurrency}.json').read_text())
    assert result['verified'] and result['operations'] == 10000
    assert (result['allowed'], result['denied'], result['errors']) == (2000, 8000, 0)

for name in ('1_hourly', '2_top_users', '3_quantiles'):
    assert len(Path(f'reports/clickhouse/{name}.tsv').read_text().splitlines()) > 1

security = Path('reports/clickhouse/security.txt').read_text()
assert 'INSERT: rejected' in security and 'default empty password: rejected' in security

print('Saved HDFS, ClickHouse and Redis results: verified')
PY

cat reports/clickhouse/security.txt
