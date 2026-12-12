#!/usr/bin/env bash
set -euo pipefail

mkdir -p /reports/clickhouse
admin=(clickhouse-client --host clickhouse --user default --password "${CLICKHOUSE_PASSWORD:?}")
analyst=(clickhouse-client --host clickhouse --user analyst_ro --password hw4-analyst-2026)

"${admin[@]}" --multiquery < /work/clickhouse/01_schema.sql
"${admin[@]}" --multiquery < /work/clickhouse/02_users.sql
rows=$("${admin[@]}" --query 'SELECT count() FROM hw4.events')
marker=$("${admin[@]}" \
  --query 'SELECT count() FROM hw4.seed_state WHERE version = 1 AND rows = 10000000')

if [[ "$rows" != 10000000 || "$marker" != 1 ]]; then
  "${admin[@]}" --query 'TRUNCATE TABLE hw4.events'
  "${admin[@]}" --query 'TRUNCATE TABLE hw4.seed_state'
  "${admin[@]}" --multiquery < /work/clickhouse/03_seed.sql
  rows=$("${admin[@]}" --query 'SELECT count() FROM hw4.events')

  [[ "$rows" == 10000000 ]] || {
    echo "unexpected seed row count: $rows" >&2
    exit 1
  }

  "${admin[@]}" --query 'INSERT INTO hw4.seed_state VALUES (1, 10000000)'
fi

"${admin[@]}" \
  --query "SELECT count() AS rows, min(event_time) AS first, max(event_time) AS last, uniqExact(toYYYYMM(event_time)) AS months, min(user_id) AS min_user, max(user_id) AS max_user, countIf(event_type IN ('view', 'click') AND amount != 0) AS invalid_zero_amount FROM hw4.events FORMAT Vertical" \
  > /reports/clickhouse/dataset.txt

"${admin[@]}" \
  --query "SELECT event_type, count() AS rows, round(100 * count() / 10000000, 2) AS percent, sum(amount) AS amount FROM hw4.events GROUP BY event_type ORDER BY rows DESC FORMAT PrettyCompactMonoBlock" \
  >> /reports/clickhouse/dataset.txt

"${admin[@]}" \
  --query "SELECT partition, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS disk FROM system.parts WHERE database = 'hw4' AND table = 'events' AND active GROUP BY partition ORDER BY partition FORMAT PrettyCompactMonoBlock" \
  >> /reports/clickhouse/dataset.txt

valid=$("${admin[@]}" \
  --query "SELECT count() = 10000000 AND uniqExact(toYYYYMM(event_time)) = 3 AND min(user_id) = 1 AND max(user_id) = 100000 AND countIf(event_type IN ('view', 'click') AND amount != 0) = 0 FROM hw4.events")

[[ "$valid" == 1 ]] || {
  echo 'seed invariants failed' >&2
  exit 1
}

{
  "${admin[@]}" --query 'SHOW CREATE TABLE hw4.events FORMAT TSVRaw'
  "${admin[@]}" --query 'SHOW CREATE USER analyst_ro FORMAT TSVRaw'
  "${admin[@]}" --query 'SHOW CREATE SETTINGS PROFILE analyst_profile FORMAT TSVRaw'
  "${admin[@]}" --query 'SHOW CREATE QUOTA analyst_hourly FORMAT TSVRaw'
  "${analyst[@]}" \
    --query "SELECT currentUser(), getSetting('readonly'), getSetting('max_memory_usage'), getSetting('max_execution_time'), getSetting('max_threads') FORMAT TSVWithNames"

  if "${analyst[@]}" \
    --query "INSERT INTO hw4.events VALUES ('2026-01-01', 'view', 1, 'RU', 0)" \
    > /reports/clickhouse/insert-denied.txt 2>&1; then
    echo 'ERROR: analyst INSERT unexpectedly accepted'
    exit 1
  fi

  echo 'analyst_ro SELECT: OK; INSERT: rejected'

  if clickhouse-client --host clickhouse --user default --password '' \
    --query 'SELECT 1' > /reports/clickhouse/empty-password-denied.txt 2>&1; then
    echo 'ERROR: default empty password unexpectedly accepted'
    exit 1
  fi

  echo 'default empty password: rejected'
} > /reports/clickhouse/security.txt

for name in 1_hourly 2_top_users 3_quantiles; do
  "${analyst[@]}" --multiquery \
    < "/work/clickhouse/queries/$name.sql" > "/reports/clickhouse/$name.tsv"
done

cat /reports/clickhouse/dataset.txt /reports/clickhouse/security.txt
printf 'ClickHouse seed, access controls and all three analyst queries verified.\n'
