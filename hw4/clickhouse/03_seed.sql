INSERT INTO hw4.events
SELECT
    toDateTime('2026-01-01 00:00:00', 'UTC') + toIntervalSecond(rand64(2) % 7776000) AS event_time,
    multiIf(bucket < 50, 'view', bucket < 75, 'click', bucket < 90, 'add_to_cart',
            bucket < 98, 'purchase', 'refund') AS event_type,
    toUInt64(1 + rand64(3) % 100000) AS user_id,
    ['RU', 'DE', 'US', 'BR', 'IN', 'CN'][1 + rand64(5) % 6] AS country,
    CAST(if(event_type IN ('view', 'click'), toDecimal64(0, 2),
            toDecimal64(intDiv(skew * skew * skew, 100000) + 1, 2) / 100), 'Decimal(12,2)') AS amount
FROM
(
    SELECT number, rand(1) % 100 AS bucket, toUInt64(rand(4) % 10001) AS skew
    FROM numbers(10000000)
)
SETTINGS max_threads = 1, max_insert_threads = 1,
         max_block_size = 65536, max_insert_block_size = 65536,
         min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0;
