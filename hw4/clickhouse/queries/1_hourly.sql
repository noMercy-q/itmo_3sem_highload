SELECT event_type, toStartOfHour(event_time) AS hour, count() AS events
FROM hw4.events
GROUP BY event_type, hour
ORDER BY hour, event_type
FORMAT TSVWithNames;
