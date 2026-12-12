SELECT user_id, sum(amount) AS purchase_amount, count() AS purchases
FROM hw4.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_amount DESC, user_id
LIMIT 10
FORMAT TSVWithNames;
