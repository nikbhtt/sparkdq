# Data quality: orders (FAILED)

200 rows, 10 checks, 7 errors, 1 warnings, 3.34s

| Status | Check | Type | Observed |
|---|---|---|---|
| PASS | row_count | row_count | 200 rows, expected [100, inf] |
| FAIL | unique_order_id | unique | 2 duplicate keys covering 4 rows |
| FAIL | not_null_customer_id | not_null | 3 of 200 rows fail |
| FAIL | customer_exists | references | 2 of 200 rows fail |
| FAIL | in_set_status | in_set | 2 of 200 rows fail |
| FAIL | between_amount | between | 1 of 200 rows fail |
| FAIL | email_format | regex | 1 of 200 rows fail |
| WARN | currency_mostly_inr | in_set | 2 of 200 rows fail (pass rate 99.00%, needs 99.50%) |
| FAIL | returned_orders_have_amount | expression | 1 of 200 rows fail |
| PASS | freshness_created_at | freshness | newest 2026-12-14T17:23:00+00:00, 15.6h old, limit 24h |
