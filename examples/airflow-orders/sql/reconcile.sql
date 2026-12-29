WITH expected AS (
  SELECT business_date, order_count, total_cents
  FROM baseline_daily
),
actual AS (
  SELECT business_date, order_count, total_cents
  FROM shadow_daily
),
missing AS (
  SELECT * FROM expected
  EXCEPT ALL
  SELECT * FROM actual
),
unexpected AS (
  SELECT * FROM actual
  EXCEPT ALL
  SELECT * FROM expected
),
bad_dates AS (
  SELECT COALESCE(d.business_date, e.business_date) AS business_date
  FROM expected_dates d
  FULL OUTER JOIN expected e ON e.business_date = d.business_date
  GROUP BY COALESCE(d.business_date, e.business_date)
  HAVING COUNT(d.business_date) <> 1 OR COUNT(e.business_date) <> 1
)
SELECT 'missing_in_shadow' AS issue, * FROM missing
UNION ALL
SELECT 'unexpected_in_shadow', * FROM unexpected
UNION ALL
SELECT 'invalid_baseline_count', business_date, NULL, NULL FROM bad_dates
UNION ALL
SELECT 'empty_manifest', NULL, NULL, NULL WHERE NOT EXISTS (SELECT 1 FROM expected_dates)
