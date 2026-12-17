WITH s AS (SELECT license_no, inspection_date, result,
                          LEAD(result) OVER (PARTITION BY license_no ORDER BY inspection_date, inspection_id) AS next_result,
                          LEAD(inspection_date) OVER (PARTITION BY license_no ORDER BY inspection_date, inspection_id) AS next_date
                   FROM silver_inspections WHERE is_conclusive AND license_no IS NOT NULL)
        SELECT next_result AS outcome_of_next_inspection_after_a_fail, COUNT(*) AS n,
               ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4) AS share,
               PERCENTILE_APPROX(DATEDIFF(next_date, inspection_date), 0.5) AS median_days_later
        FROM s WHERE result = 'Fail' AND next_result IS NOT NULL GROUP BY next_result ORDER BY n DESC
