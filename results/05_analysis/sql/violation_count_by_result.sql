SELECT result, COUNT(*) AS inspections, ROUND(AVG(violation_count), 2) AS avg_violations,
               PERCENTILE_APPROX(violation_count, 0.5) AS median_violations,
               ROUND(AVG(CASE WHEN violation_count = 0 THEN 1 ELSE 0 END), 4) AS share_zero_violations
        FROM silver_inspections WHERE is_conclusive AND code_era = 'post-2018-07'
        GROUP BY result ORDER BY avg_violations DESC
