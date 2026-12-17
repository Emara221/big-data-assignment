SELECT LEAST(violation_count, 15) AS violations_capped_15, COUNT(*) AS inspections,
               ROUND(AVG(is_fail), 4) AS fail_rate
        FROM silver_inspections WHERE is_conclusive AND code_era = 'post-2018-07'
        GROUP BY 1 ORDER BY 1
