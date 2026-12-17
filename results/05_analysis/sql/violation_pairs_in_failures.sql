WITH v AS (SELECT DISTINCT inspection_id, violation_number FROM silver_violations
                   WHERE code_era = 'post-2018-07' AND result = 'Fail')
        SELECT a.violation_number AS v1, b.violation_number AS v2, COUNT(*) AS failed_inspections
        FROM v a JOIN v b ON a.inspection_id = b.inspection_id AND a.violation_number < b.violation_number
        GROUP BY 1, 2 ORDER BY failed_inspections DESC LIMIT 10
