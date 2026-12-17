SELECT inspection_month AS month, SUM(inspections) AS inspections,
               ROUND(SUM(fail) / SUM(inspections), 4) AS fail_rate
        FROM gold_outcomes_monthly GROUP BY inspection_month ORDER BY month
