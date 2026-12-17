SELECT inspection_year AS year, SUM(inspections) AS inspections, SUM(pass) AS pass,
               SUM(pass_with_conditions) AS pass_with_conditions, SUM(fail) AS fail,
               ROUND(SUM(fail) / SUM(inspections), 4) AS fail_rate,
               ROUND(SUM(pass_with_conditions) / SUM(inspections), 4) AS pwc_rate,
               ROUND(SUM(avg_violations * inspections) / SUM(inspections), 2) AS avg_violations
        FROM gold_outcomes_monthly GROUP BY inspection_year ORDER BY year
