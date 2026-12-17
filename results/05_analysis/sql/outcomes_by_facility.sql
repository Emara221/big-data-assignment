SELECT facility_group, inspections, fail, fail_rate,
               ROUND(pass_with_conditions / inspections, 4) AS pwc_rate, avg_violations
        FROM gold_outcomes_by_facility ORDER BY inspections DESC
