SELECT violation_number, LEFT(violation_desc, 70) AS violation, inspections_with_violation,
               share_of_inspections, fail_rate_when_present
        FROM gold_violation_frequency WHERE code_era = 'pre-2018-07'
        ORDER BY inspections_with_violation DESC LIMIT 10
