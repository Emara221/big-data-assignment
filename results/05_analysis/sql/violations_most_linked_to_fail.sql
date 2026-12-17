SELECT violation_number, LEFT(violation_desc, 70) AS violation, inspections_with_violation,
               fail_rate_when_present, lift_vs_era_fail_rate
        FROM gold_violation_frequency WHERE code_era = 'post-2018-07' AND inspections_with_violation >= 500
        ORDER BY fail_rate_when_present DESC LIMIT 12
