SELECT risk_level, inspections, pass, pass_with_conditions, fail, fail_rate, avg_violations
        FROM gold_outcomes_by_risk ORDER BY COALESCE(risk_rank, 9), risk_level
