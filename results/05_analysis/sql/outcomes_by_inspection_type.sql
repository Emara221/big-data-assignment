SELECT inspection_category, is_reinspection, inspections, fail_rate, avg_violations
        FROM gold_outcomes_by_inspection_type WHERE inspections >= 500
        ORDER BY fail_rate DESC
