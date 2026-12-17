SELECT zip, inspections, fail, fail_rate, avg_violations FROM gold_outcomes_by_zip
        WHERE inspections >= 1000 ORDER BY fail_rate DESC LIMIT 10
