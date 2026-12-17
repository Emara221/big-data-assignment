SELECT license_no, dba_name, facility_group, inspections, fails, fail_rate, last_result
        FROM gold_establishments WHERE inspections >= 10 ORDER BY fails DESC LIMIT 10
