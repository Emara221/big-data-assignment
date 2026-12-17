"""Task 4 -- KPIs, outcome analysis, violation patterns and findings (Spark SQL on Gold/Silver).

Charts are written to report/figures/, query outputs to results/05_analysis/.
"""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import ROOT, CFG, Evidence, delta_path, get_spark  # noqa: E402

FIG = ROOT / CFG["paths"]["figures"]
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"figure.dpi": 150, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})


def register(spark):
    for t in ["silver_inspections", "silver_violations", "gold_kpis", "gold_outcomes_monthly",
              "gold_outcomes_by_risk", "gold_outcomes_by_facility", "gold_outcomes_by_inspection_type",
              "gold_outcomes_by_zip", "gold_violation_frequency", "gold_establishments"]:
        spark.read.format("delta").load(delta_path(t)).createOrReplaceTempView(t)


def q(spark, ev, name, sql, n=50, truncate=0):
    df = spark.sql(sql)
    ev.show(df, n=n, truncate=truncate, title=name)
    ev.save_df(name, df, n=max(n, 200))
    ev.save_text(f"sql/{name}.sql", sql.strip() + "\n")
    return df.toPandas()


def main():
    ev = Evidence("05_analysis")
    spark = get_spark("analysis")
    register(spark)

    # ------------------------------------------------------------------ KPIs
    ev.section("KPIs")
    kpi = q(spark, ev, "kpis", "SELECT kpi, definition, value FROM gold_kpis ORDER BY kpi")
    ev.put("kpis", dict(zip(kpi.kpi, kpi.value)))

    # ------------------------------------------------------------------ outcomes by time
    ev.section("Outcomes by year")
    yr = q(spark, ev, "outcomes_by_year", """
        SELECT inspection_year AS year, SUM(inspections) AS inspections, SUM(pass) AS pass,
               SUM(pass_with_conditions) AS pass_with_conditions, SUM(fail) AS fail,
               ROUND(SUM(fail) / SUM(inspections), 4) AS fail_rate,
               ROUND(SUM(pass_with_conditions) / SUM(inspections), 4) AS pwc_rate,
               ROUND(SUM(avg_violations * inspections) / SUM(inspections), 2) AS avg_violations
        FROM gold_outcomes_monthly GROUP BY inspection_year ORDER BY year""")
    fig, ax = plt.subplots(1, 2, figsize=(10, 3.4))
    ax[0].stackplot(yr.year, yr["pass"], yr.pass_with_conditions, yr.fail,
                    labels=["Pass", "Pass w/ Conditions", "Fail"], colors=["#4c9f70", "#f2b134", "#d1495b"])
    ax[0].set_title("Conclusive inspections per year"); ax[0].legend(loc="upper left", fontsize=7)
    ax[1].plot(yr.year, yr.fail_rate * 100, marker="o", color="#d1495b", label="Fail %")
    ax[1].plot(yr.year, yr.pwc_rate * 100, marker="s", color="#f2b134", label="Pass w/ Cond. %")
    ax[1].axvline(2018.5, ls="--", color="grey"); ax[1].text(2018.6, ax[1].get_ylim()[1] * 0.92, "new food code\n(Jul 2018)", fontsize=7)
    ax[1].set_title("Outcome rates per year (%)"); ax[1].legend(fontsize=7)
    fig.tight_layout(); fig.savefig(FIG / "outcomes_by_year.png"); plt.close(fig)

    mo = q(spark, ev, "outcomes_by_month", """
        SELECT inspection_month AS month, SUM(inspections) AS inspections,
               ROUND(SUM(fail) / SUM(inspections), 4) AS fail_rate
        FROM gold_outcomes_monthly GROUP BY inspection_month ORDER BY month""")

    # ------------------------------------------------------------------ by risk / facility / type
    ev.section("Outcomes by risk, facility and inspection type")
    rk = q(spark, ev, "outcomes_by_risk", """
        SELECT risk_level, inspections, pass, pass_with_conditions, fail, fail_rate, avg_violations
        FROM gold_outcomes_by_risk ORDER BY COALESCE(risk_rank, 9), risk_level""")
    fc = q(spark, ev, "outcomes_by_facility", """
        SELECT facility_group, inspections, fail, fail_rate,
               ROUND(pass_with_conditions / inspections, 4) AS pwc_rate, avg_violations
        FROM gold_outcomes_by_facility ORDER BY inspections DESC""")
    it = q(spark, ev, "outcomes_by_inspection_type", """
        SELECT inspection_category, is_reinspection, inspections, fail_rate, avg_violations
        FROM gold_outcomes_by_inspection_type WHERE inspections >= 500
        ORDER BY fail_rate DESC""")

    fig, ax = plt.subplots(1, 3, figsize=(12, 3.6))
    r2 = rk[rk.risk_level.isin(["High", "Medium", "Low"])]
    ax[0].bar(r2.risk_level, r2.fail_rate * 100, color=["#d1495b", "#f2b134", "#4c9f70"])
    ax[0].set_title("Fail rate by risk level (%)")
    f2 = fc[fc.inspections >= 1000].sort_values("fail_rate")
    ax[1].barh(f2.facility_group, f2.fail_rate * 100, color="#2e4057")
    ax[1].set_title("Fail rate by facility group (%)")
    i2 = it.assign(lbl=it.inspection_category + it.is_reinspection.map({True: " (re)", False: ""})).sort_values("fail_rate")
    ax[2].barh(i2.lbl, i2.fail_rate * 100, color="#66a182")
    ax[2].set_title("Fail rate by inspection type (%)")
    fig.tight_layout(); fig.savefig(FIG / "fail_rate_breakdowns.png"); plt.close(fig)

    # ------------------------------------------------------------------ location
    ev.section("Location")
    zp = q(spark, ev, "zip_highest_fail_rate", """
        SELECT zip, inspections, fail, fail_rate, avg_violations FROM gold_outcomes_by_zip
        WHERE inspections >= 1000 ORDER BY fail_rate DESC LIMIT 10""")
    q(spark, ev, "zip_lowest_fail_rate", """
        SELECT zip, inspections, fail, fail_rate, avg_violations FROM gold_outcomes_by_zip
        WHERE inspections >= 1000 ORDER BY fail_rate ASC LIMIT 10""")
    allz = spark.sql("SELECT * FROM gold_outcomes_by_zip WHERE inspections >= 300 AND lat BETWEEN 41.6 AND 42.1").toPandas()
    fig, ax = plt.subplots(figsize=(4.8, 5.2))
    sc = ax.scatter(allz.lon, allz.lat, c=allz.fail_rate * 100, s=allz.inspections / 60, cmap="RdYlGn_r", alpha=0.85)
    fig.colorbar(sc, label="fail rate (%)"); ax.set_title("Fail rate by ZIP (size = inspections)")
    ax.set_xlabel("longitude"); ax.set_ylabel("latitude")
    fig.tight_layout(); fig.savefig(FIG / "zip_fail_map.png"); plt.close(fig)

    # ------------------------------------------------------------------ violations
    ev.section("Violations")
    top = q(spark, ev, "top_violations_post2018", """
        SELECT violation_number, LEFT(violation_desc, 70) AS violation, inspections_with_violation,
               share_of_inspections, fail_rate_when_present, lift_vs_era_fail_rate
        FROM gold_violation_frequency WHERE code_era = 'post-2018-07'
        ORDER BY inspections_with_violation DESC LIMIT 15""")
    q(spark, ev, "top_violations_pre2018", """
        SELECT violation_number, LEFT(violation_desc, 70) AS violation, inspections_with_violation,
               share_of_inspections, fail_rate_when_present
        FROM gold_violation_frequency WHERE code_era = 'pre-2018-07'
        ORDER BY inspections_with_violation DESC LIMIT 10""")
    lift = q(spark, ev, "violations_most_linked_to_fail", """
        SELECT violation_number, LEFT(violation_desc, 70) AS violation, inspections_with_violation,
               fail_rate_when_present, lift_vs_era_fail_rate
        FROM gold_violation_frequency WHERE code_era = 'post-2018-07' AND inspections_with_violation >= 500
        ORDER BY fail_rate_when_present DESC LIMIT 12""")
    q(spark, ev, "violation_count_by_result", """
        SELECT result, COUNT(*) AS inspections, ROUND(AVG(violation_count), 2) AS avg_violations,
               PERCENTILE_APPROX(violation_count, 0.5) AS median_violations,
               ROUND(AVG(CASE WHEN violation_count = 0 THEN 1 ELSE 0 END), 4) AS share_zero_violations
        FROM silver_inspections WHERE is_conclusive AND code_era = 'post-2018-07'
        GROUP BY result ORDER BY avg_violations DESC""")
    q(spark, ev, "fail_rate_by_violation_count", """
        SELECT LEAST(violation_count, 15) AS violations_capped_15, COUNT(*) AS inspections,
               ROUND(AVG(is_fail), 4) AS fail_rate
        FROM silver_inspections WHERE is_conclusive AND code_era = 'post-2018-07'
        GROUP BY 1 ORDER BY 1""")
    q(spark, ev, "violation_pairs_in_failures", """
        WITH v AS (SELECT DISTINCT inspection_id, violation_number FROM silver_violations
                   WHERE code_era = 'post-2018-07' AND result = 'Fail')
        SELECT a.violation_number AS v1, b.violation_number AS v2, COUNT(*) AS failed_inspections
        FROM v a JOIN v b ON a.inspection_id = b.inspection_id AND a.violation_number < b.violation_number
        GROUP BY 1, 2 ORDER BY failed_inspections DESC LIMIT 10""")

    fig, ax = plt.subplots(1, 2, figsize=(12, 4.2))
    t2 = top.sort_values("inspections_with_violation")
    ax[0].barh(t2.violation_number.astype(str) + ". " + t2.violation.str[:38], t2.inspections_with_violation, color="#2e4057")
    ax[0].set_title("Most frequent violations (since Jul 2018)")
    l2 = lift.sort_values("fail_rate_when_present")
    ax[1].barh(l2.violation_number.astype(str) + ". " + l2.violation.str[:38], l2.fail_rate_when_present * 100, color="#d1495b")
    ax[1].set_title("Fail rate when violation present (%)")
    fig.tight_layout(); fig.savefig(FIG / "violations.png"); plt.close(fig)

    # ------------------------------------------------------------------ repeat failures
    ev.section("Establishments")
    q(spark, ev, "repeat_failers", """
        SELECT license_no, dba_name, facility_group, inspections, fails, fail_rate, last_result
        FROM gold_establishments WHERE inspections >= 10 ORDER BY fails DESC LIMIT 10""")
    q(spark, ev, "reinspection_after_fail", """
        WITH s AS (SELECT license_no, inspection_date, result,
                          LEAD(result) OVER (PARTITION BY license_no ORDER BY inspection_date, inspection_id) AS next_result,
                          LEAD(inspection_date) OVER (PARTITION BY license_no ORDER BY inspection_date, inspection_id) AS next_date
                   FROM silver_inspections WHERE is_conclusive AND license_no IS NOT NULL)
        SELECT next_result AS outcome_of_next_inspection_after_a_fail, COUNT(*) AS n,
               ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4) AS share,
               PERCENTILE_APPROX(DATEDIFF(next_date, inspection_date), 0.5) AS median_days_later
        FROM s WHERE result = 'Fail' AND next_result IS NOT NULL GROUP BY next_result ORDER BY n DESC""")

    ev.put("charts", sorted(x.name for x in FIG.glob("*.png")))
    ev.close()
    spark.stop()


if __name__ == "__main__":
    main()
