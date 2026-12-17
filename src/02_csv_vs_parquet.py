"""Task 2.3, 2.4 -- run equivalent analytical queries on CSV and Parquet; compare storage size,
execution time and query plans.

Each query is defined once as a function of a DataFrame plus the expression for "year", so the
CSV and Parquet versions are logically identical. The CSV side derives the year from
inspection_date; the Parquet side uses the inspection_year partition column (same values).
"""
import os

from pyspark.sql import functions as F

from common import Evidence, dir_size, get_spark, last_scan_metrics, p, time_action
from schema import read_raw_csv


def q1_results_per_year(df, year_col):
    """Q1: number of inspections per year and result (full scan, 2 columns)."""
    return (df.groupBy(year_col.alias("year"), "results").count()
            .orderBy("year", "results"))


def q2_fail_rate_by_risk_2023(df, year_col):
    """Q2: fail rate by risk category for 2023 (selective filter on year)."""
    return (df.filter(year_col == 2023)
            .groupBy("risk")
            .agg(F.count("*").alias("inspections"),
                 F.sum((F.col("results") == "Fail").cast("int")).alias("fails"))
            .withColumn("fail_rate", F.round(F.col("fails") / F.col("inspections"), 4))
            .orderBy("risk"))


def q3_violations_by_facility(df, year_col):
    """Q3: top facility types by average number of violations (reads the wide violations text)."""
    n_viol = F.when(F.col("violations").isNull(), 0).otherwise(
        F.size(F.split(F.col("violations"), r"\s\|\s")))
    return (df.withColumn("n_violations", n_viol)
            .groupBy("facility_type")
            .agg(F.count("*").alias("inspections"),
                 F.round(F.avg("n_violations"), 3).alias("avg_violations"))
            .filter(F.col("inspections") >= 1000)
            .orderBy(F.desc("avg_violations")).limit(10))


def q4_top_failing_zips_since_2020(df, year_col):
    """Q4: zip codes with most failed inspections since 2020 (filter + agg + sort)."""
    return (df.filter((year_col >= 2020) & (F.col("results") == "Fail"))
            .groupBy("zip").count().orderBy(F.desc("count")).limit(10))


QUERIES = [("Q1_results_per_year", q1_results_per_year),
           ("Q2_fail_rate_by_risk_2023", q2_fail_rate_by_risk_2023),
           ("Q3_avg_violations_by_facility", q3_violations_by_facility),
           ("Q4_top_failing_zips_since_2020", q4_top_failing_zips_since_2020)]


def main():
    ev = Evidence("02_csv_vs_parquet")
    spark = get_spark("csv-vs-parquet")

    csv_df = read_raw_csv(spark, p("raw_csv"), multiline=True).drop("_corrupt_record")
    pq_df = spark.read.parquet(p("parquet"))

    ev.section("Storage size")
    csv_bytes = os.path.getsize(p("raw_csv"))
    pq_size = dir_size(p("parquet"))
    storage = {"csv_mb": round(csv_bytes / 1024 / 1024, 2), "parquet_snappy_partitioned_mb": pq_size["mb"],
               "parquet_files": pq_size["files"],
               "reduction_pct": round(100 * (1 - pq_size["bytes"] / csv_bytes), 1)}
    ev.log(storage)
    ev.put("storage", storage)

    rows = []
    for name, q in QUERIES:
        ev.section(name + " -- " + q.__doc__.strip())
        csv_q = q(csv_df, F.year("inspection_date"))
        pq_q = q(pq_df, F.col("inspection_year"))

        # results must be identical
        csv_res = sorted(map(tuple, csv_q.collect()), key=str)
        pq_res = sorted(map(tuple, pq_q.collect()), key=str)
        same = csv_res == pq_res
        ev.log(f"results identical on CSV and Parquet: {same}")
        ev.show(pq_q, n=30, title=f"{name} result (Parquet)")
        ev.save_df(f"{name}_result", pq_q)

        csv_t = time_action(lambda: q(csv_df, F.year("inspection_date")).collect())
        csv_scan = last_scan_metrics(spark)
        pq_t = time_action(lambda: q(pq_df, F.col("inspection_year")).collect())
        pq_scan = last_scan_metrics(spark)
        ev.log("CSV     timing:", csv_t)
        ev.log("CSV     scan metrics:", csv_scan)
        ev.log("Parquet timing:", pq_t)
        ev.log("Parquet scan metrics:", pq_scan)

        ev.plan(f"{name}_csv", csv_q)
        ev.plan(f"{name}_parquet", pq_q)

        speedup = round(csv_t["median_s"] / pq_t["median_s"], 2) if pq_t["median_s"] else None
        row = {"query": name, "csv_median_s": csv_t["median_s"], "parquet_median_s": pq_t["median_s"],
               "speedup_x": speedup, "identical_results": same,
               "csv_scan": csv_scan, "parquet_scan": pq_scan,
               "csv_runs": csv_t, "parquet_runs": pq_t}
        rows.append(row)
        ev.put("queries", rows)

    summary = spark.createDataFrame(
        [(r["query"], r["csv_median_s"], r["parquet_median_s"], r["speedup_x"], r["identical_results"])
         for r in rows],
        "query string, csv_median_s double, parquet_median_s double, speedup_x double, identical boolean")
    ev.section("Summary")
    ev.show(summary)
    ev.save_df("timing_summary", summary)
    ev.close()
    spark.stop()


if __name__ == "__main__":
    main()
