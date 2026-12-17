"""Task 3.1-3.4 and 5.1-5.2 -- run the Bronze -> Silver -> Gold pipeline in date-based batches.

  batch 1             initial load (creates every table)
  batch 2..N          incremental: Bronze APPEND, Silver MERGE, Gold rebuild
  rerun of one batch  must not change any row count (idempotency proof)
"""
from pyspark.sql import functions as F

from common import CFG, Evidence, delta_path, dir_size, get_spark, p, rm, stopwatch
from lakehouse import (BRONZE, DQ, QUARANTINE, SILVER, SILVER_VIOL, build_gold, load_bronze,
                       load_silver)


def snapshot(spark):
    s = spark.read.format("delta").load(SILVER)
    return {
        "bronze": spark.read.format("delta").load(BRONZE).count(),
        "silver": s.count(),
        "silver_distinct_ids": s.select("inspection_id").distinct().count(),
        "silver_violations": spark.read.format("delta").load(SILVER_VIOL).count(),
        "quarantine": spark.read.format("delta").load(QUARANTINE).count(),
    }


def run_batch(spark, ev, batch_id, label):
    ev.section(f"Batch {batch_id} -- {label}")
    with stopwatch() as t:
        b = load_bronze(spark, batch_id, ev.log)
        s = load_silver(spark, batch_id, ev.log)
        g = build_gold(spark, ev.log)
    snap = snapshot(spark)
    ev.log(f"snapshot after batch {batch_id}: {snap}  ({t['seconds']:.1f}s)")
    return {"batch": batch_id, "label": label, "seconds": round(t["seconds"], 1),
            "bronze": b, "silver": s, "gold": g, "snapshot": snap}


def main():
    ev = Evidence("03_pipeline_incremental")
    spark = get_spark("pipeline")
    rm(p("delta"))   # fresh start so the run is reproducible

    ev.section("Batch definition")
    pq = spark.read.parquet(p("parquet"))
    for b in CFG["batches"]:
        n = pq.filter(F.col("inspection_date").between(F.lit(b["start"]).cast("date"),
                                                       F.lit(b["end"]).cast("date"))).count()
        b["parquet_rows"] = n
        ev.log(f"batch {b['id']}: {b['start']} .. {b['end']}  rows={n:,}")
    unassigned = pq.count() - sum(b["parquet_rows"] for b in CFG["batches"])
    ev.log(f"rows not covered by any batch (null/out-of-range dates): {unassigned}")
    ev.put("batches", CFG["batches"])
    ev.put("unassigned_rows", unassigned)

    runs = []
    for b in CFG["batches"]:
        runs.append(run_batch(spark, ev, b["id"], "initial load" if b["id"] == 1 else "incremental"))
        ev.put("runs", runs)

    # ------------------------------------------------------------------ idempotency
    before = runs[-1]["snapshot"]
    rb = CFG["rerun_batch"]
    rerun = run_batch(spark, ev, rb, "RERUN (idempotency test)")
    after = rerun["snapshot"]
    dup_ids = (spark.read.format("delta").load(SILVER).groupBy("inspection_id").count()
               .filter("count > 1").count())
    idem = {"before": before, "after": after, "unchanged": before == after,
            "duplicate_inspection_ids_in_silver": dup_ids,
            "rerun_silver_merge_metrics": rerun["silver"]["silver_op_metrics"]}
    ev.section("Idempotency check")
    ev.log(idem)
    ev.put("rerun", rerun)
    ev.put("idempotency", idem)

    # ------------------------------------------------------------------ evidence: schemas, samples, DQ
    ev.section("Table schemas")
    for name in ["bronze_inspections", "silver_inspections", "silver_violations", "silver_quarantine",
                 "dq_results", "gold_kpis"]:
        sch = spark.read.format("delta").load(delta_path(name))._jdf.schema().treeString()
        ev.save_text(f"schema_{name}.txt", sch)
        ev.log(f"-- {name}\n{sch}")

    silver = spark.read.format("delta").load(SILVER)
    ev.show(silver.select("inspection_id", "dba_name", "facility_group", "risk_level", "inspection_date",
                          "inspection_category", "result", "violation_count", "violation_codes")
            .orderBy(F.desc("inspection_date")), n=8, truncate=40, title="silver sample")
    viol = spark.read.format("delta").load(SILVER_VIOL)
    ev.show(viol.select("inspection_id", "violation_pos", "violation_number", "violation_desc", "comments")
            .orderBy(F.desc("inspection_id"), "violation_pos"), n=8, truncate=45, title="parsed violations sample")
    ev.save_df("silver_violations_sample",
               viol.select("inspection_id", "violation_pos", "violation_number", "violation_desc")
               .orderBy(F.desc("inspection_id"), "violation_pos"), n=10)

    ev.section("Data quality results")
    dq = spark.read.format("delta").load(DQ)
    last_runs = dq.groupBy("batch_id").agg(F.max("run_ts").alias("run_ts"))
    dq_latest = dq.join(last_runs, ["batch_id", "run_ts"])
    dq_summary = (dq_latest.groupBy("rule", "severity")
                  .agg(F.sum("failed_rows").alias("failed_rows"), F.sum("checked_rows").alias("checked_rows"))
                  .withColumn("failed_pct", F.round(100 * F.col("failed_rows") / F.col("checked_rows"), 3))
                  .orderBy("severity", F.desc("failed_rows")))
    ev.show(dq_summary, n=50, title="DQ summary over all batches (latest run of each batch)")
    ev.save_df("dq_summary", dq_summary)
    ev.show(dq.orderBy("run_ts", "rule"), n=200, title="dq_results table (all runs, incl. rerun)")
    ev.save_df("dq_results_all", dq.orderBy("run_ts", "rule"), n=500)

    q = spark.read.format("delta").load(QUARANTINE)
    qr = (q.select(F.explode("dq_failed_rules").alias("rule")).groupBy("rule").count().orderBy(F.desc("count")))
    ev.show(qr, title="quarantine: failed rules")
    ev.save_df("quarantine_rules", qr)
    ev.show(q.select("inspection_id", "dba_name", "inspection_date", "results", "dq_failed_rules"), n=10,
            truncate=40, title="quarantine sample")
    ev.save_df("quarantine_sample", q.select("inspection_id", "dba_name", "inspection_date", "results",
                                             "dq_failed_rules"), n=10)

    ev.section("Value standardisation evidence")
    for col_raw, col_clean in [("results", "result"), ("risk", "risk_level"),
                               ("facility_type", "facility_group"), ("inspection_type", "inspection_category")]:
        m = silver.groupBy(col_clean).count().orderBy(F.desc("count"))
        ev.show(m, n=25, title=f"{col_clean} distribution")
        ev.save_df(f"dist_{col_clean}", m, n=25)
    bronze = spark.read.format("delta").load(BRONZE)
    ev.show(bronze.groupBy(F.upper(F.trim("city")).alias("city_raw")).count().orderBy(F.desc("count")),
            n=15, title="raw city values (bronze) before cleaning")
    ev.show(silver.groupBy("city").count().orderBy(F.desc("count")), n=10, title="city after cleaning (silver)")

    ev.section("Table history")
    for name in ["bronze_inspections", "silver_inspections"]:
        h = (spark.sql(f"DESCRIBE HISTORY delta.`{delta_path(name)}`")
             .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
             .orderBy("version"))
        ev.show(h, n=50, truncate=120, title=f"history {name}")
        ev.save_df(f"history_{name}", h.select(
            "version", "timestamp", "operation",
            F.to_json("operationParameters").alias("params"), F.to_json("operationMetrics").alias("metrics")))

    ev.section("Storage")
    sizes = {name: dir_size(delta_path(name)) for name in
             ["bronze_inspections", "silver_inspections", "silver_violations", "silver_quarantine"]}
    ev.log(sizes)
    ev.put("delta_sizes", sizes)
    ev.close()
    spark.stop()


if __name__ == "__main__":
    main()
