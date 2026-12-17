"""Task 5.3, 5.4 -- query optimisation experiments with explain("formatted").

  O1  partition pruning      flat Parquet vs year-partitioned Parquet (and Delta silver)
  O2  caching                repeated analytical workload on silver, uncached vs cached
  O3  broadcast join         violations x violation dimension: SortMergeJoin vs BroadcastHashJoin
  O4  small files / compaction  400-file table vs OPTIMIZE (bin-packing) on Delta
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import Evidence, delta_path, dir_size, get_spark, last_scan_metrics, p, rm, stopwatch, time_action
from lakehouse import SILVER, SILVER_VIOL


def bench(ev, spark, label, df_fn, plan_name):
    t = time_action(lambda: df_fn().collect())
    scan = last_scan_metrics(spark)
    ev.log(f"{label}: {t}")
    ev.log(f"{label} scan metrics: {scan}")
    plan = ev.plan(plan_name, df_fn())
    return {"label": label, **t, "scan": scan, "plan_head": plan[:1500]}


def main():
    ev = Evidence("06_optimization")
    spark = get_spark("optimization")
    out = {}

    # ================================================================== O1 partition pruning
    ev.section("O1 -- partition pruning")
    def q_pruning(df):
        return (df.filter((F.col("inspection_year") == 2024) & (F.month("inspection_date") <= 3))
                .groupBy("risk").agg(F.count("*").alias("n"),
                                     F.avg((F.col("results") == "Fail").cast("int")).alias("fail_rate")))
    flat = spark.read.parquet(p("parquet_flat"))
    part = spark.read.parquet(p("parquet"))
    o1 = [bench(ev, spark, "flat parquet (no partitions)", lambda: q_pruning(flat), "O1_flat"),
          bench(ev, spark, "partitioned parquet (inspection_year)", lambda: q_pruning(part), "O1_partitioned")]
    silver = spark.read.format("delta").load(SILVER)
    q_silver = lambda: (silver.filter((F.col("inspection_year") == 2024) & (F.col("inspection_month") <= 3))  # noqa: E731
                        .groupBy("risk_level").agg(F.count("*").alias("n"), F.avg("is_fail").alias("fail_rate")))
    o1.append(bench(ev, spark, "delta silver (partitioned)", q_silver, "O1_delta_silver"))
    out["O1_partition_pruning"] = o1
    ev.put("O1", o1)

    # ================================================================== O2 caching
    ev.section("O2 -- caching")
    base = silver.filter("is_conclusive").select("inspection_year", "inspection_month", "risk_level",
                                                 "facility_group", "zip", "result", "is_fail", "violation_count")

    def workload(df):
        df.groupBy("inspection_year").agg(F.avg("is_fail")).collect()
        df.groupBy("risk_level").agg(F.avg("violation_count")).collect()
        df.groupBy("facility_group", "result").count().collect()
        df.groupBy("zip").agg(F.sum("is_fail")).orderBy(F.desc("sum(is_fail)")).limit(5).collect()

    spark.catalog.clearCache()
    unc = time_action(lambda: workload(base))
    ev.log("uncached workload (4 queries):", unc)
    ev.plan("O2_uncached", base.groupBy("risk_level").agg(F.avg("violation_count")))
    base.cache()
    with stopwatch() as tc:
        n = base.count()
    ev.log(f"cache materialisation: {tc['seconds']:.2f}s for {n:,} rows")
    cac = time_action(lambda: workload(base))
    ev.log("cached workload (4 queries):", cac)
    ev.plan("O2_cached", base.groupBy("risk_level").agg(F.avg("violation_count")))
    storage = [dict(id=r.id(), mem=r.memSize()) for r in spark.sparkContext._jsc.sc().getRDDStorageInfo()]
    ev.log("cached RDD storage:", storage)
    base.unpersist()
    out["O2_caching"] = {"uncached": unc, "cached": cac, "materialize_s": round(tc["seconds"], 2),
                         "rows": n, "storage": storage}
    ev.put("O2", out["O2_caching"])

    # ================================================================== O3 broadcast join
    ev.section("O3 -- broadcast join")
    viol = spark.read.format("delta").load(SILVER_VIOL).select("code_era", "violation_number", "is_fail")
    dim = (spark.read.format("delta").load(delta_path("gold_violation_frequency"))
           .select("code_era", "violation_number", F.col("violation_desc").alias("canonical_desc")))
    ev.log(f"fact rows={viol.count():,}  dim rows={dim.count()}")

    def join_q(d):
        return (viol.join(d, ["code_era", "violation_number"])
                .groupBy("canonical_desc").agg(F.count("*").alias("n"), F.avg("is_fail").alias("fail_rate"))
                .orderBy(F.desc("n")).limit(10))

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # force shuffle join
    smj = bench(ev, spark, "sort-merge join (broadcast disabled)", lambda: join_q(dim), "O3_sortmerge")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    bhj = bench(ev, spark, "broadcast hash join (hint)", lambda: join_q(F.broadcast(dim)), "O3_broadcast")
    out["O3_broadcast"] = [smj, bhj]
    ev.put("O3", out["O3_broadcast"])

    # ================================================================== O4 small files / OPTIMIZE
    ev.section("O4 -- small files vs compaction (repartition + OPTIMIZE)")
    small = delta_path("opt_small_files")
    rm(small)
    silver.repartition(400).write.format("delta").save(small)
    before = dir_size(small)
    q4 = lambda: (spark.read.format("delta").load(small)  # noqa: E731
                  .groupBy("facility_group").agg(F.avg("violation_count"), F.count("*")))
    b4 = bench(ev, spark, f"400 small files ({before['files']} files, {before['mb']} MB)", q4, "O4_small_files")
    with stopwatch() as to:
        res = DeltaTable.forPath(spark, small).optimize().executeCompaction()
    ometrics = res.select("metrics.numFilesAdded", "metrics.numFilesRemoved").collect()[0].asDict()
    ev.log(f"OPTIMIZE took {to['seconds']:.1f}s: {ometrics}")
    after_detail = spark.sql(f"DESCRIBE DETAIL delta.`{small}`").select("numFiles", "sizeInBytes").collect()[0].asDict()
    a4 = bench(ev, spark, f"after OPTIMIZE ({after_detail['numFiles']} files)", q4, "O4_optimized")
    out["O4_compaction"] = {"before": b4, "after": a4, "optimize_s": round(to["seconds"], 1),
                            "optimize_metrics": ometrics, "files_before": before["files"],
                            "files_after": after_detail["numFiles"]}
    ev.put("O4", out["O4_compaction"])

    # ================================================================== summary
    ev.section("Summary")
    rows = [("O1 partition pruning", "flat parquet", o1[0]["median_s"], "partitioned parquet", o1[1]["median_s"]),
            ("O2 caching", "uncached (4 queries)", unc["median_s"], "cached (4 queries)", cac["median_s"]),
            ("O3 join strategy", "sort-merge join", smj["median_s"], "broadcast hash join", bhj["median_s"]),
            ("O4 file layout", f"{before['files']} small files", b4["median_s"],
             f"{after_detail['numFiles']} files after OPTIMIZE", a4["median_s"])]
    summ = spark.createDataFrame(rows, "experiment string, before string, before_s double, after string, after_s double") \
        .withColumn("speedup_x", F.round(F.col("before_s") / F.col("after_s"), 2))
    ev.show(summ)
    ev.save_df("optimization_summary", summ)
    ev.close()
    spark.stop()


if __name__ == "__main__":
    main()
