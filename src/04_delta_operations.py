"""Task 3.5 -- Delta Lake operations: APPEND, MERGE, Time Travel, schema evolution, history,
constraints/validation and RESTORE.

Runs on a separate demo table (data/delta/demo_inspections) built from silver so the main
pipeline tables stay clean. The pipeline tables themselves also use APPEND/MERGE (see 03).
"""
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import Evidence, delta_path, get_spark, rm
from lakehouse import SILVER

DEMO = delta_path("demo_inspections")
COLS = ["inspection_id", "dba_name", "facility_group", "risk_level", "inspection_date", "inspection_year",
        "result", "violation_count"]


def count(spark, **opts):
    r = spark.read.format("delta")
    for k, v in opts.items():
        r = r.option(k, v)
    return r.load(DEMO).count()


def history(spark, ev, title):
    h = (DeltaTable.forPath(spark, DEMO).history()
         .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
         .orderBy("version"))
    ev.show(h, n=50, truncate=110, title=title)
    return h


def main():
    ev = Evidence("04_delta_operations")
    spark = get_spark("delta-ops")
    rm(DEMO)
    silver = spark.read.format("delta").load(SILVER).filter(F.col("inspection_year") == 2025).select(*COLS)

    # ------------------------------------------------------------------ v0 create
    ev.section("v0 -- create demo table (silver, Jan-Jun 2025)")
    h1 = silver.filter(F.month("inspection_date") <= 6)
    h1.write.format("delta").partitionBy("inspection_year").save(DEMO)
    ev.log("rows v0:", count(spark))
    ts_v0 = (DeltaTable.forPath(spark, DEMO).history(1)
             .select(F.date_format("timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("ts"))
             .collect()[0]["ts"])
    time.sleep(2)

    # ------------------------------------------------------------------ v1 APPEND
    ev.section("v1 -- APPEND Jul-Dec 2025")
    h2 = silver.filter(F.month("inspection_date") > 6)
    h2.write.format("delta").mode("append").save(DEMO)
    ev.log("appended rows:", h2.count(), "| rows v1:", count(spark))

    # ------------------------------------------------------------------ v2 MERGE (upsert)
    ev.section("v2 -- MERGE: correct 5 existing results + insert January 2026 inspections")
    tgt = DeltaTable.forPath(spark, DEMO)
    fix_ids = [r["inspection_id"] for r in
               spark.read.format("delta").load(DEMO).filter("result = 'Pass with Conditions'")
               .orderBy("inspection_id").limit(5).collect()]
    corrections = (spark.read.format("delta").load(DEMO).filter(F.col("inspection_id").isin(fix_ids))
                   .withColumn("result", F.lit("Pass")))
    new_rows = (spark.read.format("delta").load(SILVER)
                .filter((F.col("inspection_year") == 2026) & (F.month("inspection_date") == 1)).select(*COLS))
    updates = corrections.unionByName(new_rows)
    ev.log(f"merge source: {corrections.count()} corrections + {new_rows.count()} new rows; ids corrected: {fix_ids}")
    (tgt.alias("t").merge(updates.alias("s"),
                          "t.inspection_year = s.inspection_year AND t.inspection_id = s.inspection_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    m = tgt.history(1).select("operationMetrics").collect()[0][0]
    ev.log("MERGE metrics:", dict(m))
    ev.put("merge_metrics", dict(m))
    ev.log("rows v2:", count(spark))

    # ------------------------------------------------------------------ time travel
    ev.section("Time travel")
    tt = {"v0": count(spark, versionAsOf=0), "v1": count(spark, versionAsOf=1),
          "v2": count(spark, versionAsOf=2),
          "timestampAsOf(v0 commit)": count(spark, timestampAsOf=str(ts_v0))}
    ev.log(tt)
    ev.put("time_travel_counts", tt)
    v1 = spark.read.format("delta").option("versionAsOf", 1).load(DEMO).filter(F.col("inspection_id").isin(fix_ids))
    v2 = spark.read.format("delta").option("versionAsOf", 2).load(DEMO).filter(F.col("inspection_id").isin(fix_ids))
    cmp = (v1.select("inspection_id", F.col("result").alias("result_v1"))
           .join(v2.select("inspection_id", F.col("result").alias("result_v2")), "inspection_id"))
    ev.show(cmp, title="same rows at version 1 and version 2 (VERSION AS OF)")
    ev.save_df("time_travel_compare", cmp)
    sql_tt = spark.sql(f"SELECT COUNT(*) AS n FROM delta.`{DEMO}` VERSION AS OF 0")
    ev.show(sql_tt, title="SQL: SELECT COUNT(*) ... VERSION AS OF 0")

    # ------------------------------------------------------------------ schema evolution
    ev.section("Schema evolution")
    ev.log("schema before:\n" + spark.read.format("delta").load(DEMO)._jdf.schema().treeString())
    extra = (new_rows.limit(3).withColumn("inspection_id", F.col("inspection_id") + 900000000)
             .withColumn("inspector_team", F.lit("NORTH-2"))
             .withColumn("reinspection_due", F.date_add("inspection_date", 30)))
    try:
        extra.write.format("delta").mode("append").save(DEMO)
        ev.log("UNEXPECTED: append with new columns succeeded without mergeSchema")
        mismatch = None
    except Exception as exc:  # AnalysisException: schema mismatch
        mismatch = str(exc).splitlines()[0][:400]
        ev.log("append WITHOUT mergeSchema rejected ->", mismatch)
    extra.write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO)
    after_schema = spark.read.format("delta").load(DEMO)._jdf.schema().treeString()
    ev.log("schema after mergeSchema append (v3):\n" + after_schema)
    ev.save_text("schema_after_evolution.txt", after_schema)
    evo = spark.read.format("delta").load(DEMO).groupBy(F.col("inspector_team").isNull().alias("inspector_team_is_null")).count()
    ev.show(evo, title="old rows get NULL in the new columns")
    ev.put("schema_evolution", {"rejected_without_mergeSchema": mismatch})

    # ------------------------------------------------------------------ constraints / validation
    ev.section("Constraints")
    spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT violation_count_non_negative CHECK (violation_count >= 0)")
    spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT result_domain CHECK "
              "(result IN ('Pass','Fail','Pass with Conditions','Out of Business','No Entry','Not Ready','Business Not Located'))")
    props = spark.sql(f"SHOW TBLPROPERTIES delta.`{DEMO}`").filter(F.col("key").startswith("delta.constraints"))
    ev.show(props, truncate=0, title="constraints stored as table properties")
    bad = (new_rows.limit(1).withColumn("inspection_id", F.lit(999999999))
           .withColumn("result", F.lit("PASSED??")).withColumn("violation_count", F.lit(-1))
           .withColumn("inspector_team", F.lit(None).cast("string"))
           .withColumn("reinspection_due", F.lit(None).cast("date")))
    before = count(spark)
    try:
        bad.write.format("delta").mode("append").save(DEMO)
        constraint_msg = "UNEXPECTED: invalid row accepted"
    except Exception as exc:
        constraint_msg = str(exc).splitlines()[0][:400]
    ev.log("insert of invalid row ->", constraint_msg)
    ev.log("row count unchanged:", before, "->", count(spark))
    ev.put("constraint_violation", constraint_msg)

    # silver constraints added by the pipeline
    sp = spark.sql(f"SHOW TBLPROPERTIES delta.`{SILVER}`").filter(F.col("key").startswith("delta.constraints"))
    ev.show(sp, truncate=0, title="constraints on silver_inspections (added in pipeline)")
    try:
        spark.sql(f"INSERT INTO delta.`{SILVER}` (inspection_id, inspection_date, inspection_year, result) "
                  "VALUES (1, DATE'2005-01-01', 2005, 'Pass')")
        silver_msg = "UNEXPECTED: accepted"
    except Exception as exc:
        silver_msg = str(exc).splitlines()[0][:400]
    ev.log("insert 2005 inspection into silver ->", silver_msg)
    ev.put("silver_constraint_violation", silver_msg)

    # ------------------------------------------------------------------ RESTORE + history
    ev.section("RESTORE and history")
    spark.sql(f"RESTORE TABLE delta.`{DEMO}` TO VERSION AS OF 1")
    ev.log("rows after RESTORE TO VERSION AS OF 1:", count(spark))
    h = history(spark, ev, "DESCRIBE HISTORY demo_inspections")
    ev.save_df("history_demo", h.select("version", "timestamp", "operation",
                                        F.to_json("operationParameters").alias("params"),
                                        F.to_json("operationMetrics").alias("metrics")))
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{DEMO}`").select("format", "numFiles", "sizeInBytes",
                                                                  "partitionColumns", "minReaderVersion",
                                                                  "minWriterVersion")
    ev.show(detail, truncate=0, title="DESCRIBE DETAIL")
    ev.close()
    spark.stop()


if __name__ == "__main__":
    main()
