"""Bronze -> Silver -> Gold Delta pipeline with data-quality checks.

Functions here are batch-aware so the same code serves the initial load and every
incremental batch (see 03_pipeline_incremental.py).

Tables (all under data/delta/):
  bronze_inspections      raw rows from Parquet + ingestion metadata, partitioned by inspection_year
  silver_inspections      cleaned, typed, de-duplicated, one row per inspection_id
  silver_violations       violations field parsed: one row per (inspection_id, violation)
  silver_quarantine       rows rejected by critical DQ rules, with the failed rule names
  dq_results              one row per (run, batch, rule) with failed / total counts
  gold_*                  aggregated tables for KPIs and analysis
"""
from __future__ import annotations

from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import CFG, delta_path, p

BRONZE = delta_path("bronze_inspections")
SILVER = delta_path("silver_inspections")
SILVER_VIOL = delta_path("silver_violations")
QUARANTINE = delta_path("silver_quarantine")
DQ = delta_path("dq_results")

VALID_RESULTS = ["Pass", "Fail", "Pass w/ Conditions", "Out of Business", "No Entry",
                 "Not Ready", "Business Not Located"]
CODE_CHANGE = CFG["violation_code_change_date"]
BBOX = CFG["chicago_bbox"]


# =============================================================================== helpers
def batch_cfg(batch_id: int) -> dict:
    return next(b for b in CFG["batches"] if b["id"] == batch_id)


def table_exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


# =============================================================================== BRONZE
def load_bronze(spark: SparkSession, batch_id: int, log=print) -> dict:
    """Parquet -> Bronze for one date batch.

    * New batch      -> APPEND (first batch creates the table).
    * Batch rerun    -> overwrite only that batch with replaceWhere, so a rerun never duplicates.
    """
    b = batch_cfg(batch_id)
    src = (spark.read.parquet(p("parquet"))
           .filter(F.col("inspection_date").between(F.lit(b["start"]).cast("date"),
                                                    F.lit(b["end"]).cast("date")))
           .withColumn("_batch_id", F.lit(batch_id))
           .withColumn("_ingested_at", F.current_timestamp())
           .withColumn("_source", F.lit("parquet:inspections")))
    n_src = src.count()

    if not table_exists(spark, BRONZE):
        (src.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(BRONZE))
        action = "CREATE (initial load)"
    else:
        already = spark.read.format("delta").load(BRONZE).filter(F.col("_batch_id") == batch_id).limit(1).count()
        if already:
            (src.write.format("delta").mode("overwrite")
             .option("replaceWhere", f"_batch_id = {batch_id}").save(BRONZE))
            action = "REPLACE batch (rerun, replaceWhere)"
        else:
            src.write.format("delta").mode("append").save(BRONZE)
            action = "APPEND"
    total = spark.read.format("delta").load(BRONZE).count()
    log(f"[bronze] batch {batch_id} {b['start']}..{b['end']}: {action}; source rows={n_src:,}; "
        f"bronze total={total:,}")
    return {"batch": batch_id, "action": action, "source_rows": n_src, "bronze_total": total}


# =============================================================================== SILVER cleaning
def _clean(df: DataFrame) -> DataFrame:
    """Type fixes, trimming, standardisation and derived columns (no rows removed here)."""
    s = df
    for c in ["dba_name", "aka_name", "facility_type", "risk", "address", "city", "state", "zip",
              "inspection_type", "results", "violations"]:
        s = s.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.regexp_replace(c, r"\s+", " "))))

    city_u = F.upper(F.col("city"))
    s = (s
         .withColumn("dba_name", F.upper("dba_name"))
         .withColumn("aka_name", F.upper("aka_name"))
         .withColumn("address", F.upper("address"))
         # city typos such as CHCICAGO / CHICAGOI / CHicago -> CHICAGO (edit distance <= 2)
         .withColumn("city", F.when(city_u.isNull() & F.col("zip").startswith("606"), "CHICAGO")
                     .when(F.levenshtein(city_u, F.lit("CHICAGO")) <= 2, "CHICAGO")
                     .otherwise(city_u))
         .withColumn("state", F.when(F.col("state").isNull() & (F.col("city") == "CHICAGO"), "IL")
                     .otherwise(F.upper("state")))
         .withColumn("zip", F.when(F.col("zip").rlike(r"^\d{5}"), F.substring("zip", 1, 5)))
         .withColumn("license_no", F.when(F.col("license_no") > 0, F.col("license_no")))
         .withColumn("latitude", F.when(F.col("latitude").between(-90, 90), F.col("latitude")))
         .withColumn("longitude", F.when(F.col("longitude").between(-180, 180), F.col("longitude")))
         )

    # facility type: keep the cleaned original + a small set of groups for analysis
    ft = F.lower(F.coalesce(F.col("facility_type"), F.lit("")))
    s = (s.withColumn("facility_type", F.coalesce(F.initcap("facility_type"), F.lit("Unknown")))
         .withColumn("facility_group",
                     F.when(ft == "", "Unknown")
                     .when(ft.rlike("restaurant|rest|cafe|coffee|deli|pizz|taqueria|banquet|catering"), "Restaurant")
                     .when(ft.rlike("grocery|convenience|market|store|gas station|liquor"), "Grocery / Store")
                     .when(ft.rlike("school|college|university|charter"), "School")
                     .when(ft.rlike("daycare|day care|children|child"), "Daycare / Children")
                     .when(ft.rlike("bakery|pastry|donut"), "Bakery")
                     .when(ft.rlike("hospital|long term|nursing|assisted|care facility"), "Health care")
                     .when(ft.rlike("mobile|truck|cart|kiosk"), "Mobile food")
                     .when(ft.rlike("tavern|bar|brewery|lounge|night club"), "Tavern / Bar")
                     .otherwise("Other")))

    # risk -> level + rank
    s = (s.withColumn("risk_level",
                      F.when(F.col("risk").rlike("(?i)high"), "High")
                      .when(F.col("risk").rlike("(?i)medium"), "Medium")
                      .when(F.col("risk").rlike("(?i)low"), "Low")
                      .when(F.lower("risk") == "all", "All")
                      .otherwise("Unknown"))
         .withColumn("risk_rank", F.when(F.col("risk_level") == "High", 1)
                     .when(F.col("risk_level") == "Medium", 2)
                     .when(F.col("risk_level") == "Low", 3)))

    # results -> standard label + flags
    s = (s.withColumn("result", F.when(F.col("results") == "Pass w/ Conditions", "Pass with Conditions")
                      .otherwise(F.col("results")))
         .withColumn("is_conclusive", F.col("result").isin("Pass", "Fail", "Pass with Conditions"))
         .withColumn("is_fail", (F.col("result") == "Fail").cast("int"))
         .withColumn("is_pass_any", F.col("result").isin("Pass", "Pass with Conditions").cast("int")))

    # inspection type -> category + re-inspection flag
    it = F.upper(F.coalesce(F.col("inspection_type"), F.lit("")))
    s = (s.withColumn("inspection_type", F.upper("inspection_type"))
         .withColumn("is_reinspection", it.rlike(r"RE[- ]?INSP|REINSP|RE-INSPECTION").cast("boolean"))
         .withColumn("inspection_category",
                     F.when(it.contains("CANVASS"), "Canvass")
                     .when(it.contains("SHORT FORM") | it.contains("FIRE"), "Short Form / Fire")
                     .when(it.contains("POISON"), "Suspected Food Poisoning")
                     .when(it.contains("COMPLAINT"), "Complaint")
                     .when(it.contains("LICENSE"), "License")
                     .when(it.contains("CONSULT"), "Consultation")
                     .when(it == "", "Unknown")
                     .otherwise("Other")))

    # violations: count + list of violation numbers + food-code era
    viol_items = F.split(F.col("violations"), r"\s*\|\s*")
    s = (s.withColumn("violation_count", F.when(F.col("violations").isNull(), 0).otherwise(F.size(viol_items)))
         .withColumn("violation_codes",
                     F.when(F.col("violations").isNull(), F.array().cast("array<int>"))
                     .otherwise(F.transform(viol_items, lambda x: F.regexp_extract(x, r"^\s*(\d+)\.", 1).cast("int"))))
         .withColumn("code_era", F.when(F.col("inspection_date") < F.lit(CODE_CHANGE).cast("date"),
                                        "pre-2018-07").otherwise("post-2018-07"))
         .withColumn("inspection_month", F.month("inspection_date"))
         .withColumn("inspection_dow", F.date_format("inspection_date", "E")))
    return s


# rule name, severity, expression that is TRUE when the row FAILS the rule
def dq_rules():
    return [
        ("inspection_id_not_null", "critical", F.col("inspection_id").isNull()),
        ("inspection_date_valid", "critical",
         F.col("inspection_date").isNull() | (F.col("inspection_date") < F.lit("2010-01-01").cast("date"))
         | (F.col("inspection_date") > F.current_date())),
        ("result_in_domain", "critical", F.col("results").isNull() | ~F.col("results").isin(VALID_RESULTS)),
        ("dba_name_not_null", "critical", F.col("dba_name").isNull()),
        ("license_no_present", "warning", F.col("license_no").isNull()),
        ("facility_type_present", "warning", F.col("facility_type") == "Unknown"),
        ("risk_known", "warning", F.col("risk_level") == "Unknown"),
        ("zip_5_digits", "warning", F.col("zip").isNull()),
        ("geo_in_chicago_bbox", "warning",
         F.col("latitude").isNull() | ~F.col("latitude").between(BBOX["lat_min"], BBOX["lat_max"])
         | ~F.col("longitude").between(BBOX["lon_min"], BBOX["lon_max"])),
        ("city_is_chicago", "warning", F.coalesce(F.col("city"), F.lit("")) != "CHICAGO"),
        ("fail_has_violations", "warning", (F.col("results") == "Fail") & (F.col("violation_count") == 0)),
    ]


def _apply_dq(df: DataFrame) -> DataFrame:
    rules = dq_rules()
    fails = F.array(*[F.when(expr, F.lit(name)) for name, _sev, expr in rules])
    critical = [n for n, sev, _ in rules if sev == "critical"]
    return (df.withColumn("dq_failed_rules", F.filter(fails, lambda x: x.isNotNull()))
            .withColumn("dq_is_valid", ~F.arrays_overlap(F.col("dq_failed_rules"),
                                                         F.array(*[F.lit(c) for c in critical]))))


SILVER_COLS = ["inspection_id", "license_no", "dba_name", "aka_name", "facility_type", "facility_group",
               "risk", "risk_level", "risk_rank", "address", "city", "state", "zip", "latitude", "longitude",
               "inspection_date", "inspection_year", "inspection_month", "inspection_dow", "inspection_type",
               "inspection_category", "is_reinspection", "results", "result", "is_conclusive", "is_fail",
               "is_pass_any", "violations", "violation_count", "violation_codes", "code_era",
               "dq_failed_rules", "_batch_id", "_ingested_at", "_row_hash"]


def load_silver(spark: SparkSession, batch_id: int, log=print) -> dict:
    """Bronze(batch) -> clean -> DQ -> de-duplicate -> MERGE into silver (idempotent)."""
    bronze = spark.read.format("delta").load(BRONZE).filter(F.col("_batch_id") == batch_id)
    n_in = bronze.count()

    hash_cols = ["inspection_id", "dba_name", "aka_name", "license_no", "facility_type", "risk", "address",
                 "city", "state", "zip", "inspection_date", "inspection_type", "results", "violations",
                 "latitude", "longitude"]
    raw = bronze.withColumn("_row_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in hash_cols]), 256))

    # 1) exact duplicates (all business columns identical)
    exact = raw.dropDuplicates(["_row_hash"])
    n_exact_dupes = n_in - exact.count()

    cleaned = _apply_dq(_clean(exact)).cache()
    total = cleaned.count()

    # 2) DQ results for every rule (kept in a Delta table for review)
    run_ts = datetime.now()
    rules = dq_rules()
    agg = cleaned.select([F.sum(F.array_contains("dq_failed_rules", n).cast("int")).alias(n) for n, _, _ in rules]).collect()[0]
    dq_rows = [(run_ts, batch_id, n, sev, int(agg[n] or 0), total, round(100.0 * (agg[n] or 0) / max(total, 1), 3))
               for n, sev, _ in rules]
    dq_rows.append((run_ts, batch_id, "exact_duplicate_rows", "info", n_exact_dupes, n_in,
                    round(100.0 * n_exact_dupes / max(n_in, 1), 3)))

    invalid = cleaned.filter(~F.col("dq_is_valid"))
    valid = cleaned.filter(F.col("dq_is_valid"))

    # 3) same inspection_id more than once with different content -> keep the most complete row
    w = Window.partitionBy("inspection_id").orderBy(F.desc("violation_count"), F.desc_nulls_last("license_no"),
                                                    F.desc("_row_hash"))
    ranked = valid.withColumn("_rn", F.row_number().over(w))
    n_id_dupes = ranked.filter("_rn > 1").count()
    dq_rows.append((run_ts, batch_id, "duplicate_inspection_id_rows", "info", n_id_dupes, total,
                    round(100.0 * n_id_dupes / max(total, 1), 3)))
    deduped = ranked.filter("_rn = 1").select(*SILVER_COLS)

    # --- quarantine (idempotent per batch)
    q = invalid.select(*SILVER_COLS).withColumn("_quarantined_at", F.lit(run_ts))
    if not table_exists(spark, QUARANTINE):
        q.write.format("delta").mode("overwrite").save(QUARANTINE)
    else:
        q.write.format("delta").mode("overwrite").option("replaceWhere", f"_batch_id = {batch_id}").save(QUARANTINE)

    # --- silver MERGE (insert new ids, update changed rows, skip identical rows)
    if not table_exists(spark, SILVER):
        deduped.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(SILVER)
        add_silver_constraints(spark, log)
        op = "CREATE"
    else:
        tgt = DeltaTable.forPath(spark, SILVER)
        (tgt.alias("t").merge(deduped.alias("s"),
                              "t.inspection_year = s.inspection_year AND t.inspection_id = s.inspection_id")
         .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash")
         .whenNotMatchedInsertAll()
         .execute())
        op = "MERGE"
    m = _last_op_metrics(spark, SILVER)

    # --- parsed violations (replace this batch -> idempotent)
    viol = parse_violations(spark.read.format("delta").load(SILVER).filter(F.col("_batch_id") == batch_id))
    if not table_exists(spark, SILVER_VIOL):
        viol.write.format("delta").mode("overwrite").partitionBy("code_era").save(SILVER_VIOL)
    else:
        viol.write.format("delta").mode("overwrite").option("replaceWhere", f"_batch_id = {batch_id}").save(SILVER_VIOL)

    dq_df = spark.createDataFrame(dq_rows, "run_ts timestamp, batch_id int, rule string, severity string, "
                                           "failed_rows long, checked_rows long, failed_pct double")
    dq_df.write.format("delta").mode("append").save(DQ)

    cleaned.unpersist()
    res = {"batch": batch_id, "bronze_rows": n_in, "exact_duplicates": n_exact_dupes,
           "quarantined": invalid.count(), "duplicate_ids_removed": n_id_dupes,
           "silver_operation": op, "silver_op_metrics": m,
           "silver_total": spark.read.format("delta").load(SILVER).count(),
           "violations_total": spark.read.format("delta").load(SILVER_VIOL).count()}
    log(f"[silver] batch {batch_id}: {res}")
    return res


def parse_violations(silver: DataFrame) -> DataFrame:
    """Explode the ' | ' separated violations text into (number, description, comments)."""
    items = silver.filter(F.col("violations").isNotNull()).select(
        "inspection_id", "inspection_date", "inspection_year", "license_no", "facility_group", "risk_level",
        "result", "is_fail", "code_era", "_batch_id",
        F.posexplode(F.split("violations", r"\s*\|\s*")).alias("violation_pos", "item"))
    rx = r"^\s*(\d+)\.\s*(.*?)(?:\s+-\s+Comments:\s*(.*))?$"
    return (items
            .withColumn("violation_number", F.regexp_extract("item", rx, 1).cast("int"))
            .withColumn("violation_desc", F.upper(F.trim(F.regexp_extract("item", rx, 2))))
            .withColumn("comments", F.regexp_extract("item", rx, 3))
            .withColumn("violation_desc", F.regexp_replace("violation_desc", r"\s*-\s*COMMENTS:.*$", ""))
            .drop("item"))


def add_silver_constraints(spark: SparkSession, log=print) -> None:
    """Delta CHECK constraints: enforced on every future write to silver."""
    spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_inspection_date "
              "CHECK (inspection_date >= '2010-01-01')")
    spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT valid_result CHECK (result IN "
              "('Pass','Fail','Pass with Conditions','Out of Business','No Entry','Not Ready','Business Not Located'))")
    spark.sql(f"ALTER TABLE delta.`{SILVER}` ADD CONSTRAINT inspection_id_not_null "
              "CHECK (inspection_id IS NOT NULL)")
    log("[silver] constraints added: valid_inspection_date, valid_result, inspection_id_not_null")


def _last_op_metrics(spark, path) -> dict:
    h = DeltaTable.forPath(spark, path).history(1).select("version", "operation", "operationMetrics").collect()[0]
    return {"version": h["version"], "operation": h["operation"], **dict(h["operationMetrics"] or {})}


# =============================================================================== GOLD
def build_gold(spark: SparkSession, log=print) -> dict:
    """Recompute gold aggregates from silver (cheap at this size; always consistent)."""
    s = spark.read.format("delta").load(SILVER)
    v = spark.read.format("delta").load(SILVER_VIOL)
    conc = s.filter("is_conclusive")

    def rate(num, den):
        return F.round(F.col(num) / F.col(den), 4)

    def outcome_aggs():
        return [F.count("*").alias("inspections"),
                F.sum((F.col("result") == "Pass").cast("int")).alias("pass"),
                F.sum((F.col("result") == "Pass with Conditions").cast("int")).alias("pass_with_conditions"),
                F.sum("is_fail").alias("fail"),
                F.round(F.avg("violation_count"), 3).alias("avg_violations")]

    gold = {}
    gold["gold_outcomes_monthly"] = (conc.groupBy("inspection_year", "inspection_month").agg(*outcome_aggs())
                                     .withColumn("fail_rate", rate("fail", "inspections")))
    gold["gold_outcomes_by_risk"] = (conc.groupBy("risk_level", "risk_rank").agg(*outcome_aggs())
                                     .withColumn("fail_rate", rate("fail", "inspections")))
    gold["gold_outcomes_by_facility"] = (conc.groupBy("facility_group").agg(*outcome_aggs())
                                         .withColumn("fail_rate", rate("fail", "inspections")))
    gold["gold_outcomes_by_inspection_type"] = (conc.groupBy("inspection_category", "is_reinspection")
                                                .agg(*outcome_aggs())
                                                .withColumn("fail_rate", rate("fail", "inspections")))
    gold["gold_outcomes_by_zip"] = (conc.filter(F.col("zip").isNotNull()).groupBy("zip")
                                    .agg(*outcome_aggs(), F.round(F.avg("latitude"), 4).alias("lat"),
                                         F.round(F.avg("longitude"), 4).alias("lon"))
                                    .withColumn("fail_rate", rate("fail", "inspections")))

    vc = v.filter(F.col("result").isin("Pass", "Fail", "Pass with Conditions"))
    era_tot = conc.groupBy("code_era").agg(F.count("*").alias("era_inspections"),
                                           F.sum("is_fail").alias("era_fails"))
    gold["gold_violation_frequency"] = (
        vc.groupBy("code_era", "violation_number")
        .agg(F.mode("violation_desc").alias("violation_desc"),
             F.countDistinct("inspection_id").alias("inspections_with_violation"),
             F.sum("is_fail").alias("failed_inspections_with_violation"))
        .join(era_tot, "code_era")
        .withColumn("share_of_inspections", rate("inspections_with_violation", "era_inspections"))
        .withColumn("fail_rate_when_present", rate("failed_inspections_with_violation", "inspections_with_violation"))
        .withColumn("lift_vs_era_fail_rate",
                    F.round(F.col("fail_rate_when_present") / (F.col("era_fails") / F.col("era_inspections")), 3)))

    w_lic = Window.partitionBy("license_no").orderBy(F.desc("inspection_date"), F.desc("inspection_id"))
    gold["gold_establishments"] = (
        conc.filter(F.col("license_no").isNotNull())
        .withColumn("_rn", F.row_number().over(w_lic))
        .groupBy("license_no")
        .agg(F.max(F.when(F.col("_rn") == 1, F.col("dba_name"))).alias("dba_name"),
             F.max(F.when(F.col("_rn") == 1, F.col("facility_group"))).alias("facility_group"),
             F.max(F.when(F.col("_rn") == 1, F.col("risk_level"))).alias("risk_level"),
             F.max(F.when(F.col("_rn") == 1, F.col("result"))).alias("last_result"),
             F.max("inspection_date").alias("last_inspection"),
             F.count("*").alias("inspections"), F.sum("is_fail").alias("fails"))
        .withColumn("fail_rate", rate("fails", "inspections")))

    # KPI table (one row per KPI) -- values documented in 05_analysis.py
    est = gold["gold_establishments"]
    reinsp = conc.filter("is_reinspection")
    canv = conc.filter(F.col("inspection_category") == "Canvass")
    k = conc.agg(F.count("*").alias("n"), F.sum("is_fail").alias("f"), F.sum("is_pass_any").alias("pa"),
                 F.sum((F.col("result") == "Pass with Conditions").cast("int")).alias("pwc"),
                 F.avg("violation_count").alias("avgv"),
                 F.avg(F.when(F.col("is_fail") == 1, F.col("violation_count"))).alias("avgv_fail")).collect()[0]
    r = reinsp.agg(F.avg("is_pass_any").alias("x")).collect()[0]["x"]
    c = canv.agg(F.avg("is_fail").alias("x")).collect()[0]["x"]
    e = est.agg(F.count("*").alias("n"), F.sum((F.col("fails") >= 2).cast("int")).alias("rep"),
                F.sum((F.col("inspections") >= 2).cast("int")).alias("n2")).collect()[0]
    hr = conc.filter(F.col("risk_level") == "High").agg(F.avg("is_fail").alias("x")).collect()[0]["x"]
    now = datetime.now()
    kpis = [
        ("K1_pass_rate", "share of conclusive inspections that passed (Pass + Pass w/ Conditions)", k["pa"] / k["n"]),
        ("K2_fail_rate", "share of conclusive inspections that failed", k["f"] / k["n"]),
        ("K3_conditional_pass_share", "share of conclusive inspections that passed with conditions", k["pwc"] / k["n"]),
        ("K4_avg_violations_per_inspection", "mean number of violations per conclusive inspection", k["avgv"]),
        ("K5_avg_violations_failed", "mean number of violations on a failed inspection", k["avgv_fail"]),
        ("K6_reinspection_pass_rate", "share of re-inspections that pass (any pass)", r),
        ("K7_canvass_fail_rate", "fail rate of routine canvass inspections", c),
        ("K8_repeat_failure_rate", "share of licensed establishments (>=2 inspections) with 2+ fails",
         e["rep"] / e["n2"]),
        ("K9_high_risk_fail_rate", "fail rate of Risk 1 (High) establishments", hr),
    ]
    gold["gold_kpis"] = spark.createDataFrame([(a, b, float(round(cval, 4)), now) for a, b, cval in kpis],
                                              "kpi string, definition string, value double, computed_at timestamp")

    counts = {}
    for name, df in gold.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(delta_path(name))
        counts[name] = spark.read.format("delta").load(delta_path(name)).count()
    log(f"[gold] rebuilt: {counts}")
    return counts
