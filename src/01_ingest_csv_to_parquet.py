"""Task 2.1, 2.2, 2.5 -- load the CSV with an explicit schema, convert to Parquet partitioned by
inspection year, and compare Parquet compression codecs.

Outputs
  data/parquet/inspections        partitioned by inspection_year, snappy (main Parquet layer)
  data/parquet/inspections_flat   same rows, not partitioned (used by the partition-pruning test)
  data/parquet_codecs/<codec>     one copy per codec (partitioned by year)
  results/01_ingest/              console log, metrics.json, schema, profile tables
"""
from pyspark.sql import functions as F

from common import CFG, Evidence, dir_size, get_spark, p, rm, stopwatch, time_action
from schema import RAW_HEADER, RAW_SCHEMA, SODA_HEADER, detect_csv_format, read_raw_csv


def main():
    ev = Evidence("01_ingest")
    spark = get_spark("ingest")
    raw_path = p("raw_csv")

    # ------------------------------------------------------------------ dataset facts
    ev.section("Dataset")
    header, date_fmt = detect_csv_format(raw_path)
    matches = header in (RAW_HEADER, SODA_HEADER)
    ev.log("CSV header      :", header)
    ev.log("Date format     :", date_fmt)
    ev.log("Header matches explicit schema order:", matches)
    ev.put("csv_header_matches_schema", matches)
    ev.put("csv_date_format", date_fmt)
    ev.put("download", CFG["dataset"])
    ev.put("raw_csv_size", dir_size(raw_path, data_only=False) if False else
           {"bytes": __import__("os").path.getsize(raw_path),
            "mb": round(__import__("os").path.getsize(raw_path) / 1024 / 1024, 2), "files": 1})

    # ------------------------------------------------------------------ explicit schema read
    ev.section("CSV read with explicit schema")
    ev.log(RAW_SCHEMA.simpleString())
    df_ml = read_raw_csv(spark, raw_path, multiline=True)
    df_sl = read_raw_csv(spark, raw_path, multiline=False)
    ev.save_text("raw_schema.txt", df_ml._jdf.schema().treeString())
    ev.log(df_ml._jdf.schema().treeString())

    df_ml.cache()
    n_ml = df_ml.count()
    n_sl = df_sl.count()
    n_corrupt = df_ml.filter(F.col("_corrupt_record").isNotNull()).count()
    n_bad_date = df_ml.filter(F.col("inspection_date").isNull()).count()
    ev.log(f"rows (multiLine=true) : {n_ml:,}")
    ev.log(f"rows (multiLine=false): {n_sl:,}   <- differs if quoted fields contain line breaks")
    ev.log(f"corrupt records       : {n_corrupt:,}")
    ev.log(f"null inspection_date  : {n_bad_date:,}")
    ev.put("rows", {"multiline_true": n_ml, "multiline_false": n_sl,
                    "corrupt": n_corrupt, "null_inspection_date": n_bad_date})

    rng = df_ml.agg(F.min("inspection_date").alias("min_date"),
                    F.max("inspection_date").alias("max_date")).collect()[0]
    ev.log(f"inspection_date range : {rng['min_date']} .. {rng['max_date']}")
    ev.put("date_range", {"min": str(rng["min_date"]), "max": str(rng["max_date"])})

    ev.show(df_ml.drop("violations", "_corrupt_record", "location"), n=5, truncate=25,
            title="sample rows (violations omitted)")

    by_year = (df_ml.groupBy(F.year("inspection_date").alias("inspection_year"))
               .count().orderBy("inspection_year"))
    ev.show(by_year, n=50, title="rows per inspection year")
    ev.save_df("rows_per_year", by_year)

    # null profile of the raw columns
    prof = df_ml.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                         for c in df_ml.columns if c != "_corrupt_record"])
    ev.show(prof, title="null count per column (raw)")
    ev.save_df("raw_null_profile", prof)

    # ------------------------------------------------------------------ CSV -> Parquet (partitioned)
    ev.section("CSV -> Parquet partitioned by inspection_year (snappy)")
    to_write = (df_ml.drop("_corrupt_record")
                .withColumn("inspection_year", F.year("inspection_date")))
    rm(p("parquet"))
    with stopwatch() as t:
        (to_write.repartition("inspection_year")      # one file per year partition
         .write.mode("overwrite").option("compression", "snappy")
         .partitionBy("inspection_year").parquet(p("parquet")))
    ev.log(f"partitioned parquet write: {t['seconds']:.2f}s")
    part_size = dir_size(p("parquet"))
    ev.log("partitioned parquet size:", part_size)

    rm(p("parquet_flat"))
    with stopwatch() as t2:
        to_write.write.mode("overwrite").option("compression", "snappy").parquet(p("parquet_flat"))
    flat_size = dir_size(p("parquet_flat"))
    ev.log(f"flat parquet write: {t2['seconds']:.2f}s size: {flat_size}")
    ev.put("parquet", {"partitioned": {**part_size, "write_s": round(t["seconds"], 2)},
                       "flat": {**flat_size, "write_s": round(t2["seconds"], 2)}})

    parts = sorted(x for x in __import__("os").listdir(p("parquet")) if x.startswith("inspection_year="))
    ev.log("partition folders:", parts)
    ev.save_text("parquet_partitions.txt", "\n".join(parts))
    pq = spark.read.parquet(p("parquet"))
    ev.save_text("parquet_schema.txt", pq._jdf.schema().treeString())
    ev.log("parquet row count:", pq.count())

    # ------------------------------------------------------------------ compression codecs
    ev.section("Parquet compression codecs")
    codec_results = []
    for codec in CFG["compression_codecs"]:
        out = f"{p('parquet_codecs')}/{codec}"
        rm(out)
        with stopwatch() as tw:
            (to_write.repartition("inspection_year").write.mode("overwrite")
             .option("compression", codec).partitionBy("inspection_year").parquet(out))
        size = dir_size(out)
        rd = spark.read.parquet(out)
        # full scan that touches the largest column (violations) so decompression cost shows up
        read_stats = time_action(lambda: rd.agg(F.sum(F.length("violations")),
                                                F.count("*")).collect())
        row = {"codec": codec, "size_mb": size["mb"], "files": size["files"],
               "write_s": round(tw["seconds"], 2), "scan_median_s": read_stats["median_s"],
               "scan_runs_s": read_stats["runs_s"]}
        codec_results.append(row)
        ev.log(row)
    raw_mb = round(__import__("os").path.getsize(raw_path) / 1024 / 1024, 2)
    for r in codec_results:
        r["ratio_vs_csv"] = round(raw_mb / r["size_mb"], 2)
    ev.put("codecs", codec_results)
    codec_df = spark.createDataFrame(codec_results).select(
        "codec", "size_mb", "ratio_vs_csv", "files", "write_s", "scan_median_s")
    ev.show(codec_df, title="codec comparison (raw CSV = %.2f MB)" % raw_mb)
    ev.save_df("codec_comparison", codec_df)

    df_ml.unpersist()
    ev.close()
    spark.stop()


if __name__ == "__main__":
    main()
