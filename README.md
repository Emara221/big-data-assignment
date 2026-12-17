# Chicago Food Inspections: Spark Lakehouse Pipeline

End-to-end Apache Spark 3.5.3 + Delta Lake 3.2.1 lakehouse pipeline over the full City of Chicago Food Inspections dataset (`4ijn-s7e5`, 320,014 inspections, 2010-01-04 to 2026-12-16, downloaded 2026-12-17).

```
CSV (Raw) -> Parquet (year-partitioned) -> Bronze Delta -> Silver Delta -> Gold Delta
```

## Project Structure

- `conf/pipeline.yaml` — Central configuration (paths, Spark settings, compression codecs, incremental batch windows, DQ thresholds).
- `docker/` & `docker-compose.yml` — Reproducible container with Python 3.11, OpenJDK 17, PySpark 3.5.3, Delta Lake 3.2.1, and pre-cached Ivy JARs.
- `scripts/download_data.py` — Downloads the dataset via parallel SODA CSV pages (`--method soda`, default) or the v3 export endpoint (`--method export`).
- `scripts/run_all.sh` — Runs all pipeline and benchmark stages sequentially inside the container.
- `src/`
  - `common.py` — Spark session factory, timing/storage helpers, Spark UI scan metric capture, and evidence logger.
  - `schema.py` — Explicit `StructType` schema and multiline CSV reader supporting both v3 export and SODA CSV formats.
  - `01_ingest_csv_to_parquet.py` — Explicit-schema CSV load, year-partitioned Parquet conversion, and 5-codec compression benchmark (`snappy`, `gzip`, `zstd`, `lz4`, `uncompressed`).
  - `02_csv_vs_parquet.py` — Four equivalent analytical queries on CSV vs. Parquet with result equality verification, timings, and `explain("formatted")` plans.
  - `lakehouse.py` & `03_pipeline_incremental.py` — Medallion pipeline (Bronze -> Silver + parsed violations + DQ audit/quarantine -> 8 Gold tables) executed across 4 chronological batches plus an idempotent rerun of Batch 3.
  - `04_delta_operations.py` — Dedicated demonstration of Delta `APPEND`, `MERGE`, Time Travel (`versionAsOf` & `timestampAsOf`), schema evolution (`mergeSchema`), `CHECK` constraints, `RESTORE`, and `DESCRIBE HISTORY`.
  - `05_analysis.py` — Spark SQL KPIs, outcome analysis (time, risk, facility type, inspection category, ZIP), violation patterns, and charts.
  - `06_optimization.py` — Four optimization experiments (partition pruning, caching, broadcast join, Delta `OPTIMIZE` compaction) with `explain("formatted")` plans.
  - `07_make_benchmark_charts.py` — Generates summary charts for CSV vs. Parquet, compression codecs, and optimizations.
- `results/` — Captured console logs, JSON metrics, query output tables, and `explain("formatted")` plans for every stage.
- `report/` — LaTeX source (`Spark_Assignment_Report.tex`), generated figures (`figures/`), and compiled PDF (`Spark_Assignment_MohamedEmara_202201012.pdf`).

> **Note:** Raw CSV, Parquet, and Delta data directories (`data/`) are excluded via `.gitignore` per assignment requirements.

## How to Run

### 1. Start the Spark + Delta container
```bash
docker compose up -d --build
```

### 2. Download the dataset
```bash
python scripts/download_data.py --method soda --workers 32 --page 5000
```
*(Or use `--method export` for the single-stream v3 CSV export URL and update `paths.raw_csv` in `conf/pipeline.yaml`.)*

### 3. Run the full pipeline and all experiments
```bash
docker exec food-lakehouse bash scripts/run_all.sh
docker exec food-lakehouse python src/07_make_benchmark_charts.py
```

Individual stages can also be run selectively, e.g.:
```bash
docker exec food-lakehouse bash scripts/run_all.sh 05_analysis 06_optimization
```

### 4. Recompile the LaTeX report (optional)
```bash
cd report
pdflatex -output-directory=build Spark_Assignment_Report.tex
pdflatex -output-directory=build Spark_Assignment_Report.tex
```
