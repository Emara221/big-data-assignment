#!/usr/bin/env bash
# Run all (or selected) pipeline scripts inside the container:
#   bash scripts/run_all.sh
#   bash scripts/run_all.sh 02_csv_vs_parquet 03_pipeline_incremental ...
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
if [ "$#" -gt 0 ]; then
  SCRIPTS=("$@")
else
  SCRIPTS=(01_ingest_csv_to_parquet 02_csv_vs_parquet 03_pipeline_incremental 04_delta_operations 05_analysis 06_optimization)
fi
for s in "${SCRIPTS[@]}"; do
  echo "################ $s"
  start=$(date +%s)
  python "src/$s.py" 2>&1 | grep -v -E "WARN (NativeCodeLoader|Utils|SparkStringUtils|GarbageCollectionMetrics)" | tee "results/run_$s.log"
  echo "$s finished in $(( $(date +%s) - start ))s" | tee -a results/run_times.txt
done
