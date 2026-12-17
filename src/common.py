"""Shared helpers: config, Spark session, timing, sizes, evidence output."""
from __future__ import annotations

import json
import os
import shutil
import statistics
import sys
import time
import urllib.request
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- config
def load_config() -> dict:
    with open(ROOT / "conf" / "pipeline.yaml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


CFG = load_config()


def p(key: str) -> str:
    """Absolute path for a key under `paths`."""
    return str(ROOT / CFG["paths"][key])


def delta_path(table: str) -> str:
    return str(ROOT / CFG["paths"]["delta"] / table)


# --------------------------------------------------------------------------- spark
def get_spark(app_suffix: str = ""):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    sc = CFG["spark"]
    builder = (
        SparkSession.builder.appName(f"{sc['app_name']}{'-' + app_suffix if app_suffix else ''}")
        .master(sc["master"])
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", sc["driver_memory"]))
        .config("spark.sql.shuffle.partitions", sc["shuffle_partitions"])
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "America/Chicago")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.ui.retainedExecutions", "2000")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --------------------------------------------------------------------------- evidence output
class Evidence:
    """Collects console output, metrics and plans for one script under results/<name>/."""

    def __init__(self, name: str):
        self.name = name
        self.dir = ROOT / CFG["paths"]["results"] / name
        self.dir.mkdir(parents=True, exist_ok=True)
        (self.dir / "plans").mkdir(exist_ok=True)
        self.metrics: dict = {}
        self._log = open(self.dir / "console.log", "w", encoding="utf-8")
        self.log(f"# {name} -- started {datetime.now().isoformat(timespec='seconds')}")

    def log(self, *parts) -> None:
        text = " ".join(str(x) for x in parts)
        print(text, flush=True)
        self._log.write(text + "\n")
        self._log.flush()

    def section(self, title: str) -> None:
        self.log("\n" + "=" * 100 + f"\n== {title}\n" + "=" * 100)

    def show(self, df, n: int = 20, truncate: int = 0, title: str | None = None) -> str:
        if title:
            self.log(f"\n-- {title}")
        text = df._jdf.showString(n, truncate, False)
        self.log(text.rstrip("\n"))
        return text

    def save_text(self, rel: str, content: str) -> Path:
        path = self.dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def save_df(self, rel: str, df, n: int = 1000) -> None:
        """Save a (small) dataframe as CSV + pretty text for the report."""
        pdf = df.limit(n).toPandas()
        pdf.to_csv(self.dir / f"{rel}.csv", index=False)
        self.save_text(f"{rel}.txt", df._jdf.showString(n, 0, False))

    def plan(self, name: str, df, mode: str = "formatted") -> str:
        text = explain_string(df, mode)
        self.save_text(f"plans/{name}.txt", text)
        self.log(f"[plan saved] plans/{name}.txt")
        return text

    def put(self, key: str, value) -> None:
        self.metrics[key] = value
        self.flush()

    def flush(self) -> None:
        (self.dir / "metrics.json").write_text(json.dumps(self.metrics, indent=2, default=str), encoding="utf-8")

    def close(self) -> None:
        self.log(f"# {self.name} -- finished {datetime.now().isoformat(timespec='seconds')}")
        self.flush()
        self._log.close()


def explain_string(df, mode: str = "formatted") -> str:
    jvm = df.sparkSession._jvm
    return jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mode)


# --------------------------------------------------------------------------- timing
@contextmanager
def stopwatch():
    t = {"start": time.perf_counter()}
    yield t
    t["seconds"] = time.perf_counter() - t["start"]


def time_action(fn, warmup: int | None = None, runs: int | None = None) -> dict:
    """Run fn() warmup+runs times; return timing stats in seconds (median is the headline)."""
    warmup = CFG["benchmark"]["warmup_runs"] if warmup is None else warmup
    runs = CFG["benchmark"]["timed_runs"] if runs is None else runs
    first = None
    for i in range(warmup):
        s = time.perf_counter()
        fn()
        if i == 0:
            first = time.perf_counter() - s
    times = []
    for _ in range(runs):
        s = time.perf_counter()
        fn()
        times.append(time.perf_counter() - s)
    return {
        "first_run_s": round(first, 3) if first is not None else None,
        "runs_s": [round(t, 3) for t in times],
        "median_s": round(statistics.median(times), 3),
        "min_s": round(min(times), 3),
        "max_s": round(max(times), 3),
    }


# --------------------------------------------------------------------------- storage
def dir_size(path: str, data_only: bool = True) -> dict:
    """Total bytes + file count. data_only skips _delta_log, _SUCCESS and .crc files."""
    total, files = 0, 0
    for dirpath, _dirs, fnames in os.walk(path):
        if data_only and "_delta_log" in dirpath:
            continue
        for f in fnames:
            if data_only and (f.startswith("_") or f.startswith(".") or f.endswith(".crc")):
                continue
            total += os.path.getsize(os.path.join(dirpath, f))
            files += 1
    return {"bytes": total, "mb": round(total / 1024 / 1024, 2), "files": files}


def rm(path: str) -> None:
    shutil.rmtree(path, ignore_errors=True)


# --------------------------------------------------------------------------- spark UI metrics
def last_scan_metrics(spark) -> list[dict]:
    """Read the most recent SQL execution from the Spark UI REST API and return its scan-node
    metrics (files read, bytes read, rows output, partitions read...)."""
    try:
        app_id = spark.sparkContext.applicationId
        port = spark.sparkContext.uiWebUrl.rsplit(":", 1)[1]
        url = f"http://localhost:{port}/api/v1/applications/{app_id}/sql?details=true&offset=0&length=100000"
        with urllib.request.urlopen(url, timeout=10) as r:
            execs = json.loads(r.read())
        if not execs:
            return []
        last = max(execs, key=lambda e: e["id"])
        out = []
        for node in last.get("nodes", []):
            name = node.get("nodeName", "")
            if name.startswith("Scan") or "InMemoryTableScan" in name:
                out.append({"node": name.strip(),
                            **{m["name"]: m["value"] for m in node.get("metrics", [])}})
        return out
    except Exception as exc:  # pragma: no cover - evidence only
        return [{"error": repr(exc)}]


def banner(msg: str) -> None:
    print("\n" + "#" * 100 + f"\n# {msg}\n" + "#" * 100, file=sys.stderr, flush=True)
