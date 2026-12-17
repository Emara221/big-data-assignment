"""Explicit schema for the raw CSV (column order = CSV header order).

The CSV header uses names with spaces and '#', which Delta does not accept, so the explicit
schema also renames every column to snake_case at read time (header row is skipped).
"""
from pyspark.sql.types import (DateType, DoubleType, IntegerType, StringType, StructField,
                               StructType)

RAW_HEADER = ["Inspection ID", "DBA Name", "AKA Name", "License #", "Facility Type", "Risk",
              "Address", "City", "State", "Zip", "Inspection Date", "Inspection Type", "Results",
              "Violations", "Latitude", "Longitude", "Location"]

SODA_HEADER = ["inspection_id", "dba_name", "aka_name", "license_", "facility_type", "risk",
               "address", "city", "state", "zip", "inspection_date", "inspection_type", "results",
               "violations", "latitude", "longitude", "location"]

RAW_SCHEMA = StructType([
    StructField("inspection_id", IntegerType(), True),   # Inspection ID
    StructField("dba_name", StringType(), True),         # DBA Name
    StructField("aka_name", StringType(), True),         # AKA Name
    StructField("license_no", IntegerType(), True),      # License #
    StructField("facility_type", StringType(), True),    # Facility Type
    StructField("risk", StringType(), True),             # Risk
    StructField("address", StringType(), True),          # Address
    StructField("city", StringType(), True),             # City
    StructField("state", StringType(), True),            # State
    StructField("zip", StringType(), True),              # Zip (string: keeps leading zeros / bad values)
    StructField("inspection_date", DateType(), True),    # Inspection Date
    StructField("inspection_type", StringType(), True),  # Inspection Type
    StructField("results", StringType(), True),          # Results
    StructField("violations", StringType(), True),       # Violations (' | ' separated list)
    StructField("latitude", DoubleType(), True),         # Latitude
    StructField("longitude", DoubleType(), True),        # Longitude
    StructField("location", StringType(), True),         # Location "(lat, lon)"
    StructField("_corrupt_record", StringType(), True),  # rows that do not fit the schema
])

CSV_OPTIONS = {
    "header": "true",
    "multiLine": "true",        # violation comments and location fields may contain line breaks inside quotes
    "escape": '"',
    "quote": '"',
    "dateFormat": "MM/dd/yyyy",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
}


def detect_csv_format(path: str) -> tuple[list[str], str]:
    with open(path, encoding="utf-8") as fh:
        header = [c.strip().strip('"') for c in fh.readline().strip().split(",")]
    if header == SODA_HEADER:
        return header, "yyyy-MM-dd'T'HH:mm:ss.SSS"
    return header, "MM/dd/yyyy"


def read_raw_csv(spark, path: str, multiline: bool = True):
    _header, date_fmt = detect_csv_format(path)
    opts = dict(CSV_OPTIONS)
    opts["multiLine"] = "true" if multiline else "false"
    opts["dateFormat"] = date_fmt
    return spark.read.options(**opts).schema(RAW_SCHEMA).csv(path)
