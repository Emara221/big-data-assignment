"""Download the Chicago Food Inspections dataset.

Two methods:
  export  (default in the assignment) -- single request to the v3 export endpoint.
  soda    -- the same dataset through the Socrata SODA API, fetched in parallel pages ordered by
             inspection_id and concatenated into one CSV. Used because the export endpoint streams
             at ~16 KB/s per connection (about 5 hours for ~300 MB).

Usage:  python scripts/download_data.py [--method soda|export] [--workers 24]
"""
import argparse
import concurrent.futures as cf
import json
import os
import time
import urllib.request
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(ROOT, "data", "raw")
EXPORT_URL = "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
SODA = "https://data.cityofchicago.org/resource/4ijn-s7e5"


def fetch(url, retries=5):
    for i in range(retries):
        try:
            with urllib.request.urlopen(url, timeout=600) as r:
                return r.read()
        except Exception as exc:  # noqa: BLE001
            print(f"  retry {i + 1} for {url[-60:]}: {exc}", flush=True)
            time.sleep(5 * (i + 1))
    raise RuntimeError(f"failed: {url}")


def soda(workers: int, page: int) -> str:
    total = int(json.loads(fetch(f"{SODA}.json?$select=count(*)"))[0]["count"])
    pages = list(range(0, total, page))
    print(f"rows reported by API: {total:,}; {len(pages)} pages of {page}", flush=True)
    os.makedirs(os.path.join(RAW, "pages"), exist_ok=True)

    def get(offset):
        out = os.path.join(RAW, "pages", f"p{offset:07d}.csv")
        if os.path.exists(out) and os.path.getsize(out) > 0:
            return offset
        data = fetch(f"{SODA}.csv?$order=inspection_id&$limit={page}&$offset={offset}")
        with open(out + ".tmp", "wb") as fh:
            fh.write(data)
        os.replace(out + ".tmp", out)
        print(f"  page offset={offset:>7} {len(data) / 1e6:6.1f} MB", flush=True)
        return offset

    t = time.time()
    with cf.ThreadPoolExecutor(workers) as ex:
        list(ex.map(get, pages))

    target = os.path.join(RAW, "food_inspections_soda.csv")
    with open(target, "wb") as out:
        for i, off in enumerate(pages):
            with open(os.path.join(RAW, "pages", f"p{off:07d}.csv"), "rb") as fh:
                header = fh.readline()
                if i == 0:
                    out.write(header)
                out.write(fh.read())
    meta = {"method": "soda", "rows_reported": total, "pages": len(pages), "page_size": page,
            "downloaded_at": datetime.now().isoformat(timespec="seconds"),
            "seconds": round(time.time() - t, 1), "bytes": os.path.getsize(target),
            "url": f"{SODA}.csv?$order=inspection_id&$limit={page}&$offset=<n>"}
    with open(os.path.join(RAW, "download_meta.json"), "w") as fh:
        json.dump(meta, fh, indent=2)
    print(meta)
    return target


def export() -> str:
    target = os.path.join(RAW, "food_inspections.csv")
    t = time.time()
    urllib.request.urlretrieve(EXPORT_URL, target)
    print({"method": "export", "seconds": round(time.time() - t), "bytes": os.path.getsize(target)})
    return target


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--method", choices=["soda", "export"], default="soda")
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--page", type=int, default=5000)
    a = ap.parse_args()
    os.makedirs(RAW, exist_ok=True)
    soda(a.workers, a.page) if a.method == "soda" else export()
