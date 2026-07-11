"""Redo the six-month data pull with gharc instead of the wget pipeline.

Downloads all apache/spark events for January through June 2024, one Parquet
file per month, and records wall clock, event counts, output sizes, and peak
temporary disk usage to results/metrics.json as it goes.

Each month is downloaded to JSONL first so an interrupted month resumes from
its gharc state file, then converted to Parquet. Months whose Parquet already
exists are skipped, so rerunning this script continues where it left off.

Usage:
    python download.py            # full six-month window
    python download.py --smoke    # six-hour sanity check of the same pipeline
"""
import argparse
import glob
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from importlib.metadata import version

import pyarrow.parquet as pq

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
RESULTS_DIR = os.path.join(BASE_DIR, "results")
METRICS_PATH = os.path.join(RESULTS_DIR, "metrics.json")

REPO_FILTER = "apache/spark"

MONTHS = [
    ("2024_01", "2024-01-01", "2024-02-01"),
    ("2024_02", "2024-02-01", "2024-03-01"),
    ("2024_03", "2024-03-01", "2024-04-01"),
    ("2024_04", "2024-04-01", "2024-05-01"),
    ("2024_05", "2024-05-01", "2024-06-01"),
    ("2024_06", "2024-06-01", "2024-07-01"),
]

SMOKE = [("smoke", "2024-01-01-00", "2024-01-01-06")]


class TempDiskSampler(threading.Thread):
    """Tracks the peak combined size of gharc's temporary downloads.

    gharc downloads each hour to a .json.gz file in the system temp directory
    and deletes it after filtering, so sampling that directory shows how much
    disk the run actually holds at once.
    """

    def __init__(self, interval=0.5):
        super().__init__(daemon=True)
        self.interval = interval
        self.peak_bytes = 0
        self._stop = threading.Event()

    def run(self):
        pattern = os.path.join(tempfile.gettempdir(), "*.json.gz")
        while not self._stop.is_set():
            total = 0
            for path in glob.glob(pattern):
                try:
                    total += os.path.getsize(path)
                except OSError:
                    pass
            if total > self.peak_bytes:
                self.peak_bytes = total
            time.sleep(self.interval)

    def stop(self):
        self._stop.set()


def load_metrics():
    if os.path.exists(METRICS_PATH):
        with open(METRICS_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"gharc_version": version("gharc"), "months": {}}


def save_metrics(metrics):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    tmp = METRICS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)
    os.replace(tmp, METRICS_PATH)


def gharc(*args):
    cmd = [sys.executable, "-m", "gharc.cli"] + list(args)
    subprocess.run(cmd, check=True)


def run_window(label, start, end, workers, sampler, metrics):
    parquet = os.path.join(DATA_DIR, f"gharchive_{label}.parquet")
    jsonl = os.path.join(DATA_DIR, f"gharchive_{label}.jsonl")

    if os.path.exists(parquet):
        print(f"Skipping {label}: {parquet} already exists")
        return

    print(f"\n=== {label}: {start} to {end} ===")
    sampler.peak_bytes = 0
    t0 = time.time()

    gharc("download", "--start", start, "--end", end,
          "--repos", REPO_FILTER, "--output", jsonl,
          "--workers", str(workers))
    gharc("convert", jsonl, parquet)
    os.remove(jsonl)

    elapsed = time.time() - t0
    rows = pq.ParquetFile(parquet).metadata.num_rows
    size = os.path.getsize(parquet)

    metrics["months"][label] = {
        "start": start,
        "end": end,
        "events": rows,
        "parquet_bytes": size,
        "wall_clock_seconds": round(elapsed, 1),
        "peak_temp_disk_bytes": sampler.peak_bytes,
        "workers": workers,
    }
    save_metrics(metrics)
    print(f"{label}: {rows:,} events, {size:,} bytes, "
          f"{elapsed:.0f}s, peak temp disk {sampler.peak_bytes / 1e6:.0f} MB")


def main():
    parser = argparse.ArgumentParser(description="Six-month gharc redo download.")
    parser.add_argument("--smoke", action="store_true",
                        help="Run a six-hour window instead of the full six months")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()

    os.makedirs(DATA_DIR, exist_ok=True)
    windows = SMOKE if args.smoke else MONTHS
    metrics = load_metrics()

    sampler = TempDiskSampler()
    sampler.start()
    t0 = time.time()
    try:
        for label, start, end in windows:
            run_window(label, start, end, args.workers, sampler, metrics)
    except subprocess.CalledProcessError as exc:
        print(f"\nA gharc invocation failed (exit {exc.returncode}). "
              f"Rerun this script to resume from the last completed month.")
        sys.exit(1)
    finally:
        sampler.stop()

    total = time.time() - t0
    done = [m for m in metrics["months"].values()]
    print(f"\nAll windows complete in this run: {total:.0f}s wall clock")
    print(f"Total events across recorded windows: "
          f"{sum(m['events'] for m in done):,}")
    print(f"Metrics written to {METRICS_PATH}")


if __name__ == "__main__":
    main()
