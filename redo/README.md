# The gharc redo

A rerun of the six-month apache/spark study (January through June 2024) using
[gharc](https://github.com/aravpanwar/gharc) pinned to a released version,
instead of the original download-a-month-then-filter pipeline.

The point is a like-for-like comparison: the original pipeline needed a whole
month of raw GHArchive on disk (45 to 60 GB) before filtering could shrink it,
and peaked near 100 GB across the project. gharc filters during the download,
so the same window should complete with peak disk in the hundreds of MB.

## How to run

```bash
python -m venv venv
venv/Scripts/activate        # source venv/bin/activate on Linux or macOS
pip install -r redo/requirements.txt
python redo/download.py      # the full six-month pull
python redo/analysis.py      # tables, comparison, and the summary figure
```

`download.py --smoke` runs the same pipeline over a six-hour window first if
you want to check your setup before committing to the full run.

## What to expect

- The full run streams roughly 350 GB of compressed source from GHArchive
  over 4,368 hourly files. On a residential connection at 4 workers this is
  on the order of 12 to 16 hours of wall clock. The transfer is the cost;
  disk is not.
- Peak temporary disk is sampled during the run and recorded per month in
  `results/metrics.json`, alongside wall clock, event counts, and output
  sizes.
- Interrupting the run is fine. Months already converted to Parquet are
  skipped on rerun, and a partially downloaded month resumes from gharc's
  state file.

## Differences from the original, stated up front

- The analysis is pandas instead of PySpark. The original needed Spark
  because raw months were tens of GB; the gharc output is a few tens of
  thousands of rows, which pandas handles trivially. The aggregations are
  the same.
- Counts are compared against the published numbers of the original run,
  with two known sources of small deltas: the original's totals were
  computed before the bleed-over fix and include 26 stray July events, and
  GHArchive files events by delivery hour while the analysis windows by
  `created_at`, so a handful of events near month boundaries can move.
- The contributor tier panel in the figure is drawn as paired share bars
  (share of people versus share of events) instead of the original pie,
  because the pie hid the headline finding: the Core slice was too small to
  see even though it carries half the events.

## Results

To be filled in after the run completes: the comparison table from
`analysis.py`, the metrics from `results/metrics.json`, and the disk and
wall-clock numbers against the original pipeline.
