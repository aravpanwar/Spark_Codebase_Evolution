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

Run of 2026-07-11, gharc 0.1.4, 4 workers, Windows 11 laptop (12 logical
cores, 15 GB RAM) on a residential connection.

| Month | Events | Wall clock | Peak temp disk | Output size |
|---|---|---|---|---|
| 2024-01 | 6,143 | 106 min | 532 MB | 16.3 MB |
| 2024-02 | 5,498 | 109 min | 538 MB | 14.9 MB |
| 2024-03 | 7,577 | 113 min | 553 MB | 21.5 MB |
| 2024-04 | 8,831 | 130 min | 537 MB | 25.4 MB |
| 2024-05 | 7,297 | 114 min | 538 MB | 20.2 MB |
| 2024-06 | 5,122 | 104 min | 565 MB | 14.1 MB |
| Total | 40,468 | 11 h 16 min | 565 MB (max) | 112 MB |

The run streamed roughly 350 GB of compressed source (4,368 hourly files,
none missing from GHArchive) and retained none of it. Peak disk at any moment
was 565 MB of in-flight temporary files plus the filtered output, against
roughly 100 GB of intermediate disk for the original pipeline over the same
window. Raw numbers are in `results/metrics.json`, and the full comparison
printout is in `results/analysis_output.txt`.

### Comparison with the original run

Every qualitative finding reproduces:

| Metric | Original | Redo |
|---|---|---|
| Events, Jan through Jun | 40,211 | 40,468 |
| Code review share of events | 57.3% | 57.2% |
| Unique contributors | 2,384 | 2,402 |
| Core contributors (1,000+ events) | 9 | 9 |
| Share of events from the core 9 | 52.8% | 52.8% |
| Top contributor | dongjoon-hyun, 5,256 | dongjoon-hyun, 5,256 |

The redo found 257 more events than the original (0.6 percent). The deltas
are informative rather than embarrassing: every one of the ten event types
counts slightly higher in the redo, the redo downloaded every published hour
of the window, and the gap concentrates in June (+226) and April (+135).
That pattern is consistent with the original wget loop silently skipping
hours that failed to download (it printed "not found, skipping" and moved
on), so the redo is most likely the more complete dataset. May runs 121
events the other way, so hour-boundary delivery effects contribute too; the
original raw data was deleted after filtering, which is itself a limitation
of the delete-as-you-go approach, so exact attribution is not possible.

![Redo summary figure](results/comprehensive_analysis_redo.png)
