# Spark Codebase Evolution

A six-month analysis of Apache Spark's GitHub activity (January through June
2024), built on [GHArchive](https://www.gharchive.org/) data. This started as
a 10-mark Big Data Analytics mini-project in my 7th semester and is kept
public as a record: the storage pain it caused is what led me to build
[gharc](https://github.com/aravpanwar/gharc), a stream-and-filter tool for
pulling slices of the GitHub Archive without holding raw months on disk.

## How the pipeline works

Three stages, run month by month:

1. `download_and_filter.sh YEAR START_MONTH END_MONTH` downloads every hourly
   GHArchive file for a month with wget.
2. `filter_spark_events_v3.py` (PySpark) filters the month down to
   `apache/spark` events, then the script deletes the raw files before moving
   to the next month.
3. `spark_6month_analysis.py` loads the six filtered directories and produces
   the contributor, event-type, and temporal analyses plus the summary figure.

The catch is stage 1: a whole month of raw GHArchive has to sit on disk
before filtering shrinks it, roughly 45 to 60 GB per month, and the laptop
this ran on had about 100 GB free. That meant babysitting the pipeline one
month at a time. gharc exists so nobody has to do this again: it filters
during the download and keeps peak disk to a few hundred MB regardless of the
window length.

## Findings (January to June 2024)

About 40,200 apache/spark events after the window fix described below.

- 2,384 unique accounts were active, but the work is heavily concentrated:
  9 core contributors (1,000+ events each) produced 21,261 events, more than
  half of all activity. The most active, dongjoon-hyun, accounts for 5,256
  events alone.
- Code review dominates the project: PullRequestReviewEvent and
  PullRequestReviewCommentEvent together are 23,044 events, 57.3% of
  everything that happened.
- Direct pushes are rare and gated: only 24 unique accounts pushed directly,
  against 283 accounts opening pull requests. Spark's workflow is thoroughly
  review-first.
- Monthly contributor counts stayed stable between 442 and 526, with events
  peaking in April (8,696) and dipping in June (4,896).
- Community interest is much wider than contribution: 1,521 distinct accounts
  starred and 592 forked during the window, most of them appearing in no
  other event type.

![Summary figure: contributor growth, event categories, contributor tiers, and weekly activity](figures/comprehensive_analysis.png)

## The 7th month bleed-over

The original run used an inclusive end bound when looping over months, which
pulled a sliver of July 2024 into the data. You can see it in the run
screenshots below: a 2024-07 row with 26 events, and one contributor showing
7 active months in a 6-month study. The fix (commit "Fix: 7th month bleed
over") filters `created_at < 2024-07-01` in the analysis. This bug also
shaped gharc's design: its date windows are end-exclusive by construction, so
this class of mistake cannot happen there.

## Run output

Screenshots from the original analysis runs, in pipeline order.

Data loading

<img width="926" height="358" alt="Data loading phase output" src="https://github.com/user-attachments/assets/9b546c1d-a021-4083-a9f1-fd6f1ffca4d8" />

Data combination and final processing

<img width="926" height="267" alt="Data combination phase output" src="https://github.com/user-attachments/assets/1268a171-be4c-4cae-8178-bcbd1fc2ddbe" />

Monthly contributor metrics (note the 2024-07 bleed-over row)

<img width="731" height="378" alt="Monthly contributor metrics table" src="https://github.com/user-attachments/assets/21a151a7-af26-4585-9a88-c0f0b972ad31" />

Event type distribution

<img width="646" height="623" alt="Event type distribution table" src="https://github.com/user-attachments/assets/021b81b8-5033-4e78-b290-e9c4c6535a04" />

Contributor tiers and top contributors

<img width="935" height="622" alt="Contributor tier analysis" src="https://github.com/user-attachments/assets/c4b974f8-8500-4d2b-b0ae-67dd8f393018" />

Temporal patterns

<img width="667" height="379" alt="Temporal patterns output" src="https://github.com/user-attachments/assets/69f4e905-caaf-4c3e-9856-0c6d0599fbcb" />

Executive summary

<img width="699" height="456" alt="Executive summary output" src="https://github.com/user-attachments/assets/deab979a-7359-4dbb-913c-26deadbd6d90" />

## Running it yourself

Fair warning: this repo is a record of a class project, not a maintained
tool. Paths in `download_and_filter.sh` are hardcoded to the machine it ran
on, and `spark_6month_analysis.py` expects the six filtered directories named
at the top of the script. If you want to pull your own GHArchive slice, use
[gharc](https://github.com/aravpanwar/gharc) instead.

That said, to reproduce the original setup you need Linux or WSL, wget,
Python 3 with a venv, and about 60 GB of free disk per month processed:

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
./download_and_filter.sh 2024 01 06   # edit RAW_DIR first
python3 spark_6month_analysis.py
```

## Repository layout

- `download_and_filter.sh`, `filter_spark_events_v3.py`: the pipeline that
  produced the data
- `spark_6month_analysis.py`: the analysis behind the figures above
- `figures/`: the final summary figure
- `legacy/`: earlier iterations of the scripts, kept for provenance
  (see `legacy/README.md`)

## The gharc redo

A rerun of this exact window with pinned gharc 0.1.4 lives in [redo/](redo/),
with the same aggregations ported to pandas and an automatic comparison
against the numbers published above. The rerun completed in 11 h 16 min on
the same class of laptop, streamed roughly 350 GB of source while never
holding more than 565 MB of temporary files on disk (the original pipeline
peaked near 100 GB), and reproduced every finding. It also recovered 257
more events than the original, most likely hours the original wget loop
silently skipped. Details and the full comparison table are in
[redo/README.md](redo/README.md).

## License

MIT, see [LICENSE](LICENSE).
