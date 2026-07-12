# Legacy scripts

Earlier iterations of the download and analysis scripts, kept because they
show how the project evolved. Nothing in this folder is part of the final
pipeline; the scripts at the repository root are the ones that produced the
published results.

Rough chronology:

- `filter_spark_events.py`, `extract_spark_events.py`, `filter_and_delete.py`:
  first attempts at filtering raw GHArchive hours down to apache/spark events.
- `download_and_filter_apr_may.sh`, `download_and_filter_apr_may_reliable.sh`:
  one-off download scripts for specific months before the loop was
  generalized into `download_and_filter.sh`.
- `spark_evolution_analysis.py`, `spark_evolution_analysis_fixed.py`,
  `spark_evolution_final.py`, `spark_analysis_v2.py`,
  `filtered_spark_analysis.py`: successive versions of the analysis that
  ended up as `spark_6month_analysis.py`.
