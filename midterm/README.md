# Midterm material (superseded by the final results)

This folder holds what the midterm report was based on, kept only so its numbers can be traced.

| Path | What it is |
|---|---|
| `Group11_Midterm_Progress_Report.pdf` | The midterm progress report. |
| `results/matrix_results.csv`, `merged_results.csv`, `outer_results.csv` | File-replay pilot runs: 2-3 seeds, laptop, Spark reading a watched folder (no Kafka). The midterm figures (lateness 15.8% at 5 min, burst-only 7.2%, compounding +2.0 points with pooled p = 0.07) come from `merged_results.csv`. |
| `scripts/run_matrix*.sh`, `run_skew_cost.sh` | The sweeps that produced those files. Run from anywhere; each script `cd`s to the repo root and uses `run_sweep.sh` (file replay is its default source). |

**Do not quote these numbers as final results.** The final report and slides use `results/new_*_results.csv` (Kafka on SeaWulf, 10 seeds, 858 recorded runs). Differences, and why we think they arise, are in Section 8 (R6) of `report/Group11_Final_Report.pdf`. The pilot's pooled p-value reuses the same seeds at every watermark and is withdrawn.
