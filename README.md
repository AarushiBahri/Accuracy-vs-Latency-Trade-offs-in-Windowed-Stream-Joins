# Accuracy-vs-Latency Trade-offs in Windowed Stream Joins Under Combined Real-World Imperfections

AMS 560 (Big Data Systems, Algorithms and Networks), Group 11, Stony Brook University, Fall 2026.
Final report: `report/Group11_Final_Report.pdf`. This repository is its source code and data. Midterm material: `midterm/`.

We measure how join completeness and latency degrade in Spark Structured Streaming when late arrivals, bursts and key skew occur alone and together, on real NYC Yellow Taxi data replayed through Kafka, scored against exact ground truth.

## 1. Repository and frozen version

| Item | Value |
|---|---|
| Repository URL | https://github.com/AarushiBahri/Accuracy-vs-Latency-Trade-offs-in-Windowed-Stream-Joins |
| Frozen version | `final-report` at commit `<paste hash>` |
| Access | Public |
| Results frozen in | `results/new_*_results.csv` (858 runs, 18,377,232 trips) |
"The tag final-report points to the commit that adds this row. The hash above is its parent."

Everything in the report was produced by the code at the frozen tag. Create it with `git tag final-report && git push origin final-report` after the last commit.

## 2. Architecture and execution path

```
NYC TLC parquet -> data/generate_taxi_streams.py   (pickup + fare events, stressors, ground truth)
                -> data/kafka_replay.py             (publish at scheduled arrival time, 60x speed)
                -> Kafka topics (pickups, fares)    (data/kafka_topics.py, scripts/kafka_start.sh)
                -> spark/streaming_join.py          (withWatermark on both streams + windowed join)
                -> analysis/score_run.py            (compare with ground truth -> one CSV row per run)
```

- **One run end-to-end:** `run_sweep.sh` (generate, start Spark, replay, drain, score).
- **Many runs on SeaWulf:** `slurm/make_experiments.py` writes the run lists; `slurm/run_array.slurm` runs one line per array task with its own Kafka broker; `slurm/feeder.sh` keeps the queue under the 100-job limit; `slurm/run_scale.slurm` builds a multi-node Spark standalone cluster (1 head + N workers) for the scale study.
- **Join semantics** (`spark/streaming_join.py`, `build_join`): key equality plus `pickup_time <= fare_time <= pickup_time + window`; `--join-type inner|leftOuter`; `--join-key trip_id|zone`; `--watermark-policy min|max` sets `spark.sql.streaming.multipleWatermarkPolicy`; trigger 3 s.
- **Stressors** (generator; they change arrival time only, never event time): lateness (50% of fares, Exp mean 600 s), burst (outage over 30% of the span, flushed within 300 s), skew (top-5 zones x4, x5 in scale runs), disjoint control (`--disjoint-stressors`).
- **Metrics:** loss = missed true matches; match latency = emit time minus later of the two arrivals; unmatched latency (left outer) = emit minus pickup arrival.

**Midterm pilot (superseded):** everything from the midterm report is kept separately in `midterm/` (`midterm/results/{matrix,merged,outer}_results.csv`, the scripts that produced them in `midterm/scripts/`, and `midterm/Group11_Midterm_Progress_Report.pdf`). These are file-replay pilot runs (seeds 1-3, laptop); see `midterm/README.md`. **The final report, slides and every table here use `results/new_*_results.csv` only** (Kafka on SeaWulf, 10 seeds). Report Section 8 (R6) compares the two sets.

## 3. Environment and dependencies

Tested on SeaWulf (Stony Brook) with Python 3.11 and Java 21 (Temurin).

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt      # pyspark 4.3.0, confluent-kafka 2.16.1, pandas, numpy, scipy, pyarrow
pip install matplotlib               # only for analysis/make_figures.py
# Java 21 on PATH (slurm/env.sh expects tools/jdk), then, on a machine with internet:
bash scripts/setup_kafka.sh          # downloads Kafka 4.1.0 into tools/ and Spark's Kafka connector jars into jars/
```

Data: download `yellow_tripdata_2026-01.parquet` from the NYC TLC trip-record page into `data/raw/` (not stored in the repo). Compute nodes are usually offline, so run `setup_kafka.sh` on a login node.

Hardware used: SeaWulf 40-core nodes (two 20-core Intel Xeon Gold 6148 at 2.4 GHz, 192 GB RAM, FDR InfiniBand). Single-node runs (642 array tasks incl. a 2-task setup test): `short-40core-shared`, 8 CPUs, 32 GB, 8 GB driver, private Kafka broker per task. Left-outer latency runs (120): exclusive `short-40core` nodes. Scale runs: exclusive nodes (`short-40core`; one 4-hour catch-up job on `long-40core`), 1 head node + 1, 2 or 4 workers, worker 96 GB, executor 80 GB, driver 32 GB. Partition counts are as reported by the run's author (`sacct`), consistent with the job scripts.

## 4. Reproduction procedure

**A. Regenerate every table and figure from the recorded results (no cluster needed, about 1 minute):**

```bash
python analysis/compounding_stats.py      # per-watermark interaction table -> out/compounding_table.csv
python analysis/make_figures.py           # out/fig_*.pdf and out/tab_*.tex used by the report
python analysis/watermark_sim.py          # offline watermark model (about 40 s), run from the repo root
```

| Report item | Produced by |
|---|---|
| Fig. 1 architecture | `make_figures.py` -> `out/fig_architecture.pdf` |
| Table 2, Fig. 2 (compounding, disjoint control) | `make_figures.py`, `compounding_stats.py` |
| Table 3 (policy) | `make_figures.py` -> `out/tab_policy.tex` |
| Join-window numbers | `out/window_table.csv` |
| Fig. 3 (latency trade-off) | `make_figures.py` -> `out/fig_tradeoff.pdf`, `out/tradeoff_data.csv` |
| Table 4 (scale) | `make_figures.py` -> `out/tab_scale.tex` |
| Offline-model numbers in Sec. 8 | `watermark_sim.py` |

**B. Re-run the experiments (SeaWulf or any SLURM cluster; hours of compute):**

```bash
python slurm/make_experiments.py                     # writes experiments/{main,disjoint,policy,window,outer,scale}.txt
mkdir -p logs/slurm
sbatch --array=1-$(wc -l < experiments/main.txt)%20 slurm/run_array.slurm experiments/main.txt
sbatch --nodes=3 slurm/run_scale.slurm experiments/scale.txt     # 2 executor nodes; --nodes=2 / 5 for 1 / 4
python analysis/merge_results.py results/array/main -o results/new_main_results.csv
```

Single local run: `./run_sweep.sh --condition lateness+burst --watermark "10 minutes" --join-window "2 hours" --seed 101 --num-trips 3000 --span-hours 1 --lateness-fraction 0.5 --lateness-scale 600 --burst-fraction 0.3 --burst-window 300 --source kafka --kafka-bootstrap "$BOOT"` (start a broker first with `scripts/kafka_start.sh`).

Seeds: 101-110 (main, disjoint, policy, window, outer), 201-203 (scale). Each seed fixes the generated data, so a re-run reproduces the inputs exactly; Spark timing, and therefore loss at the margin, can differ between runs.

## 5. Verification and ownership

**What was checked**
- Every number in the report is recomputed from `results/` by the scripts above; row counts: main 350, disjoint 50, policy 90, window 150, outer 120, scale 98 = 858.
- Statistics are per-watermark over 10 seeds. An earlier pooled test (`analysis/pooled_interaction.py`) reuses the same seeds at every watermark and is **not** valid; it is kept only for history.

**Known gaps and negative results (also in the report)**
- Positive lateness+burst compounding (+3.6 points on average) is consistent with delay stacking on the same fare; the disjoint control is **negative** (-2.0 on average) and its Spark-side cause is **unconfirmed**. The cluster test that would settle it (disjoint control under `--watermark-policy max`, 50 runs) was not run.
- `analysis/watermark_sim.py` supports the explanation only partly: it over-predicts burst-only loss (13.0% vs 2.9% measured at 5 min).
- The adaptive watermark controller was **not implemented**.
- Zone-keyed join "loss" at 10-30x load is measured when the run ends; it appears to be backlog, not dropped data.
- One scale run is missing (98 of 99): zone join, 30x, 1 executor node (2 of 3 seeds). `sacct` shows 8 completed `swj-scale` jobs; 6 contributed the 98 rows, and two later ones (2425669, 2425670, Nov 15) completed with no rows in the CSV. `TODO: check their logs; push logs/sacct_jobs.txt`. Earlier team documents quoting 859 runs, 766 jobs, or p < 0.0001 are superseded.

**Ownership** (as stated by the team; two items corrected to match the results files)

| Member | Contribution |
|---|---|
| Aarushi Bahri | Core pipeline and pilot: co-designed the experiment design (stressor conditions, watermark grid, metrics) that the final runs reused; file-replay harness (midterm pilot only), Spark windowed join with separate watermark and join-window parameters, ground-truth scoring (loss, match latency, state size, per-batch logs), pilot experiments including left-outer latency. **Final phase:** reviewed the Kafka/SeaWulf results against the CSVs, wrote the per-watermark compounding statistics (`analysis/compounding_stats.py`), the figure/table scripts (`analysis/make_figures.py`), the offline watermark model (`analysis/watermark_sim.py`), the number audit, the final report (PDF), this README, and the final presentation. |
| Siddhi Wanzkhade | Kafka ingestion (per-run producer, fresh topics, arrival timestamps); SeaWulf port (broker per SLURM job, offline connector setup, job arrays, feeder script for the 100-job limit); multi-node Spark clusters (1 master, 1-4 workers); ran the main experiments: the full set at 10 seeds on the cluster (858 recorded runs, 18,377,232 trips) with a drain check so unread records are not counted as loss. |
| Urvil Naik | NYC taxi stream generator (pickup and fare events with shared `trip_id` ground truth); lateness, burst and skew stressors (arrival time only); join-window sweep (15 min to 2 h): a 1-hour window is enough at a 20-minute watermark. |
| Aniket Pravin Kumar | Analysis scripts merging all sweeps and computing the compounding metric L(AB) - L(A) - L(B) per seed and watermark; significance tests (t-test, Wilcoxon, bootstrap CI; the pooled version was superseded by the per-watermark tests); sensitivity ranking (lateness about 4.8x more damaging than burst per minute of watermark tightening); min vs max watermark policy (burst-only loss 2.9% vs 19.1% at 5 min). |
| Vidisha Deshpande | Disjoint-control design (no fare hit by both stressors): the excess loss reverses to -2.0 points on average (vs +3.6 in the default generator), which shows the positive excess is not a Spark-level interaction; the cause of the negative residual is unconfirmed. Load-scaling method (overlaying 1, 5, 10 or 30 days onto one timeline). Analysis of batch time and state size across 1-4 workers: the trip-id join is flat to 30 overlaid days, and the zone-keyed join falls behind at every cluster size. |

Data: NYC TLC Yellow Taxi trip records (January 2026), public. No personal data beyond what TLC publishes.
