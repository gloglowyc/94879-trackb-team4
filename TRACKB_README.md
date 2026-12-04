# 94-879 Track B — Team 4

Zhiheng Pan · Han Yang · Bohan Zhou · Yichen Wang — Fall 2026 Mini 2

This repository is the course-supplied Track B starter kit plus our changes for the three operational challenges. The first commit (`unmodified starter kit`) is the kit exactly as supplied; every later commit is ours, so `git log` and `git diff <first-commit> HEAD` show exactly what we changed.

## Results at a glance

| Challenge | Root cause | Our response | Validated outcome |
| --- | --- | --- | --- |
| B1 Falling Behind | Every Parquet flush re-reads and rewrites the whole file, so flush cost grows with accumulated history (222 ms per 25-row flush at 1M rows; 95.6% of featurizer time) | Append-only persistence: each flush writes only its new rows to a part file | Same workload, rate and history: peak lag 10,947 → 2,030 msgs; drain after replay 81.6 s → 1.7 s |
| B2 Green but Broken | `MODEL_PATH` points to a missing file; the service starts anyway and `/health` only proves the process answers HTTP | Restore config; add `/ready` (model loaded + smoke prediction); container healthcheck calls `/ready` | Broken config now shows `unhealthy` and `/ready` 503 with the reason; fixed config `healthy`, `/score` 200 |
| B3 Healthy but Wrong? | Only `spread_normalized` drifted, and every row is exactly 4.000× the reference while prices and timestamps are identical: a likely data/scaling defect | Alert, quarantine the feature, investigate upstream; no retraining without matured labels | Per-feature K-S p ≈ 0 for spread only; Evidently's dataset headline reported "NOT detected" |

## What we changed

| File | Change |
| --- | --- |
| `scoring/score_service.py` | B2: new `GET /ready` readiness endpoint (model loaded + fixed smoke input scores in [0, 1]); `/health` unchanged as liveness |
| `docker/compose.yaml` | B2: scorer healthcheck calls `/ready` instead of `/health` |
| `features/featurizer.py` | B1: `--parquet_mode {rewrite, parts, off}` (default `rewrite` = original behaviour; `parts` = our fix; `off` = diagnostic only) and `--metrics_csv` per-flush timing |
| `scripts/b1_run.sh` | B1: one reproducible run from a clean broker (recreate broker, optional history seed, featurizer, lag sampler, replay, drain) |
| `scripts/b1_lag_sampler.py` | B1: samples `kafka-consumer-groups --describe` (CURRENT-OFFSET, LOG-END-OFFSET, LAG) every ~2 s |
| `scripts/b1_seed_history.py` | B1: seeds `features.parquet` with N rows of earlier history, placed strictly before the workload |
| `scripts/b1_plot.py` | B1: lag-over-time and flush-cost plots plus `summary.txt` |
| `scripts/b1_predict.py` | B1: predicts lag growth from flush timing (266 msg/s) and compares it with the measured slope (274 msg/s) |
| `scripts/b3_compare.py` | B3: explicit column-by-column reference vs. current comparison |
| `scripts/b3_score_impact.py` | B3: scores reference and current files with the deployed model (3 of 653 spike alerts lost; dividing spread by 4 restores every score) |
| `scripts/b3_proxy_labels.py` | B3: proxy accuracy check using the starter kit's future-volatility label rule (PR-AUC 0.1217 reference vs 0.1222 current; 65 positives, weak evidence) |
| `.gitignore` | Excludes `.env`, generated data and model artifacts |

## Reproduce

Prerequisites: Docker Desktop, Python 3.11/3.12, `pip install -r requirements.txt`, and a trained model at `models/artifacts/model.pkl` (see the starter kit Quickstart below).

```bash
docker compose -f docker/compose.yaml up -d --build
```

**B1 — Falling Behind** (each run recreates the broker; the last argument is rows of pre-existing history):

```bash
bash scripts/b1_run.sh before_hist1m   rewrite 500 1000000
bash scripts/b1_run.sh diag_off_hist1m off     500 1000000
bash scripts/b1_run.sh after_hist1m    parts   500 1000000
python scripts/b1_plot.py evidence/b1/before_hist1m evidence/b1/diag_off_hist1m evidence/b1/after_hist1m
python scripts/b1_predict.py evidence/b1/before_hist1m
```

Calibration runs from an empty file: `bash scripts/b1_run.sh before rewrite 500` and `bash scripts/b1_run.sh before_r2000 rewrite 2000`.

**B2 — Green but Broken:**

```bash
# inject the fault; wait for the healthcheck to fail (5 retries x 10 s)
docker compose -f docker/compose.yaml -f docker/compose.b2-broken.yaml up -d --build --force-recreate scorer
sleep 75
docker compose -f docker/compose.yaml ps scorer                     # unhealthy
curl -s -w ' HTTP %{http_code}\n' localhost:8000/ready              # 503 + reason
# repair
docker compose -f docker/compose.yaml up -d --build --force-recreate scorer
sleep 30
curl -s -w ' HTTP %{http_code}\n' localhost:8000/ready              # 200
```

**B3 — Healthy but Wrong?:**

```bash
python monitoring/drift_report.py --reference data/challenges/b3_reference_features.csv --current data/challenges/b3_current_features.csv
python scripts/b3_compare.py data/challenges/b3_reference_features.csv data/challenges/b3_current_features.csv
python scripts/b3_score_impact.py
python scripts/b3_proxy_labels.py
```

## Evidence

| Folder | Contents |
| --- | --- |
| `evidence/b1/<run>/` | `run_info.txt` (rate, history, git hash, machine), `lag.csv` and `lag_raw.txt` (every `kafka-consumer-groups` output), `featurizer_metrics.csv` (per-flush timing), logs |
| `evidence/b1/` | `summary.txt`, `lag_over_time.png`, `flush_cost.png`, `prediction_check.txt` |
| `evidence/b1/m1_rerun/` | B1 before/after rerun on a second machine (Apple M1), with its own summary, plots, prediction check and an M1 vs M4 table |
| `evidence/b2/` | `0_baseline_*`, `1_broken_*` (ps, health, score, logs, env, mount listing), `2_after_restart_score.txt`, `3_hardened_broken_*`, `4_fixed_*` |
| `evidence/b3/` | `drift_report.html`, `1_drift_report_stdout.txt`, `2_column_compare.txt`, `3_score_impact.txt`, `4_proxy_labels.txt` |

## Notes and limitations

- The main runs were on one Apple M4 MacBook Air; absolute thresholds will differ on other machines. A B1 rerun on an Apple M1 (`evidence/b1/m1_rerun/`) shows the same pattern: flush 358 ms → 1.7 ms, peak lag 12,918 → 2,011, and lag growth predicted within 2%.
- Kafka's default 5 s offset auto-commit makes `kafka-consumer-groups` report lag in steps; we judge the trend across many samples.
- The 1M-row starting history for B1 is our modelled operating condition (a deployed featurizer already has history); empty-start runs are included for transparency.
- Append-only persistence produces many small files; a scheduled compaction job is recommended but not implemented.
- AI assistance (Claude) was used for analysis, scripts and drafting; every claim was verified against the outputs in `evidence/`.

The original starter-kit instructions follow in `README.md`.
