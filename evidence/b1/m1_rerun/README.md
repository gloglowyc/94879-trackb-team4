# B1 rerun on a second machine (Apple M1)

The main B1 evidence (`evidence/b1/before_hist1m`, `after_hist1m`) was recorded on an Apple M4.
This folder repeats the before/after comparison on a different laptop, to check that the result
holds on other hardware.

- Machine: Apple M1 MacBook Air, Docker via Colima, Python 3.12
- Code: commit `9bebd20` (unchanged `features/featurizer.py` and `scripts/b1_*`)
- Date: 2026-12-04

Commands (same as `TRACKB_README.md`; the runs were labelled `redo_before` / `redo_after`,
which is why `run_info.txt` shows those labels):

```bash
bash scripts/b1_run.sh redo_before rewrite 500 1000000
bash scripts/b1_run.sh redo_after  parts   500 1000000
python scripts/b1_plot.py   <before dir> <after dir>   # summary.txt, lag_over_time.png, flush_cost.png
python scripts/b1_predict.py <before dir>              # prediction_check.txt
```

## M1 vs M4

Same workload, same 500 msg/s replay setting, same 1M-row starting history.

| | M4 (main evidence) | M1 (this folder) |
|---|---|---|
| Median flush, `rewrite` | 222 ms | 358 ms |
| Median flush, `parts` | 3.6 ms | 1.7 ms |
| Peak lag, before → after | 10,947 → 2,030 msgs | 12,918 → 2,011 msgs |
| Drain after replay, before → after | 81.6 s → 1.7 s | 156.7 s → 2.2 s |
| Predicted vs measured lag growth | 266 vs 274 msg/s (2.7%) | 316 vs 322 msg/s (1.8%) |

The M1 is slower, so the original code falls further behind. The pattern is the same:
`rewrite` cost grows with history and the featurizer falls behind, while `parts` keeps
flushes flat and lag drains within seconds. The flush-time model again predicts the
measured lag growth within 2%.

The `Connect to ipv6#[::1]:9092 failed` lines at the start of the logs are harmless: Colima
does not forward IPv6, and the client retries on IPv4.
