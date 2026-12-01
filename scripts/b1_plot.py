"""B1: compare runs. Usage: python scripts/b1_plot.py evidence/b1/before evidence/b1/after [more run dirs]
Writes evidence/b1/lag_over_time.png, evidence/b1/flush_cost.png, evidence/b1/summary.txt"""
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def info(run):
    d = {}
    for line in open(os.path.join(run, "run_info.txt")):
        if "=" in line:
            k, v = line.strip().split("=", 1)
            d[k] = v
    return d


runs = sys.argv[1:]
fig1, ax1 = plt.subplots(figsize=(9, 4.5))
fig2, ax2 = plt.subplots(figsize=(9, 4.5))
lines = []
bars = []
for run in runs:
    name = os.path.basename(run.rstrip("/"))
    meta = info(run)
    hist = int(meta.get("history_rows", "0"))
    tag = f"{meta['parquet_mode']}, rate {meta['rate']}, history {hist:,} rows"
    t0, t_end = float(meta["replay_start"]), float(meta["replay_end"])
    lag = pd.read_csv(os.path.join(run, "lag.csv")).dropna(subset=["lag"])
    lag["t"] = lag.unix_time - t0
    ax1.plot(lag.t, lag.lag, marker=".", label=f"{name} ({tag})")
    ax1.axvline(t_end - t0, ls=":", lw=1, color=ax1.lines[-1].get_color())

    m = pd.read_csv(os.path.join(run, "featurizer_metrics.csv"))
    if m.flush_ms.sum() > 0:
        steady = m.flush_ms.iloc[5:]  # skip first 5 flushes (cold start: library import, file cache)
        bars.append((f"{name}\n{meta['parquet_mode']}, history {hist:,}", steady.median(),
                     steady.quantile(0.9), 25 / (steady.median() / 1000)))

    during = lag[lag.t <= t_end - t0]
    drained = lag[(lag.t > t_end - t0) & (lag.lag == 0)]
    drain_s = (drained.t.iloc[0] - (t_end - t0)) if len(drained) else float("nan")
    total_s = (lag.t.iloc[-1]) if len(lag) else float("nan")
    rows = m.feature_rows.iloc[-1] if len(m) else 0
    proc_s = m.interval_ms.sum() / 1000
    lines += [
        f"== {name}  ({tag}; {meta['workload']})",
        f"   replay duration (arrival)            : {t_end - t0:8.1f} s  -> arrival {int(meta['workload'].split('(')[1].split()[0])/(t_end - t0):.0f} raw msg/s",
        f"   peak LAG                             : {int(lag.lag.max()):8d} msgs",
        f"   LAG at end of replay (last sample)   : {int(during.lag.iloc[-1]) if len(during) else -1:8d} msgs",
        f"   time to drain after replay ended     : {drain_s:8.1f} s",
        f"   total time until LAG=0               : {total_s:8.1f} s",
        f"   feature rows produced                : {rows:8d}",
        f"   featurizer: flush total {m.flush_ms.sum()/1000:.1f}s | compute {m.compute_ms.sum()/1000:.1f}s | produce {m.produce_ms.sum()/1000:.1f}s | poll {m.poll_ms.sum()/1000:.1f}s",
        f"   flush share of featurizer wall time  : {100*m.flush_ms.sum()/max(m.interval_ms.sum(),1):8.1f} %",
        f"   flush ms first 10 / last 10 flushes  : {m.flush_ms.head(10).mean():.1f} / {m.flush_ms.tail(10).mean():.1f}",
        f"   featurizer CPU% (median of samples)  : {pd.to_numeric(lag.featurizer_cpu_pct, errors='coerce').median()}",
        "",
    ]

ax1.set_xlabel("seconds since replay start (dotted line = replay finished)")
ax1.set_ylabel("featurizer_group LAG (messages)")
ax1.set_title("B1: consumer lag over time, same workload and arrival rate")
ax1.legend(); ax1.grid(alpha=.3)
fig1.tight_layout(); fig1.savefig("evidence/b1/lag_over_time.png", dpi=150)
labels = [b[0] for b in bars]
med = [b[1] for b in bars]
p90 = [b[2] - b[1] for b in bars]
rects = ax2.bar(range(len(bars)), med, yerr=[[0] * len(bars), p90], capsize=4, color="#4c72b0")
for r, b in zip(rects, bars):
    ax2.annotate(f"{b[1]:.1f} ms\n(max ~{b[3]:,.0f} rows/s)", (r.get_x() + r.get_width() / 2, r.get_height()),
                 xytext=(0, 14), textcoords="offset points", ha="center", fontsize=8)
ax2.set_xticks(range(len(bars))); ax2.set_xticklabels(labels, fontsize=8)
ax2.set_ylabel("median time per 25-row flush (ms), bar to p90")
ax2.set_title("B1: Parquet flush cost per batch (arrival ~335 feature rows/s at rate 500)")
ax2.set_ylim(0, max(b[2] for b in bars) * 1.35); ax2.grid(alpha=.3, axis="y")
fig2.tight_layout(); fig2.savefig("evidence/b1/flush_cost.png", dpi=150)
open("evidence/b1/summary.txt", "w").write("\n".join(lines))
print("\n".join(lines))
print("saved evidence/b1/lag_over_time.png, evidence/b1/flush_cost.png, evidence/b1/summary.txt")
