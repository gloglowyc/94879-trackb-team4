"""B1: seed data/processed/features.parquet with N rows of earlier feature history.

Why: on a fast laptop the 15,640-message workload starts from an EMPTY Parquet file,
so the featurizer's per-flush rewrite cost never gets large. A deployed featurizer
has been running for a while and its Parquet file already holds history. This script
recreates that starting condition so before/after runs share the same, realistic
initial state. It only creates the starting file; it does NOT touch Kafka or the
workload, and the replayed event timestamps are unchanged (history is placed
strictly BEFORE the workload's first event).

Usage: python scripts/b1_seed_history.py --rows 1000000
"""
import argparse
import json
import os
import sys
from datetime import timedelta

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "features"))
import featurizer as F  # noqa: E402


def workload_features(path):
    win, prev, rows = F.TradeIntensityWindow(), None, []
    for line in open(path):
        tick = F.parse_ticker_message(line)
        if tick is None or not tick.get("timestamp"):
            continue
        f = F.compute_features(tick, prev)
        f["trade_intensity"] = win.update(F.parse_timestamp(tick["timestamp"]))
        prev = f["midprice"]
        rows.append(f)
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, required=True)
    ap.add_argument("--workload", default="data/challenges/b1_long_ticks.jsonl")
    ap.add_argument("--out", default="data/processed/features.parquet")
    a = ap.parse_args()

    base = workload_features(a.workload)
    first_ts = F.parse_timestamp(base["timestamp"].iloc[0])
    reps = a.rows // len(base) + 1
    hist = pd.concat([base] * reps, ignore_index=True).head(a.rows)
    # place history strictly before the workload, one row every 50 ms, monotonic
    offsets = pd.to_timedelta((np.arange(a.rows) - a.rows) * 50, unit="ms")
    hist["timestamp"] = (pd.Timestamp(first_ts) + offsets).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    hist.to_parquet(a.out, engine="pyarrow", index=False)
    print(f"[seed] wrote {len(hist)} history rows to {a.out} "
          f"({os.path.getsize(a.out)/1e6:.1f} MB), {hist.timestamp.iloc[0]} -> {hist.timestamp.iloc[-1]}")


if __name__ == "__main__":
    main()
