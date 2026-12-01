"""B1: predict lag growth from flush timing, then compare with the measured lag slope.
Usage: python scripts/b1_predict.py evidence/b1/before_hist1m"""
import os
import sys

import numpy as np
import pandas as pd

run = sys.argv[1]
info = dict(l.strip().split("=", 1) for l in open(os.path.join(run, "run_info.txt")) if "=" in l)
t0, t1 = float(info["replay_start"]), float(info["replay_end"])
raw_msgs = int(info["workload"].split("(")[1].split()[0])
m = pd.read_csv(os.path.join(run, "featurizer_metrics.csv"))
lag = pd.read_csv(os.path.join(run, "lag.csv")).dropna(subset=["lag"])
lag["t"] = lag.unix_time - t0

feature_ratio = m.feature_rows.iloc[-1] / raw_msgs          # feature rows per raw message
arrival_raw = raw_msgs / (t1 - t0)                           # msg/s
arrival_feat = arrival_raw * feature_ratio                   # rows/s
flush_ms = m.flush_ms.iloc[5:].median()                      # skip warm-up flushes
other_ms_per_row = ((m.compute_ms + m.produce_ms) / m.batch_rows).median()
service_feat = 25 / ((flush_ms + 25 * other_ms_per_row) / 1000)
predicted = arrival_raw - service_feat / feature_ratio

during = lag[(lag.t > 0) & (lag.t <= t1 - t0)]
measured = np.polyfit(during.t, during.lag, 1)[0]

print(f"arrival: {arrival_raw:.0f} raw msg/s = {arrival_feat:.0f} feature rows/s")
print(f"budget per 25-row flush: {25 / arrival_feat * 1000:.0f} ms; measured median flush: {flush_ms:.0f} ms")
print(f"service rate: {service_feat:.0f} feature rows/s")
print(f"predicted lag growth during replay: {predicted:.0f} msg/s")
print(f"measured lag growth (linear fit):   {measured:.0f} msg/s  ({abs(measured - predicted) / predicted:.1%} apart)")
