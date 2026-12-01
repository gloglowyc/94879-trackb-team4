"""B3: explicit reference vs current comparison, beyond the Evidently dashboard.
Usage: python scripts/b3_compare.py <reference.csv> <current.csv>
"""
import sys
import pandas as pd
from scipy.stats import ks_2samp

ref_path, cur_path = sys.argv[1], sys.argv[2]
ref, cur = pd.read_csv(ref_path), pd.read_csv(cur_path)
FEATS = ["midprice_returns", "spread_normalized", "order_book_imbalance", "trade_intensity"]

print(f"reference: {ref_path}  rows={len(ref)}  {ref.timestamp.min()} -> {ref.timestamp.max()}")
print(f"current:   {cur_path}  rows={len(cur)}  {cur.timestamp.min()} -> {cur.timestamp.max()}")
print(f"columns: {list(cur.columns)}")
print(f"label/outcome column present in current? {any(c in cur.columns for c in ['label','target','y','spike'])}\n")

print(f"{'feature':22s} {'ref_mean':>11s} {'cur_mean':>11s} {'ref_std':>11s} {'cur_std':>11s} {'KS_stat':>8s} {'KS_p':>9s} {'identical':>9s}")
for f in FEATS:
    ks = ks_2samp(ref[f], cur[f])
    print(f"{f:22s} {ref[f].mean():11.4g} {cur[f].mean():11.4g} {ref[f].std():11.4g} {cur[f].std():11.4g} "
          f"{ks.statistic:8.3f} {ks.pvalue:9.2g} {str(ref[f].equals(cur[f])):>9s}")

print("\nOther columns identical row-by-row?")
for c in ["timestamp", "price", "midprice"]:
    print(f"  {c}: {ref[c].equals(cur[c])}")

nz = ref["spread_normalized"] != 0
ratio = cur.loc[nz, "spread_normalized"] / ref.loc[nz, "spread_normalized"]
print("\nspread_normalized current/reference ratio (rows where ref != 0):")
print(f"  n={nz.sum()}  min={ratio.min():.6f}  median={ratio.median():.6f}  max={ratio.max():.6f}  std={ratio.std():.2e}")
print(f"  rows where ref == 0: {(~nz).sum()}, current also 0 there: {(cur.loc[~nz,'spread_normalized']==0).all()}")

print("\nImplied absolute spread (USD) = spread_normalized * midprice:")
for name, df in [("reference", ref), ("current", cur)]:
    s = df["spread_normalized"] * df["midprice"]
    print(f"  {name:9s}: median={s.median():.4f}  p95={s.quantile(.95):.4f}  max={s.max():.4f}")
