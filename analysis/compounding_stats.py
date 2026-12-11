"""Per-watermark compounding statistics (lateness + burst) from the Kafka/SeaWulf result CSVs.

Interaction I = L(AB) - L(A) - L(B), computed per seed (same seed => same base trips), then
tested PER WATERMARK (n=10 seeds each). We do NOT pool watermarks: the same 10 seeds recur at every
watermark, so pooled p-values treat 50 correlated points as independent.

Usage (repo root):  python analysis/compounding_stats.py [results_dir]
Outputs: out/compounding_table.csv and a printed table.
"""
import sys
from pathlib import Path
import numpy as np, pandas as pd
from scipy import stats

R = Path(sys.argv[1] if len(sys.argv) > 1 else "results")
OUT = Path("out"); OUT.mkdir(exist_ok=True)
main = pd.read_csv(R / "new_main_results.csv"); dis = pd.read_csv(R / "new_disjoint_results.csv")
for d in (main, dis):
    d["wm"] = d.watermark.str.split().str[0].astype(int); d["loss_pct"] = 100 * d["loss"]

p = main.pivot_table(index=["wm", "seed"], columns="condition", values="loss_pct").reset_index()
dp = dis.set_index(["wm", "seed"])["loss_pct"]
rows = []
for wm, g in p.groupby("wm"):
    g = g.set_index("seed")
    I = g["lateness+burst"] - g["lateness_only"] - g["burst_only"]
    Id = pd.Series({s: dp[(wm, s)] for s in g.index}) - g["lateness_only"] - g["burst_only"]
    rows.append(dict(wm_min=wm, L=g["lateness_only"].mean(), B=g["burst_only"].mean(),
                     LB=g["lateness+burst"].mean(), interaction=I.mean(), p_normal=stats.ttest_1samp(I, 0).pvalue,
                     LB_disjoint=dp.xs(wm, level="wm").mean(), interaction_disjoint=Id.mean(),
                     p_disjoint=stats.ttest_1samp(Id, 0).pvalue))
t = pd.DataFrame(rows).round(4); t.to_csv(OUT / "compounding_table.csv", index=False)
print(t.to_string(index=False))
print("mean interaction (normal):   %+.2f" % t.interaction.mean())
print("mean interaction (disjoint): %+.2f" % t.interaction_disjoint.mean())
# secondary stats used in the report
print("skew-only / baseline loss max:", main[main.condition.isin(["skew_only", "baseline"])].loss_pct.max())
