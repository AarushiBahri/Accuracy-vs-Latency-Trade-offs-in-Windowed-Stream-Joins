"""Regenerates every figure and table in the report from results/*.csv.
Usage (repo root):  python analysis/make_figures.py      -> writes out/fig_*.pdf and out/tab_*.tex
"""
from pathlib import Path
import numpy as np, pandas as pd
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

R = Path("results"); O = Path("out"); O.mkdir(exist_ok=True)
plt.rcParams.update({"font.size": 9.5, "font.family": "serif", "axes.spines.top": False, "axes.spines.right": False})
BLUE, ORANGE, GREY, RED = "#1f5fa8", "#d9822b", "#777777", "#b0332b"

def load(name):
    d = pd.read_csv(R / name)
    d["wm"] = d.watermark.str.split().str[0].astype(int); d["lp"] = 100 * d["loss"]
    return d

main, dis, pol, outer, win, scale = (load(f"new_{n}_results.csv") for n in
                                     ("main", "disjoint", "policy", "outer", "window", "scale"))
WM = [5, 8, 10, 14, 20]
m = main.groupby(["condition", "wm"]).lp.mean().unstack()
d_ = dis.groupby("wm").lp.mean()

# ---- Fig 1: architecture -------------------------------------------------
fig, ax = plt.subplots(figsize=(6.5, 1.9)); ax.axis("off"); ax.set_xlim(0, 100); ax.set_ylim(0, 30)
def box(x, w, txt, fc="#eef3fa"):
    ax.add_patch(FancyBboxPatch((x, 6), w, 17, boxstyle="round,pad=0.3,rounding_size=1.2", fc=fc, ec=BLUE, lw=0.9))
    ax.text(x + w / 2, 14.5, txt, ha="center", va="center", fontsize=8.2, linespacing=1.25)
def arrow(x0, x1): ax.annotate("", (x1, 14.5), (x0, 14.5), arrowprops=dict(arrowstyle="->", color=GREY, lw=1.1))
box(0.5, 16, "NYC TLC\nJan 2026\nparquet"); arrow(17.2, 20.8)
box(21.5, 20, "Generator\npickups, fares,\nstressors, truth", "#fdf1e4"); arrow(42.2, 45.8)
box(46.5, 16.5, "Kafka replay\n60x speed,\narrival order"); arrow(63.7, 67.3)
box(67.5, 16.5, "Kafka\ntopics:\npickups, fares"); arrow(84.7, 87.5)
box(88.2, 11.3, "Spark\njoin"); 
ax.text(31.5, 26.5, "lateness, burst, skew", ha="center", fontsize=8, color=ORANGE)
ax.text(50, 1.8, "Spark output  \u2192  score_run.py (vs. ground truth)  \u2192  results/*.csv", ha="center", fontsize=8.2, color=GREY)
fig.savefig(O / "fig_architecture.pdf", bbox_inches="tight"); plt.close(fig)

# ---- Fig 2: observed vs additive, normal vs disjoint ---------------------
add = m.loc["lateness_only"] + m.loc["burst_only"]
fig, axs = plt.subplots(1, 2, figsize=(6.5, 2.5), sharey=True)
ax = axs[0]
ax.plot(WM, m.loc["lateness+burst", WM], "o-", c=RED, label="lateness+burst (observed)")
ax.plot(WM, add[WM], "s--", c=GREY, label="L(A)+L(B) (additive)")
ax.plot(WM, m.loc["lateness_only", WM], "^:", c=BLUE, lw=1, label="lateness only")
ax.plot(WM, m.loc["burst_only", WM], "v:", c=ORANGE, lw=1, label="burst only")
ax.set_xticks(WM); ax.set_title("Default generator", fontsize=9); ax.set_xlabel("watermark (min)"); ax.set_ylabel("loss (% of true matches)"); ax.legend(frameon=False, fontsize=7.5)
ax = axs[1]
ax.plot(WM, d_[WM], "o-", c=RED, label="lateness+burst, disjoint (observed)")
ax.plot(WM, add[WM], "s--", c=GREY, label="L(A)+L(B) (additive)")
ax.set_xticks(WM); ax.set_title("Disjoint control (no fare hit by both)", fontsize=9); ax.set_xlabel("watermark (min)"); ax.legend(frameon=False, fontsize=7.5)
fig.tight_layout(); fig.savefig(O / "fig_compounding.pdf"); plt.close(fig)

# ---- Fig 3: accuracy vs "no fare" latency (left outer join) --------------
o = outer[outer.condition == "lateness_only"].groupby("wm").agg(lp=("lp", "mean"), u=("unm_lat_p50_sim", "mean"))
o["u_min"] = o.u / 60
fig, ax = plt.subplots(figsize=(3.2, 2.5))
ax.plot(o.u_min, o.lp, "o-", c=BLUE)
for w, r in o.iterrows(): ax.annotate(f"{w} min", (r.u_min, r.lp), textcoords="offset points", xytext=(7, 5), fontsize=8.5)
ax.set_xlim(o.u_min.min() - 2, o.u_min.max() + 5); ax.set_ylim(0, o.lp.max() * 1.15)
ax.set_xlabel('median "no fare" latency (sim. min)'); ax.set_ylabel("loss (%)")
fig.tight_layout(); fig.savefig(O / "fig_tradeoff.pdf"); plt.close(fig)
o.round(3).to_csv(O / "tradeoff_data.csv")

# ---- Tables (LaTeX fragments) -------------------------------------------
from scipy import stats
pv = {}
p = main.pivot_table(index=["wm", "seed"], columns="condition", values="lp")
for wm in WM:
    g = p.loc[wm]; I = g["lateness+burst"] - g["lateness_only"] - g["burst_only"]
    pv[wm] = (I.mean(), stats.ttest_1samp(I, 0).pvalue)
dp = dis.set_index(["wm", "seed"]).lp
pvd = {}
for wm in WM:
    g = p.loc[wm]; Id = pd.Series({s: dp[(wm, s)] for s in g.index}) - g["lateness_only"] - g["burst_only"]
    pvd[wm] = (Id.mean(), stats.ttest_1samp(Id, 0).pvalue)
def fp(x): return "$<$0.001" if x < 0.001 else f"{x:.3f}"
L = [r"\begin{tabular}{lrrrrr}\toprule", "Loss (\\%) & 5 & 8 & 10 & 14 & 20 \\\\ \\midrule"]
for lab, key in [("Lateness only", "lateness_only"), ("Burst only", "burst_only"), ("Lateness+burst", "lateness+burst")]:
    L.append(f"{lab} & " + " & ".join(f"{m.loc[key, w]:.1f}" for w in WM) + r" \\")
L.append(r"Lateness+burst, disjoint & " + " & ".join(f"{d_[w]:.1f}" for w in WM) + r" \\ \midrule")
L.append(r"Interaction, default & " + " & ".join(f"{pv[w][0]:+.1f}".replace("-", "$-$") for w in WM) + r" \\")
L.append(r"\quad $p$ (paired $t$, $n{=}10$) & " + " & ".join(fp(pv[w][1]) for w in WM) + r" \\")
L.append(r"Interaction, disjoint & " + " & ".join(f"{pvd[w][0]:+.1f}".replace("-", "$-$") for w in WM) + r" \\")
L.append(r"\quad $p$ & " + " & ".join(fp(pvd[w][1]) for w in WM) + r" \\ \bottomrule\end{tabular}")
(O / "tab_compounding.tex").write_text("\n".join(L))

pl = pol.groupby(["condition", "wm"]).lp.mean().unstack()
L = [r"\begin{tabular}{lrrr|rrr}\toprule", r" & \multicolumn{3}{c|}{policy \texttt{min} (default)} & \multicolumn{3}{c}{policy \texttt{max}} \\",
     "Loss (\\%), watermark (min) & 5 & 10 & 20 & 5 & 10 & 20 \\\\ \\midrule"]
for lab, key in [("Lateness only", "lateness_only"), ("Burst only", "burst_only"), ("Lateness+burst", "lateness+burst")]:
    L.append(f"{lab} & " + " & ".join(f"{m.loc[key, w]:.1f}" for w in (5, 10, 20)) + " & " + " & ".join(f"{pl.loc[key, w]:.1f}" for w in (5, 10, 20)) + r" \\")
L.append(r"\bottomrule\end{tabular}"); (O / "tab_policy.tex").write_text("\n".join(L))

sc = scale.groupby(["condition", "join_key", "overlay_days"]).agg(lp=("lp", "mean"), n=("lp", "size"), trips=("total_trips", "mean"), mb=("max_batch_s", "mean"))
L = [r"\begin{tabular}{llrrrr}\toprule", r"Join / condition & overlay days & trips/run & runs & loss (\%) & max batch (s) \\ \midrule"]
base = sc.trips.groupby(level=[0, 1]).transform("first")
for (c, k, d), r in sc.iterrows():
    ratio = r.trips / base[(c, k, d)]
    L.append(f"{'zone' if k=='zone' else 'trip\\_id'}, {c.replace('_', ' ').replace('+', '+')} & {d} & {r.trips:,.0f} & {int(r.n)} & {r.lp:.1f} & {r.mb:.0f} \\\\".replace("\\_ ", "\\_ "))
L.append(r"\bottomrule\end{tabular}"); (O / "tab_scale.tex").write_text("\n".join(L))

nodes = scale[(scale.join_key == "zone") & (scale.overlay_days == 30)].groupby("executor_nodes").lp.agg(["mean", "size"]).round(1)
nodes.to_csv(O / "zone30_by_nodes.csv")
w = win.groupby(["condition", "join_window"]).lp.mean().unstack().round(1); w.to_csv(O / "window_table.csv")
print(m.round(1).loc[["lateness_only", "burst_only", "lateness+burst"], WM]); print(d_.round(1).to_dict())
print(o.round(2)); print(nodes); print(w)
