"""Figures of the report, built from the gold exports downloaded from S3.

    aws s3 cp s3://$BUCKET/sncf-tgv/gold/exports/ exports/ --recursive
    python src/report/figures.py exports/ report/figures/
"""
import glob
import os
import sys

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, GRAY, INK, INK2 = "#257de0", "#f47230", "#b4b4b4", "#191919", "#666666"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8, "axes.edgecolor": "#cccccc",
                     "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
                     "axes.spines.top": False, "axes.spines.right": False})


def load(src, name):
    return pd.read_csv(glob.glob(os.path.join(src, f"{name}_csv", "*.csv"))[0])


def main(src, out):
    os.makedirs(out, exist_ok=True)
    net, rk = load(src, "network_year"), load(src, "route_ranking")

    # Figure 1: weighted rate per year and service, naive average in light dashes
    fig, ax = plt.subplots(figsize=(3.6, 2.2), dpi=200)
    for svc, color in [("National", BLUE), ("International", ORANGE)]:
        d = net[net.service == svc].sort_values("year")
        ax.plot(d.year, d.taux_retard_15_pondere * 100, color=color, lw=2, marker="o", ms=3)
        ax.plot(d.year, d.taux_retard_15_moyenne_naive * 100, color=color, lw=1, ls=(0, (2, 2)), alpha=.7)
        last = d.iloc[-1]
        ax.annotate(f"{svc}", (last.year, last.taux_retard_15_pondere * 100), xytext=(4, 0),
                    textcoords="offset points", va="center", color=INK, fontsize=7)
    ax.axvspan(2025.5, 2026.5, color="#eeeeee", zorder=0)
    ax.text(2026, 4.6, "jan-sep", ha="center", fontsize=6, color=INK2)
    ax.set_xticks(range(2018, 2027))
    ax.set_xticklabels([str(y)[2:] for y in range(2018, 2027)])
    ax.set_ylim(4, 26)
    ax.set_ylabel("% trains > 15 min de retard")
    ax.grid(axis="y", color="#eeeeee", lw=.6)
    ax.set_xlim(2017.6, 2027.6)
    ax.plot([], [], color=INK2, lw=2, label="pondéré par trains")
    ax.plot([], [], color=INK2, lw=1, ls=(0, (2, 2)), label="moyenne naïve des taux")
    ax.legend(frameon=False, fontsize=6, loc="upper left")
    fig.tight_layout()
    fig.savefig(f"{out}/fig_reseau.png")

    # Figure 2: dumbbell, 2018-2019 vs 2024-2025 for the 12 routes with the strongest change
    el = rk[rk.eligible].copy()
    top = el.reindex(el.evolution_pts.abs().sort_values(ascending=False).index).head(12)
    top = top.sort_values("evolution_pts")
    fig, ax = plt.subplots(figsize=(3.6, 2.9), dpi=200)
    for i, r in enumerate(top.itertuples()):
        a, b = r.taux_2018_2019 * 100, r.taux_2024_2025 * 100
        ax.plot([a, b], [i, i], color=GRAY, lw=1.5, zorder=1)
        ax.scatter([a], [i], color=BLUE, s=14, zorder=2, edgecolor="white", lw=.8)
        ax.scatter([b], [i], color=ORANGE, s=14, zorder=2, edgecolor="white", lw=.8)
        ax.text(max(a, b) + 1.5, i, f"{r.evolution_pts:+.1f} pts", va="center", fontsize=6, color=INK2)
    ax.set_yticks(range(len(top)))
    ax.set_yticklabels([r.replace(" -> ", " → ").title() for r in top.route], fontsize=6)
    ax.set_xlabel("% trains > 15 min de retard")
    ax.scatter([], [], color=BLUE, s=14, label="2018-2019")
    ax.scatter([], [], color=ORANGE, s=14, label="2024-2025")
    ax.legend(frameon=False, fontsize=6, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2)
    ax.grid(axis="x", color="#eeeeee", lw=.6)
    ax.set_xlim(0, max(top.taux_2018_2019.max(), top.taux_2024_2025.max()) * 100 + 12)
    fig.tight_layout()
    fig.savefig(f"{out}/fig_evolution.png")

    # Figure 3: distance vs rate, national routes with coordinates
    d = el[el.distance_km.notna()]
    fig, ax = plt.subplots(figsize=(3.6, 2.2), dpi=200)
    ax.scatter(d.distance_km, d.taux_retard_15 * 100, s=10, color=BLUE, alpha=.8, edgecolor="white", lw=.5)
    r = d.distance_km.corr(d.taux_retard_15)
    ax.text(.02, .95, f"r = {r:.2f}  (n = {len(d)} liaisons)", transform=ax.transAxes, fontsize=7, color=INK, va="top")
    ax.set_xlabel("distance à vol d'oiseau entre gares (km)")
    ax.set_ylabel("% > 15 min (2018-2025)")
    ax.grid(color="#eeeeee", lw=.6)
    fig.tight_layout()
    fig.savefig(f"{out}/fig_distance.png")
    print("figures written to", out)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
