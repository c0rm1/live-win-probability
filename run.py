"""Rebuild everything: python run.py   (data/plays.csv.gz from prepare.py)."""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.metrics import brier_score_loss, log_loss

from wp.model import WPModel
from wp.stream import LiveWP, Ring

ROOT = Path(__file__).parent
FIG = ROOT / "figures"; FIG.mkdir(exist_ok=True)
NAVY, PANEL, ORANGE, BLUE, GREY, INK, GREEN = "#0c1522", "#10223a", "#ff5a1f", "#5aa9ff", "#9aa8bd", "#e8edf5", "#3ecf8e"
plt.rcParams.update({"font.family": "DejaVu Sans"})


def calib(p, y, bins=10):
    e = np.clip((p * bins).astype(int), 0, bins - 1)
    return float(sum(abs(p[e == b].mean() - y[e == b].mean()) * (e == b).mean() for b in range(bins) if (e == b).any()))


def main():
    d = pd.read_csv(ROOT / "data" / "plays.csv.gz")
    tr, te = d[d.season <= 2024], d[d.season == 2025]
    models = {"logistic": WPModel("logit").fit(tr), "gradient boosting": WPModel("gbm").fit(tr)}
    res = {"plays_train": len(tr), "plays_test": len(te), "games_test": int(te.game_id.nunique()), "test": {}}
    y = te.win.to_numpy()
    for n, m in models.items():
        p = m.predict(te)
        res["test"][n] = {"log_loss": float(log_loss(y, p)), "brier": float(brier_score_loss(y, p)), "ece": calib(p, y)}
    nv = te.wp.clip(1e-4, 1 - 1e-4).to_numpy(); ok = ~np.isnan(nv)
    res["test"]["nflverse wp (benchmark)"] = {"log_loss": float(log_loss(y[ok], nv[ok])), "brier": float(brier_score_loss(y[ok], nv[ok])), "ece": calib(nv[ok], y[ok])}
    by_q = {}
    pg = models["gradient boosting"].predict(te)
    for q in (1, 2, 3, 4):
        m_ = te.qtr.to_numpy() == q
        by_q[f"Q{q}"] = float(brier_score_loss(y[m_], pg[m_]))
    res["brier_by_quarter"] = by_q

    # the live replay: Christmas Day 2025's three games, streamed play by play, with fans polling the API
    live = LiveWP(models["gradient boosting"], shards=3, ttl=30.0)
    xmas = te[te.game_date == "2025-12-25"]
    rng = np.random.default_rng(0)
    order = xmas.sort_values(["game_seconds_remaining"], ascending=False)          # the three games interleave as they would live
    curves = {g: [] for g in xmas.game_id.unique()}
    for i, (_, r) in enumerate(order.iterrows()):
        live.publish(r.game_id, r.to_dict())
        if i % 5 == 0:
            live.consume()
        for g in rng.choice(list(curves), size=20):                                 # 20 API polls per play
            v = live.get(g)
            if v and (not curves[g] or curves[g][-1][0] != v["play_id"]):
                curves[g].append((v["play_id"], v["home_wp"]))
    live.consume()
    res["live"] = {"games": list(curves), "events": int(live.metrics["events_in"]), "api_requests": int(live.metrics["api_requests"]),
                   **live.slo(), "partitions": [len(p) for p in live.log.parts],
                   "shard_sizes": {k: len(v.d) for k, v in live.shards.items()}}
    # consistent hashing: what moves when a 4th shard is added?
    keys = [f"game-{i}" for i in range(10000)]
    ring = Ring(["cache-0", "cache-1", "cache-2"]); before = {k: ring.node(k) for k in keys}
    ring.add("cache-3"); moved = sum(before[k] != ring.node(k) for k in keys) / len(keys)
    naive_moved = sum((hash(k) % 3) != (hash(k) % 4) for k in keys) / len(keys)
    res["consistent_hashing"] = {"moved_with_ring": moved, "moved_with_mod_n": naive_moved}
    (ROOT / "results.json").write_text(json.dumps(res, indent=2, default=float))
    figure(xmas, models["gradient boosting"])
    print(json.dumps(res, indent=1, default=float))


def figure(xmas, model):
    fig, axes = plt.subplots(3, 1, figsize=(12, 9), facecolor=NAVY, sharex=True)
    for ax, (g, gd) in zip(axes, xmas.groupby("game_id")):
        gd = gd.sort_values("game_seconds_remaining", ascending=False)
        p = model.predict(gd); home = np.where(gd.pos_home == 1, p, 1 - p)
        nv = np.where(gd.pos_home == 1, gd.wp, 1 - gd.wp)
        x = (3600 - gd.game_seconds_remaining) / 60
        ax.set_facecolor(NAVY)
        ax.plot(x, home, color=ORANGE, lw=2, label="This model (streamed)")
        ax.plot(x, nv, color=GREY, lw=1, ls="--", label="nflverse wp")
        ax.axhline(.5, color=GREY, lw=.6, ls=":")
        h, a = gd.home_team.iloc[0], gd.away_team.iloc[0]
        ax.set_title(f"{a} at {h}, Christmas 2025 — final {a} {gd.away_score.max():.0f}, {h} {gd.home_score.max():.0f}: P({h} win)",
                     color=INK, loc="left", fontsize=11)
        ax.set_ylim(0, 1); ax.tick_params(colors=GREY); [s.set_color(GREY) for s in ax.spines.values()]
    axes[0].legend(facecolor=PANEL, edgecolor=GREY, labelcolor=INK, fontsize=9, loc="upper right")
    axes[-1].set_xlabel("game minute", color=GREY)
    fig.tight_layout(); fig.savefig(FIG / "christmas_2025_live.png", dpi=150, facecolor=NAVY); plt.close(fig)


if __name__ == "__main__":
    main()
