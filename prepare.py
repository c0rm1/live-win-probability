"""nflverse play-by-play 2016-2025 → data/plays.csv.gz: the game state before every scrimmage play, and who won."""
import glob
from pathlib import Path
import numpy as np
import pandas as pd
SRC = Path(__file__).parent / "raw"
d = pd.concat([pd.read_csv(f, low_memory=False) for f in sorted(glob.glob(str(SRC / "pbp_*.csv.gz")))])
d = d[d.posteam.notna() & d.down.notna() & d.game_seconds_remaining.notna() & d.result.notna()]
d = d[d.play_type.isin(["pass", "run", "punt", "field_goal", "qb_kneel", "qb_spike"])]
home = d.posteam == d.home_team
d["pos_home"] = home.astype(int)
d["pos_spread"] = np.where(home, d.spread_line, -d.spread_line)          # nflverse spread_line: + = home favoured
d["win"] = np.where(home, d.result > 0, d.result < 0).astype(int)
d["tie"] = (d.result == 0).astype(int)
keep = ["game_id", "season", "week", "game_date", "home_team", "away_team", "posteam", "defteam", "qtr", "game_seconds_remaining",
        "down", "ydstogo", "yardline_100", "score_differential", "posteam_timeouts_remaining", "defteam_timeouts_remaining",
        "pos_home", "pos_spread", "wp", "win", "tie", "play_id", "desc", "home_score", "away_score"]
d = d[d.tie == 0][keep]
d["desc"] = d["desc"].str.slice(0, 120)
d.to_csv(Path(__file__).parent / "data" / "plays.csv.gz", index=False, compression="gzip")
print(len(d), "plays", d.game_id.nunique(), "games")
