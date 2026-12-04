"""Day 23 data: nflverse play-by-play 2016-2025 → raw/."""
from pathlib import Path
import requests
R = Path(__file__).parent / "raw"; R.mkdir(exist_ok=True)
for yr in range(2016, 2026):
    u = f"https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_{yr}.csv.gz"
    (R / f"pbp_{yr}.csv.gz").write_bytes(requests.get(u, timeout=300).content); print(yr)
