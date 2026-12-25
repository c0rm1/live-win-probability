# A live win-probability feed for Christmas Eve football, deployed properly

**What a broadcaster or team app would do with this:** the number on screen after every snap, P(win), only matters if it's right, fresh and still up when 10 million fans are polling it. This project builds the model and the whole pipeline around it:

- an event log;
- a scorer;
- a sharded cache with consistent hashing;
- a read-through API;
- service level objectives (SLOs);
- the infrastructure as code to run it.

It is rehearsed on Christmas Day 2025 before Texans at Eagles on 24 December.

## Data

[nflverse play-by-play](https://github.com/nflverse/nflverse-data/releases), 2016–2025:

- **380,085 scrimmage plays from 2,751 games** (ties dropped), each with the game state before the snap and the final result.
- **Train:** 2016–2024. **Test:** the 2025 season (38,061 plays, 284 games).

## The model (`wp/model.py`)

P(team in possession wins) from:
- score difference, time left, down, distance and field position;
- both teams' timeouts and home field;
- the **pre-game point spread**;
- three interactions:
  - lead ÷ √time, because a lead matters more as the clock runs down;
  - spread × time, because the line fades during the game;
  - field position in the last 5 minutes.

Logistic regression and gradient boosting are compared against nflverse's own `wp`, which doesn't use the betting line.

| 2025 season (38,061 plays) | Log-loss | Brier | Calibration error |
| --- | ---: | ---: | ---: |
| **Logistic regression** | **0.475** | **0.158** | 0.019 |
| Gradient boosting | 0.487 | 0.162 | 0.035 |
| nflverse `wp` (no betting line) | 0.504 | 0.171 | **0.016** |

- **The simpler model wins.** With good features, logistic regression beats gradient boosting on 2025.
- **Both beat nflverse's spread-free `wp`, mainly by knowing the line.** All three Christmas 2025 home teams were big underdogs: Kansas City by 13.5, Washington by 8.5 and Minnesota by 7. This model started them at 15–30% where a spread-free model says about 55%.
- **Accuracy by quarter:** the Brier score falls from 0.206 in Q1 to 0.113 in Q4. Win probability is mostly honest about how uncertain early games are.

![Christmas 2025, streamed](figures/christmas_2025_live.png)

## The pipeline (`wp/stream.py`, in-process; `deploy/` for the cloud)

```
play feed ──► event log (4 partitions, key = game_id) ──► scorer (consumer group, own offsets)
                                                              │ write-through
                                    API ◄── read-through ── cache ring: 3 LRU+TTL shards (consistent hashing)
```

- **An event log, not a queue.** Every consumer keeps its own offset, so the scorer, an archiver and a highlights bot can all read the same plays. Keying by `game_id` keeps each game's plays ordered in one partition.
- **Caching:**
  - the scorer **writes through** to the cache;
  - the API **reads through**: cache first, then the store, then it refills the cache;
  - shards evict the least recently used entry and expire entries after 30 s (TTL).
- **Consistent hashing:** 100 virtual nodes per shard. Adding a 4th shard moved **23%** of 10,000 keys, close to the ideal 25%. Naive `hash % n` moved **75%** of them, which on a live night means a cold cache.
- **Rehearsal:** Christmas Day 2025's three games were replayed in order. That's 390 plays and 7,800 API polls.

  | Metric | Result |
  | --- | --- |
  | Cache hit rate | 99.2% |
  | Scoring p99 | 7 ms per play |
  | API p99 | < 0.01 ms in-process |
  | SLO (p99 < 250 ms) | **met** |

- **Deploy:**
  - **`Dockerfile` and `docker-compose.yml`:** Redpanda (Kafka-compatible) plus 3 Redis shards plus scorer and API containers.
  - **`terraform/main.tf`:** Pub/Sub with ordering keys, Memorystore and Cloud Run on GCP. Each service gets its own service account with **least-privilege IAM**: the scorer can only subscribe.
  - **`slo.yaml`:** freshness ≤ 2 s at 99%, API ≤ 250 ms at 99%, 99.9% availability, and burn-rate alerting.
  - **`serve.py`:** a stdlib HTTP API with `/wp/<game>`, `/metrics` and `/healthz`. It sends `Cache-Control: max-age=2` so a CDN absorbs the polling.

## Limitations

- The in-process rehearsal measures the logic, not network hops. The Terraform is written and reviewed, not applied.
- The spread is the closing line. Live, you would use the line at kickoff, and in-game odds would be a stronger (and leakier) input.
- There's no overtime-specific model.

## What's next

In order. Each one is finished when the line after "Done when" is true.

- [ ] **Run the tests on every push** with GitHub Actions. *Done when* the badge is on this page and green.
- [ ] **Swap the in-process parts for real ones.** The event log and cache are Python classes that stand in for Pub/Sub and Redis. *Done when* `docker compose up` replays a game through a real broker and a real Redis.
- [ ] **Deploy it.** The Terraform is written and has never been applied. *Done when* there's a public URL, a note of what it costs a month, and one command that takes it down.
- [ ] **Measure the SLOs on the deployed version.** The 7 ms a play is in-process, with no network in it. *Done when* the README shows both figures side by side against the targets in `deploy/slo.yaml`.
- [ ] **Make `/metrics` something Prometheus can read.** It returns JSON today. *Done when* the burn-rate alert in `slo.yaml` fires in a test.
- [ ] **Retrain without the test season in reach, on a schedule.** *Done when* a new model only replaces the old one if it wins on held-out games.
- [ ] **Handle overtime.** There's no overtime model. *Done when* overtime plays are scored and checked separately.
- [ ] Add a licence.

## Rebuild

```
pip install -r requirements.txt
python fetch.py
python prepare.py && python run.py && pytest
```
