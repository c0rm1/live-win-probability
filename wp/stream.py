"""The live pipeline, in-process so it runs anywhere: an append-only partitioned event log (streaming, not a queue),
a consumer that scores each play, a consistent-hash ring of LRU+TTL cache shards, a read-through API, and metrics.

In production (deploy/) the log is Pub/Sub or Kafka, the shards are Redis, and the API is a container behind a CDN;
the logic is the same.
"""
from __future__ import annotations

import bisect
import hashlib
import time
from collections import OrderedDict, defaultdict

import numpy as np


# ---------------------------------------------------------------- the event log
class EventLog:
    """Partitioned, append-only. Consumers keep their own offsets, so many can read the same events (unlike a queue,
    where a message is consumed once)."""

    def __init__(self, partitions=4):
        self.parts = [[] for _ in range(partitions)]

    def partition(self, key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % len(self.parts)   # same game → same partition → ordered

    def append(self, key: str, event: dict) -> tuple[int, int]:
        p = self.partition(key); self.parts[p].append(event)
        return p, len(self.parts[p]) - 1

    def read(self, p: int, offset: int, max_n=100):
        return self.parts[p][offset:offset + max_n]


# ---------------------------------------------------------------- caches
class LRUTTL:
    """Least-recently-used eviction plus time-to-live expiry."""

    def __init__(self, capacity=1000, ttl=30.0, clock=time.monotonic):
        self.cap, self.ttl, self.clock = capacity, ttl, clock
        self.d: OrderedDict = OrderedDict()
        self.hits = self.misses = self.evictions = self.expired = 0

    def get(self, k):
        v = self.d.get(k)
        if v is None:
            self.misses += 1; return None
        val, exp = v
        if self.clock() > exp:
            del self.d[k]; self.expired += 1; self.misses += 1; return None
        self.d.move_to_end(k); self.hits += 1
        return val

    def put(self, k, val):
        self.d[k] = (val, self.clock() + self.ttl); self.d.move_to_end(k)
        while len(self.d) > self.cap:
            self.d.popitem(last=False); self.evictions += 1


class Ring:
    """Consistent hashing with virtual nodes: adding or removing a shard only moves ~1/n of the keys."""

    def __init__(self, nodes, vnodes=100):
        self.vnodes = vnodes; self.ring = []; self.owner = {}
        for n in nodes:
            self.add(n)

    @staticmethod
    def _h(s):
        return int(hashlib.sha1(s.encode()).hexdigest(), 16)

    def add(self, node):
        for i in range(self.vnodes):
            h = self._h(f"{node}#{i}"); bisect.insort(self.ring, h); self.owner[h] = node

    def remove(self, node):
        for i in range(self.vnodes):
            h = self._h(f"{node}#{i}"); self.ring.remove(h); del self.owner[h]

    def node(self, key):
        h = self._h(key); i = bisect.bisect(self.ring, h) % len(self.ring)
        return self.owner[self.ring[i]]


# ---------------------------------------------------------------- the service
class LiveWP:
    def __init__(self, model, shards=3, ttl=30.0, clock=time.monotonic):
        self.model = model
        self.log = EventLog()
        self.offsets = defaultdict(int)                  # consumer group 'scorer'
        self.store = {}                                   # the source of truth: latest WP per game
        self.shards = {f"cache-{i}": LRUTTL(ttl=ttl, clock=clock) for i in range(shards)}
        self.ring = Ring(self.shards)
        self.metrics = defaultdict(float); self.latency = []

    def publish(self, game_id, play_row):
        self.log.append(game_id, play_row); self.metrics["events_in"] += 1

    def consume(self):
        """Score every new event, write it to the store and through to the cache (write-through)."""
        import pandas as pd
        for p in range(len(self.log.parts)):
            batch = self.log.read(p, self.offsets[p])
            if not batch:
                continue
            t0 = time.perf_counter()
            df = pd.DataFrame(batch)
            wp = self.model.predict(df)
            for r, w in zip(batch, wp):
                home_wp = float(w if r["pos_home"] else 1 - w)
                val = {"game_id": r["game_id"], "play_id": r["play_id"], "home_wp": home_wp, "desc": r["desc"]}
                self.store[r["game_id"]] = val
                self.shards[self.ring.node(r["game_id"])].put(r["game_id"], val)
            self.offsets[p] += len(batch)
            self.latency.append((time.perf_counter() - t0) / len(batch)); self.metrics["events_scored"] += len(batch)

    def get(self, game_id):
        """Read-through: cache first, then the store (and refill the cache)."""
        t0 = time.perf_counter()
        c = self.shards[self.ring.node(game_id)]
        v = c.get(game_id)
        if v is None:
            v = self.store.get(game_id)
            if v is not None:
                c.put(game_id, v)
            self.metrics["cache_miss"] += 1
        else:
            self.metrics["cache_hit"] += 1
        self.metrics["api_requests"] += 1
        self.latency_api = getattr(self, "latency_api", []); self.latency_api.append(time.perf_counter() - t0)
        return v

    def slo(self, target_ms=250):
        lat = np.array(self.latency) * 1000
        api = np.array(getattr(self, "latency_api", [0])) * 1000
        return {"score_p50_ms_per_play": float(np.percentile(lat, 50)), "score_p99_ms_per_play": float(np.percentile(lat, 99)),
                "api_p50_ms": float(np.percentile(api, 50)), "api_p99_ms": float(np.percentile(api, 99)),
                "slo_target_ms": target_ms, "slo_met": bool(np.percentile(lat, 99) < target_ms and np.percentile(api, 99) < target_ms),
                "cache_hit_rate": self.metrics["cache_hit"] / max(1, self.metrics["api_requests"])}
