from wp.stream import EventLog, LRUTTL, Ring


def test_log_keeps_one_game_in_one_partition_in_order():
    log = EventLog(4)
    for i in range(10):
        log.append("g1", {"i": i})
    p = log.partition("g1")
    assert [e["i"] for e in log.read(p, 0)] == list(range(10))


def test_lru_and_ttl():
    now = [0.0]
    c = LRUTTL(capacity=2, ttl=5, clock=lambda: now[0])
    c.put("a", 1); c.put("b", 2); c.get("a"); c.put("c", 3)          # b is least recently used
    assert c.get("b") is None and c.get("a") == 1 and c.evictions == 1
    now[0] = 10
    assert c.get("a") is None and c.expired == 1


def test_ring_moves_about_a_quarter_when_adding_a_fourth_shard():
    keys = [f"k{i}" for i in range(5000)]
    r = Ring(["a", "b", "c"]); before = {k: r.node(k) for k in keys}
    r.add("d"); moved = sum(before[k] != r.node(k) for k in keys) / len(keys)
    assert 0.15 < moved < 0.35 and all(r.node(k) == "d" for k in keys if before[k] != r.node(k))
