"""分片多读共享缓存：多读命中、LRU 字节淘汰、TTL、超大片不缓存。"""
import sys, time
sys.path.insert(0, "proxy")
import segprefetch


def setup_function():
    segprefetch.clear()


def test_multi_read_hit():
    assert segprefetch.put("mg", "u1", 200, {}, b"x" * 100)
    for _ in range(5):
        hit = segprefetch.take("mg", "u1")
        assert hit is not None and hit[2] == b"x" * 100
    assert segprefetch.peek("mg", "u1") is not None


def test_lru_byte_eviction(monkeypatch):
    monkeypatch.setattr(segprefetch, "_cache_bytes_max", lambda: 1000)
    for i in range(6):
        segprefetch.put("mg", f"u{i}", 200, {}, b"x" * 200)
    # 预算 1000：最多留 5 片；再读 u5 续命后加新片淘汰最旧
    assert segprefetch.take("mg", "u0") is None
    assert segprefetch.take("mg", "u5") is not None
    segprefetch.put("mg", "u6", 200, {}, b"x" * 200)
    assert segprefetch.take("mg", "u6") is not None
    total = sum(len(v[3]) for v in segprefetch._cache.values())
    assert total <= 1000


def test_oversize_not_cached(monkeypatch):
    monkeypatch.setattr(segprefetch, "_cache_bytes_max", lambda: 1000)
    assert segprefetch.put("mg", "big", 200, {}, b"x" * 300) is False
    assert segprefetch.take("mg", "big") is None


def test_ttl_expiry(monkeypatch):
    segprefetch.put("mg", "u1", 200, {}, b"x" * 10)
    ts, st, hd, body = segprefetch._cache[("mg", "u1")]
    segprefetch._cache[("mg", "u1")] = (time.time() - 601, st, hd, body)
    assert segprefetch.take("mg", "u1") is None
