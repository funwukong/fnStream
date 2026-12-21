#!/usr/bin/env python3
"""性能基线测量（阶段 0）：合成数据测 CPU 热点路径，输出 JSON。

用法: python tools/perf_baseline.py [--json out.json]
不碰真实 state/网络：FNM_STATE_DIR 指向临时目录。
"""
from __future__ import annotations

import argparse
import gc
import json
import os
import statistics
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path

os.environ.setdefault("FNM_STATE_DIR", tempfile.mkdtemp(prefix="fnperf-"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))


def brief(i: int) -> dict:
    cats = ["tv", "movie", "anime", "variety", "doc"]
    return {
        "guid": f"g{i}", "title": f"狂飙之城第{i}季" if i % 97 == 0 else f"剧名{i}",
        "poster": "http://x/p.jpg", "year": "2024", "area": "内地",
        "actor": "张译/张颂文", "director": "徐纪周", "type_name": "国产剧",
        "catalog_cat": cats[i % len(cats)], "score": "8.0",
        "lines": {"线路1": [{"direct": True}]},
    }


def bench(name: str, fn, rounds: int = 7) -> dict:
    fn()  # warmup
    times = []
    for _ in range(rounds):
        gc.collect()
        t0 = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t0) * 1000)
    times.sort()
    return {"name": name, "p50_ms": round(statistics.median(times), 3),
            "p95_ms": round(times[min(len(times) - 1, int(len(times) * 0.95))], 3),
            "min_ms": round(times[0], 3)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="")
    args = ap.parse_args()
    results = []

    t0 = time.perf_counter()
    import search_rank
    import catalog as catalogmod
    results.append({"name": "import search_rank+catalog",
                    "p50_ms": round((time.perf_counter() - t0) * 1000, 3)})

    briefs5k = [brief(i) for i in range(5000)]
    briefs50k = [brief(i) for i in range(50000)]
    results.append(bench("search_rank.rank 5k briefs",
                         lambda: search_rank.rank(briefs5k, "狂飙")))
    results.append(bench("search_rank.rank 50k briefs",
                         lambda: search_rank.rank(briefs50k, "狂飙")))
    idx = search_rank.TitleIndex(briefs50k)
    results.append(bench("TitleIndex.search 50k (resident, indexed)",
                         lambda: idx.search("狂飙")))
    results.append(bench("linear title scan 50k (contains)",
                         lambda: [b for b in briefs50k if "狂飙" in b["title"]]))
    results.append(bench("linear cat filter 50k",
                         lambda: [b for b in briefs50k
                                  if b["catalog_cat"] == "tv"]))

    cat = catalogmod.Catalog()
    cat._dense.clear()
    key = catalogmod.Catalog._scope_key(catalogmod.AGG_SCOPE, "tv")
    cat._dense[key] = briefs50k
    results.append(bench("catalog.cached_dense tv limit=40 (50k resident)",
                         lambda: cat.cached_dense("tv", 40)))

    payload = {"dense": briefs5k}
    blob = json.dumps(payload, ensure_ascii=False)
    results.append({"name": "json payload size (5k briefs)",
                    "p50_ms": round(len(blob.encode()) / 1e6, 3),
                    "unit": "MB"})
    results.append(bench("json.dumps 5k briefs",
                         lambda: json.dumps(payload, ensure_ascii=False)))
    results.append(bench("json.loads 5k briefs",
                         lambda: json.loads(blob)))
    try:
        import orjson
        results.append(bench("orjson.dumps 5k briefs",
                             lambda: orjson.dumps(payload)))
        oblob = orjson.dumps(payload)
        results.append(bench("orjson.loads 5k briefs",
                             lambda: orjson.loads(oblob)))
    except ImportError:
        results.append({"name": "orjson", "p50_ms": -1, "note": "not installed"})

    tracemalloc.start()
    keep = [brief(i) for i in range(50000)]
    cur, _peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    results.append({"name": "memory 50k briefs resident",
                    "p50_ms": round(cur / 1e6, 2), "unit": "MB"})
    del keep

    out = {"python": sys.version.split()[0], "results": results}
    for r in results:
        unit = r.get("unit", "ms")
        print(f"{r['name']:<48} p50={r['p50_ms']} {unit}"
              + (f"  p95={r['p95_ms']} ms" if "p95_ms" in r else "")
              + (f"  ({r['note']})" if "note" in r else ""))
    if args.json:
        Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=1),
                                   encoding="utf-8")


if __name__ == "__main__":
    main()
