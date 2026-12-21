#!/usr/bin/env python3
"""多用户同播压测（本地模拟，不打真实源站）。

架构（三进程/线程隔离，CPU 只算 app 子进程）：
- mock HLS 源站：本进程 ThreadingHTTPServer，每分片故意延迟
  300-600ms（模拟慢 CDN）后发约 2MB TS 数据；统计源站命中数。
- fnstream app：真实 uvicorn 子进程（lifespan=off，手动注入
  ext/up client 与隔离 state，seed CMS 标题指向 mock 源站）。
  关 lifespan 是为了不跑预热/热榜等后台任务污染测量；播放链路
  （main.m3u8 改写、seg 流式转发、缓存/预取、连接池）走真实代码。
- 客户端：httpx 并发模拟 N 路用户，每路顺序拉 main.m3u8 + 10 个 seg。

场景：1/3/5/10 路不同片；5 路同片（缓存共享）；5 路同片复播（热缓存）。
输出每场景：首分片延迟 p50/max、每路总时长 p50/max、墙钟、
app CPU 秒/峰值 RSS、错误数、源站分片命中数。

用法: venv/bin/python tools/multi_play_bench.py [--segs 10] [--json out.json]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx

ROOT = Path(__file__).resolve().parents[1]
SEG_BYTES = 2 * 1024 * 1024
SEG_DATA = b"\x47" + b"\x40" * (SEG_BYTES - 1)
N_SEGS_IN_PLAYLIST = 20


class MockOrigin:
    """慢 CDN：分片延迟 300-600ms 后整片发出；记录命中。"""

    def __init__(self, delay=(0.3, 0.6)):
        self.delay = delay
        self.hits: dict[str, int] = {}
        self.lock = threading.Lock()
        self.rng = random.Random(42)
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *a):
                pass

            def do_GET(self):
                path = urlsplit(self.path).path
                with outer.lock:
                    outer.hits[path] = outer.hits.get(path, 0) + 1
                if path.endswith("/list.m3u8"):
                    movie = path.split("/")[1]
                    pl = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:6\n"
                    pl += "".join(
                        f"#EXTINF:6.0,\nseg{i}.ts\n"
                        for i in range(N_SEGS_IN_PLAYLIST))
                    pl += "#EXT-X-ENDLIST\n"
                    body = pl.encode()
                    self.send_response(200)
                    self.send_header("Content-Type",
                                     "application/vnd.apple.mpegurl")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if path.endswith(".ts"):
                    with outer.lock:
                        d = outer.rng.uniform(*outer.delay)
                    time.sleep(d)
                    self.send_response(200)
                    self.send_header("Content-Type", "video/mp2t")
                    self.send_header("Content-Length", str(len(SEG_DATA)))
                    self.end_headers()
                    try:
                        self.wfile.write(SEG_DATA)
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        self.thread = threading.Thread(
            target=lambda: self.server.serve_forever(poll_interval=0.02),
            daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"

    def seg_hits(self) -> int:
        with self.lock:
            return sum(v for k, v in self.hits.items() if k.endswith(".ts"))

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


RUNNER = r'''
import os, sys, json
from pathlib import Path
sys.path.insert(0, os.environ["BENCH_PROXY"])
os.environ.setdefault("FNM_STATE_DIR", os.environ["BENCH_STATE"])
os.environ["FNSTREAM_LEGACY_STATE_DIR"] = "none"
import httpx
import app as appmod
import config as configmod
import history as histmod
import providers
import store as storemod
import t4_media, t4_service

state = Path(os.environ["BENCH_STATE"]); state.mkdir(parents=True, exist_ok=True)
configmod._STATE = state / "config.json"
storemod._STATE = state / "titles.json"
histmod._STATE = state / "history.json"
cfg = configmod.Config(); cfg.save({"sources": [], "removed_ids": []})
store = storemod.Store(); hist = histmod.History()
appmod.config = cfg; appmod.store = store; appmod.history = hist
storemod.store = store
appmod.t4_service = t4_service.T4Service(store, cfg)
appmod.t4_media = t4_media.T4Media()
appmod.fnusersmod.resolve = lambda *a, **k: {
    "known": True, "guid": "admin-guid", "name": "admin",
    "is_admin": True, "token": "tok-admin"}
try:
    appmod.chart_cache._refreshing = True
except Exception:
    pass

base = os.environ["BENCH_ORIGIN"]
n = int(os.environ["BENCH_MOVIES"])
mgs = []
for i in range(n):
    src = {"id": "bench-src", "name": "Bench",
           "api": f"{base}/cms", "enabled": True}
    title = providers._map_vod({
        "vod_id": f"m{i}", "vod_name": f"压测片{i}", "type_name": "电影",
        "vod_year": "2026", "vod_play_from": "A",
        "vod_play_url": f"正片${base}/movie{i}/list.m3u8"}, src)
    briefs = store.remember_titles([title])
    mgs.append(storemod.media_guid(briefs[0]["guid"]))
Path(os.environ["BENCH_MGS"]).write_text(json.dumps(mgs))

def upstream(request):
    return httpx.Response(404, json={"code": -1, "msg": "nf", "data": None})

appmod.app.state.up = httpx.AsyncClient(
    transport=httpx.MockTransport(upstream))
appmod.app.state.ext = httpx.AsyncClient(
    trust_env=False, timeout=httpx.Timeout(30),
    limits=httpx.Limits(max_connections=200,
                        max_keepalive_connections=60,
                        keepalive_expiry=30.0))
appmod.app.state.poster = appmod.app.state.ext

import uvicorn
uvicorn.run(appmod.app, host="127.0.0.1",
            port=int(os.environ["BENCH_PORT"]),
            lifespan="off", log_level="warning")
'''


def proc_cpu_s(pid: int) -> float:
    try:
        parts = Path(f"/proc/{pid}/stat").read_text().split()
        ticks = int(parts[13]) + int(parts[14])
        return ticks / os.sysconf("SC_CLK_TCK")
    except Exception:
        return 0.0


def proc_rss_mb(pid: int) -> float:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    except Exception:
        pass
    return 0.0


async def play_one(client: httpx.AsyncClient, mg: str, n_segs: int) -> dict:
    t0 = time.perf_counter()
    errors = 0
    first_seg_ms = None
    try:
        r = await client.get(f"/v/media/online/{mg}/main.m3u8",
                             params={"index": 0, "line": "A"})
        if r.status_code != 200:
            return {"errors": 1, "first_seg_ms": None,
                    "total_ms": (time.perf_counter() - t0) * 1000,
                    "detail": f"main {r.status_code}"}
        seg_lines = [ln for ln in r.text.splitlines() if "/seg?u=" in ln]
        for i, ln in enumerate(seg_lines[:n_segs]):
            ts = time.perf_counter()
            async with client.stream("GET", ln) as resp:
                if resp.status_code != 200:
                    errors += 1
                    await resp.aread()
                    continue
                got = 0
                async for chunk in resp.aiter_bytes(256 * 1024):
                    if got == 0 and i == 0:
                        first_seg_ms = (time.perf_counter() - ts) * 1000
                    got += len(chunk)
                if got < SEG_BYTES * 0.9:
                    errors += 1
    except Exception as exc:  # noqa: BLE001
        return {"errors": errors + 1, "first_seg_ms": first_seg_ms,
                "total_ms": (time.perf_counter() - t0) * 1000,
                "detail": type(exc).__name__}
    return {"errors": errors, "first_seg_ms": first_seg_ms,
            "total_ms": (time.perf_counter() - t0) * 1000, "detail": ""}


async def scenario(base: str, mgs: list[str], n_segs: int) -> dict:
    async with httpx.AsyncClient(
            base_url=base, timeout=httpx.Timeout(120), trust_env=False,
            limits=httpx.Limits(max_connections=64)) as client:
        t0 = time.perf_counter()
        results = await asyncio.gather(
            *[play_one(client, mg, n_segs) for mg in mgs])
        wall = time.perf_counter() - t0
    firsts = sorted(r["first_seg_ms"] for r in results
                    if r["first_seg_ms"] is not None)
    totals = sorted(r["total_ms"] for r in results)
    return {
        "users": len(mgs), "wall_s": round(wall, 2),
        "first_seg_p50_ms": round(statistics.median(firsts)) if firsts else None,
        "first_seg_max_ms": round(firsts[-1]) if firsts else None,
        "total_p50_s": round(statistics.median(totals) / 1000, 2),
        "total_max_s": round(totals[-1] / 1000, 2),
        "errors": sum(r["errors"] for r in results),
        "details": [r["detail"] for r in results if r["detail"]],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--segs", type=int, default=10)
    ap.add_argument("--json", default="")
    args = ap.parse_args()

    origin = MockOrigin()
    tmp = tempfile.mkdtemp(prefix="fnbench-")
    port = 18765
    env = dict(os.environ,
               BENCH_PROXY=str(ROOT / "proxy"),
               BENCH_STATE=str(Path(tmp) / "state"),
               BENCH_ORIGIN=origin.base,
               BENCH_MOVIES="40",
               BENCH_MGS=str(Path(tmp) / "mgs.json"),
               BENCH_PORT=str(port),
               FNM_STATE_DIR=str(Path(tmp) / "state"))
    runner = Path(tmp) / "runner.py"
    runner.write_text(RUNNER)
    logf = open(Path(tmp) / "app.log", "w")
    proc = subprocess.Popen(
        [sys.executable, str(runner)], env=env,
        stdout=logf, stderr=subprocess.STDOUT, text=True)
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.time() + 60
        while time.time() < deadline:
            if proc.poll() is not None:
                out = Path(env["BENCH_MGS"]).parent.joinpath("app.log").read_text(errors="ignore")
                raise SystemExit(f"app 子进程退出:\n{out[-3000:]}")
            try:
                r = httpx.get(base + "/v/api/ext/status", timeout=2, trust_env=False)
                if r.status_code < 500:
                    break
            except Exception:
                time.sleep(0.3)
        else:
            raise SystemExit("app 60s 未就绪")
        mgs = json.loads(Path(env["BENCH_MGS"]).read_text())
        print(f"mock 源站 {origin.base}（分片 {SEG_BYTES//1024//1024}MB, "
              f"延迟 300-600ms）app {base} pid={proc.pid} "
              f"seed {len(mgs)} 部片")

        # (名称, mg 列表)；不同片场景用互不重叠的片，避免缓存串扰
        plan = [
            ("1路不同片", mgs[0:1]),
            ("3路不同片", mgs[1:4]),
            ("5路不同片", mgs[4:9]),
            ("10路不同片", mgs[9:19]),
            ("5路同片(冷)", [mgs[19]] * 5),
            ("5路同片(复播热缓存)", [mgs[19]] * 5),
        ]
        rows = []
        for name, use in plan:
            cpu0 = proc_cpu_s(proc.pid)
            hits0 = origin.seg_hits()
            peak = [proc_rss_mb(proc.pid)]
            stop = threading.Event()

            def sampler():
                while not stop.is_set():
                    peak[0] = max(peak[0], proc_rss_mb(proc.pid))
                    time.sleep(0.1)

            th = threading.Thread(target=sampler, daemon=True)
            th.start()
            res = asyncio.run(scenario(base, use, args.segs))
            stop.set()
            th.join(timeout=2)
            res.update(name=name,
                       app_cpu_s=round(proc_cpu_s(proc.pid) - cpu0, 2),
                       app_rss_peak_mb=round(peak[0]),
                       origin_seg_hits=origin.seg_hits() - hits0)
            rows.append(res)
            print(f"{name}: 墙钟{res['wall_s']}s 首片p50={res['first_seg_p50_ms']}ms"
                  f" max={res['first_seg_max_ms']}ms 每路总时长p50={res['total_p50_s']}s"
                  f" max={res['total_max_s']}s CPU={res['app_cpu_s']}s"
                  f" RSS峰值={res['app_rss_peak_mb']}MB 错误={res['errors']}"
                  f" 源站分片命中={res['origin_seg_hits']}"
                  + (f" {res['details']}" if res["details"] else ""))
            time.sleep(1)  # 让预取收尾，避免串到下一场景计数
        if args.json:
            Path(args.json).write_text(json.dumps(rows, ensure_ascii=False,
                                                  indent=1))
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        origin.stop()


if __name__ == "__main__":
    main()
