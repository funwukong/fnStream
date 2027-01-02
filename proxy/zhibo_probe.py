#!/usr/bin/env python3
"""直播线路测活（NAS 本地一轮探活，只显示活线路）。

口径（管理台/清单明示）：
- 触发：只有勾「订阅后测活」时订阅添加/刷新/启用成功后自动
  一轮并定时复测（默认每 6 小时）；未勾订阅后不测活。
  「立即测活」为手动测活，不受该开关限制。
- 判定：http(s) 线路 GET（带线路 UA/Referer，Range 首段）跟随
  重定向逐跳 SSRF 校验（私网遵循 allow_private_sources /
  private_source_hosts 既有口径，局域网线路需开私网源开关）；
  m3u8 清单 200 且含 #EXTM3U 与至少一条分片/变体 URI 为活；
  其它流 200/206 且读到字节为活。非 http(s)（rtmp/udp 等）
  记不支持、测活开启时不显示。
- 并发 32、单线超时 6 秒、读体上限 256KB，只探清单/首字节，
  不拉完整分片、不转码；整轮结果原子落盘后一次性切换显示集，
  测活期间继续显示上一轮活线（首轮完成前显示未测线）。
- 熔断：一轮 >=20 条且失败率 >=90% 判定 NAS 网络环境异常，
  不切换显示集（保留上一轮），状态行明示，避免断网把直播库清空。
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import time

_log = logging.getLogger(__name__)

CONCURRENCY = 32
TIMEOUT_S = 6.0
MAX_BODY = 256 * 1024
_task: asyncio.Task | None = None
_state: dict = {"running": False, "started_at": 0.0, "done": 0,
                "total": 0, "last_error": ""}


def url_key(url: str) -> str:
    return hashlib.sha256(str(url or "").strip().encode()).hexdigest()[:32]


def probe_state() -> dict:
    return dict(_state)


def _is_m3u8(url: str, content_type: str, body: bytes) -> bool:
    return (".m3u8" in url.lower().split("?")[0]
            or "mpegurl" in content_type.lower()
            or body.lstrip()[:7] == b"#EXTM3U")


def judge(url: str, status: int, content_type: str, body: bytes) -> tuple[bool, str]:
    """单线判定（纯函数，测试直达）。"""
    if status not in (200, 206):
        return False, f"HTTP {status}"
    if _is_m3u8(url, content_type, body):
        text = body.decode("utf-8", "ignore")
        if "#EXTM3U" not in text:
            return False, "清单格式无效"
        uris = [ln.strip() for ln in text.splitlines()
                if ln.strip() and not ln.strip().startswith("#")]
        if not uris:
            return False, "清单无分片"
        return True, ""
    if not body:
        return False, "无数据"
    return True, ""


async def _probe_one(client, line: dict, sem: asyncio.Semaphore) -> tuple[str, dict]:
    import netutil
    url = str(line.get("url") or "").strip()
    key = url_key(url)
    t0 = time.monotonic()
    if not url.lower().startswith(("http://", "https://")):
        return key, {"alive": 0, "lat_ms": 0, "err": "非http线路不支持测活",
                     "checked_at": time.time()}
    headers = {"User-Agent": str(line.get("ua") or "Mozilla/5.0"),
               "Range": f"bytes=0-{MAX_BODY - 1}"}
    if line.get("referer"):
        headers["Referer"] = str(line["referer"])
    async with sem:
        try:
            import httpx
            req = httpx.Request("GET", url, headers=headers)
            resp = await asyncio.wait_for(
                netutil.safe_send(client, req, stream=True,
                                  dns_timeout=3.0),
                timeout=TIMEOUT_S)
            try:
                body = await asyncio.wait_for(
                    netutil.read_limited(resp, MAX_BODY), timeout=TIMEOUT_S)
                ok, err = judge(str(resp.url), resp.status_code,
                                resp.headers.get("content-type", ""), body)
            finally:
                await resp.aclose()
        except (asyncio.TimeoutError, TimeoutError):
            ok, err = False, "超时"
        except (OSError, ValueError, RuntimeError) as exc:  # 单线失败不打死整轮
            _log.debug("zhibo probe line failed: %s", url[:80], exc_info=True)
            ok, err = False, type(exc).__name__
    return key, {"alive": 1 if ok else 0,
                 "lat_ms": int((time.monotonic() - t0) * 1000),
                 "err": err, "checked_at": time.time()}


async def run_round(lines: list[dict] | None = None) -> dict:
    """跑一轮测活并原子切换显示集；返回状态 dict。防重入。"""
    import zhibo as zb
    if _state["running"]:
        return {"running": True, "skipped": "已有一轮测活在跑"}
    if lines is None:
        lines = zb.raw_lines()
    # 同 URL 去重（多频道共用线路只探一次）
    uniq: dict[str, dict] = {}
    for ln in lines:
        uniq.setdefault(url_key(str(ln.get("url") or "")), ln)
    items = list(uniq.values())
    _state.update(running=True, started_at=time.time(), done=0,
                  total=len(items), last_error="")
    try:
        import netutil
        sem = asyncio.Semaphore(CONCURRENCY)
        results: dict[str, dict] = {}
        async with netutil.async_client(timeout=TIMEOUT_S) as client:
            async def _one(ln):
                k, r = await _probe_one(client, ln, sem)
                results[k] = r
                _state["done"] += 1
            await asyncio.gather(*[_one(ln) for ln in items])
        alive = sum(1 for r in results.values() if r["alive"] == 1)
        total = len(results)
        # 熔断：大面积失败先怀疑 NAS 网络，不清空显示集
        if total >= 20 and alive / total < 0.10:
            _state["last_error"] = (
                f"本轮 {alive}/{total} 活，疑似网络环境异常，"
                "保留上一轮活线未切换")
            zb.note_probe_round(total=total, alive=alive,
                                circuit_breaker=True)
            return {"running": False, "total": total, "alive": alive,
                    "circuit_breaker": True}
        zb.apply_probe_results(results)
        return {"running": False, "total": total, "alive": alive,
                "circuit_breaker": False}
    except (OSError, ValueError, RuntimeError) as exc:
        _log.debug("zhibo probe round failed", exc_info=True)
        _state["last_error"] = f"{type(exc).__name__}: {exc}"[:200]
        return {"running": False, "error": _state["last_error"]}
    finally:
        _state["running"] = False


def schedule(reason: str = "", *, manual: bool = False) -> bool:
    """调度一轮测活（事件循环内调用；已在跑则跳过）。

    自动触发（订阅后/定时）只有勾「订阅后测活」才跑；
    manual=True 为「立即测活」手动测活，不受开关限制。
    """
    global _task
    import zhibo as zb
    if _state["running"] or (not manual and not zb.probe_enabled()):
        return False
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        _log.debug("zhibo probe schedule without loop: %s", reason)
        return False
    if _task is not None and not _task.done():
        return False
    _task = loop.create_task(run_round(), name="zhibo-probe")
    _log.info("zhibo probe scheduled: %s", reason)
    return True


def due(now: float | None = None) -> bool:
    import zhibo as zb
    if not zb.probe_enabled() or _state["running"]:
        return False
    st = zb.probe_status()
    if not st.get("channels_total"):
        return False
    last = float(st.get("last_at") or 0)
    if not last:
        return True
    return (now or time.time()) - last >= zb.probe_interval_s()
