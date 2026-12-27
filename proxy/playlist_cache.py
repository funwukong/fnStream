"""播放列表缓存（阶段 3 从 hls_race.py 拆出）。

改写后清单短时缓存（字节上限+负缓存+单飞 Future）、HLS 长 URL 注册表。
"""
from __future__ import annotations

import asyncio
import threading
import time
import urllib.parse

from fnlog import get_logger

_log = get_logger("app")


def _now() -> float:
    return time.monotonic()


def _cache_budget_bytes(key: str, fallback: int) -> int:
    """缓存字节预算：实时读配置（管理页切档位立即生效）。

    config 在本模块是延迟导入（避免与 app.py 循环导入），这里同样延迟导入；
    任何异常都回落模块常量，保证淘汰循环不会因配置读失败而中断。"""
    try:
        import config as _cfg
        return _cfg.cache_budget_bytes(key)
    except Exception:
        _log.debug("_cache_budget_bytes failed", exc_info=True)
        return fallback




# ===== 起播速度优化：播放列表短时缓存/预热 =====
# 说明：分辨率（清晰度）探测模块已整体搁置（ffprobe/额外分片占用资源、慢源下不稳定），
# preset 线路菜单只显示线路名、不再追加分辨率；quality.py 仅保留 PNG 伪装分片解包用途。
# 后续有更优的识别方案再行接入。


# 改写后的媒体播放列表短时内存缓存，避免同一集起播/重试反复抓上游。
# 上游地址带时效签名，TTL 取短；只缓存成功结果。
_PLAYLIST_CACHE: dict[str, tuple[float, str]] = {}
_PLAYLIST_TTL = 120.0
# 点播清单（带 #EXT-X-ENDLIST）内容不可变，缓存可以放长——每次命中省一次
# 上游抓取与改写。取 10 分钟而非 30+：分片 URL 多带时效签名，缓存窗必须
# 明显短于签名有效期，宁可多抓一次也不能把过期清单塞给播放器。
# 直播清单（无 ENDLIST）仍用 120 秒。
_PLAYLIST_TTL_VOD = 600.0
_PLAYLIST_MAX_BYTES = 64 * 1024 * 1024  # 64MB：改写后清单单条可达 1MB+，
# 600 条数上限最坏 ~600MB；字节上限兜底，超限删最旧（清单可重新抓取生成）。
_PLAYLIST_SIZE: dict[str, int] = {}     # key -> 该条字节数（len(body)）
_PLAYLIST_BYTES = 0                     # 当前总量（运行值）
# 单飞：同一「集+线路」只允许一次在途抓取，预热与真正取 main 共用同一个 Future
_PLAYLIST_FUT: dict[str, asyncio.Future] = {}
# playlist 负缓存：失败 key 30s 内直接回 None 不重抓（播放器 3s
# 重试全量重抓死清单是日志同 URL 反复 502 的主因）。红果冷启动
# 不入负缓存（保留退避重试语义）。
_PLAYLIST_NEG: dict[str, float] = {}
_PLAYLIST_NEG_TTL = 8.0  # 瞬时失败(403签名/ConnectError)不锁30s，8s仍挡住3s重试风暴
# P2：负缓存条数上限与 LRU 淘汰。旧实现在写入时「超过 512 就整表 clear()」，
# 一次瞬时抖动会把全部失败保护清空、所有坏清单立刻重抓；改为淘汰最旧一条，
# 其余 key 的退避语义不变。（main 5989c7e 移植）
_PLAYLIST_NEG_MAX = 512


def _playlist_neg_put(key: str, until: float) -> None:
    _PLAYLIST_NEG[key] = until
    while len(_PLAYLIST_NEG) > _PLAYLIST_NEG_MAX:
        _PLAYLIST_NEG.pop(next(iter(_PLAYLIST_NEG)), None)


def trim_playlist_caches(level: int = 1) -> dict:
    """memguard 回调：裁 playlist 缓存一半+清负缓存（可重建）。"""
    neg = len(_PLAYLIST_NEG)
    _PLAYLIST_NEG.clear()
    target = len(_PLAYLIST_CACHE) // 2
    dropped = 0
    while len(_PLAYLIST_CACHE) > target:
        _playlist_cache_drop(next(iter(_PLAYLIST_CACHE)))
        dropped += 1
    return {"playlist_neg": neg, "playlist_dropped": dropped}


def _playlist_ttl_cfg(key: str, fallback: float) -> float:
    """读清单 TTL 配置并夹取（点播 60~3600 / 直播 30~600）；异常回落常量。"""
    try:
        from app import config as _c
        v = float(_c.read(key, fallback))
    except (TypeError, ValueError, OverflowError, ImportError,
            AttributeError):
        _log.debug("_playlist_ttl_cfg failed", exc_info=True)
        return fallback
    lo, hi = (60.0, 3600.0) if key == "playlist_ttl_vod" else (30.0, 600.0)
    return max(lo, min(hi, v))


def _playlist_ttl_for(body) -> float:
    """按清单类型返回缓存 TTL：点播（ENDLIST）长、直播/未知短。

    只看 #EXT-X-ENDLIST 这一个结构特征——它由源站写在媒体清单尾部，
    比按 URL 猜点播/直播可靠。TTL 每次实时读配置（可调；默认值与
    原常量一致：点播 600 秒、直播 120 秒）。"""
    if isinstance(body, str) and "#EXT-X-ENDLIST" in body:
        return _playlist_ttl_cfg("playlist_ttl_vod", _PLAYLIST_TTL_VOD)
    return _playlist_ttl_cfg("playlist_ttl_live", _PLAYLIST_TTL)


def _playlist_cache_drop(key: str) -> None:
    """删一条播放列表缓存，并同步扣减字节记账（外部直接赋值绕过记账时扣 0）。"""
    global _PLAYLIST_BYTES
    if _PLAYLIST_CACHE.pop(key, None) is not None:
        _PLAYLIST_BYTES = max(0, _PLAYLIST_BYTES - _PLAYLIST_SIZE.pop(key, 0))


def _rebuild_playlist_bytes() -> None:
    """外部直接改动 _PLAYLIST_CACHE（如测试/管理端 clear）后重建字节记账。"""
    global _PLAYLIST_BYTES
    _PLAYLIST_SIZE.clear()
    total = 0
    for k, (_ts, body) in _PLAYLIST_CACHE.items():
        s = len(body) if isinstance(body, str) else 0
        _PLAYLIST_SIZE[k] = s
        total += s
    _PLAYLIST_BYTES = total


def _playlist_cache_put(key: str, body: str) -> None:
    """有界写播放列表缓存：条数 600 + 字节 64MB 双上限，超限删最旧条目
    （dict 按插入序，最旧在队首；单条超限时保留该条，不清空整表）。"""
    global _PLAYLIST_BYTES
    _PLAYLIST_CACHE[key] = (_now(), body)
    if key in _PLAYLIST_SIZE:
        _PLAYLIST_BYTES -= _PLAYLIST_SIZE[key]
    _PLAYLIST_SIZE[key] = len(body) if isinstance(body, str) else 0
    _PLAYLIST_BYTES += _PLAYLIST_SIZE[key]
    if len(_PLAYLIST_SIZE) != len(_PLAYLIST_CACHE):
        _rebuild_playlist_bytes()
    _budget = _cache_budget_bytes("playlist_cache_mb", _PLAYLIST_MAX_BYTES)
    while (len(_PLAYLIST_CACHE) > 600
           or _PLAYLIST_BYTES > _budget) \
            and len(_PLAYLIST_CACHE) > 1:
        _playlist_cache_drop(next(iter(_PLAYLIST_CACHE)))

# 紧凑分片注册表：夸克/UC 转码 HLS 的签名分片 URL 极长（~600 字符，base64 后近千），
# 一部 90 分钟的片子上千分片会撑出 1MB+ 的清单，且每个分片 URL 超长，经外网网关
# （Lucky/nginx/fngateway）容易被长度/缓冲限制拦掉，播放器拿到清单却拉不到分片。
# 故把「清单ID + 序号 → 真实分片URL」留在服务端，清单里只给短 URL（~60 字符）。
_HLS_REG: dict[str, tuple[float, list[str]]] = {}
_HLS_REG_TTL = 3 * 3600.0
_HLS_LONG_URL = 320          # 分片 URL 超过该长度即走紧凑注册表
_HLS_REG_MAX = 4000
_HLS_REG_MAX_BYTES = 64 * 1024 * 1024  # 64MB：单条最坏 595 KiB（900 个
# 600 字符长 URL 分片），4000 条数上限最坏 2.4GB；字节上限兜底。64MB 可容
# 约 100 条重清单或数千条轻清单；注册表 3 小时 TTL，到期即失效，可再生。
# compact 注册表锁（批B-5a）：大清单 rewrite 在线程里登记注册表，
# 记账全局量须串行化；get/drop 同锁。锁只护注册表三件套，
# 不与其它锁嵌套（_cache_budget_bytes 只读配置）。
_HLS_REG_LOCK = threading.Lock()
_HLS_REG_SIZE: dict[str, int] = {}  # rid -> 该条字节数（sum(len(url))，
# 分片 URL 为 ASCII，字符数≈字节数）
_HLS_REG_BYTES = 0                  # 当前总量（运行值）


def _hls_reg_drop(rid: str) -> None:
    with _HLS_REG_LOCK:
        _hls_reg_drop_locked(rid)


def _hls_reg_drop_locked(rid: str) -> None:
    """删一条分片注册表，并同步扣减字节记账。"""
    global _HLS_REG_BYTES
    if _HLS_REG.pop(rid, None) is not None:
        _HLS_REG_BYTES = max(0, _HLS_REG_BYTES - _HLS_REG_SIZE.pop(rid, 0))


def _rebuild_hls_reg_bytes() -> None:
    """外部直接改动 _HLS_REG 后重建字节记账。"""
    global _HLS_REG_BYTES
    _HLS_REG_SIZE.clear()
    total = 0
    for rid, (_ts, urls) in _HLS_REG.items():
        s = sum(len(u) for u in urls)
        _HLS_REG_SIZE[rid] = s
        total += s
    _HLS_REG_BYTES = total


def _hls_reg_put(urls: list[str]) -> str:
    with _HLS_REG_LOCK:
        return _hls_reg_put_locked(urls)


def _hls_reg_put_locked(urls: list[str]) -> str:
    global _HLS_REG_BYTES
    import secrets
    rid = secrets.token_hex(6)
    _HLS_REG[rid] = (_now(), urls)
    if len(_HLS_REG_SIZE) != len(_HLS_REG):
        _rebuild_hls_reg_bytes()  # 外部直接改过注册表：重建记账（含新条）
    else:
        size = sum(len(u) for u in urls)
        _HLS_REG_SIZE[rid] = size
        _HLS_REG_BYTES += size
    # 按插入序（≈时间序）删最旧，不做全表排序；单条超限时保留该条
    _budget = _cache_budget_bytes("hls_reg_cache_mb", _HLS_REG_MAX_BYTES)
    while (len(_HLS_REG) > _HLS_REG_MAX
           or _HLS_REG_BYTES > _budget) \
            and len(_HLS_REG) > 1:
        _hls_reg_drop_locked(next(iter(_HLS_REG)))
    return rid


def _hls_reg_get(rid: str, i: int) -> str:
    with _HLS_REG_LOCK:
        ent = _HLS_REG.get(rid)
        if not ent:
            return ""
        ts, urls = ent
        if _now() - ts > _HLS_REG_TTL:
            _hls_reg_drop_locked(rid)
            return ""
        return urls[i] if 0 <= i < len(urls) else ""

# 哨兵：该线路解析后实为 mp4 直链（非 HLS），调用方应 302 到 direct
_NOT_HLS = object()

_PROBE_DIRECT_TIMEOUT = 5.0


def _url_shape(url: str) -> str:
    """只留 URL 形态（scheme://host/path 前缀），不记 query/fragment/token。"""
    try:
        parts = urllib.parse.urlsplit(str(url or ""))
        path = parts.path or ""
        if len(path) > 80:
            path = path[:80] + "\u2026"
        return f"{parts.scheme}://{parts.netloc}{path}" if parts.netloc else path
    except (ValueError, TypeError, AttributeError):
        return ""
