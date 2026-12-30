"""lifespan/预热（阶段 3 从 app.py 拆出）。"""
from __future__ import annotations

import asyncio
import contextlib
import os
import sys
import time
from pathlib import Path

from fastapi import FastAPI, Request

from app_utils import UPSTREAM_SOCK, self_transport_mounts
from fnlog import get_logger

_log = get_logger("app")


class _AppProxy:
    """经 app 模块全局解析（测试 patch app.config 等仍生效）。"""

    def __init__(self, name):
        object.__setattr__(self, "_name", name)

    def _target(self):
        import app as _app
        return getattr(_app, object.__getattribute__(self, "_name"))

    def __getattr__(self, item):
        return getattr(self._target(), item)

    def __call__(self, *a, **kw):
        return self._target()(*a, **kw)

    def __float__(self):
        return float(self._target())

    def __int__(self):
        return int(self._target())

    def __add__(self, other):
        return self._target() + other

    def __radd__(self, other):
        return other + self._target()

    def __sub__(self, other):
        return self._target() - other

    def __rsub__(self, other):
        return other - self._target()

    def __mul__(self, other):
        return self._target() * other

    def __rmul__(self, other):
        return other * self._target()

    def __lt__(self, other):
        return self._target() < other

    def __le__(self, other):
        return self._target() <= other

    def __gt__(self, other):
        return self._target() > other

    def __ge__(self, other):
        return self._target() >= other

    def __eq__(self, other):
        return self._target() == other

    def __hash__(self):
        return hash(self._target())

    def __contains__(self, item):
        return item in self._target()

    def __getitem__(self, item):
        return self._target()[item]

    def __setitem__(self, item, value):
        self._target()[item] = value

    def __delitem__(self, item):
        del self._target()[item]

    def __iter__(self):
        return iter(self._target())

    def __len__(self):
        return len(self._target())

    def __bool__(self):
        return bool(self._target())

    def __str__(self):
        return str(self._target())

    def __repr__(self):
        return repr(self._target())

    def __format__(self, spec):
        return format(self._target(), spec)



_BACKGROUND_TASKS = _AppProxy("_BACKGROUND_TASKS")
_agg_cache_clear = _AppProxy("_agg_cache_clear")
_managed_task = _AppProxy("_managed_task")
_restore_chart_bindings = _AppProxy("_restore_chart_bindings")
_schedule_routes_refresh = _AppProxy("_schedule_routes_refresh")
_sync_guoapp_live_source = _AppProxy("_sync_guoapp_live_source")
_zhibo_active = _AppProxy("_zhibo_active")
_zhibo_kick_refresh = _AppProxy("_zhibo_kick_refresh")
from contextlib import asynccontextmanager
catalog = _AppProxy("catalog")
catalogmod = _AppProxy("catalogmod")
chart_cache = _AppProxy("chart_cache")
chartmod = _AppProxy("chartmod")
config = _AppProxy("config")
ext_import_subscription = _AppProxy("ext_import_subscription")
hgdjmod = _AppProxy("hgdjmod")
import httpx
linepredict = _AppProxy("linepredict")
marks = _AppProxy("marks")
netutil = _AppProxy("netutil")
prewarm_persist_mode = _AppProxy("prewarm_persist_mode")
sourcehealth = _AppProxy("sourcehealth")
standalone_sources_active = _AppProxy("standalone_sources_active")
store = _AppProxy("store")
t4_media = _AppProxy("t4_media")
trim_search_caches = _AppProxy("trim_search_caches")
updater = _AppProxy("updater")

async def _pan_cache_cleanup_once(force: bool = False) -> dict:
    """对已登录的夸克/UC 各执行一次过期转存清理（P1-8）。

    调用点照搬上游 app.py:805-866（开关 pan_cache_cleanup_enabled 默认开、
    TTL pan_cache_ttl_hours 默认 6h、每小时跑一次）；但上游把
    @asynccontextmanager 误贴在这个普通 async 函数上（它没有 yield，
    await 调用会 TypeError，循环里的 except 会静默吞掉、清理实际从不跑），
    这里不抄那个装饰器。开关除循环里判断外，在这里也再判一次（单点关口，
    直接调本函数同样受开关约束）。执行实现是 fork 自写的
    pan/panuc.cleanup_expired；公开构建已删除 pan/panuc 模块时跳过。
    单模块失败只记日志，不影响播放。

    force=True：管理端「立即清理」用，无视自动清理开关，但仍按 TTL 删过期项。
    """
    out = {}
    try:
        cfg = config.get()
    except Exception:
        _log.debug("_pan_cache_cleanup_once failed", exc_info=True)
        return out
    if not force and not bool(cfg.get("pan_cache_cleanup_enabled", True)):
        return out
    # 保留期优先按天（1/3/7 天）；没设置时沿用旧的按小时配置。
    try:
        days = int(float(cfg.get("pan_cache_ttl_days", 0) or 0))
    except (TypeError, ValueError):
        days = 0
    if days > 0:
        ttl = days * 86400
    else:
        try:
            ttl = int(float(cfg.get("pan_cache_ttl_hours", 6) or 6)) * 3600
        except (TypeError, ValueError):
            ttl = 6 * 3600
    for name, modname in (("quark", "pan"), ("uc", "panuc")):
        try:
            mod = __import__(modname)
        except Exception:
            _log.debug("_pan_cache_cleanup_once failed", exc_info=True)
            continue
        try:
            if not getattr(mod, "logged_in", lambda: False)():
                continue
            res = await asyncio.to_thread(mod.cleanup_expired, ttl)
            if res and res.get("deleted"):
                _log.info("网盘缓存清理 %s 删除=%d 释放=%.1fMB",
                          name, res.get("deleted", 0),
                          res.get("freed", 0) / 1048576)
            if res and res.get("error"):
                _log.info("网盘缓存清理 %s 出错 errors=%s error=%s",
                          name, res.get("errors", 0), res.get("error"))
            out[name] = res
        except Exception:
            _log.info("网盘缓存清理失败 %s", name, exc_info=True)
    return out


# ---- P0：事件循环延迟探针（只读观测，不参与业务决策）----
# 看门狗通过 Unix socket 探活；当事件循环被同步 CPU/磁盘/预热占满时，
# 请求会排队到 timeout。这里用 asyncio 心跳测量 loop 延迟，并暴露
# 最近一次延迟与最大值，供 /_ext/healthz 与日志排障使用。
_LOOP_LAG_MS = 0.0
_LOOP_LAG_MAX_MS = 0.0
_LOOP_LAG_SAMPLES = 0
_LOOP_LAG_TASK = None
_LOOP_LAG_LAST_TS = 0.0


async def _loop_lag_probe(interval: float = 0.5) -> None:
    """轻量事件循环延迟探针；异常不影响主服务。"""
    global _LOOP_LAG_MS, _LOOP_LAG_MAX_MS, _LOOP_LAG_SAMPLES, _LOOP_LAG_LAST_TS
    while True:
        try:
            t0 = time.monotonic()
            await asyncio.sleep(interval)
            lag = max(0.0, (time.monotonic() - t0 - interval) * 1000.0)
            _LOOP_LAG_MS = round(lag, 2)
            _LOOP_LAG_MAX_MS = round(max(_LOOP_LAG_MAX_MS, lag), 2)
            _LOOP_LAG_SAMPLES += 1
            _LOOP_LAG_LAST_TS = time.monotonic()
            if lag >= 1000.0:
                _log.warning("event loop lag high: %.0fms", lag)
        except asyncio.CancelledError:
            raise
        except (RuntimeError, ValueError, TypeError, OSError):
            _log.debug("loop lag probe failed", exc_info=True)
            await asyncio.sleep(interval)


def loop_lag_snapshot() -> dict:
    """事件循环延迟快照（毫秒）；无采样时返回 0。"""
    age = (round(time.monotonic() - _LOOP_LAG_LAST_TS, 2)
           if _LOOP_LAG_LAST_TS else -1.0)
    return {"last_ms": _LOOP_LAG_MS, "max_ms": _LOOP_LAG_MAX_MS,
            "samples": _LOOP_LAG_SAMPLES, "age_s": age}


_HEALTH_THREAD_STOP = None


def _start_thread_health_server(path: str, lag_getter=None):
    """P0：独立线程 Unix socket 探活，不经过 asyncio 事件循环。

    看门狗探活此前走同一事件循环：预热/海报洪峰把 loop 占满时，健康请求
    一起排队超时，连续失败会误回滚。这里用阻塞线程直接应答 HTTP/1.0，
    事件循环卡住时仍能返回存活信号（只表示进程/线程活着，不代表业务可用）。
    """
    import socket as _sk
    import threading as _th
    if not hasattr(_sk, "AF_UNIX") or not path:
        return None
    try:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        srv = _sk.socket(_sk.AF_UNIX, _sk.SOCK_STREAM)
        srv.bind(path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            _log.debug("health socket chmod failed", exc_info=True)
        srv.listen(8)
        srv.settimeout(0.5)
    except OSError:
        _log.debug("thread health server unavailable", exc_info=True)
        return None
    stop = _th.Event()

    def _serve():
        while not stop.is_set():
            try:
                conn, _ = srv.accept()
            except _sk.timeout:
                continue
            except OSError:
                break
            try:
                conn.settimeout(1.0)
                try:
                    conn.recv(4096)
                except OSError:
                    pass
                try:
                    _lag = (lag_getter() if lag_getter is not None
                            else loop_lag_snapshot())
                    _lag_ms = float((_lag or {}).get("last_ms") or 0.0)
                    _lag_age = float((_lag or {}).get("age_s", -1.0))
                except (NameError, TypeError, ValueError, AttributeError):
                    _lag_ms = 0.0
                    _lag_age = -1.0
                body = (
                    '{"ok":true,"service":"fnstream","source":"thread",'
                    f'"loop_lag_ms":{_lag_ms:.1f},'
                    f'"loop_lag_age_s":{_lag_age:.2f}}}').encode()
                conn.sendall(
                    b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n"
                    b"Content-Length: " + str(len(body)).encode() +
                    b"\r\nConnection: close\r\n\r\n" + body)
            except OSError:
                _log.debug("thread health conn failed", exc_info=True)
            finally:
                try:
                    conn.close()
                except OSError:
                    pass
        try:
            srv.close()
        except OSError:
            pass
        try:
            os.unlink(path)
        except OSError:
            _log.debug("health socket cleanup failed", exc_info=True)

    t = _th.Thread(target=_serve, name="fnstream-health", daemon=True)
    t.start()
    return stop, t


def _stop_thread_health_server(handle) -> None:
    try:
        if handle:
            handle[0].set()
    except (AttributeError, TypeError, OSError):
        _log.debug("thread health stop failed", exc_info=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 修 bug「卡死无堆栈无法定位」：注册SIGUSR1堆栈转储，看门狗
    # 判定卡死杀进程前先发此信号，日志留下各线程堆栈定责。
    # 跨平台：Windows 的 faulthandler 没有 register，signal 也没有 SIGUSR1，
    # 直接调用会在 lifespan 启动阶段抛 AttributeError 导致整个服务起不来。
    try:
        import faulthandler as _fh
        import signal as _signal
        if hasattr(_fh, "register") and hasattr(_signal, "SIGUSR1"):
            # 转储写专用文件：默认 stderr 进 systemd journal，用户给的
            # fnlog 文件日志里永远看不到堆栈（真机三次冻结无堆栈）。
            _fh_path = None
            try:
                from fnlog import log_dir as _log_dir
                _fh_path = _log_dir() / "faulthandler.log"
                _fh_path.parent.mkdir(parents=True, exist_ok=True)
                _fh_file = open(_fh_path, "a", buffering=0)
                globals()["_faulthandler_file"] = _fh_file
                _fh.register(_signal.SIGUSR1, file=_fh_file,
                             all_threads=True, chain=False)
            except (ImportError, OSError, RuntimeError, ValueError,
                    AttributeError):
                _fh.register(_signal.SIGUSR1, all_threads=True, chain=False)
            _log.info("faulthandler SIGUSR1 dump -> %s", _fh_path or "stderr")
        else:
            _log.debug("faulthandler SIGUSR1 unavailable on this platform")
    except (ImportError, OSError, RuntimeError, ValueError, AttributeError):
        _log.warning("faulthandler register failed", exc_info=True)
    app.state.up = httpx.AsyncClient(
        transport=httpx.AsyncHTTPTransport(uds=UPSTREAM_SOCK),
        timeout=httpx.Timeout(120), trust_env=False)
    # ext 池宽走统一池宽表（批C 优化6：standard 200/60 与旧值
    # 等价，low 96/32、tiny 48/16 收紧）；启动期定型，运行期
    # 切档重启后生效（不断在途播放连接）。
    try:
        import config as _cfgmod
        _ext_limits = _cfgmod.pool_limits("ext")
    except (ImportError, AttributeError, TypeError, ValueError):
        _log.debug("ext pool limits read failed", exc_info=True)
        _ext_limits = {"max_connections": 200,
                       "max_keepalive_connections": 60}
    app.state.ext = httpx.AsyncClient(
        # 全端口兼容：自调用 host 走接管 socket，与对外端口解耦
        mounts=self_transport_mounts(),
        timeout=httpx.Timeout(30), trust_env=False, follow_redirects=True,
        limits=httpx.Limits(**_ext_limits,
                            keepalive_expiry=30.0))
    # 海报专用连接池（借鉴上游 poster_http）：与播放/预热/建库的 ext 池
    # 隔离，32 连接/keepalive 32/存活 300s，见 poster_proxy 常量说明。
    import poster_proxy as _poster_pool_mod
    app.state.poster = _poster_pool_mod.make_poster_client()
    app.state.stop_hot = asyncio.Event()
    # 标题池懒加载：构造/import 不再同步读 titles.db（4006 条约
    # 0.4s），启动即后台载入，首次请求访问时未就绪则等待剩余
    # 时间（Store._ensure_loaded 单飞，不丢数据）。
    try:
        store.start_background_load()
    except (AttributeError, RuntimeError):
        _log.debug("store background load kick failed", exc_info=True)
    catalog.set_task_registrar(lambda coro, *, name: _managed_task(coro, name=name))
    # 小内存限额（上游 1.4.14）：注册可裁缓存回调 + 看门狗；normal 档
    # 目标线宽松，大内存机器基本不触发。失败不阻断启动。
    try:
        import memguard as _mg
        _mg.register("catalog", catalog.trim_memory)
        _mg.register("search_cache", trim_search_caches)
        import poster_proxy as _pp
        _mg.register("poster", _pp.trim_poster_caches)
        import hls_race as _hr
        _mg.register("playlist", _hr.trim_playlist_caches)
        import segprefetch as _sp
        _mg.register("seg_prefetch", _sp.trim_cache)
        # 搜索/建库/翻页长驻池（netutil）：内存压力时关池释放空闲连接
        _mg.register("source_pools", netutil.trim_pooled_clients)
        # 大缓存补注册：独立库 merged/线路记忆/_SEG_OK_CACHE/store/
        # item_list/mediadb/pansou/seg tee/zhibo（memguard 内实现，
        # 分档裁剪、只裁可重建内容；start_watchdog 也会幂等注册）
        _mg.register_defaults()
        _mg.start_watchdog()
        _log.info("memory guard ready: %s", _mg.describe())
    except (ImportError, AttributeError, RuntimeError, OSError) as exc:
        _log.warning("memory guard unavailable: %s", exc)
    # P0：事件循环延迟探针（与看门狗探活互补，用于定位事件循环被占满）。
    app.state.loop_lag_task = _managed_task(_loop_lag_probe(), name="loop-lag-probe")
    # P0：独立线程探活 socket（不经过事件循环；看门狗优先探测此 socket）。
    _hs_path = os.environ.get("FNM_HEALTH_SOCK", "")
    app.state.health_thread = (_start_thread_health_server(
        _hs_path, lag_getter=loop_lag_snapshot)
                               if _hs_path else None)
    # 红果已移除：启动时 kick 一次仅清理旧版残留引擎孤儿进程
    # （kick_refresh 已是 no-op 建库），不停掉它会继续占 CPU。
    hgdjmod.kick_refresh()
    app.state.hot_task = _managed_task(_hot_worker(app), name="hot-worker")
    # 重启后后台预热热门四库首屏（纯 CMS 冠军线），消除冷启动首批片慢/无线路
    app.state.startup_warm = _managed_task(startup_prewarm_hot(), name="startup-prewarm")

    # 网盘转存缓存定时清理（默认保留 6h，每小时检查；配置关闭则不跑）。
    async def _pan_cache_loop():
        try:
            await asyncio.sleep(90)  # 启动后等服务稳定再首轮
            while True:
                try:
                    if bool(config.read("pan_cache_cleanup_enabled",True)):
                        await _pan_cache_cleanup_once()
                except Exception:
                    _log.debug("_pan_cache_loop failed", exc_info=True)
                    pass
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
    app.state.pan_cache_task = _managed_task(_pan_cache_loop(), name="pan-cache-cleanup")

    # 运行缓存自动定时清理（v1.2.10，v1.2.11 修）：每 N 小时清一次搜索/榜单/
    # 海量库缓存，并**增量重建**路由与榜单。
    #
    # 旧实现（1.2.10/1.2.11）有三个真机问题，这里一并修掉：
    #  1) 先 catalog.reset() 再重建：reset 会清空内存路由并删掉 state/routes.json，
    #     随后 refresh_routes 若超时（154 个源，90s 根本不够）就只剩空目录树，
    #     分类库/虚拟库整片变空 —— 这就是「升级后缓存数据不对劲」的主因。
    #     现在改成先 force 全量重探、成功才替换，失败保留旧路由继续服务。
    #  2) chart_cache.reset() 无条件清空榜单并写 last_error="已手动清空"，
    #     每 6 小时把热门榜单打空一次。现在只在榜单明显过期（超过 2 个周期）
    #     时才清，避免无谓打空。
    #  3) _AGG_CACHE.clear() 不同步重建字节记账，预算判断会按陈旧总量误淘汰。
    #     现在清完立即 _rebuild_agg_bytes()。
    # 另外修 next_run 的计算时机：原实现是在 sleep 之后才写 next_run，
    # 前 N 小时状态接口显示 None；现在进入循环就先算出下次时间。
    async def _auto_cache_clear_loop():
        try:
            await asyncio.sleep(120)  # 启动后等服务稳定再进入计时
            while True:
                interval_h = 6
                try:
                    interval_h = max(1, min(72,
                                            int(config.read("auto_cache_clear_hours", 6))))
                except (TypeError, ValueError, OverflowError):
                    pass
                interval_s = interval_h * 3600
                if bool(config.read("auto_cache_clear_enabled", True)):
                    app.state.auto_cache_next_run = time.time() + interval_s
                else:
                    app.state.auto_cache_next_run = None
                await asyncio.sleep(interval_s)
                if not bool(config.read("auto_cache_clear_enabled", True)):
                    app.state.auto_cache_next_run = None
                    continue
                started = time.monotonic()
                # 1) 搜索/聚合缓存：清完即同步清字节记账（P1-C9，走统一函数）。
                _agg_cache_clear()
                # 2) 榜单：只在明显过期时清，避免每轮把热门榜打空
                try:
                    # charts.py 提供 stale(interval) 与 status()；没有 meta()。
                    # 只在榜单明显过期（超过 2 个清理周期）时才清，避免把
                    # 每 6 小时正常刷新过的热门榜无谓打空。
                    if chart_cache.stale(interval_s * 2):
                        chart_cache.reset()
                        _log.info("auto cache clear: charts stale, reset")
                except Exception:  # noqa: BLE001
                    _log.debug("auto cache clear: chart reset skipped",
                               exc_info=True)
                # 3) 目录路由：force 全量重探，成功才替换；失败保留旧路由。
                # P0：与后台预热共用同一道门，避免定时重建与分类预热叠加
                # 把单事件循环饿死（日志 23:04/23:06 连环看门狗重启）。
                rebuilt = False
                if _prewarm_try_acquire():
                    try:
                        await asyncio.wait_for(
                            catalog.refresh_routes(config.enabled_sources(),
                                                   force=True),
                            timeout=catalogmod.REFRESH_FULL_WAIT_TIMEOUT)
                        rebuilt = True
                    except Exception:  # noqa: BLE001
                        _log.info("auto cache clear: catalog rebuild failed/timeout, "
                                  "keeping previous routes", exc_info=True)
                    finally:
                        _prewarm_release()
                else:
                    _log.info("auto cache clear: background prewarm active, "
                              "skip catalog rebuild this round")
                app.state.auto_cache_last_run = time.time()
                app.state.auto_cache_next_run = time.time() + interval_s
                _log.info("auto cache clear done in %.1fs "
                          "(agg cleared; charts=%s; catalog rebuilt=%s; next in %dh)",
                          time.monotonic() - started,
                          "reset" if not rebuilt else "kept",
                          rebuilt, interval_h)
        except asyncio.CancelledError:
            pass
    app.state.auto_cache_clear_task = _managed_task(
        _auto_cache_clear_loop(), name="auto-cache-clear")

    # 方案B（上游 v0.2.69 chartbind）：persist 模式下从磁盘恢复榜单绑定（线路），
    # 重启后热门片无需重新全网搜源。恢复的绑定只作起播种子，起播仍走竞速。
    # （fork 的 ChartCache 在 import 时已从 state/charts.json 读盘，无需再 load。）
    # 恢复会读写 store：放后台线程等标题池懒加载落定，不在
    # lifespan 同步段堵事件循环（预热在 +4s/+8s，恢复先行完成）。
    async def _restore_bindings_bg():
        try:
            _n = await asyncio.to_thread(_restore_chart_bindings)
            if _n:
                _log.info("chart bindings restored on startup: %d", _n)
        except Exception as exc:  # noqa: BLE001
            _log.warning("chart binding restore failed: %s", exc)
    app.state.chart_restore_task = _managed_task(
        _restore_bindings_bg(), name="chart-bindings-restore")
    # 方案B：同时恢复冠军线记忆（重启即秒播，不用现建播放清单）
    try:
        if prewarm_persist_mode():
            linepredict.set_persist(True)
    except Exception:  # noqa: BLE001
        _log.debug("lifespan failed", exc_info=True)
        pass

    # 源健康画像：每 5 分钟把内存统计落盘一次（热路径零 IO）
    async def _health_flush_loop():
        while True:
            await asyncio.sleep(300)
            try:
                await asyncio.to_thread(sourcehealth.flush)
            except Exception:
                _log.debug("_health_flush_loop failed", exc_info=True)
                pass
    app.state.health_task = _managed_task(_health_flush_loop(), name="source-health-flush")

    # 片库健康检查：每日凌晨 3 点自动跑一次，结果落盘管理台可见，不推送。
    import healthcheck as _hcmod
    app.state.stop_healthcheck = asyncio.Event()
    app.state.healthcheck_task = _managed_task(
        _hcmod.daily_loop(app.state.stop_healthcheck),
        name="library-healthcheck")

    # 源池定时快检/每日快照（新增模块，设置默认关；只读源池设置）。
    import sourcepool as _poolmod
    app.state.stop_sourcepool = asyncio.Event()
    app.state.sourcepool_task = _managed_task(
        _poolmod.periodic_loop(config, app.state.stop_sourcepool),
        name="sourcepool-periodic")


    # 后台只读检查 GitHub 更新（仅提示，绝不自动安装）
    app.state.stop_update = asyncio.Event()
    app.state.update_task = _managed_task(
        updater.periodic_loop(app.state.stop_update), name="update-check")

    # guoapp 已装模块每 24 小时自动检测更新（未装不自动装，失败保留旧版）。
    async def _guoapp_update_loop():
        try:
            await asyncio.sleep(600)  # 启动后等服务稳定
            while True:
                try:
                    import guoapp as _guo
                    if _guo.due_for_check():
                        await asyncio.to_thread(_guo.check_updates)
                        _agg_cache_clear()
                        _schedule_routes_refresh()
                except (ImportError, OSError, ValueError, RuntimeError):
                    _log.debug("_guoapp_update_loop failed", exc_info=True)
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
    app.state.guoapp_update_task = _managed_task(
        _guoapp_update_loop(), name="guoapp-update-check")

    # 订阅按各自周期有界刷新（移植上游 beta.3，B8）：单次≤5、并发≤2、
    # 连续失败 3 次暂停；失败保留旧源，不在起播/搜索关键路径执行。
    async def _refresh_subscription(url: str):
        class _Req:
            async def json(self):
                return {"url": url}
        resp = await ext_import_subscription(_Req())
        # fork 的 ext_import_subscription 成功返回 dict，失败返回 JSONResponse
        code = resp.get("code") if isinstance(resp, dict) else 502
        if code != 0:
            msg = resp.get("msg") if isinstance(resp, dict) else ""
            raise RuntimeError(msg or "订阅刷新失败")
    import subscriptions as _subsmod
    app.state.subscription_task = _subsmod.start_scheduler(_refresh_subscription)


    try:
        yield
    finally:
        app.state.stop_hot.set()
        app.state.hot_task.cancel()
        try:
            app.state.pan_cache_task.cancel()
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            app.state.auto_cache_clear_task.cancel()
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            await app.state.hot_task
        except (asyncio.CancelledError, Exception):
            pass
        try:
            _lag_task = getattr(app.state, "loop_lag_task", None)
            if _lag_task is not None:
                _lag_task.cancel()
            _hs = getattr(app.state, "health_thread", None)
            if _hs is not None:
                _stop_thread_health_server(_hs)
                app.state.health_thread = None
        except (AttributeError, RuntimeError, TypeError, ValueError):
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            app.state.health_task.cancel()
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            await asyncio.to_thread(sourcehealth.flush)
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            app.state.stop_update.set()
            app.state.update_task.cancel()
            await app.state.update_task
        except (asyncio.CancelledError, Exception):
            pass
        try:
            app.state.stop_healthcheck.set()
            app.state.healthcheck_task.cancel()
            await app.state.healthcheck_task
        except (asyncio.CancelledError, Exception):
            pass
        try:
            app.state.stop_sourcepool.set()
            app.state.sourcepool_task.cancel()
            await app.state.sourcepool_task
        except (asyncio.CancelledError, Exception):
            pass
        try:
            _sub_task = getattr(app.state, "subscription_task", None)
            if _sub_task is not None:
                _sub_task.cancel()
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            _warm_task = getattr(app.state, "startup_warm", None)
            if _warm_task is not None:
                _warm_task.cancel()
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        try:
            # 独立库受管任务（providers registrar）关停统一取消收尾，
            # 不留深翻任务在关机后继续打 sidecar。
            import providers as _providers
            await _providers.shutdown_standalone_tasks()
        except (ImportError, AttributeError, RuntimeError):
            _log.debug("standalone tasks shutdown failed", exc_info=True)
        try:
            catalog.set_task_registrar(None)
            for _task in list(_BACKGROUND_TASKS):
                if _task is not asyncio.current_task():
                    _task.cancel()
            if _BACKGROUND_TASKS:
                await asyncio.gather(*list(_BACKGROUND_TASKS), return_exceptions=True)
        except Exception:
            _log.debug("catalog task registrar cleanup failed", exc_info=True)
        await t4_media.metadata.close()
        await app.state.up.aclose()
        await app.state.ext.aclose()
        _poster_client = getattr(app.state, "poster", None)
        if _poster_client is not None:
            await _poster_client.aclose()
        # 搜索/建库/翻页长驻池关机真关闭（租约 aclose 只归还不关池）
        try:
            await netutil.close_pooled_clients()
        except (RuntimeError, OSError, ValueError):
            _log.debug("source pools close failed", exc_info=True)
        # 关闭前把防抖未落盘的在线资源缓存同步写一次（issue #42 异步落盘配套）
        try:
            await asyncio.to_thread(store.close)
        except Exception:
            _log.debug("lifespan failed", exc_info=True)
            pass
        # P2：收藏/已看元信息是防抖落盘，关机前同步刷一次，避免丢最后 3s。
        try:
            await asyncio.to_thread(marks.flush)
        except (OSError, RuntimeError, ValueError, TypeError, KeyError,
                AttributeError):
            _log.debug("marks flush failed", exc_info=True)


# 内存工人 3：海量首屏预热并发度与每轮总预算。旧版 10 类串行、每类
# 25s 超时，理论最坏 10x25=250s/轮，队尾分类要等前面慢源；4 路并
# 发 + 120s 总预算后，慢源最多拖住一轮预算，不再拖垮整轮。信号量
# 只限流、不多发请求，不放大对源站的压力。
HOT_PREWARM_CONCURRENCY = 4
HOT_PREWARM_BUDGET_SECONDS = 120.0
# 启动预热全局后台预算（冻结根因④）：路由+分类+独立库三阶段
# 共用一个总截止，独立库阶段信号量 2 且逐源先等前台空闲
# （忙则跳过本源，下轮 _hot_worker 再试）；旧版独立库与分类
# 共用信号量 4、全源 gather 无前台让路，启动后用户打开影视
# 与几十个独立库首屏构建抢 loop/连接池。
STARTUP_PREWARM_BUDGET_SECONDS = 60.0
STARTUP_STANDALONE_CONCURRENCY = 2
STARTUP_STANDALONE_PER_SOURCE_TIMEOUT = 12.0
# 修 bug「打开影视卡死崩溃-启动预热双路重叠饿死事件循环」：
# startup_prewarm_hot（启动+8s）与 _hot_worker（启动+4s、每300s）
# 原先各跑一份分类预热，叠加建库探测/独立库深翻/健康探测把单
# worker 事件循环饿死到 healthz 连续6次无响应被看门狗杀、重启后
# 预热再重演成环（2026-12-17真机日志15:03/15:08/15:31/15:35）。
# 全局预热门：同一时刻只跑一轮预热，后到者直接跳过（预热是
# 锦上添花，丢一轮无害，下轮300s再试），不排队叠加。
_PREWARM_ACTIVE = False


def _sync_prewarm_active_to_app() -> None:
    """app.py 以 by-value 方式再导出 _PREWARM_ACTIVE（bool 不可变），
    占门/释放时同步回 app 模块，测试读 appmod._PREWARM_ACTIVE 才真实。"""
    _app = sys.modules.get("app")
    if _app is not None:
        try:
            _app._PREWARM_ACTIVE = _PREWARM_ACTIVE
        except (AttributeError, TypeError):
            _log.debug("prewarm active sync to app failed", exc_info=True)


def _app_callable(name: str, fallback):
    """优先取 app 模块上的同名可调用（测试 patch appmod.<name> 生效），
    未加载/无此名时用本模块实现。"""
    _app = sys.modules.get("app")
    fn = getattr(_app, name, None) if _app is not None else None
    return fn if callable(fn) else fallback


def _prewarm_try_acquire() -> bool:
    global _PREWARM_ACTIVE
    if not _PREWARM_ACTIVE:
        # 外部直接写 appmod._PREWARM_ACTIVE=True 时同样视为门被占用。
        _app = sys.modules.get("app")
        if _app is not None and getattr(_app, "_PREWARM_ACTIVE", False) is True:
            _PREWARM_ACTIVE = True
    if _PREWARM_ACTIVE:
        return False
    _PREWARM_ACTIVE = True
    _sync_prewarm_active_to_app()
    return True


def _prewarm_release() -> None:
    global _PREWARM_ACTIVE
    _PREWARM_ACTIVE = False
    _sync_prewarm_active_to_app()


async def _prewarm_catalog(budget: float = HOT_PREWARM_BUDGET_SECONDS) -> None:
    """预热海量首屏：各分类 gather + 信号量并发，不再串行等慢源。

    每类仍是 get_window(cat, 0, 22) + 25s 单类超时；整轮再加总预算，
    超时后未完成的分类直接取消、本轮已预热的分类保留，下轮再试。
    修 bug「打开影视卡死崩溃-启动预热双路重叠」：已有预热在跑
    （启动预热或上一轮）时整轮跳过，不与之叠加抢事件循环。
    """
    if not _prewarm_try_acquire():
        _log.info("catalog prewarm skipped: another prewarm active")
        return
    try:
        await _app_callable("_prewarm_catalog_inner",
                            _prewarm_catalog_inner)(budget)
    finally:
        _prewarm_release()


async def _prewarm_catalog_inner(budget: float) -> None:
    sem = asyncio.Semaphore(HOT_PREWARM_CONCURRENCY)

    async def warm_one(cat: str) -> None:
        async with sem:
            try:
                if catalog.available(cat):
                    await asyncio.wait_for(catalog.get_window(cat, 0, 22),
                                           timeout=25)
            except Exception:
                _log.debug("_prewarm_catalog failed", exc_info=True)
                pass

    try:
        await asyncio.wait_for(
            asyncio.gather(
                *[warm_one(c) for c, _t, _x in catalogmod.visible_categories()],
                return_exceptions=True),
            timeout=budget)
    except asyncio.TimeoutError:
        _log.warning("catalog prewarm exceeded %.0fs budget; "
                     "keeping warmed categories", budget)


async def _prewarm_ai_adult_first_page(timeout: float = 10.0) -> None:
    """P0：ai_adult 聚合库首屏低优先级预热（独立开关 + 有路由才跑）。

    放在普通分类预热之后、独立任务中执行，避免与主预热抢同一信号量；
    只预热首屏窗口，让用户首次进入命中 dense 缓存，而不是吃满 6s 窗口。
    """
    try:
        if not catalogmod._welfare_on():
            return
        if not catalog.available(catalogmod.AI_ADULT_CAT):
            return
        await asyncio.wait_for(
            catalog.get_window(catalogmod.AI_ADULT_CAT, 0, 22),
            timeout=timeout)
    except asyncio.CancelledError:
        raise
    except (OSError, ValueError, TypeError, KeyError, AttributeError,
            RuntimeError, asyncio.TimeoutError):
        _log.debug("ai_adult first page prewarm skipped", exc_info=True)


def schedule_prewarm_title(og: str, index: int = 0) -> None:
    """v0.2.42 按需模式：不为海报/搜索列表后台预热线路。移植上游现状（B18）。

    上游当前版本同样是空操作：浏览到哪预热到哪由 linepredict/browse_probe
    负责，不再为单个标题建后台预热任务。保留空函数供调用点兼容。
    """
    return None


async def startup_prewarm_hot() -> None:
    """重启后的轻量启动任务（移植上游 B18-prewarm）。

    历史教训：全量后台预热（逐片 resolve / 无界翻页拉取）会长期抢占事件循环与
    HTTP 连接池，把海报回源从亚秒拖到几十秒、并引发媒体库加载慢/网络错误。
    现仅在启动后刷新【海量库内存路由】（轻量、必要，决定海量库能否出卡片）
    与各分类/独立源库首屏窗口；所有影片级的探活/建清单一律改为按需：
    用户浏览到哪、schedule_prewarm_title 预热到哪，点击时现场竞速，
    不产生常驻后台重任务。
    注意：_hot_worker 启动 4s 后也会做路由刷新 + 首屏预热并每 300s 轮询；
    本任务是一次性启动预热，两者首轮重叠时后者命中内存/dense 缓存，开销有限。
    """
    try:
        await asyncio.sleep(8)
        if not bool(config.read("linepredict_enabled",True)):
            return
        # 修 bug「打开影视卡死崩溃-启动预热双路重叠」：启动预热
        # 全程占预热门，_hot_worker 的分类预热轮次自动跳过让路。
        if not _prewarm_try_acquire():
            _log.info("startup prewarm skipped: another prewarm active")
            return
        _deadline = asyncio.get_running_loop().time() \
            + STARTUP_PREWARM_BUDGET_SECONDS
        try:
            if catalog.routes_stale():
                await asyncio.wait_for(
                    catalog.refresh_routes(config.enabled_sources()), timeout=catalogmod.REFRESH_WAIT_TIMEOUT)
                _log.info("startup catalog routes refreshed (on-demand mode)")
            # 预热海量库各分类首页到 dense 缓存：TV/盒子/安卓启动会并发拉取多个媒体库，
            # 未预热时每个 catalog 首页（客户端首屏 page_size=72，约 4 个 CMS 分页）都要
            # 现场跨源深翻（实测 0.9~3.9s），与二级目录冷片搜索争抢事件循环/连接池，把
            # folder 搜索从亚秒拖到 1.5s+ 触发安卓占位。预热 80 条覆盖首屏，库根命中内存。
            # 与 _prewarm_catalog 同一并发纪律（信号量 4）：旧版 20 类
            # 无界 gather + 独立源库再无界 gather，与 _hot_worker 首轮
            # 预热重叠时把连接池/事件循环占满，真机表现为探活连续
            # 失败被看门狗误杀、重启后预热再触发下一轮（2026-12-15）。
            _warm_sem = asyncio.Semaphore(HOT_PREWARM_CONCURRENCY)

            async def _warm_one(cat):
                async with _warm_sem:
                    try:
                        if catalog.available(cat):
                            await catalog.get_window(cat, 0, 80)
                    except Exception:
                        _log.debug("startup prewarm warm_one failed: cat=%s",
                                   cat, exc_info=True)
                        pass

            try:
                await asyncio.wait_for(
                    asyncio.gather(*[_warm_one(c)
                                     for c, _t, _ in catalogmod.CATALOG_CATEGORIES]),
                    timeout=max(1.0, min(
                        30.0,
                        _deadline - asyncio.get_running_loop().time())))
                _log.info("startup catalog home prewarmed")
            except Exception:
                _log.info("startup catalog home prewarm partial", exc_info=True)
            # 预热 standalone 独立源库首屏窗口：这些库根首次打开要跨四类深翻
            # （1~5s），与二级目录冷片搜索争抢连接池。预热后命中短时缓存，秒回。
            _sa_sem = asyncio.Semaphore(STARTUP_STANDALONE_CONCURRENCY)

            async def _warm_standalone(sid):
                # 前台让路：用户已在载入时跳过本源预热（不排队
                # 挤占），信号量 2 封顶并发构建数。
                try:
                    import foreground as _fg
                    if not await _fg.wait_idle(timeout=8.0):
                        return
                except (ImportError, RuntimeError):
                    _log.debug("foreground gate unavailable",
                               exc_info=True)
                async with _sa_sem:
                    if asyncio.get_running_loop().time() >= _deadline:
                        return
                    try:
                        if catalog.standalone_available(sid):
                            await asyncio.wait_for(
                                catalog.standalone_window(sid, 0, 72),
                                timeout=STARTUP_STANDALONE_PER_SOURCE_TIMEOUT)
                    except Exception:
                        _log.debug("startup prewarm warm_standalone failed: sid=%s",
                                   sid, exc_info=True)
                        pass
            try:
                await asyncio.wait_for(
                    asyncio.gather(*[_warm_standalone(s["id"])
                                     for s in standalone_sources_active()]),
                    timeout=max(1.0, min(
                        30.0,
                        _deadline - asyncio.get_running_loop().time())))
                _log.info("startup standalone home prewarmed")
            except Exception:
                _log.info("startup standalone prewarm partial", exc_info=True)
        except asyncio.CancelledError:
            raise
        except Exception:
            _log.info("startup catalog routes warm skipped", exc_info=True)
        finally:
            _prewarm_release()
    except asyncio.CancelledError:
        raise
    except Exception:
        _log.info("startup prewarm skipped", exc_info=True)


async def _hot_worker(app: FastAPI):
    """榜单 + 海量库路由后台刷新。启动先读旧缓存，稍等再刷新；之后按配置轮询。"""
    await asyncio.sleep(4)
    while not app.state.stop_hot.is_set():
        cfg = config.get()
        charts_on = cfg.get("hot_library_enabled", True)
        catalog_on = cfg.get("catalog_library_enabled", True)
        interval = max(1800, int(cfg.get("hot_refresh_interval", 6 * 3600)))
        # P0（2026-12-18 日志复盘）：此前 hot-worker 的榜单刷新 / 路由刷新 /
        # 分类预热完全不占 _PREWARM_ACTIVE 门，启动预热 + hot-worker 首轮 +
        # 定时刷新会三路叠加，把单事件循环饿到看门狗 6 连超时杀进程，重启后
        # 再演一遍（日志 23:04:54 重启 -> 23:05:23 loop lag 1072ms ->
        # 23:06:46 起探活连续 6 次超时 -> 23:08:02 再被杀，期间零客户端请求）。
        # 现在整轮后台刷新统一走同一道门：拿不到门就跳过本轮（后台刷新是
        # 锦上添花，下个周期再试），绝不排队叠加。
        if not _prewarm_try_acquire():
            _log.info("hot worker skipped: another background prewarm/refresh active")
            try:
                await asyncio.wait_for(app.state.stop_hot.wait(), timeout=60)
            except asyncio.TimeoutError:
                pass
            continue
        try:
            if charts_on and chart_cache.stale(interval):
                try:
                    await asyncio.wait_for(chart_cache.refresh(force=True),
                                           timeout=chartmod.REFRESH_TIMEOUT)
                except asyncio.TimeoutError:
                    _log.warning("chart refresh timed out; keeping previous cache")
                except Exception as exc:
                    _log.warning("chart refresh failed, keeping previous cache: %s", exc)
            if catalog_on and catalog.routes_stale():
                try:
                    await asyncio.wait_for(
                        catalog.refresh_routes(config.enabled_sources()),
                        timeout=catalogmod.REFRESH_WAIT_TIMEOUT)
                except Exception as exc:
                    _log.warning("catalog routes failed: %s", exc)
            # 预热海量四库首屏：首次打开现抓多源页面要 6~19s，超过客户端等待就会
            # 显示“加载失败/空海报墙”。后台先抓一次，页面缓存命中后秒开。
            # 内存工人 3：gather + 信号量并发 + 每轮总预算（见 _prewarm_catalog）。
            # 已占门时直接调 inner，避免 _prewarm_catalog 二次占门自跳过。
            if catalog_on:
                app.state.catalog_prewarm = True
                try:
                    await _app_callable(
                        "_prewarm_catalog_inner", _prewarm_catalog_inner)(
                            HOT_PREWARM_BUDGET_SECONDS)
                finally:
                    app.state.catalog_prewarm = False
        finally:
            _prewarm_release()
            # P0：ai_adult 首屏独立低优先级预热（不占普通分类预热信号量）。
            if catalog_on and catalogmod._welfare_on():
                _managed_task(
                    _app_callable("_prewarm_ai_adult_first_page",
                                  _prewarm_ai_adult_first_page)(),
                    name="prewarm:ai_adult")
        # 直播订阅定时刷新：按订阅各自间隔到期才拉（普通订阅
        # 10 小时、guoapp zhibo 托管订阅 15 分钟换节目单；
        # 管理台可关，默认开；EPG 随订阅一并拉，过期跳过、失败
        # 保留旧数据）。_zhibo_kick_refresh 防重入，只刷到期订阅。
        try:
            import zhibo as _zb
            _sync_guoapp_live_source()
            if _zhibo_active() and _zb.auto_refresh() \
                    and _zb.subscriptions_due():
                _zhibo_kick_refresh()
            # 线路测活复测：默认每 6 小时一轮（订阅成功后另有
            # 即时触发）；到期且有频道才跑，防重入在 zhibo_probe。
            import zhibo_probe as _zp
            if _zhibo_active() and _zp.due():
                _zp.schedule("periodic")
        except (ImportError, AttributeError, TypeError, ValueError):
            _log.debug("zhibo scheduled refresh check failed", exc_info=True)
        try:
            await asyncio.wait_for(app.state.stop_hot.wait(), timeout=300)
        except asyncio.TimeoutError:
            pass
