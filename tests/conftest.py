"""全局测试隔离。

`config.config` 是进程级单例：用例里 monkeypatch/`save()` 改过的配置会泄漏到
后续用例，造成 5 个“单跑通过、全量失败”的顺序污染。这里在每个用例前后
快照/恢复内存配置（不碰磁盘 state），让用例之间互不影响。
"""
from __future__ import annotations

import copy
import importlib
import os
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

# 测试绝不读写真实 state/：catalog_dense.json 等新落盘状态经 FNM_STATE_DIR
# 隔离到临时目录（catalog._dense_path_obj() 每次读 env）。
os.environ.setdefault("FNM_STATE_DIR",
                      tempfile.mkdtemp(prefix="fnmedia-test-state-"))
_TEST_STATE = Path(os.environ["FNM_STATE_DIR"])

# 更关键的是把 config 的落盘路径也指向临时目录：有些用例会调用真实
# `config.save()`（不 patch `_STATE`），把测试配置写进仓库 state/config.json，
# 之后任何没 patch config 的用例都会读到这份脏配置（顺序污染）。
try:
    _configmod = importlib.import_module("config")
    _configmod._STATE = _TEST_STATE / "config.json"
    _configmod.config.load()  # 按空 state 重建默认配置，丢弃仓库真实配置
except Exception:  # noqa: BLE001 - 个别用例可能刻意破坏 config 导入
    _configmod = None


@pytest.fixture(autouse=True)
def _isolate_config_singleton():
    try:
        import config as configmod
        cfg_obj = configmod.config
    except Exception:  # noqa: BLE001 - 个别用例可能刻意破坏 config 导入
        yield
        return
    snapshot = (copy.deepcopy(getattr(cfg_obj, "_cfg", {})),
                getattr(cfg_obj, "_mtime", 0),
                getattr(cfg_obj, "_rev", 0),
                getattr(cfg_obj, "_restored_from_backup", False))
    try:
        yield
    finally:
        cfg_obj._cfg = snapshot[0]
        cfg_obj._mtime = snapshot[1]
        cfg_obj._rev = snapshot[2]
        cfg_obj._restored_from_backup = snapshot[3]
        # 磁盘可能已被本用例真实 save() 改写：把 mtime 对齐到当前文件，
        # 避免下一个用例的 maybe_reload() 把上一个用例的配置重新读回来。
        try:
            state_file = getattr(configmod, "_STATE", None)
            cfg_obj._mtime = state_file.stat().st_mtime if state_file else 0
        except OSError:
            cfg_obj._mtime = 0


@pytest.fixture(autouse=True)
def _isolate_sourcehealth_and_poster_neg():
    """健康画像/海报负缓存是进程级状态：2026-12-16 起搜索前按健康
    预过滤、海报失败进负缓存，用例间不隔离会互相误杀（slow-src
    被上一用例记死后本用例直接跳过）。每用例前后清空内存态，
    落盘路径指向临时目录，绝不读写真实 state/source_health.json。"""
    try:
        import sourcehealth as _sh
        _sh._STATE_PATH = str(_TEST_STATE / "source_health.json")
        with _sh._LOCK:
            _sh._STATS.clear()
    except Exception:  # noqa: BLE001
        _sh = None
    try:
        import poster_proxy as _pp
        _pp._POSTER_NEG_CACHE.clear()
    except Exception:  # noqa: BLE001
        _pp = None
    # netutil 长驻池是进程级状态：用例 patch httpx.AsyncClient 注入
    # MockTransport 后，池会把上个用例的假传输带到下个用例（搜索
    # 打到旧 handler）。每用例前后只摘注册表不 aclose（跨 loop 关
    # 连接不安全；假传输无真连接，真池靠 keepalive 到期回收）。
    try:
        import netutil as _nu
        with _nu._POOL_LOCK:
            _nu._POOLED.clear()
    except Exception:  # noqa: BLE001
        _nu = None
    yield
    if _sh is not None:
        with _sh._LOCK:
            _sh._STATS.clear()
    if _pp is not None:
        _pp._POSTER_NEG_CACHE.clear()
    if _nu is not None:
        with _nu._POOL_LOCK:
            _nu._POOLED.clear()


@pytest.fixture(autouse=True)
def _isolate_zhibo_meta_network(monkeypatch):
    """直播台标/EPG 兜底索引绝不真拉网络。

    add_subscription 成功后会后台调度 refresh_meta() 拉
    myTVlogo/mickophoenix 索引；CI 有外网时它可能在断言前完成，
    把本应为空的台标填上（2026-12-22 CI #72 3.11 时序 flaky），
    也可能污染后续用例。需要测 refresh_meta 的用例注入 fetcher
    同步调用，不依赖后台调度，故全局禁用调度入口。
    """
    try:
        import zhibo as _zhibo
    except Exception:  # noqa: BLE001
        yield
        return
    monkeypatch.setattr(_zhibo, "_schedule_meta_refresh",
                        lambda: None, raising=False)
    yield


@pytest.fixture(autouse=True)
def _isolate_foreground_gate():
    """前台闸门/探活熔断/死源冷却均为进程级状态，每用例清零防串扰。"""
    def _reset():
        try:
            import foreground as _fg
            _fg._reset_for_test()
        except Exception:  # noqa: BLE001
            pass
        try:
            import browse_probe as _bp
            _bp._CIRCUIT.update({"fails": 0, "until": 0.0})
        except Exception:  # noqa: BLE001
            pass
        try:
            import catalog_routes as _cr
            _cr._DEAD_SOURCE.clear()
        except Exception:  # noqa: BLE001
            pass
    _reset()
    yield
    _reset()


@pytest.fixture(autouse=True)
def _isolate_ssrf_dns(monkeypatch):
    """批D-7 起 DNS 解析失败默认拒绝：用例里的 .test/.example 等
    假域名在 CI 干净环境解析不了会被 SSRF 拦成 403/302（本地
    有 wildcard DNS 时不暴露，2026-12-27 CI 实测 19 例）。假域名
    一律解析到公网 IP；真域名走真实解析。SSRF 专项用例自己
    monkeypatch getaddrinfo/resolver 覆盖本桩，不受影响。"""
    import socket as _socket
    real_gai = _socket.getaddrinfo

    def fake_gai(host, *args, **kwargs):
        h = str(host or "").lower().rstrip(".")
        if (h.endswith((".test", ".example", ".invalid"))
                or h in ("example.com", "example.org", "example.net")
                or h.endswith((".example.com", ".example.org",
                               ".example.net"))
                or "." not in h):
            return [(_socket.AF_INET, _socket.SOCK_STREAM,
                     _socket.IPPROTO_TCP, "",
                     ("93.184.216.34", 0))]
        return real_gai(host, *args, **kwargs)

    monkeypatch.setattr(_socket, "getaddrinfo", fake_gai)
    try:
        import netutil as _nu
        _nu.clear_dns_cache()
    except Exception:  # noqa: BLE001
        _nu = None
    yield
    if _nu is not None:
        _nu.clear_dns_cache()
