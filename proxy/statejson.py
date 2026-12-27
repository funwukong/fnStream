#!/usr/bin/env python3
"""状态 JSON 文件统一原子写层（P2 收敛，2026-12-21）。

盘点（state/ 及相关目录的 JSON 状态文件，约 38 个）与处置：

用户数据（不可再生，0600，history/marks 另带 .bak1/.bak2 轮转）：
  history.json / marks.json（history.py / marks.py，经 netutil 转发本层）
  follow.json（follow.py）/ skip_marks.json（skip_marks.py）
  chart_bindings.json（chartbind.py）/ subscriptions.json（subscriptions.py，
  订阅 URL 可能带 token）/ zhibo_subscriptions.json（zhibo.py，同上）
敏感凭据（0600，写前定权、无 replace 后 chmod 的竞态窗口）：
  pan_quark.json / pan_ali.json / pan_uc.json（pan*.py，网盘 cookie/token）
  catvod.local.json（catvod.py，proxy 目录，含小雅密码；此前 0644）
  hongguo/config.json（hongguo_engine.py 生成的运行时配置）
  authx_secret.json（fnmedia_authx.py 只读加载，加载时收紧到 0600）
  hongguo/apikeys.json（Node 引擎外部写入，本层管不到写路径；
  hongguo_engine 拉起前 best-effort 收紧权限）
缓存/可再生（0600 与用户数据一致，state 目录本就是应用私有）：
  ad_rules.json / charts.json / hot.json / catalog_routes.json /
  catalog_dense.json（bytes 快照）/ health.json（healthcheck.py）/
  hgdj/library.json / guoapp/catalog.json / guoapp/catalog_health.json /
  zhibo_meta.json / t4_browse.json / xlib posters.json 与 {cat}.queue.json /
  updater 的 /tmp/fnstream-update/state.json
与降权 sidecar（nobody）共享目录（0644，0600 会让 sidecar 读不到）：
  state/idj/sub/plugins.json / subscriptions.json / health.json（idj.py，
  目录在 sidecar 启动时 chown 给 nobody）
  assets/drpy/sub/remote_sites.json（drpy.py，sidecar 工作目录内）
本层不接管（各自已有更强的专用层，或本任务避开）：
  config.json（config.py：跨进程锁 + fsync + 0600 + 备份，唯一配置真源）
  titles.db / titles.json.bak（store.py：已迁 SQLite，旧 JSON 迁移兼容）
  source_health.json（sourcehealth.py）/ linepredict_fast.json
  （linepredict.py，竞速链路）—— 写路径未动，后续可平移本层
  zhibo_channels.json / zhibo_epg.json（zhibo.py 仅遗留清理 unlink，
  数据已不在此落盘）/ xlib {cat}.jsonl（非 JSON 整文件，流式追加）
  config 备份与 .fnstream-migrated.json（config.py 迁移机制内部）

为什么不做物理合并（多文件并成一个）：各文件的写入频率（订阅/health
分钟级 vs 榜单缓存小时级）、体积（hgdj/library、catalog_dense MB 级 vs
skip_marks KB 级）、锁粒度与损坏爆炸半径都不同；合并会让高频小写拖着
MB 级整文件重写、单文件损坏丢全部用户数据，且旧版本回滚读不了新格式。
收敛点是写层统一：唯一临时名（旧固定 .tmp 名并发写会互相踩）+
写前 fchmod 定权 + fsync 文件与父目录 + os.replace 原子替换。
文件路径与格式全部不变，旧文件直接兼容读取，无迁移。
"""
from __future__ import annotations

import itertools
import json
import os
import threading
import time
from pathlib import Path

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("statejson")

MODE_PRIVATE = 0o600   # 用户数据 / 敏感 / 缓存：应用私有
MODE_SHARED = 0o644    # 与降权 sidecar 共享目录

_counter = itertools.count()

# ---- 损坏隔离（批D-9a）----
# 此前各 _load 损坏回 {} 只记 debug，下一次保存把空集写回主文件，
# 订阅/追剧/登录态不可逆丢失且无感知。现统一：读到损坏（非空且
# JSON 解析失败，或 want_dict 时顶层非 dict）先把原文件改名
# <name>.corrupt-<ts> 隔离保留（不删，用户/排障可找回），登记
# 告警供管理页状态接口展示，再回退 .bak（用户数据类）或默认值。
# 保存侧同样守卫：覆盖写前若现存 .json 已损坏且未经隔离，先隔离
# 再写，空集永远盖不掉未隔离的损坏文件。已知完好文件按
# (mtime_ns,size) 记账，守卫不重复解析 MB 级缓存文件。
_ALERTS: list[dict] = []
_ALERT_LOCK = threading.RLock()
_ALERTS_MAX = 50
_CORRUPT_KEEP_PER_FILE = 3
_KNOWN_GOOD: dict[str, tuple[int, int]] = {}
_KNOWN_GOOD_MAX = 256


def _stat_key(p: Path):
    try:
        st = p.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def _mark_known_good(p: Path) -> None:
    key = _stat_key(p)
    if key is None:
        return
    with _ALERT_LOCK:
        _KNOWN_GOOD[str(p)] = key
        while len(_KNOWN_GOOD) > _KNOWN_GOOD_MAX:
            _KNOWN_GOOD.pop(next(iter(_KNOWN_GOOD)), None)


def quarantine_corrupt(path, reason: str = ""):
    """把损坏状态文件改名 .corrupt-<ts> 隔离保留并登记告警。

    文件不存在/为空（无数据可丢）返回 None 不隔离；改名失败记
    warning 返回 None（调用方仍按损坏回退，保存守卫会再试）。
    同一原文件最多保留 3 份隔离件，超限删最旧，防反复损坏囤积。
    """
    p = Path(path)
    try:
        if not p.is_file() or p.stat().st_size == 0:
            return None
    except OSError:
        _log.debug("quarantine stat failed: %s", p, exc_info=True)
        return None
    ts = time.strftime("%Y%m%d%H%M%S")
    dest = p.with_name(f"{p.name}.corrupt-{ts}")
    n = 0
    while dest.exists():
        n += 1
        dest = p.with_name(f"{p.name}.corrupt-{ts}-{n}")
    try:
        os.replace(p, dest)
    except OSError:
        _log.warning("state file %s corrupt but quarantine failed",
                     p.name, exc_info=True)
        return None
    with _ALERT_LOCK:
        _KNOWN_GOOD.pop(str(p), None)
        _ALERTS.append({
            "file": p.name, "quarantined": dest.name,
            "ts": time.time(), "reason": str(reason or "JSON 损坏")[:120],
            "recovered_from_backup": False,
        })
        del _ALERTS[:-_ALERTS_MAX]
    _log.warning("state file %s corrupt, quarantined as %s (%s)",
                 p.name, dest.name, reason or "JSON 损坏")
    try:
        olds = sorted(p.parent.glob(f"{p.name}.corrupt-*"),
                      key=lambda q: q.stat().st_mtime)
        for old in olds[:-_CORRUPT_KEEP_PER_FILE]:
            old.unlink(missing_ok=True)
    except OSError:
        _log.debug("corrupt quarantine prune failed: %s", p, exc_info=True)
    return dest


def corrupt_alerts(scan_dirs=()) -> list[dict]:
    """损坏隔离告警（管理页状态接口用）：本进程登记 + 扫盘上既有
    .corrupt-*（重启后告警不消失，直到用户清理隔离件）。"""
    out: dict[str, dict] = {}
    for d in scan_dirs or ():
        try:
            for q in Path(d).glob("*.corrupt-*"):
                if q.is_file():
                    out[q.name] = {
                        "file": q.name.split(".corrupt-")[0],
                        "quarantined": q.name,
                        "ts": q.stat().st_mtime,
                        "reason": "状态文件损坏已隔离保留",
                        "recovered_from_backup": False,
                    }
        except OSError:
            _log.debug("corrupt alert scan failed: %s", d, exc_info=True)
    with _ALERT_LOCK:
        for a in _ALERTS:
            out[a["quarantined"]] = dict(a)
    return sorted(out.values(), key=lambda a: a.get("ts") or 0,
                  reverse=True)[:20]


def _guard_corrupt_before_write(p: Path) -> None:
    """覆盖写守卫：现存 .json 已损坏（且非本层刚写完的完好文件）
    先隔离再写，杜绝空集覆盖未隔离的损坏文件。"""
    if not p.name.endswith(".json"):
        return
    key = _stat_key(p)
    if key is None or key[1] == 0:
        return
    with _ALERT_LOCK:
        if _KNOWN_GOOD.get(str(p)) == key:
            return
    try:
        json.loads(p.read_bytes().decode("utf-8"))
    except (OSError, ValueError):
        quarantine_corrupt(p, "保存前发现损坏")
        return
    _mark_known_good(p)


def _fsync_dir(parent: Path) -> None:
    """fsync 父目录：rename 本身也要落盘，断电后新文件才不丢。
    Windows/部分文件系统不支持目录 fsync，失败只记 debug。"""
    try:
        fd = os.open(parent, os.O_RDONLY)
    except OSError:
        _log.debug("state dir open for fsync failed: %s", parent,
                   exc_info=True)
        return
    try:
        os.fsync(fd)
    except OSError:
        _log.debug("state dir fsync failed: %s", parent, exc_info=True)
    finally:
        os.close(fd)


def _rotate_backup(p: Path) -> None:
    """写前轮转备份（.bak1/.bak2）：只轮转能解析为 JSON 的旧文件，
    避免把已损坏的主文件轮转进备份位污染好备份（原 netutil 语义）。
    复制而非移动：原先 os.replace(p, bak1) 先移走主文件，写新
    文件失败/崩溃时主文件缺失、并发读者读到缺失（复核确证）。
    现在主文件一直留到新文件 replace 为止。"""
    try:
        if p.exists() and p.stat().st_size > 0:
            data = p.read_bytes()
            json.loads(data.decode("utf-8"))
            bak1 = p.with_suffix(p.suffix + ".bak1")
            bak2 = p.with_suffix(p.suffix + ".bak2")
            if bak1.exists():
                os.replace(bak1, bak2)
            atomic_write_bytes(bak1, data, mode=MODE_PRIVATE)
    except (OSError, ValueError):
        _log.debug("state backup rotate failed: %s", p, exc_info=True)


def _sweep_stale_tmp(p: Path) -> None:
    """清扫崩溃残留的同目标 tmp（>1 小时）：SIGKILL/断电残留
    原先永不清理，MB 级文件每次崩溃漏一份（复核确证）。
    只删本目标的 .tmp.* 且够旧，不碰在飞写者的新 tmp。"""
    import time as _time
    try:
        cutoff = _time.time() - 3600
        for cand in p.parent.glob(f".{p.name}.tmp.*"):
            try:
                if cand.stat().st_mtime < cutoff:
                    cand.unlink(missing_ok=True)
            except OSError:
                _log.debug("state tmp sweep failed: %s", cand,
                           exc_info=True)
    except OSError:
        _log.debug("state tmp sweep failed: %s", p, exc_info=True)


def atomic_write_bytes(path, data: bytes, *, mode: int = MODE_PRIVATE,
                       backup: bool = False) -> None:
    """原子写整文件：唯一 tmp + fchmod 定权 + fsync + replace + 目录 fsync。

    tmp 与目标同目录（replace 才原子）；名字带 pid/线程/计数，
    并发写同一目标不再共用固定 .tmp 互相踩（最后 replace 者胜，
    与旧语义一致但不会写出半截混合文件）。失败清理 tmp 并上抛，
    调用方原有的 try/except 兜底语义不变。
    """
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    _guard_corrupt_before_write(p)
    _sweep_stale_tmp(p)
    if backup:
        _rotate_backup(p)
    # O_EXCL 撞名（pid 复用+计数归零撞崩溃残留）换名重试，
    # 原先直接 FileExistsError 让该次写失败（复核确证）。
    fd = -1
    tmp = p
    for _attempt in range(4):
        tmp = p.with_name(
            f".{p.name}.tmp.{os.getpid()}.{threading.get_ident()}"
            f".{next(_counter)}")
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
            break
        except FileExistsError:
            continue
    if fd < 0:
        raise FileExistsError(f"state tmp name collision: {p}")
    try:
        try:
            # umask 可能削掉 mode 位；fchmod 在 replace 前定权，
            # 敏感文件不存在「先 0644 落盘再 chmod」的窗口。
            os.fchmod(fd, mode)
            with os.fdopen(fd, "wb") as f:
                fd = -1
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
        finally:
            if fd >= 0:
                os.close(fd)
        os.replace(tmp, p)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            _log.debug("state tmp cleanup failed: %s", tmp, exc_info=True)
        raise
    _mark_known_good(p)
    _fsync_dir(p.parent)


def atomic_write_text(path, text: str, *, mode: int = MODE_PRIVATE,
                      backup: bool = False) -> None:
    atomic_write_bytes(path, text.encode("utf-8"), mode=mode, backup=backup)


def atomic_write_json(path, data, *, mode: int = MODE_PRIVATE,
                      backup: bool = False, indent=None,
                      separators=None, ensure_ascii: bool = False) -> None:
    blob = json.dumps(data, ensure_ascii=ensure_ascii, indent=indent,
                      separators=separators)
    atomic_write_text(path, blob, mode=mode, backup=backup)


def read_json(path, default=None, *, backup_fallback: bool = False,
              want_dict: bool = False):
    """读状态 JSON：不存在回 default；损坏先隔离 .corrupt-<ts>
    保留原文件并登记告警（批D-9a），backup_fallback 时依次回退
    .bak1/.bak2（用户数据类），全坏才回 default。"""
    # 鸭子类型兼容：注入的假 Path（只有 read_text）原样使用，
    # 隔离/备份只对真实路径做；意外异常（非 OSError）照常上抛，
    # 不吞成空集（P2 收窄口径）。
    if not isinstance(path, (str, os.PathLike)):
        try:
            raw = path.read_text(encoding="utf-8")
        except OSError:
            return default
        try:
            j = json.loads(raw)
        except ValueError:
            return default
        if want_dict and not isinstance(j, dict):
            return default
        return j
    p = Path(path)
    cands = [p]
    if backup_fallback:
        cands += [p.with_suffix(p.suffix + ".bak1"),
                  p.with_suffix(p.suffix + ".bak2")]
    main_quarantined = None
    for cand in cands:
        try:
            raw = cand.read_bytes()
        except OSError:
            continue
        if not raw.strip():
            continue  # 空文件无数据可丢，不隔离
        try:
            j = json.loads(raw.decode("utf-8"))
        except ValueError:
            q = quarantine_corrupt(cand, "JSON 解析失败")
            if cand == p:
                main_quarantined = q
            continue
        if want_dict and not isinstance(j, dict):
            # 合法 JSON 只是形状不符：不隔离（其它调用方可能按
            # list 读），只回退备份/默认值
            continue
        _mark_known_good(cand)
        if cand != p:
            _log.warning("state file %s corrupt, recovered from %s",
                         p.name, cand.name)
            if main_quarantined is not None:
                with _ALERT_LOCK:
                    for a in reversed(_ALERTS):
                        if a["quarantined"] == main_quarantined.name:
                            a["recovered_from_backup"] = True
                            break
        return j
    return default


def tighten_permissions(path, mode: int = MODE_PRIVATE) -> bool:
    """把既有敏感文件权限收紧到 mode（只读加载/外部写入的文件用）。
    不存在或已达标返回 False；失败只记 warning 不抛。"""
    p = Path(path)
    try:
        cur = p.stat().st_mode & 0o777
    except OSError:
        return False
    if cur & ~mode == 0:
        return False
    try:
        os.chmod(p, mode)
    except OSError:
        _log.warning("state file chmod failed: %s", p, exc_info=True)
        return False
    _log.warning("state file %s permissions tightened %o -> %o",
                 p.name, cur, mode)
    return True
