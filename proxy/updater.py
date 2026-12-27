"""应用自更新：后台检查 GitHub Release、下载 fpk 校验后热替换升级。

设计要点（安全/可逆优先）：
- 只读 GitHub 官方 API（Release 列表，含 prerelease），不接受第三方地址；
- 资产仅在本仓库自己的 Release 附件中按文件名规则挑选（轻量版/全功能版）；
- 下载后强制 sha256 校验（Release 必须带同名 .sha256 附件），不符则拒绝安装；
- 安装走 systemd-run 瞬态系统单元做自包含热替换（独立于本服务 cgroup，
  停 fnStream 不会杀掉它）：先备份整份代码（tar，不含 .venv/state）与
  state→停服→解包 rsync 覆盖代码（保留 .venv）→恢复 state→install.sh
  渲染单元并重启；install.sh 失败或服务未起则从代码备份整体回滚并重启
  旧版；与 fpk 的 upgrade 生命周期等价；
- 升级是覆盖安装而非先卸载（保留 state/.venv）；不依赖应用中心 wizard RPC。
- 全程只在管理页显式点击“立即更新”时触发；后台只做只读检查与提示，绝不自动安装。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import threading
import time
from pathlib import Path

import httpx
import statejson

try:
    from fnlog import get_logger
except ImportError:  # 独立运行缺少 fnlog 时退回标准 logging
    import logging as _logging

    def get_logger(name):  # type: ignore
        return _logging.getLogger(f"fnmedia.{name}")

_log = get_logger("updater")

try:
    import config as _config
except Exception:  # pragma: no cover
    _config = None

try:
    import features
except Exception:  # pragma: no cover
    features = None

REPO_SLUG = "funwukong/fnStream"
API_BASE = f"https://api.github.com/repos/{REPO_SLUG}/releases"
# 检查结果缓存时长（秒）：避免频繁打 GitHub，也让管理页打开即时。
CHECK_TTL = 30 * 60
# 后台启动后首次检查延迟 + 周期间隔。
BOOT_DELAY = 20
PERIOD = 6 * 3600
# 下载总时长上限（秒）。
DOWNLOAD_TIMEOUT = 180

_LOCK = threading.Lock()
_INSTALL_FUT: "asyncio.Future | None" = None  # 在途安装任务（失败可见）
_STATE: dict = {
    "last_check": 0.0,
    "last_error": "",
    "info": None,          # 最近一次 release 信息
    "status": "idle",      # idle | checking | downloading | installing | done | error
    "progress": "",        # 人类可读的当前步骤
    "installed_path": "",  # 已落盘待/正在安装的 fpk
    "updated_version": "",
    "finished_at": 0.0,
}

_ROOT = Path(__file__).resolve().parent.parent
# 批D-8a：更新工作目录从可预测 /tmp/fnstream-update（不验属主/
# 符号链接，脚本 chmod 755 后 root 执行，本地用户可预建符号链接
# 劫持）迁到 state/update 私有目录 0700 + 属主/符号链接校验。
_UPDATE_DIR = _ROOT / "state" / "update"
_STATE_FILE = _UPDATE_DIR / "state.json"


def _ensure_update_dir(base: Path | None = None) -> Path:
    """确保更新私有目录：预建符号链接/异属主一律拒绝，权限收紧
    0700。返回目录路径；不合规抛 RuntimeError 中止更新。"""
    work = Path(base) if base is not None else _UPDATE_DIR
    if work.is_symlink():
        raise RuntimeError(f"更新目录是符号链接，拒绝使用: {work}")
    work.mkdir(parents=True, exist_ok=True)
    if work.is_symlink() or not work.is_dir():
        raise RuntimeError(f"更新目录不合规，拒绝使用: {work}")
    if hasattr(os, "geteuid"):
        owner = work.stat().st_uid
        if owner != os.geteuid():
            raise RuntimeError(
                f"更新目录属主异常（uid={owner}），拒绝使用: {work}")
    try:
        os.chmod(work, 0o700)
    except OSError:
        _log.debug("update dir chmod failed", exc_info=True)
    return work


def _persist() -> None:
    """把进度落盘：安装会重启服务，重启后管理页仍能读到“已完成/失败”。"""
    try:
        _ensure_update_dir(_STATE_FILE.parent)
        snap = {k: _STATE.get(k) for k in (
            "last_check", "last_error", "info", "status", "progress",
            "installed_path", "updated_version", "finished_at")}
        statejson.atomic_write_json(_STATE_FILE, snap)
    except Exception:  # noqa: BLE001
        _log.debug("_persist failed", exc_info=True)
        pass


def _restore() -> None:
    try:
        if _STATE_FILE.exists():
            snap = json.loads(_STATE_FILE.read_text(encoding="utf-8"))
            # P0-5：重启后若仍停在“下载/安装中”，绝不能谎报完成。
            # 以瞬态单元的结果标记为准：apply-result 写着 "OK <版本>"
            # 才算成功（只是 done 状态没来得及落盘的重启竞态）；否则
            # 一律按失败报，管理页可见真实状态与日志路径。
            if snap.get("status") in ("downloading", "installing"):
                ok_ver = ""
                try:
                    _txt = (_UPDATE_DIR / "apply-result").read_text(
                        encoding="utf-8").strip()
                    if _txt.startswith("OK "):
                        ok_ver = _txt[3:].strip()
                except OSError:
                    ok_ver = ""
                if ok_ver:
                    snap["status"] = "done"
                    snap["progress"] = "安装完成，服务已重启"
                    snap["updated_version"] = ok_ver
                    snap["finished_at"] = time.time()
                else:
                    snap["status"] = "error"
                    snap["progress"] = ("安装被中断：重启后仍停留在下载/安装中，"
                                        "请检查 state/update/apply.log")
                    snap["last_error"] = (snap.get("last_error")
                                          or "安装中断，未确认完成")
                    snap["finished_at"] = time.time()
            _STATE.update(snap)
    except Exception:  # noqa: BLE001
        _log.debug("_restore failed", exc_info=True)
        pass


_restore()



# --------------------------------------------------------------- 版本

def current_version() -> str:
    """读取打包/仓库根目录 VERSION；读不到返回 '0.0.0'。"""
    for cand in (_ROOT / "VERSION", Path(__file__).resolve().parent / "VERSION"):
        try:
            v = cand.read_text(encoding="utf-8").strip()
            if v:
                return v
        except OSError:
            continue
    return "0.0.0"


def _vtuple(v: str) -> tuple:
    nums = re.findall(r"\d+", str(v or ""))
    return tuple(int(x) for x in (nums + [0, 0, 0])[:3])


def is_newer(latest: str, current: str | None = None) -> bool:
    return _vtuple(latest) > _vtuple(current or current_version())


def edition_full() -> bool:
    """当前运行副本是否为全功能版（决定默认推荐下载哪个 fpk）。"""
    try:
        return bool(getattr(features, "DDUO", False))
    except Exception:
        _log.debug("edition_full failed", exc_info=True)
        return False


# --------------------------------------------------------------- GitHub

def _pick_asset(assets: list[dict], full: bool) -> dict | None:
    """在 Release 附件里挑目标安装包。

    全功能版：fnstream-<ver>-full.fpk
    轻量版：fnstream-<ver>.fpk（排除 -full / -lite / -public），
            找不到则退回 -lite.fpk。
    兼容旧资产名 fnmedia-ext-*.fpk（同类里新名优先），便于改名前
    已发布的 Release 仍可被识别。
    """
    lite_plain = lite_alt = full_pkg = None
    old_plain = old_alt = old_full = None
    for a in assets:
        name = a.get("name") or ""
        if not name.endswith(".fpk"):
            continue
        is_new = bool(re.match(r"^fnstream-.+\.fpk$", name))
        is_old = bool(re.match(r"^fnmedia-ext-.+\.fpk$", name))
        if not (is_new or is_old):
            continue
        if re.search(r"-full\.fpk$", name):
            if is_new:
                full_pkg = a
            else:
                old_full = a
        elif re.search(r"-(lite|public)\.fpk$", name):
            if is_new:
                lite_alt = a
            else:
                old_alt = a
        elif is_new:
            lite_plain = a
        else:
            old_plain = a
    if full:
        return full_pkg or old_full
    return lite_plain or old_plain or lite_alt or old_alt


def _version_key(tag: str) -> tuple:
    """Release tag → 可比较版本元组（取数字段，兼容 1.0.1-beta.1 这类预发布号）。
    移植上游（B13）。"""
    nums = re.findall(r"\d+", str(tag or ""))
    return tuple(int(x) for x in (nums + [0, 0, 0])[:3])


# Release tag 白名单（P1-A13）：tag 只做最小清洗后拼进 shell 脚本，
# 恶意 tag 可注入命令。只接受 v + 三段数字 + 可选预发布后缀的规范 tag。
_TAG_RE = re.compile(r"^v?\d+\.\d+\.\d+(?:[-.][0-9A-Za-z.-]+)?$")


def _is_valid_tag(tag: str) -> bool:
    return bool(_TAG_RE.match(str(tag or "").strip()))


def _fetch_release_sync() -> dict | None:
    """拉取最新 Release（同步，固定在工作线程执行，绝不阻塞事件循环）。
    移植上游（B13）。

    注意不能只用 /releases/latest：GitHub 的 latest 端点会跳过 prerelease，
    导致公开测试版（如 1.0.1-beta.1）永远检测不到。这里拉 Release 列表，
    取非草稿中版本号最高的一个；同版本优先正式版。
    预发布默认不提示（P1-A10）：除非配置 updater_include_prerelease=True，
    否则只从正式版里取最高版本，预发布版不会被当更新推送。
    """
    try:
        from config import config as _cfg
        _include_pre = bool(_cfg.read("updater_include_prerelease", False))
    except Exception:
        _include_pre = False
    headers = {"Accept": "application/vnd.github+json",
               "User-Agent": "fnStream-updater"}
    last_err = ""
    for proxy in _proxy_candidates():
        try:
            kwargs = dict(timeout=httpx.Timeout(20, connect=12),
                          follow_redirects=True, trust_env=False,
                          headers=headers)
            if proxy:
                kwargs["proxy"] = proxy
            with httpx.Client(**kwargs) as client:
                r = client.get(f"{API_BASE}?per_page=20")
                if r.status_code != 200:
                    raise RuntimeError(f"GitHub 返回 {r.status_code}")
                releases = r.json()
            # 过滤草稿；预发布默认排除；tag 不合白名单的直接丢弃（P1-A13）。
            candidates = [x for x in releases
                          if isinstance(x, dict) and not x.get("draft")
                          and (_include_pre or not x.get("prerelease"))
                          and _is_valid_tag(x.get("tag_name", ""))]
            if not candidates:
                raise RuntimeError("Release 列表为空（或无符合条件的正式版）")
            candidates.sort(
                key=lambda x: (_version_key(x.get("tag_name", "")),
                               0 if x.get("prerelease") else 1),
                reverse=True)
            return candidates[0]
        except Exception as exc:  # noqa: BLE001
            _log.debug("updater release fetch failed", exc_info=True)
            last_err = f"{'代理' if proxy else '直连'}：" \
                       f"{type(exc).__name__} {str(exc)[:80]}"
            continue
    raise RuntimeError("检查更新的所有网络通道均失败：" + last_err)


def _normalize(release: dict, full: bool) -> dict:
    tag = (release.get("tag_name") or "").lstrip("v")
    assets = release.get("assets") or []
    pkg = _pick_asset(assets, full)
    sum_url = ""
    if pkg:
        want = pkg.get("name") + ".sha256"
        for a in assets:
            if a.get("name") == want:
                sum_url = a.get("browser_download_url") or ""
                break
    return {
        "version": tag,
        "name": release.get("name") or tag,
        "notes": (release.get("body") or "").strip(),
        "published_at": release.get("published_at") or "",
        "html_url": release.get("html_url") or "",
        "edition": "full" if full else "lite",
        "asset": (pkg.get("browser_download_url") if pkg else ""),
        "asset_name": (pkg.get("name") if pkg else ""),
        "asset_size": (pkg.get("size") if pkg else 0),
        "sum_url": sum_url,
        "has_package": bool(pkg),
    }


def check_sync(force: bool = False) -> dict:
    """检查更新（同步、带缓存）。仅在工作线程执行，避免网络阻塞事件循环。"""
    now = time.time()
    with _LOCK:
        if (not force and _STATE["info"]
                and now - _STATE["last_check"] < CHECK_TTL):
            return _snapshot()
        if _STATE["status"] in ("checking", "downloading", "installing"):
            return _snapshot()
        _STATE["status"] = "checking"
        _STATE["progress"] = "正在检查 GitHub 更新…"

    full = edition_full()
    try:
        release = _fetch_release_sync()
        if not release or release.get("draft"):
            raise RuntimeError("未获取到有效 Release")
        info = _normalize(release, full)
        cur = current_version()
        info["current_version"] = cur
        info["update_available"] = is_newer(info["version"], cur)
        with _LOCK:
            _STATE.update(info=info, last_check=now, last_error="",
                          status="idle", progress="")
        _persist()
    except Exception as exc:  # noqa: BLE001
        _log.debug("check_sync failed", exc_info=True)
        with _LOCK:
            _STATE.update(last_check=now, last_error=str(exc),
                          status="error", progress="检查更新失败")
        _persist()
    return _view()


async def check(force: bool = False) -> dict:
    """异步入口：把同步网络检查丢到工作线程，绝不占用事件循环。"""
    return await asyncio.to_thread(check_sync, force)


def _snapshot() -> dict:
    """组装状态视图（不加锁；调用方需自行确保不在写竞争中或已持锁）。"""
    info = dict(_STATE["info"]) if _STATE["info"] else None
    return {
        "code": 0,
        "current_version": current_version(),
        "edition": "full" if edition_full() else "lite",
        "status": _STATE["status"],
        "progress": _STATE["progress"],
        "last_check": _STATE["last_check"],
        "last_error": _STATE["last_error"],
        "update": info,
        "updated_version": _STATE["updated_version"],
        "finished_at": _STATE["finished_at"],
    }


def _view() -> dict:
    with _LOCK:
        return _snapshot()


def status() -> dict:
    return _view()


# --------------------------------------------------------------- 下载 / 安装

def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


async def start_update() -> dict:
    """触发一次“下载校验 → 系统安装覆盖”的升级（仅管理页显式调用）。"""
    with _LOCK:
        if _STATE["status"] in ("checking", "downloading", "installing"):
            return {"code": 409, "msg": "已有更新任务在进行中", "data": _snapshot()}
        info = dict(_STATE["info"]) if _STATE["info"] else None
        if not info or not info.get("update_available"):
            return {"code": 400, "msg": "当前没有可安装的更新", "data": _snapshot()}
        if not info.get("asset"):
            return {"code": 400, "msg": "该版本未提供对应安装包", "data": _snapshot()}
        # 自更新走 systemd-run 瞬态单元热替换，无需应用中心 CLI。
        if os.geteuid() != 0:
            return {"code": 500, "msg": "自更新需要以 root 运行（应用特权未就绪）",
                    "data": _snapshot()}
        _STATE["status"] = "downloading"
        _STATE["progress"] = "正在下载安装包…"
    _persist()

    # 持有 Future + done 回调：executor 里的异常（线程崩溃/回调丢失）不再静默，
    # 失败会落到 last_error 并把状态置 error，管理页可见。
    global _INSTALL_FUT
    loop = asyncio.get_running_loop()
    _INSTALL_FUT = loop.run_in_executor(
        None, lambda: _blocking_install(info, None))

    def _install_done(fut: "asyncio.Future") -> None:
        try:
            exc = fut.exception()
        except asyncio.CancelledError:
            return
        if exc is not None:
            _log.debug("_INSTALL_FUT raised", exc_info=exc)
            with _LOCK:
                if _STATE.get("status") != "error":
                    _STATE.update(status="error",
                                  progress=f"更新任务异常退出：{exc}",
                                  last_error=str(exc))

    _INSTALL_FUT.add_done_callback(_install_done)
    return {"code": 0, "msg": "已开始下载并安装更新", "data": _view()}


def _proxy_candidates() -> list[str | None]:
    """更新下载的通道候选，按优先级：update_proxy、subscription_proxy、直连。

    服务以干净 systemd 环境运行（无 *_proxy），国内直连 GitHub Release 附件
    CDN 常握手超时，因此允许用户在管理页为“更新”单独配置代理。
    """
    cands: list[str | None] = []
    if _config is not None:
        try:
            cfg = _config.config.get()
            for key in ("update_proxy", "subscription_proxy"):
                v = (cfg.get(key) or "").strip()
                if v and v not in cands:
                    cands.append(v)
        except Exception:  # noqa: BLE001
            _log.debug("_proxy_candidates failed", exc_info=True)
            pass
    cands.append(None)  # 直连兜底
    return cands


def _download_with_fallbacks(url: str, dest: Path, total_hint: int = 0) -> None:
    """依次尝试各代理通道流式下载到 dest；任一通道完整成功即返回。"""
    last_err = ""
    for i, proxy in enumerate(_proxy_candidates()):
        tag = "代理" if proxy else "直连"
        try:
            kwargs = dict(timeout=httpx.Timeout(DOWNLOAD_TIMEOUT, connect=15),
                          follow_redirects=True, trust_env=False,
                          headers={"User-Agent": "fnStream-updater"})
            if proxy:
                kwargs["proxy"] = proxy
            with httpx.Client(**kwargs) as cli:
                with cli.stream("GET", url) as resp:
                    if resp.status_code != 200:
                        raise RuntimeError(f"HTTP {resp.status_code}")
                    total = int(resp.headers.get("content-length") or total_hint or 0)
                    # 流式限长：fpk 正常数 MB，256MB 封顶防塞爆磁盘
                    cap = max(total * 2, 32 << 20) if total else (256 << 20)
                    cap = min(cap, 256 << 20)
                    got = 0
                    if dest.is_symlink():
                        raise RuntimeError("下载目标是符号链接，拒绝写入")
                    tmp = dest.with_suffix(dest.suffix + ".part")
                    if tmp.is_symlink():
                        tmp.unlink()
                    with tmp.open("wb") as f:
                        for chunk in resp.iter_bytes(1 << 20):
                            got += len(chunk)
                            if got > cap:
                                raise RuntimeError("安装包体积超限，已中止")
                            f.write(chunk)
                            if total:
                                pct = got * 100 // total
                                with _LOCK:
                                    _STATE["progress"] = f"下载中 {pct}%（{tag}）"
                    # 大小校验（有 content-length 时）
                    if total and got != total:
                        raise RuntimeError(f"下载不完整 {got}/{total}")
                    tmp.replace(dest)
            return
        except Exception as exc:  # noqa: BLE001
            _log.debug("_download_with_fallbacks failed", exc_info=True)
            last_err = f"{tag}：{type(exc).__name__} {str(exc)[:80]}"
            try:
                dest.with_suffix(dest.suffix + ".part").unlink(missing_ok=True)
            except Exception:  # noqa: BLE001
                _log.debug("_download_with_fallbacks failed", exc_info=True)
                pass
            continue
    raise RuntimeError("所有下载通道均失败：" + last_err)


def _get_text_with_fallbacks(url: str) -> str:
    last_err = ""
    for proxy in _proxy_candidates():
        try:
            kwargs = dict(timeout=httpx.Timeout(30, connect=12),
                          follow_redirects=True, trust_env=False,
                          headers={"User-Agent": "fnStream-updater"})
            if proxy:
                kwargs["proxy"] = proxy
            with httpx.Client(**kwargs) as cli:
                with cli.stream("GET", url) as r:
                    r.raise_for_status()
                    chunks, got = [], 0
                    for chunk in r.iter_bytes(64 * 1024):
                        got += len(chunk)
                        if got > 64 * 1024:
                            raise RuntimeError("校验文件体积超限")
                        chunks.append(chunk)
                    return b"".join(chunks).decode("utf-8", "replace")
        except Exception as exc:  # noqa: BLE001
            _log.debug("_get_text_with_fallbacks failed", exc_info=True)
            last_err = str(exc)
            continue
    raise RuntimeError("下载校验文件失败：" + last_err)


def _live_root() -> Path:
    """当前运行的应用根目录（repo/）。"""
    return Path(__file__).resolve().parent.parent


def _write_upgrade_script(pkg: Path, target_version: str) -> Path:
    """生成独立热替换脚本。由 systemd-run 瞬态单元以 root 执行。

    批D-8a 加固：工作目录 state/update（0700+属主/符号链接校验，
    脚本 0700）；tar 解包成员过滤（拒绝 ../、绝对路径、链接逃逸、
    设备文件）；健康探活到 HTTP 层（UDS /_ext/healthz）；回滚连
    state 一起还原。rsync 评估后仍不加 --delete：ROOT 内有用户
    自导入资产与本地文件，--delete 一旦排除表漏一项即删用户数据，
    而旧版残留文件不被新代码引用、危害低；收益不抵风险，维持
    叠加覆盖 + pycache 清理。
    """
    # tag 白名单二次校验（P1-A13）：target_version 拼进 shell 脚本，
    # 不合规范的版本号直接拒绝，不生成脚本。
    if not _is_valid_tag(target_version):
        raise ValueError(f"拒绝生成更新脚本：版本号不合规范: {target_version!r}")
    root = _live_root()
    work = _ensure_update_dir()
    script = work / "apply-update.sh"
    if script.is_symlink():
        raise RuntimeError("更新脚本路径是符号链接，拒绝写入")
    marker = work / "apply-result"
    extract = work / ("extract-" + target_version.replace(".", "_"))
    body = f"""#!/usr/bin/env bash
# 飞流 fnStream 自更新热替换（瞬态系统单元执行，与 fpk upgrade 生命周期等价）。
set -uo pipefail
WORK={shlex.quote(str(work))}
exec >"$WORK/apply.log" 2>&1
echo "[upd] start $(date -Is) target={target_version}"
PKG={shlex.quote(str(pkg))}; EXTRACT={shlex.quote(str(extract))}; ROOT={shlex.quote(str(root))}; MARK={shlex.quote(str(marker))}
fail(){{ echo "[upd] FAIL: $*"; echo "FAIL $*" > "$MARK"; exit 1; }}
# 私有目录复核：符号链接/属主非 root/权限过宽一律中止（root 执行前最后一道）
[ -L "$WORK" ] && fail "更新目录是符号链接，拒绝执行"
[ "$(stat -c %u "$WORK" 2>/dev/null)" = "0" ] || fail "更新目录属主异常，拒绝执行"
chmod 700 "$WORK" || fail "更新目录权限收紧失败"
PYBIN="$ROOT/.venv/bin/python"; [ -x "$PYBIN" ] || PYBIN=python3
# tar 安全解包：成员路径过滤，拒绝 ../、绝对路径、符号/硬链接逃逸、设备/FIFO
safe_extract(){{
  "$PYBIN" - "$1" "$2" <<'PYEOF'
import os, sys, tarfile
src, dest = sys.argv[1], os.path.realpath(sys.argv[2])
os.makedirs(dest, exist_ok=True)
with tarfile.open(src, "r:*") as tf:
    members = tf.getmembers()
    for m in members:
        name = m.name
        if name.startswith("/") or name.startswith("\\\\"):
            sys.exit(f"拒绝绝对路径成员: {{name}}")
        parts = [p for p in name.replace("\\\\", "/").split("/") if p not in ("", ".")]
        if ".." in parts:
            sys.exit(f"拒绝路径穿越成员: {{name}}")
        target = os.path.realpath(os.path.join(dest, *parts)) if parts else dest
        if target != dest and not target.startswith(dest + os.sep):
            sys.exit(f"拒绝逃逸成员: {{name}}")
        if m.islnk() or m.issym():
            link = m.linkname or ""
            if os.path.isabs(link):
                sys.exit(f"拒绝绝对链接成员: {{name}} -> {{link}}")
            lt = os.path.realpath(os.path.join(os.path.dirname(target), link))
            if lt != dest and not lt.startswith(dest + os.sep):
                sys.exit(f"拒绝链接逃逸成员: {{name}} -> {{link}}")
        if m.isdev() or m.isfifo():
            sys.exit(f"拒绝设备/FIFO 成员: {{name}}")
    try:
        tf.extractall(dest, members=members, filter="data")
    except TypeError:
        tf.extractall(dest, members=members)
PYEOF
}}
health_ok(){{
  # HTTP 层探活：接管 socket 上 GET /_ext/healthz 须 200 且自报 fnstream
  "$PYBIN" - <<'PYEOF'
import socket, sys
try:
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(3)
    s.connect("/var/run/trim_media.sock")
    s.sendall(b"GET /_ext/healthz HTTP/1.0\\r\\nHost: x\\r\\n\\r\\n")
    data = s.recv(8192).decode("utf-8", "replace")
    s.close()
except OSError:
    sys.exit(1)
sys.exit(0 if (" 200" in data.splitlines()[0] and "fnstream" in data) else 1)
PYEOF
}}
wait_healthy(){{
  # 大库加载可达数十秒：最多等 120s，is-active 与 HTTP 双确认
  local i
  for i in $(seq 1 60); do
    if systemctl is-active --quiet fnstream.service && health_ok; then
      return 0
    fi
    sleep 2
  done
  return 1
}}
rm -rf "$EXTRACT"; mkdir -p "$EXTRACT"
# fpk 外层为 tar.gz，内层 app.tgz 内是 repo/
safe_extract "$PKG" "$EXTRACT" || fail "解开 fpk 失败（或成员不合规）"
[ -f "$EXTRACT/app.tgz" ] || fail "fpk 内缺少 app.tgz"
safe_extract "$EXTRACT/app.tgz" "$EXTRACT" || fail "解开 app.tgz 失败（或成员不合规）"
[ -f "$EXTRACT/repo/deploy/install.sh" ] || fail "包内缺少 repo/deploy/install.sh"
[ -f "$EXTRACT/repo/VERSION" ] || fail "包内缺少 VERSION"
NEWVER="$(cat "$EXTRACT/repo/VERSION" 2>/dev/null | tr -d '[:space:]')"
echo "[upd] new version=$NEWVER"
# 先备份整份代码（与 rsync 同一套排除口径），覆盖失败时整体回滚。
FREE_MB="$(df -Pm "$WORK" 2>/dev/null | tail -1 | awk '{{print $4}}')"
if [ -n "$FREE_MB" ] && [ "$FREE_MB" -lt 200 ]; then fail "磁盘空间不足（剩余 ${{FREE_MB}}MB，需 200MB），已中止，未动代码"; fi
CODEBK="$WORK/code-backup.tar.gz"
rm -f "$CODEBK"
tar --exclude='.venv' --exclude='state' --exclude='__pycache__' --exclude='*.pyc' \\
    --exclude='proxy/assets/spiders' --exclude='proxy/assets/catvod' \\
    --exclude='proxy/assets/drpy' --exclude='*local.json' \\
    -czf "$CODEBK" -C "$ROOT" . || fail "备份代码失败"
tar -tzf "$CODEBK" >/dev/null || fail "代码备份损坏"
echo "[upd] code backup done: $CODEBK"
BK="$WORK/state-backup.tar.gz"
LOCALBK="$WORK/localjson-backup.tar.gz"
# 覆盖后失败时的回滚：停服→还原代码+state→重新渲染并重启旧版+HTTP 探活。
restore_all(){{
  echo "[upd] rolling back code+state from $CODEBK"
  [ -f "$CODEBK" ] || {{ echo "[upd] WARN: no code backup, cannot roll back"; return 1; }}
  systemctl stop fnstream.service || true
  safe_extract "$CODEBK" "$ROOT" || {{ echo "[upd] rollback code extract failed"; return 1; }}
  # state 一起还原（批D-8a：此前只还原代码，新版迁移过的 state 留给旧版读）
  if [ -f "$BK" ]; then
    safe_extract "$BK" "$ROOT" || echo "[upd] WARN: rollback state extract failed"
  fi
  if [ -f "$LOCALBK" ]; then
    safe_extract "$LOCALBK" "$ROOT" || echo "[upd] WARN: rollback localjson extract failed"
  fi
  find "$ROOT/proxy" -name '__pycache__' -type d -prune -exec rm -rf {{}} + 2>/dev/null || true
  bash "$ROOT/deploy/install.sh" || {{ echo "[upd] rollback restart failed"; return 1; }}
  wait_healthy
}}
fail_after_replace(){{
  restore_all || echo "[upd] WARN: rollback failed, manual reinstall required"
  fail "$*"
}}
# 备份运行态：state（不含 state/update 本身，防递归与覆盖在跑脚本）和 DRPY 本地配置。
rm -f "$BK" "$LOCALBK"
TARARGS=()
[ -d "$ROOT/state" ] && TARARGS+=(state)
[ -d "$ROOT/proxy/assets/drpy" ] && TARARGS+=(proxy/assets/drpy)
if [ "${{#TARARGS[@]}}" -gt 0 ]; then
  tar --ignore-failed-read --exclude='state/update' -czf "$BK" -C "$ROOT" "${{TARARGS[@]}}" || true
fi
( cd "$ROOT" 2>/dev/null && find proxy -name '*local.json' -type f 2>/dev/null \\
  | tar --ignore-failed-read -czf "$LOCALBK" -T - ) || true
# 停服（supervise 自动还原官方 socket）
systemctl stop fnstream.service || true
sleep 2
# 覆盖代码：绝不使用 --delete（评估结论见 _write_upgrade_script 注释：
# 误删用户资产风险 > 残留文件危害）。仅叠加覆盖并排除用户运行数据。
RSYNC_EX=(
  --exclude='.venv/' --exclude='state/' --exclude='__pycache__/'
  --exclude='*.pyc' --exclude='proxy/assets/spiders/'
  --exclude='proxy/assets/catvod/' --exclude='proxy/assets/drpy/'
  --exclude='*local.json'
)
if command -v rsync >/dev/null 2>&1; then
  rsync -a "${{RSYNC_EX[@]}}" "$EXTRACT/repo/" "$ROOT/" || fail "rsync 覆盖代码失败"
else
  # 无 rsync 时用安全解包叠加：先按排除口径打包再过滤解包到 ROOT
  ( cd "$EXTRACT/repo" && tar --exclude='.venv' --exclude='state' \\
      --exclude='__pycache__' --exclude='*.pyc' \\
      --exclude='proxy/assets/spiders' \\
      --exclude='proxy/assets/catvod' --exclude='proxy/assets/drpy' \\
      --exclude='*local.json' -czf "$WORK/overlay.tar.gz" . ) \\
    && safe_extract "$WORK/overlay.tar.gz" "$ROOT" \\
    || fail "tar 覆盖代码失败"
fi
# 恢复运行态（state / 本地资产 / local.json）
[ -f "$BK" ] && safe_extract "$BK" "$ROOT" || true
[ -f "$LOCALBK" ] && safe_extract "$LOCALBK" "$ROOT" || true
find "$ROOT/proxy" -name '__pycache__' -type d -prune -exec rm -rf {{}} + 2>/dev/null || true
echo "[upd] code replaced; installed VERSION=$(cat "$ROOT/VERSION" 2>/dev/null)"
bash "$ROOT/deploy/install.sh" || fail_after_replace "install.sh 启动失败"
if wait_healthy; then
  echo "[upd] OK service healthy (HTTP); VERSION=$(cat "$ROOT/VERSION")"
  echo "OK $NEWVER" > "$MARK"
else
  fail_after_replace "服务未通过 HTTP 健康探活"
fi
"""
    script.write_text(body, encoding="utf-8")
    script.chmod(0o700)
    return script


def _launch_transient_updater(pkg: Path, target_version: str) -> None:
    """用 systemd-run 启动独立瞬态单元执行热替换；单元独立于本服务 cgroup。"""
    script = _write_upgrade_script(pkg, target_version)
    # 先清结果标记
    try:
        (_ensure_update_dir() / "apply-result").unlink(missing_ok=True)
    except Exception:  # noqa: BLE001
        _log.debug("_launch_transient_updater failed", exc_info=True)
        pass
    unit = "fnstream-auto-update.service"
    if shutil.which("systemd-run"):
        cmd = ["systemd-run", "--unit", unit, "--collect",
               "--description", "fnStream self update",
               "/bin/bash", str(script)]
    else:
        # 兜底：setsid 完全脱离（无 systemd-run 的环境）
        cmd = ["setsid", "/bin/bash", str(script)]
    subprocess.Popen(cmd, stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     start_new_session=True)
    # 给瞬态单元一点启动时间
    time.sleep(1.5)


def _blocking_install(info: dict, binp: str) -> None:
    try:
        tmp_dir = _ensure_update_dir()
        pkg_name = Path(info["asset_name"] or "fnstream.fpk").name
        pkg_path = tmp_dir / pkg_name

        with _LOCK:
            _STATE["status"] = "downloading"
            _STATE["progress"] = "正在下载安装包…"
        _persist()

        # 多通道下载（更新代理 → 订阅代理 → 直连），自动回退。
        _download_with_fallbacks(
            info["asset"], pkg_path, int(info.get("asset_size") or 0))

        # sha256 强制校验：Release 必须带 .sha256 附件。
        if info.get("sum_url"):
            expect = _get_text_with_fallbacks(info["sum_url"]).strip().split()[0].lower()
            actual = _sha256(pkg_path)
            if not expect or not re.fullmatch(r"[0-9a-f]{64}", expect):
                raise RuntimeError("校验文件格式异常，已中止")
            if expect != actual:
                raise RuntimeError("sha256 校验不一致，已中止安装")
        else:
            raise RuntimeError("Release 缺少 sha256 校验附件，已中止")

        with _LOCK:
            _STATE["status"] = "installing"
            _STATE["progress"] = "正在应用更新（服务将短暂重启）…"
            _STATE["installed_path"] = str(pkg_path)
        _persist()

        # 走自包含的瞬态系统单元完成热替换（systemd-run，独立于本服务的 cgroup，
        # 停 fnStream 不会连带杀掉它）。它与 fpk 的 upgrade_init/callback 等价：
        # 停服→备份 state→解包校验→rsync 覆盖 repo 代码（保留 .venv/state）→
        # 恢复 state→install.sh 渲染并重启服务。不依赖应用中心 wizard RPC。
        _launch_transient_updater(pkg_path, info["version"])

        with _LOCK:
            _STATE.update(status="done",
                          progress="安装完成，服务正在重启…",
                          updated_version=info["version"],
                          finished_at=time.time())
        _persist()
    except Exception as exc:  # noqa: BLE001
        _log.debug("_blocking_install failed", exc_info=True)
        with _LOCK:
            _STATE.update(status="error",
                          progress=f"更新失败：{exc}",
                          last_error=str(exc))
        _persist()


# --------------------------------------------------------------- 后台周期检查

async def periodic_loop(stop_event: asyncio.Event) -> None:
    """启动后延迟首检，之后每 PERIOD 秒只读检查一次（绝不自动安装）。"""
    try:
        await asyncio.wait_for(
            asyncio.shield(stop_event.wait()), timeout=BOOT_DELAY)
        return
    except asyncio.TimeoutError:
        pass
    while not stop_event.is_set():
        try:
            await asyncio.to_thread(check_sync, False)
        except Exception:  # noqa: BLE001
            _log.debug("periodic_loop failed", exc_info=True)
            pass
        try:
            await asyncio.wait_for(
                asyncio.shield(stop_event.wait()), timeout=PERIOD)
        except asyncio.TimeoutError:
            continue
