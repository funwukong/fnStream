#!/usr/bin/env python3
"""飞流 fnStream 接管守护：和 fnmusic takeover 同样的 fail-closed 原子换名思路。

流程：
  1. 校验 /var/run/trim_media.sock 的监听者 exe 必须是 trim-media
  2. 在私有暂存目录启动 uvicorn 监听 app:app（仅监听暂存 socket）
  3. 校验暂存 socket 存活后，renameat2(NOREPLACE) 把官方 socket 改名
     为 trim_media_upstream.sock，再把我们的 socket 换名成 trim_media.sock
  4. 健康检查通过后常驻；任何退出/异常都把官方 socket 原子换回
"""
from __future__ import annotations

import ctypes
import errno
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import time

TARGET = Path("/var/run/trim_media.sock")
UPSTREAM = Path("/var/run/trim_media_upstream.sock")
STATE = Path("/run/fnstream")
BASE = Path(__file__).resolve().parent.parent
PROXY = BASE / "proxy"
PY = BASE / ".venv/bin/python"
OFFICIAL = "trim-media"


try:
    from fnlog import get_logger, rotate_log_file, setup_logging
except Exception:  # 独立运行缺少 fnlog 时退回 print，不影响接管
    def get_logger(name):  # type: ignore
        import logging as _l
        return _l.getLogger(f"fnmedia.{name}")

    def setup_logging(*a, **k):  # type: ignore
        pass

    def rotate_log_file(*a, **k):  # type: ignore
        return False

_log = get_logger("supervise")


def log(m):
    # 保留 print：systemd journal / 应用中心日志仍能直接看到接管过程，
    # 同时记一份分级日志供文件轮转。
    print(f"[fnmedia] {m}", flush=True)
    _log.info("%s", m)


def peer(path):
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(1)
    try:
        s.connect(str(path))
        pid = struct.unpack("3i", s.getsockopt(
            socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[0]
        exe = os.readlink(f"/proc/{pid}/exe")
        # 对端进程的属主 UID（P1-A2：校验属主，与 socket 文件属主比对）。
        try:
            with open(f"/proc/{pid}/status", encoding="utf-8") as f:
                uid = None
                for line in f:
                    if line.startswith("Uid:"):
                        uid = int(line.split()[1])
                        break
        except (OSError, ValueError):
            uid = None
        return pid, exe, uid
    finally:
        s.close()


def is_official(path):
    """校验 socket 对端是否为官方 trim-media（P1-A2）。

    只认 exe 文件名不够：任意路径同名 trim-media 都会被当官方。
    现加两道校验：① exe 不在 /tmp、/dev/shm、家目录等用户可写位置；
    ② 对端进程 UID 与 socket 文件属主 UID 一致（官方服务以固定
    账号运行，冒名进程通常属主不同）。任一失败即不认官方。
    HTTP 探测由调用方 health_ok 另行完成。
    """
    try:
        pid, exe, uid = peer(path)
        if Path(exe).name != OFFICIAL:
            return False, pid, exe
        _bad_prefixes = ("/tmp/", "/dev/shm/", "/home/", "/root/",
                         "/var/tmp/")
        if any(str(exe).startswith(p) for p in _bad_prefixes):
            _log.warning("is_official: exe 在用户可写位置，拒绝: %s", exe)
            return False, pid, exe
        try:
            sock_uid = Path(path).stat().st_uid
        except OSError:
            sock_uid = None
        if uid is not None and sock_uid is not None and uid != sock_uid:
            _log.warning("is_official: 对端 UID %s 与 socket 属主 %s 不一致: %s",
                         uid, sock_uid, exe)
            return False, pid, exe
        return True, pid, exe
    except Exception:
        _log.debug("is_official failed", exc_info=True)
        return False, None, None


def _peer_alive(path):
    """socket 对端是否还有进程在监听（能连上即活，连不上即死）。"""
    try:
        s = socket.socket(socket.AF_UNIX)
        s.settimeout(1)
        try:
            s.connect(str(path))
            return True
        finally:
            s.close()
    except OSError:
        return False


def move(src, dst):
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.renameat2(-100, os.fsencode(src), -100, os.fsencode(dst), 1) != 0:
        raise OSError(ctypes.get_errno(), f"rename {src}->{dst}")


def rollback():
    try:
        if UPSTREAM.exists() and not TARGET.exists():
            ok, pid, exe = is_official(UPSTREAM)
            if ok:
                move(UPSTREAM, TARGET)
                log("已回滚官方 socket")
            else:
                log(f"回滚中止：upstream 非官方 {pid} {exe}")
    except FileNotFoundError:
        pass
    except Exception as e:
        log(f"回滚失败: {e}")


# 看门狗探活节奏：每 15s 探一次、单次上限 6s、连续失败达到上限才
# 判定卡死并回滚重启。2026-12-15 真机日志里代理在预热/海报洪峰下
# 事件循环被饿死 30s+（期间请求仍在完成，如 getAppAuthorizedDir
# 32s 返回），旧阈值连续 3 次（约 45s）就杀进程，重启后预热风暴
# 又触发下一轮，形成 14:11/14:12/14:15/14:26/14:41 连环重启。
# 放宽到连续 6 次（约 90s 无响应）才动手：真卡死仍会被回收，
# 只是多等约 45s；忙但活着的进程不再被误杀。可用环境变量调整。
PROBE_INTERVAL_SECONDS = 15.0
PROBE_TIMEOUT_SECONDS = 6.0
PROBE_FAIL_LIMIT = max(1, int(os.environ.get(
    "FNMEDIA_HEALTH_FAIL_LIMIT", "6")))
TARGET_WAIT_SECONDS = max(5.0, float(os.environ.get(
    "FNMEDIA_TARGET_WAIT", "45")))


def _wait_for_official_target(timeout: float = TARGET_WAIT_SECONDS):
    """等待官方 socket 在应用中心重启窗口内恢复。

    飞牛影视重启/升级时 trim_media.sock 可能短暂消失；直接把这视为
    身份错误会让 systemd 反复拉起 fnstream，最终安装回调只显示
    “接管服务启动失败”。在有界窗口内重试，仍失败才返回最后一次结果。
    """
    deadline = time.monotonic() + max(1.0, float(timeout))
    last = (False, None, None)
    while time.monotonic() < deadline:
        if TARGET.exists():
            last = is_official(TARGET)
            if last[0]:
                return last
            # socket 已存在但还不是官方监听者，短暂等待服务完成切换。
            _log.debug("target exists but is not official yet: %s %s",
                       last[1], last[2])
        time.sleep(0.5)
    return last


def health_probe(staged, timeout=20):
    """探活并返回 (是否健康, 失败原因)。原因供看门狗日志定位：
    是连不上（进程真死）还是连上无响应（事件循环被饿死）。"""
    deadline = time.time() + timeout
    reason = "无响应"
    while time.time() < deadline:
        s = socket.socket(socket.AF_UNIX)
        try:
            s.settimeout(max(0.1, min(2.0, deadline - time.time())))
            s.connect(str(staged))
            s.sendall(b"GET /_ext/healthz HTTP/1.0\r\nHost: x\r\n\r\n")
            data = b""
            while time.time() < deadline:
                s.settimeout(max(0.1, min(2.0, deadline - time.time())))
                c = s.recv(4096)
                if not c:
                    break
                data += c
                if b'"ok":true' in data:
                    break
            if b"200 OK" in data and b'"ok":true' in data:
                return True, ""
            reason = (f"响应异常（{len(data)} 字节）" if data
                      else "连上但无响应（事件循环疑似被占满）")
        except (TimeoutError, socket.timeout):
            reason = "探活超时（事件循环疑似被占满）"
            _log.debug("health_probe timeout", exc_info=True)
        except OSError as e:
            reason = f"连接失败 {type(e).__name__}: {e}"
            _log.debug("health_probe failed", exc_info=True)
        finally:
            s.close()
        time.sleep(0.3)
    return False, reason


def _thread_health_ok(path, timeout=2.0) -> bool:
    """P0：独立线程探活 socket。事件循环被占满时它仍应即时应答。"""
    deadline = time.time() + max(0.2, float(timeout))
    try:
        s = socket.socket(socket.AF_UNIX)
        try:
            s.settimeout(max(0.1, deadline - time.time()))
            s.connect(str(path))
            s.sendall(b"GET / HTTP/1.0\r\nHost: x\r\n\r\n")
            data = b""
            while time.time() < deadline:
                c = s.recv(4096)
                if not c:
                    break
                data += c
                if b'"ok":true' in data:
                    break
            return b"200 OK" in data and b'"ok":true' in data
        finally:
            s.close()
    except OSError:
        _log.debug("thread health probe failed", exc_info=True)
        return False


def _health_sock_candidates(staged):
    """看门狗侧的健康 socket 候选路径（按优先级）。

    2026-12-18 真机日志复盘：子进程拿到的 FNM_HEALTH_SOCK 是
    STATE/"health.sock"（/run/fnstream/health.sock），但看门狗自身环境里
    没有这个变量，旧回退按 staged 父目录算出 /var/run/health.sock ——
    路径对不上，独立线程探活永远落空并回落 in-loop 探活，事件循环一忙就
    仍被连续判死重启。这里把 STATE 下的真实路径纳入候选，并在命中时打日志。
    """
    out = []
    env = os.environ.get("FNM_HEALTH_SOCK", "").strip()
    if env:
        out.append(Path(env))
    out.append(STATE / "health.sock")
    try:
        out.append(Path(staged).parent / "health.sock")
    except (TypeError, ValueError, OSError):
        pass
    uniq = []
    for p in out:
        if p not in uniq:
            uniq.append(p)
    return uniq


def health_probe_dual(staged, timeout=20):
    """先探独立线程健康 socket；有响应即判存活（事件循环忙但不误杀）。
    独立 socket 不存在/无响应时回落原事件循环探活，保持既有失败原因语义。"""
    for th in _health_sock_candidates(staged):
        try:
            if th.exists() and _thread_health_ok(th, timeout=min(2.0, timeout)):
                return True, ""
        except OSError:
            _log.debug("thread health probe skipped: %s", th, exc_info=True)
    return health_probe(staged, timeout=timeout)


def health_ok(staged, timeout=20):
    return health_probe(staged, timeout=timeout)[0]


def main():
    setup_logging()
    STATE.mkdir(parents=True, exist_ok=True)
    # P0-1 自愈：上一次 supervise 被 SIGKILL/OOM 杀死后不会执行回滚，
    # TARGET 是已死的代理 socket，UPSTREAM 仍是官方。此时不要直接退出，
    # 先把官方换回来再接管；否则官方影视永久不可用且下次启动自锁死。
    if TARGET.exists() and not _peer_alive(TARGET):
        ok_up, _, _ = is_official(UPSTREAM)
        if ok_up:
            log("检测到孤儿接管：TARGET 已死且 UPSTREAM 是官方，先回滚再接管")
            try:
                TARGET.unlink()
            except FileNotFoundError:
                pass
            rollback()
        else:
            # TARGET 已死且无官方可回滚：删掉 stale socket 文件，
            # 让官方服务重启时能重新创建它；本次不接管。
            log("TARGET 已死且 UPSTREAM 不是官方，清理 stale socket 后退出")
            try:
                TARGET.unlink()
            except FileNotFoundError:
                pass
            return 2
    # 预检：target 必须官方；应用中心重启影视时允许短暂等待 socket 恢复。
    ok, pid, exe = _wait_for_official_target()
    if not ok:
        # 已被接管（我们自己）则直接报错退出，不重复接管
        if UPSTREAM.exists():
            log("target 非官方且 upstream 存在，疑似已接管，退出")
            return 2
        log(f"target 不是已验证的 trim-media: {pid} {exe}")
        return 2
    if UPSTREAM.exists():
        try:
            peer(UPSTREAM)
            log("upstream 已被存活进程占用，退出")
            return 2
        except OSError:
            UPSTREAM.unlink()

    staged = STATE / "listen.sock"
    staged.unlink(missing_ok=True)
    _health_sock = STATE / "health.sock"
    _health_sock.unlink(missing_ok=True)
    env = os.environ.copy()
    env["FNMEDIA_UPSTREAM_SOCK"] = str(UPSTREAM)
    env["FNM_HEALTH_SOCK"] = str(_health_sock)
    env["PYTHONUNBUFFERED"] = "1"
    # 同 systemd 模板：fpk 路径不经模板渲染时也收敛 malloc arena
    # （setdefault 尊重用户显式设置）。
    env.setdefault("MALLOC_ARENA_MAX", "2")
    env.setdefault("MALLOC_TRIM_THRESHOLD_", "65536")
    # 子进程 stdout/stderr 必须写入 supervisor 日志；否则 uvicorn 的导入
    # 异常、依赖版本不兼容或 Unix socket 创建失败只会表现为“提前退出”。
    _child_log = os.environ.get("FNSTREAM_CHILD_LOG",
                                str(BASE / "state/logs/uvicorn.log")).strip()
    _child_fh = None
    if _child_log:
        try:
            Path(_child_log).parent.mkdir(parents=True, exist_ok=True)
            # 批D-9b：uvicorn.log 此前永不轮转，启动前大小/时间双轮转封顶
            rotate_log_file(_child_log)
            _child_fh = open(_child_log, "a", encoding="utf-8", buffering=1)
        except OSError:
            _log.warning("无法打开 uvicorn 子进程日志: %s", _child_log,
                         exc_info=True)
    child = subprocess.Popen(
        [str(PY), "-m", "uvicorn", "app:app", "--app-dir", str(PROXY),
         "--uds", str(staged), "--no-access-log"],
        cwd=str(PROXY), env=env, stdout=_child_fh or subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, bufsize=1)

    moved = False
    try:
        # 等暂存 socket 就绪。
        # 注意：uvicorn 起来时要加载 state/titles.json 并重建整份集/媒体反查索引，
        # 片库越大越慢。本机 3000+ 部片库实测 20~25s，远超原先硬编码的 80*0.2s=16s，
        # 于是老逻辑必然判"暂存 socket 未就绪"直接退出（表现为应用中心"启动又关闭"）。
        # 这里改为可配置等待窗口，默认 180s。
        _stage_wait = float(os.environ.get("FNMEDIA_STAGE_WAIT", "180"))
        _steps = max(80, int(_stage_wait / 0.2))
        for _ in range(_steps):
            if child.poll() is not None:
                _tail = ""
                if _child_fh is None and child.stdout is not None:
                    try:
                        _tail = "".join(child.stdout.readlines()[-80:])
                    except (OSError, ValueError):
                        _log.debug("读取 uvicorn 退出输出失败", exc_info=True)
                log(f"uvicorn 提前退出 rc={child.returncode}")
                if _tail:
                    for _line in _tail.rstrip().splitlines():
                        log(f"uvicorn: {_line}")
                return 1
            if staged.exists():
                try:
                    peer(staged)
                    break
                except Exception:
                    _log.debug("main failed", exc_info=True)
                    pass
            time.sleep(0.2)
        else:
            child.terminate()
            log("暂存 socket 未就绪")
            return 1

        # 健康检查超时与 FNMEDIA_STAGE_WAIT 联动（P1-A3）：大库加载需 20–25s，
        # 固定 20s 易误判失败；取 stage_wait 与 60s 的较小值，下限 20s。
        _health_timeout = max(20.0, min(_stage_wait, 60.0))
        if not health_probe_dual(staged, timeout=_health_timeout)[0]:
            child.terminate()
            log("健康检查失败，不接管")
            return 1

        # 再次确认 target 身份后原子换名
        ok2, pid2, _ = is_official(TARGET)
        if not ok2 or pid2 != pid:
            log("接管前 target 身份变化，放弃")
            child.terminate()
            return 1
        move(TARGET, UPSTREAM)
        moved = True
        # socket 权限 0o666→0o660（P1-A1）：本机任意 UID 不再能直连代理 socket。
        # 组沿用官方 socket 的组（nginx 所在组），保证 nginx 仍可连接；
        # chgrp 失败时回退 0o666 并记警告（不断接管，避免服务不可用）。
        try:
            _gid = UPSTREAM.stat().st_gid
            os.chown(staged, -1, _gid)
            os.chmod(staged, 0o660)
        except Exception:
            _log.debug("staged socket chgrp/chmod failed", exc_info=True)
            log("警告：socket 改组/改权失败，回退 0o666")
            os.chmod(staged, 0o666)
        move(staged, TARGET)
        log(f"接管成功：{TARGET} -> 本代理；官方位于 {UPSTREAM}")

        # 应用中心桌面网关：<应用根>/fnstream.sock -> 主代理 TARGET。
        # 仅承载 /app/fnstream 管理窗口，媒体播放不依赖它。
        gw_sock = BASE / "fnstream.sock" if (BASE.parent / "ui").is_dir() \
            else STATE / "fnstream.sock"
        gw = subprocess.Popen(
            [str(PY), str(PROXY / "webui_gateway.py"), str(BASE), str(TARGET)],
            cwd=str(PROXY), env=env)

        # 捕获停止信号：先退出子进程再回滚
        stopping = {"v": False}

        def stop(signum, frame):
            stopping["v"] = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        # 看门狗：uvicorn 崩溃或事件循环卡死（探活连续失败）时回滚官方
        # 并以非 0 退出，让 systemd Restart=on-failure 重新拉起 supervise
        # 再接管；旧逻辑 return 0，扩展会静默下线直至手动重启。
        abnormal = False
        _health_fail = 0
        _next_probe = time.time() + PROBE_INTERVAL_SECONDS
        _gw_backoff = 5.0
        _gw_next = 0.0
        while not stopping["v"]:
            rc = child.poll()
            if rc is not None:
                log(f"uvicorn 异常退出 rc={rc}，回滚后由 systemd 重启")
                abnormal = True
                break
            if time.time() >= _next_probe:
                _next_probe = time.time() + PROBE_INTERVAL_SECONDS
                _ok, _reason = health_probe_dual(
                    TARGET, timeout=PROBE_TIMEOUT_SECONDS)
                if _ok:
                    if _health_fail:
                        log(f"代理探活恢复（此前连续失败 {_health_fail} 次）")
                    _health_fail = 0
                else:
                    _health_fail += 1
                    log(f"代理探活失败（连续 {_health_fail}/"
                        f"{PROBE_FAIL_LIMIT}）：{_reason}")
                    if _health_fail == 3:
                        # 修 bug「事件循环卡死恢复后无堆栈无法定责」：
                        # 连续 3 次探活失败（约 45s）先发 SIGUSR1 转储
                        # 各线程堆栈到日志，不杀进程；多数卡死在 90s
                        # 自行恢复，杀前转储永远等不到。
                        try:
                            child.send_signal(signal.SIGUSR1)
                            log("已请求子进程转储线程堆栈（诊断，不重启）")
                        except (OSError, ValueError):
                            _log.debug("stack dump signal failed",
                                       exc_info=True)
                    if _health_fail >= PROBE_FAIL_LIMIT:
                        log("代理疑似卡死，终止并回滚，由 systemd 重启")
                        abnormal = True
                        # 修 bug「卡死无堆栈无法定位」：杀前发SIGUSR1
                        # 让子进程把各线程堆栈打进日志再终止。
                        try:
                            child.send_signal(signal.SIGUSR1)
                            time.sleep(2)
                        except (OSError, ValueError):
                            _log.debug("stack dump signal failed",
                                       exc_info=True)
                        child.kill()
                        break
            if gw.poll() is not None and time.time() >= _gw_next:
                log(f"桌面网关异常退出 rc={gw.returncode}，重启（退避 {_gw_backoff:.0f}s）")
                gw = subprocess.Popen(
                    [str(PY), str(PROXY / "webui_gateway.py"), str(BASE), str(TARGET)],
                    cwd=str(PROXY), env=env)
                _gw_next = time.time() + _gw_backoff
                _gw_backoff = min(_gw_backoff * 2, 60.0)
            time.sleep(1)
    finally:
        # 先释放应用根目录里的桌面网关 socket 文件名，再等待子进程退出。
        # systemd 的 TimeoutStopSec 较短，不能把 unlink 放在阻塞 wait 之后。
        gw_path = locals().get("gw_sock")
        if gw_path is not None:
            try:
                gw_path.unlink()
            except FileNotFoundError:
                pass
            except Exception as e:
                log(f"清理网关 socket 失败: {type(e).__name__}: {e}")
        if 'gw' in locals() and gw.poll() is None:
            gw.terminate()
            try:
                gw.wait(timeout=1)
            except subprocess.TimeoutExpired:
                gw.kill()
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
        if _child_fh is not None:
            try:
                _child_fh.close()
            except OSError:
                pass
        if moved:
            # 我们的 socket 现在占着 TARGET，先删掉再换回官方
            time.sleep(0.3)
            try:
                if TARGET.exists():
                    TARGET.unlink()
            except Exception:
                _log.debug("main failed", exc_info=True)
                pass
            rollback()
    # 异常退出（崩溃/卡死）返回非 0，systemd Restart=on-failure 才会
    # 重新拉起 supervise 再接管；正常停止（SIGTERM）返回 0 不重启。
    return 1 if locals().get("abnormal") else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log(f"致命错误 {type(e).__name__}: {e}")
        rollback()
        sys.exit(1)
