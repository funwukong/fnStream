#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TVBox py 蜘蛛沙盒子进程入口（源池 py 运行时）。

父进程经 stdin 传 JSON {script, script_b64, method, args, extend,
cache_dir, timeout_s, drop_uid, drop_gid}，本进程加载蜘蛛脚本、调
Spider 方法，stdout 最后一行回 JSON。脚本源码经 stdin 传入（不靠
降权后读缓存文件，父目录权限不影响）。
沙盒（内核边界为主、审计钩子为辅）：独立子进程 + 父进程 root
时先降权 nobody + Landlock 文件系统边界（只读系统目录、只写
cache_dir，缓存外读写/删/执行内核拒绝）+ seccomp 禁 socket/
execve/fork/ptrace 等系统调用 + 网络出口只经父进程 RPC 代理
（逐跳 SSRF 校验，子进程无直连网络）+ 资源限额 + 审计钩子
（判定集闭包化，蜘蛛篡改模块全局不影响钩子）。Landlock/seccomp
不可用默认拒绝运行（fail-closed），运维显式设
FNSTREAM_PY_SANDBOX_RELAXED=1 才降级为钩子+nobody。
只用标准库：requests 与 base.spider 由本文件垫片提供。
"""
from __future__ import annotations

import json
import os
import sys


# 蜘蛛禁止导入的顶层模块：ctypes/cffi 可直接调 libc 绕过审计钩子，
# subprocess/multiprocessing/pty 可起子进程逃逸沙盒。
_BLOCKED_IMPORTS = frozenset({
    "ctypes", "_ctypes", "cffi", "_cffi_backend",
    "subprocess", "_posixsubprocess", "multiprocessing", "pty",
})
_BLOCKED_EVENTS = frozenset({
    "subprocess.Popen", "os.system", "os.exec", "os.spawn", "os.fork",
    "os.forkpty", "os.posix_spawn", "pty.spawn",
    "ctypes.dlopen", "ctypes.dlsym", "ctypes.call_function",
    "ctypes.call_cfunction", "os.kill", "os.killpg",
})
# 单路径文件变更事件：args[0]=path，dir_fd 在 args 末位（-1=无）。
# 缓存目录之外一律禁止（删/改名/建目录/改权限等与写同级）。
_MUTATE_ONE = frozenset({
    "os.remove", "os.rmdir", "os.mkdir", "os.chmod", "os.chown",
    "os.utime", "os.mknod", "os.setxattr", "os.removexattr",
})
class _SpiderRequestError(Exception):
    """requests 垫片异常（requests.exceptions.* 别名指向它）。"""


# 双路径事件：args=(src,dst,src_dir_fd,dst_dir_fd)，两端都须在缓存内
# （移出/移入/硬链接/符号链接指向缓存外都禁）。
_MUTATE_TWO = frozenset({"os.rename", "os.link", "os.symlink"})


def _drop_privileges(uid, gid) -> None:
    """父进程 root 时降权到 nobody 后才允许跑蜘蛛代码。

    在 runner 内、加载蜘蛛前降权（不用 preexec_fn：父进程多线程时
    preexec 不安全）。降权失败直接抛错，绝不以 root 跑蜘蛛。
    非 root 父进程不传 uid，这里无操作。
    """
    if uid is not None and int(uid) == 0 and os.geteuid() == 0:
        raise PermissionError("py 蜘蛛沙盒拒绝以 root 运行（drop_uid=0）")
    if not uid or os.geteuid() != 0:
        return
    os.setgroups([])
    if gid:
        os.setgid(int(gid))
    os.setuid(int(uid))
    if os.geteuid() == 0 or os.getuid() == 0:
        raise PermissionError("py 蜘蛛沙盒降权失败，拒绝以 root 运行")
    os.umask(0o077)


def _install_limits(cache_dir: str, timeout_s: float = 30.0) -> None:
    try:
        import resource
        cpu = max(5, int(timeout_s) + 5)
        # CPU 与父进程墙钟 timeout 对齐（父进程先杀，CPU 限额兜底
        # 父进程异常退出时蜘蛛空转）；内存 AS 1GB / DATA 512MB；
        # NPROC 防 fork 炸弹（fork 本已被审计钩子禁，限额再兜底，
        # 取 256 避免 nobody 共享 uid 的系统进程数误杀线程创建）。
        resource.setrlimit(resource.RLIMIT_CPU, (cpu, cpu + 5))
        resource.setrlimit(resource.RLIMIT_AS,
                           (1024 * 1024 * 1024, 1024 * 1024 * 1024))
        resource.setrlimit(resource.RLIMIT_DATA,
                           (512 * 1024 * 1024, 512 * 1024 * 1024))
        if hasattr(resource, "RLIMIT_NPROC"):
            resource.setrlimit(resource.RLIMIT_NPROC, (256, 256))
        resource.setrlimit(resource.RLIMIT_FSIZE,
                           (64 * 1024 * 1024, 64 * 1024 * 1024))
        resource.setrlimit(resource.RLIMIT_NOFILE, (256, 256))
        if hasattr(resource, "RLIMIT_CORE"):
            resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    except (ImportError, ValueError, OSError):
        pass
    import ipaddress
    # 只允许写 work 目录本身（TMPDIR/HOME 已指向 work）；不调
    # tempfile.gettempdir()，避免它把相对 TMPDIR 缓存成绝对路径
    # 后降权用户因父目录权限穿越不了、tempfile 反而不可用。
    allowed_write = [os.path.realpath(cache_dir)]

    def _inside(path, dir_fd=None) -> bool:
        # dir_fd 相对路径审计钩子看不到 fd 指向的目录，一律拒绝
        # （绝对路径不受 dir_fd 影响，仍按路径本身判定）。
        if isinstance(path, int):
            return True  # 已打开的 fd：打开时已过 open 检查
        raw = os.fsdecode(path) if isinstance(path, bytes) else str(path)
        if dir_fd not in (None, -1) and not os.path.isabs(raw):
            return False
        real = os.path.realpath(raw)
        return any(real == d or real.startswith(d + os.sep)
                   for d in allowed_write)

    def _deny(what: str):
        raise PermissionError(f"py 蜘蛛沙盒禁止{what}缓存目录之外")

    # 判定集复制进闭包：蜘蛛重绑/清空模块全局 _BLOCKED_* 不影响钩子
    blocked_events = frozenset(_BLOCKED_EVENTS)
    blocked_imports = frozenset(_BLOCKED_IMPORTS)
    mutate_one = frozenset(_MUTATE_ONE)
    mutate_two = frozenset(_MUTATE_TWO)

    def hook(event, args):
        if event in blocked_events:
            raise PermissionError(f"py 蜘蛛沙盒禁止: {event}")
        if event == "import" and args:
            top = str(args[0] or "").split(".")[0]
            if top in blocked_imports:
                raise PermissionError(f"py 蜘蛛沙盒禁止导入: {args[0]}")
            return
        if event == "open" and len(args) >= 2:
            path, mode = args[0], str(args[1] or "")
            flags = args[2] if len(args) >= 3 else 0
            writing = any(c in mode for c in "wax+")
            if not writing and isinstance(flags, int):
                # os.open 不带 mode 字符串，看 flags：写/读写/创建/
                # 截断/追加任一命中即按写处理（审计实证绕过点）。
                write_flags = (os.O_WRONLY | os.O_RDWR | os.O_CREAT
                               | os.O_TRUNC | os.O_APPEND)
                writing = bool(flags & write_flags) or \
                    (flags & getattr(os, "O_ACCMODE", 3)) != os.O_RDONLY
            if writing and not _inside(path):
                _deny("写")
            return
        if event in mutate_one and args:
            # setxattr/removexattr 无 dir_fd 参数，末位不是 fd
            dir_fd = args[-1] if len(args) >= 2 and event not in (
                "os.setxattr", "os.removexattr") else None
            if not _inside(args[0], dir_fd):
                _deny("修改")
            return
        if event in mutate_two and len(args) >= 2:
            src_fd = args[2] if len(args) >= 3 else None
            dst_fd = args[3] if len(args) >= 4 else None
            if event == "os.symlink":
                # src 是链接目标字符串：相对目标按 dst 所在目录解析
                dst = os.fsdecode(args[1]) if isinstance(
                    args[1], bytes) else str(args[1])
                target = os.fsdecode(args[0]) if isinstance(
                    args[0], bytes) else str(args[0])
                if not os.path.isabs(target):
                    target = os.path.join(os.path.dirname(
                        os.path.abspath(dst)), target)
                if not _inside(target) or not _inside(dst, dst_fd):
                    _deny("建链接指向")
            elif not _inside(args[0], src_fd) \
                    or not _inside(args[1], dst_fd):
                _deny("移动/链接")
            return
        if event == "os.truncate" and args:
            if not _inside(args[0]):
                _deny("截断")
            return
        if event == "socket.connect" and len(args) >= 2:
            addr = args[1]
            host = str(addr[0]) if isinstance(addr, tuple) and addr else ""
            try:
                ip = ipaddress.ip_address(host)
            except ValueError:
                # 主机名（localhost/解析到局域网的域名）同样拦截：
                # 解析全部地址，任一私网即拒（seccomp 禁 socket 后
                # 此为降级模式的第二层，TOCTOU 由内核边界兜底）。
                import socket as _socket
                try:
                    infos = _socket.getaddrinfo(
                        host, addr[1] if len(addr) > 1 else None)
                except OSError:
                    return
                for info in infos:
                    try:
                        rip = ipaddress.ip_address(info[4][0])
                    except (ValueError, IndexError):
                        continue
                    if rip.is_private or rip.is_loopback \
                            or rip.is_link_local or rip.is_reserved \
                            or rip.is_multicast:
                        raise PermissionError(
                            "py 蜘蛛沙盒禁止连接私网地址")
                return
            if ip.is_private or ip.is_loopback or ip.is_link_local \
                    or ip.is_reserved or ip.is_multicast:
                raise PermissionError("py 蜘蛛沙盒禁止连接私网地址")
    sys.addaudithook(hook)

# ---- 内核边界：Landlock（文件系统）+ seccomp（系统调用）----
# 同进程审计钩子可被蜘蛛篡改判定集绕过（2026-12-28 复核实证），
# 真边界必须在内核：Landlock 限制后进程（含其后 exec 的任何代码）
# 只能读系统目录、读写 cache_dir；seccomp 禁 socket/execve/fork
# 等，网络只能走父进程 RPC 代理。两者均不可逆、不可被用户态解除。

_LL_CREATE, _LL_ADD_RULE, _LL_RESTRICT = 444, 445, 446
_LL_RULE_PATH_BENEATH = 1
# landlock_access_fs 位
_LL_EXECUTE = 1 << 0
_LL_WRITE_FILE = 1 << 1
_LL_READ_FILE = 1 << 2
_LL_READ_DIR = 1 << 3
_LL_REMOVE_DIR = 1 << 4
_LL_REMOVE_FILE = 1 << 5
_LL_MAKE_CHAR = 1 << 6
_LL_MAKE_DIR = 1 << 7
_LL_MAKE_REG = 1 << 8
_LL_MAKE_SOCK = 1 << 9
_LL_MAKE_FIFO = 1 << 10
_LL_MAKE_BLOCK = 1 << 11
_LL_MAKE_SYM = 1 << 12
_LL_REFER = 1 << 13        # ABI>=2
_LL_TRUNCATE = 1 << 14     # ABI>=3
_LL_IOCTL_DEV = 1 << 15    # ABI>=5
_LL_NET_BIND_TCP = 1 << 0  # ABI>=4 handled_access_net
_LL_NET_CONNECT_TCP = 1 << 1


def _landlock_abi(libc) -> int:
    import ctypes
    # LANDLOCK_CREATE_RULESET_VERSION = 1
    abi = libc.syscall(_LL_CREATE, None, 0, 1)
    return int(abi) if abi and abi > 0 else 0


def _install_landlock(cache_dir: str, cache_fd=None) -> bool:
    """Landlock 文件边界。成功 True；内核不支持 False。"""
    import ctypes

    class RulesetAttr(ctypes.Structure):
        _fields_ = [("handled_access_fs", ctypes.c_uint64),
                    ("handled_access_net", ctypes.c_uint64),
                    ("scoped", ctypes.c_uint64)]

    class PathBeneathAttr(ctypes.Structure):
        _fields_ = [("allowed_access", ctypes.c_uint64),
                    ("parent_fd", ctypes.c_int32)]

    libc = ctypes.CDLL(None, use_errno=True)
    abi = _landlock_abi(libc)
    if abi < 1:
        return False
    handled = (1 << 13) - 1  # ABI1 全部 fs 权限
    if abi >= 2:
        handled |= _LL_REFER
    if abi >= 3:
        handled |= _LL_TRUNCATE
    if abi >= 5:
        handled |= _LL_IOCTL_DEV
    attr = RulesetAttr()
    attr.handled_access_fs = handled
    if abi >= 4:
        # 网络：handled 但不加任何 allow 规则 = bind/connect TCP
        # 全拒（出口走父进程 RPC 管道，不需要 TCP）
        attr.handled_access_net = _LL_NET_BIND_TCP | _LL_NET_CONNECT_TCP
    size = 8 if abi < 4 else (16 if abi < 6 else 24)
    fd = libc.syscall(_LL_CREATE, ctypes.byref(attr), size, 0)
    if fd < 0:
        return False
    try:
        cache_access = (
            _LL_WRITE_FILE | _LL_READ_FILE | _LL_READ_DIR
            | _LL_REMOVE_DIR | _LL_REMOVE_FILE | _LL_MAKE_DIR
            | _LL_MAKE_REG | _LL_MAKE_FIFO | _LL_MAKE_SYM
            | (_LL_REFER if abi >= 2 else 0)
            | (_LL_TRUNCATE if abi >= 3 else 0))
        read_exec = _LL_READ_FILE | _LL_READ_DIR | _LL_EXECUTE
        read_only = _LL_READ_FILE | _LL_READ_DIR
        rules = [(os.path.realpath(cache_dir), cache_access)]
        # 系统目录只读+执行（python 解释器/stdlib/.so/证书/DNS 配置）
        seen = set()
        candidates = ["/usr", "/lib", "/lib64", "/bin", "/sbin",
                      "/etc", sys.prefix, sys.base_prefix,
                      os.path.dirname(os.path.abspath(__file__))]
        candidates += [p for p in sys.path if p and os.path.isabs(p)]
        for cand in candidates:
            real = os.path.realpath(cand)
            if real in seen or real == "/" or not os.path.isdir(real):
                continue
            # 不放行状态/配置目录（sys.path 若含 state 父级也排除：
            # 只放行代码目录本身，config 在 state/ 不在其中）
            if os.path.basename(real) == "state":
                continue
            seen.add(real)
            rules.append((real, read_exec))
        # 本进程 /proc（maps/status 等运行时自查），不放整个 /proc
        rules.append((f"/proc/{os.getpid()}", read_only))
        for dev in ("/dev/null", "/dev/zero", "/dev/urandom",
                    "/dev/full"):
            rules.append((dev, _LL_READ_FILE | _LL_WRITE_FILE))
        for path, access in rules:
            # cache 目录 fd 降权前预开：父目录权限可能不让 nobody
            # 穿越重开（state 2770），预开 fd 不受影响
            if cache_fd is not None and \
                    path == os.path.realpath(cache_dir):
                pfd = cache_fd
            else:
                try:
                    pfd = os.open(path, os.O_PATH | os.O_CLOEXEC)
                except OSError:
                    if path == os.path.realpath(cache_dir):
                        return False
                    continue
            try:
                rule = PathBeneathAttr()
                rule.allowed_access = access & handled
                rule.parent_fd = pfd
                rc = libc.syscall(_LL_ADD_RULE, fd,
                                  _LL_RULE_PATH_BENEATH,
                                  ctypes.byref(rule), 0)
                if rc != 0 and path == os.path.realpath(cache_dir):
                    return False
            finally:
                if pfd != cache_fd:
                    os.close(pfd)
        # NO_NEW_PRIVS 是非特权进程 restrict_self 的前提
        if libc.prctl(38, 1, 0, 0, 0) != 0:  # PR_SET_NO_NEW_PRIVS
            return False
        if libc.syscall(_LL_RESTRICT, fd, 0) != 0:
            return False
        return True
    finally:
        os.close(fd)


# seccomp 禁止的系统调用（x86_64 / aarch64 号表）
_SECCOMP_BLOCK = {
    # arch: {nr: name}
    0xC000003E: {  # x86_64
        41: "socket", 42: "connect", 43: "accept", 44: "sendto",
        45: "recvfrom", 46: "sendmsg", 47: "recvmsg", 49: "bind",
        50: "listen", 288: "accept4", 307: "sendmmsg",
        59: "execve", 322: "execveat", 57: "fork", 58: "vfork",
        101: "ptrace", 165: "mount", 166: "umount2", 272: "unshare",
        308: "setns", 161: "chroot", 105: "setuid", 106: "setgid",
        117: "setresuid", 119: "setresgid", 126: "capset",
        175: "init_module", 176: "delete_module", 313: "finit_module",
        321: "bpf", 298: "perf_event_open", 310: "process_vm_readv",
        311: "process_vm_writev", 425: "io_uring_setup",
        426: "io_uring_enter", 427: "io_uring_register",
        303: "name_to_handle_at", 304: "open_by_handle_at",
        250: "keyctl", 248: "add_key", 249: "request_key",
        62: "kill", 200: "tkill", 234: "tgkill",
    },
    0xC00000B7: {  # aarch64
        198: "socket", 203: "connect", 202: "accept", 206: "sendto",
        207: "recvfrom", 211: "sendmsg", 212: "recvmsg", 200: "bind",
        201: "listen", 242: "accept4", 269: "sendmmsg",
        221: "execve", 281: "execveat", 1079: "fork", 1078: "vfork",
        117: "ptrace", 40: "mount", 39: "umount2", 97: "unshare",
        268: "setns", 51: "chroot", 146: "setuid", 144: "setgid",
        147: "setresuid", 149: "setresgid", 91: "capset",
        105: "init_module", 106: "delete_module", 273: "finit_module",
        280: "bpf", 241: "perf_event_open", 270: "process_vm_readv",
        271: "process_vm_writev", 425: "io_uring_setup",
        426: "io_uring_enter", 427: "io_uring_register",
        264: "name_to_handle_at", 265: "open_by_handle_at",
        219: "keyctl", 217: "add_key", 218: "request_key",
        129: "kill", 130: "tkill", 131: "tgkill",
    },
}


def _install_seccomp() -> bool:
    """seccomp BPF：禁 socket/exec/fork 等，命中回 EPERM。

    clone 不禁（蜘蛛线程需要），但 clone 出的线程同受 Landlock+
    seccomp 约束且无 socket/exec，逃逸面已封。未知架构返回 False。
    """
    import ctypes
    import platform

    arch = {"x86_64": 0xC000003E, "amd64": 0xC000003E,
            "aarch64": 0xC00000B7, "arm64": 0xC00000B7}.get(
                platform.machine().lower())
    if arch is None or arch not in _SECCOMP_BLOCK:
        return False
    blocked = sorted(_SECCOMP_BLOCK[arch])

    class SockFilter(ctypes.Structure):
        _fields_ = [("code", ctypes.c_uint16), ("jt", ctypes.c_uint8),
                    ("jf", ctypes.c_uint8), ("k", ctypes.c_uint32)]

    class SockFprog(ctypes.Structure):
        _fields_ = [("len", ctypes.c_uint16),
                    ("filter", ctypes.POINTER(SockFilter))]

    BPF_LD_W_ABS = 0x20
    BPF_JMP_JEQ_K = 0x15
    BPF_RET_K = 0x06
    SECCOMP_RET_ALLOW = 0x7FFF0000
    SECCOMP_RET_ERRNO = 0x00050000
    EPERM = 1
    prog = [
        SockFilter(BPF_LD_W_ABS, 0, 0, 4),          # arch
        SockFilter(BPF_JMP_JEQ_K, 1, 0, arch),      # 对→跳过 kill
        SockFilter(BPF_RET_K, 0, 0, 0x80000000),    # KILL_PROCESS
        SockFilter(BPF_LD_W_ABS, 0, 0, 0),          # nr
    ]
    for nr in blocked:
        prog.append(SockFilter(BPF_JMP_JEQ_K, 0, 1, nr))
        prog.append(SockFilter(BPF_RET_K, 0, 0,
                               SECCOMP_RET_ERRNO | EPERM))
    prog.append(SockFilter(BPF_RET_K, 0, 0, SECCOMP_RET_ALLOW))
    arr = (SockFilter * len(prog))(*prog)
    fprog = SockFprog(len(prog), arr)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(38, 1, 0, 0, 0) != 0:  # NO_NEW_PRIVS
        return False
    # PR_SET_SECCOMP=22, SECCOMP_MODE_FILTER=2
    return libc.prctl(22, 2, ctypes.byref(fprog), 0, 0) == 0


def _install_kernel_sandbox(cache_dir: str, relaxed: bool,
                            cache_fd=None) -> dict:
    """装内核边界；不可用且未显式降级时 fail-closed 抛错。"""
    status = {"landlock": False, "seccomp": False}
    try:
        status["landlock"] = _install_landlock(cache_dir, cache_fd)
    except (OSError, ValueError, AttributeError):
        status["landlock"] = False
    try:
        status["seccomp"] = _install_seccomp()
    except (OSError, ValueError, AttributeError):
        status["seccomp"] = False
    if not (status["landlock"] and status["seccomp"]) and not relaxed:
        raise PermissionError(
            "py 蜘蛛内核沙盒不可用（Landlock=%s seccomp=%s），"
            "拒绝运行；确认风险后可设 FNSTREAM_PY_SANDBOX_RELAXED=1 "
            "降级" % (status["landlock"], status["seccomp"]))
    return status



def _install_shims(rpc_req_fd=None, rpc_resp_fd=None,
                   crypto_shim_b64=None) -> None:
    """requests / base.spider / Crypto 垫片（纯标准库实现）。

    Crypto 缺失是快照 py 源回源空的根因：小苹果/大师兄/动漫
    共和国每请求靠 AES 签名解密，包内无 pycryptodome 时蜘蛛
    吞异常回空 list。纯 Python AES 垫片补齐，不加二进制依赖。
    """
    import types
    import urllib.error
    import urllib.parse
    import urllib.request

    try:
        if crypto_shim_b64:
            # 父进程经 stdin 传垫片源码：降权 nobody 后源码目录
            # 可能不可穿越（与蜘蛛脚本同理），不靠文件系统读。
            import base64 as _b64
            shim_mod = types.ModuleType("py_crypto_shim")
            exec(compile(_b64.b64decode(crypto_shim_b64),
                         "py_crypto_shim.py", "exec"),
                 shim_mod.__dict__)
            shim_mod.install_crypto_shims()
        else:
            from py_crypto_shim import install_crypto_shims
            install_crypto_shims()
    except (ImportError, OSError, ValueError, SyntaxError) as exc:
        sys.stderr.write(f"crypto shim install failed: {exc}\n")

    class _Headers(dict):
        """大小写不敏感响应头（父进程回的是小写键）。"""

        def get(self, key, default=None):
            for k, v in self.items():
                if str(k).lower() == str(key).lower():
                    return v
            return default

        def __contains__(self, key):
            return any(str(k).lower() == str(key).lower()
                       for k in self)

    class _Resp:
        def __init__(self, status, headers, content, url):
            self.status_code = status
            self.headers = _Headers(headers or {})
            self.content = content
            self.url = url
            self.encoding = "utf-8"
            self.ok = status < 400
            self.reason = ""
            self.cookies = {}

        def close(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def iter_content(self, chunk_size=8192):
            for i in range(0, len(self.content), max(1, chunk_size)):
                yield self.content[i:i + chunk_size]

        def iter_lines(self):
            yield from self.content.splitlines()

        @property
        def text(self):
            charset = "utf-8"
            ctype = str(self.headers.get("Content-Type") or "")
            if "charset=" in ctype:
                charset = ctype.split("charset=")[-1].split(";")[0].strip()
            return self.content.decode(charset or "utf-8", "replace")

        def json(self):
            return json.loads(self.text)

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    _Exc = _SpiderRequestError

    _rpc_lock = __import__("threading").Lock()

    def _rpc_request(method, url, body, hdrs, timeout,
                     allow_redirects=True, verify=True):
        """经父进程 RPC 代理出口：子进程 seccomp 禁 socket，
        父进程逐跳 SSRF 校验后代发（私网/重定向内网拒绝）。
        allow_redirects/verify 按蜘蛛请求透传：小苹果 playerContent
        靠 allow_redirects=False 拿 302 Location，父进程擅自跟随
        会让它拿到最终页误判；verify=False 是 IP 域名源的常态，
        SSRF 私网校验不受影响。"""
        import base64 as _b64
        payload = json.dumps({
            "method": method, "url": url, "headers": hdrs,
            "body_b64": _b64.b64encode(body or b"").decode(),
            "allow_redirects": bool(allow_redirects),
            "verify": bool(verify),
            "timeout": float(timeout or 15)}).encode() + b"\n"
        with _rpc_lock:
            os.write(rpc_req_fd, payload)
            buf = b""
            while not buf.endswith(b"\n"):
                chunk = os.read(rpc_resp_fd, 65536)
                if not chunk:
                    raise _Exc("py 蜘蛛网络代理通道已关闭")
                buf += chunk
        out = json.loads(buf.decode())
        if out.get("error"):
            raise _Exc(str(out["error"]))
        return _Resp(int(out["status"]), out.get("headers") or {},
                     _b64.b64decode(out.get("content_b64") or ""),
                     out.get("url") or url)

    def _request(method, url, params=None, data=None, json_body=None,
                 headers=None, timeout=15, allow_redirects=True,
                 verify=True, **_kw):
        if params:
            sep = "&" if "?" in url else "?"
            url = url + sep + urllib.parse.urlencode(params, doseq=True)
        body = None
        hdrs = {"User-Agent": "Mozilla/5.0"}
        hdrs.update(headers or {})
        if json_body is not None:
            body = json.dumps(json_body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(data, (dict, list, tuple)):
            body = urllib.parse.urlencode(data, doseq=True).encode()
            hdrs.setdefault("Content-Type",
                            "application/x-www-form-urlencoded")
        elif isinstance(data, (bytes, str)):
            body = data.encode() if isinstance(data, str) else data
        if rpc_req_fd is not None:
            return _rpc_request(method.upper(), url, body, hdrs,
                                timeout,
                                allow_redirects=allow_redirects,
                                verify=verify)
        req = urllib.request.Request(url, data=body, headers=hdrs,
                                     method=method.upper())
        try:
            with urllib.request.urlopen(
                    req, timeout=float(timeout or 15)) as r:
                return _Resp(r.status, dict(r.headers), r.read(), r.url)
        except urllib.error.HTTPError as exc:
            return _Resp(exc.code, dict(exc.headers or {}),
                         exc.read() if hasattr(exc, "read") else b"",
                         url)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            raise _Exc(str(exc)) from exc

    req_mod = types.ModuleType("requests")
    req_mod.get = lambda url, **kw: _request("GET", url, **kw)
    req_mod.post = lambda url, **kw: _request(
        "POST", url, json_body=kw.pop("json", None), **kw)
    req_mod.head = lambda url, **kw: _request("HEAD", url, **kw)
    req_mod.request = lambda method, url, **kw: _request(
        method, url, json_body=kw.pop("json", None), **kw)
    req_mod.Response = _Resp
    exc_mod = types.ModuleType("requests.exceptions")
    for name in ("RequestException", "ConnectionError", "Timeout",
                 "ConnectTimeout", "ReadTimeout", "HTTPError"):
        setattr(exc_mod, name, _Exc)
    req_mod.exceptions = exc_mod

    class _Session:
        def __init__(self):
            self.headers = {}
            self.cookies = {}
            self.proxies = {}
            self.trust_env = False
            self.verify = True
            self.auth = None

        def _merge(self, kw):
            kw["headers"] = {**self.headers,
                             **(kw.get("headers") or {})}
            kw.setdefault("verify", self.verify)
            return kw

        def get(self, url, **kw):
            return _request("GET", url, **self._merge(kw))

        def post(self, url, **kw):
            kw = self._merge(kw)
            return _request("POST", url,
                            json_body=kw.pop("json", None), **kw)

        def head(self, url, **kw):
            return _request("HEAD", url, **self._merge(kw))

        def request(self, method, url, **kw):
            kw = self._merge(kw)
            return _request(method, url,
                            json_body=kw.pop("json", None), **kw)

        def close(self):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    req_mod.Session = _Session
    req_mod.session = _Session
    sys.modules.setdefault("requests", req_mod)
    sys.modules.setdefault("requests.exceptions", exc_mod)

    base_mod = types.ModuleType("base")
    spider_mod = types.ModuleType("base.spider")

    class Spider:
        """TVBox py 基类垫片：常用 fetch/post 助手。"""

        def __init__(self):
            self.extend = ""

        def init(self, extend=""):
            self.extend = extend

        def getName(self):
            return "py"

        def fetch(self, url, params=None, headers=None, timeout=15,
                  **kw):
            return _request("GET", url, params=params, headers=headers,
                            timeout=timeout, **kw)

        def post(self, url, params=None, data=None, headers=None,
                 timeout=15, **kw):
            return _request("POST", url, params=params, data=data,
                            headers=headers, timeout=timeout, **kw)

        def html(self, url, **kw):
            return self.fetch(url, **kw).text

    spider_mod.Spider = Spider
    base_mod.spider = spider_mod
    sys.modules.setdefault("base", base_mod)
    sys.modules.setdefault("base.spider", spider_mod)


def main() -> int:
    req = json.loads(sys.stdin.read() or "{}")
    cache_dir = str(req.get("cache_dir") or ".")
    os.makedirs(cache_dir, exist_ok=True)
    os.chdir(cache_dir)
    try:
        cache_fd = os.open(cache_dir, os.O_PATH | os.O_CLOEXEC)
    except OSError:
        cache_fd = None
    # 先降权（root→nobody）再加载任何蜘蛛代码；垫片/限额/审计钩子
    # 都在降权后安装，蜘蛛全程无 root。
    _drop_privileges(req.get("drop_uid"), req.get("drop_gid"))
    _install_shims(req.get("rpc_req_fd"), req.get("rpc_resp_fd"),
                   req.get("crypto_shim_b64"))
    # 内核边界在审计钩子之前装：可信代码要用 ctypes 调
    # Landlock/prctl，钩子装后禁 ctypes 导入会误伤自己。
    # 蜘蛛代码在两者之后才加载；钩子篡改也越不过内核。
    _install_kernel_sandbox(cache_dir,
                            bool(req.get("sandbox_relaxed")), cache_fd)
    _install_limits(cache_dir, float(req.get("timeout_s") or 30.0))
    script_name = str(req.get("script") or "spider.py")
    if req.get("script_b64"):
        # 源码经 stdin 传入：降权后不用读父目录下的缓存文件
        # （state 目录权限可能不让 nobody 穿越），__file__ 仍给
        # 脚本路径形态，蜘蛛按 __file__ 拼相对路径时落缓存目录。
        import base64
        import types
        source = base64.b64decode(str(req["script_b64"]))
        mod = types.ModuleType("pool_py_spider")
        mod.__file__ = script_name
        exec(compile(source, script_name, "exec"), mod.__dict__)
    else:
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "pool_py_spider", script_name)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    spider = mod.Spider()
    method = str(req.get("method") or "")
    args = req.get("args") or []
    # 蜘蛛普遍把异常 print 后回空 list（如小苹果详情异常只 print），
    # 不捕获就只剩「回源详情为空」无从定责。捕获 stdout 尾巴随
    # 结果回父进程，父进程只在空结果报错时附带。
    class _CappedCapture:
        """限额 stdout 捕获：只留尾巴，狂刷 print 超 1MB 报错，
        不让捕获绕过父进程输出上限打爆子进程内存。"""

        def __init__(self):
            self.parts = []
            self.total = 0
            self.encoding = "utf-8"

        def write(self, text):
            text = str(text)
            self.total += len(text)
            if self.total > 1_000_000:
                raise RuntimeError("py 蜘蛛输出超过上限")
            self.parts.append(text[-65536:])
            joined = "".join(self.parts)
            self.parts = [joined[-65536:]]
            return len(text)

        def flush(self):
            pass

        def getvalue(self):
            return "".join(self.parts)

    capture = _CappedCapture()
    real_stdout = sys.stdout
    sys.stdout = capture
    try:
        try:
            spider.init(req.get("extend") or "")
        except TypeError:
            spider.init()
        result = getattr(spider, method)(*args)
    finally:
        sys.stdout = real_stdout
    log_tail = capture.getvalue().strip()[-500:]
    sys.stdout.write("\n" + json.dumps(
        {"ok": True, "result": result, "log": log_tail},
        ensure_ascii=False, default=str) + "\n")
    return 0


def _excepthook(exc_type, exc, _tb):
    # 蜘蛛自有异常类不在窄清单内：未捕获异常也回 JSON 错误，
    # 不抛栈给父进程（父进程按最后一行 JSON 判定）
    sys.stderr.write(f"py spider failed: {exc}\n")
    sys.stdout.write("\n" + json.dumps(
        {"ok": False,
         "error": f"{exc_type.__name__}: {exc}"[:500]},
        ensure_ascii=False) + "\n")


if __name__ == "__main__":
    sys.excepthook = _excepthook
    try:
        raise SystemExit(main())
    except (ValueError, TypeError, KeyError, AttributeError, IndexError,
            ImportError, OSError, RuntimeError, PermissionError,
            MemoryError, ZeroDivisionError, ArithmeticError,
            LookupError, _SpiderRequestError) as exc:
        sys.stderr.write(f"py spider failed: {exc}\n")
        sys.stdout.write("\n" + json.dumps(
            {"ok": False,
             "error": f"{type(exc).__name__}: {exc}"[:500]},
            ensure_ascii=False) + "\n")
