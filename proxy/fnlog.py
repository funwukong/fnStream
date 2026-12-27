#!/usr/bin/env python3
"""飞流 fnStream 统一日志（P0）。

约定：
- 所有模块用 ``get_logger(__name__)``，日志名前缀统一为 ``fnmedia.``；
- 级别由环境变量 ``FNMEDIA_LOG_LEVEL`` 控制，默认 INFO；
- 默认只输出到 stderr（uvicorn / systemd journal 可直接收）；
  若 ``state/logs/`` 可写，再加一个按天轮转的文件 handler，
  文件写失败时静默回退到只输出 stderr，绝不因此影响启动；
- 禁止把 token / cookie / 完整播放地址记入日志，调用方只传
  脱敏后的源 id、域名、耗时、状态码 / 异常类型。
"""
from __future__ import annotations

import logging
import os
import re
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

_PREFIX = "fnmedia."
_DEFAULT_LEVEL = "INFO"
_CONFIGURED = False

# 敏感参数名（P1-D11）：日志里形如 token=xxx / api_key=xxx 的键值对一律掩码。
_SENSITIVE_RE = re.compile(
    r"(token|api[_-]?key|apikey|auth|authorization|password|passwd|secret"
    r"|cookie|session|sid|access[_-]?token)\s*=\s*[^&\s\"']+",
    re.IGNORECASE)
# 批D-9c 补全形态：JSON "key":"..."（含裸 key 键名，仅 JSON 上下文）、
# Bearer/Basic 头、Authorization:/Cookie: 头行。traceback 里的异常
# 消息常带这些形态，Formatter 层对最终文本统一过一遍（见下）。
_JSON_SENSITIVE_RE = re.compile(
    r'("(?:token|api[_-]?key|apikey|auth|authorization|password|passwd'
    r'|secret|cookie|session|sid|access[_-]?token|key)"\s*:\s*")'
    r'[^"]*(")', re.IGNORECASE)
_JSON_SENSITIVE_SQ_RE = re.compile(
    r"('(?:token|api[_-]?key|apikey|auth|authorization|password|passwd"
    r"|secret|cookie|session|sid|access[_-]?token|key)'\s*:\s*')"
    r"[^']*(')", re.IGNORECASE)
_BEARER_RE = re.compile(
    r"\b(Bearer|Basic)\s+[A-Za-z0-9._\-+/=]{4,}", re.IGNORECASE)
_HEADER_RE = re.compile(
    r"\b(Authorization|Cookie|X-Api-Key)\s*:\s*[^\r\n]+",
    re.IGNORECASE)
_URL_RE = re.compile(r"https?://[^\s\"'<>]+", re.IGNORECASE)


def _scrub_text(text: str) -> str:
    """脱敏一条日志文本：先去掉 URL 的 query/fragment（只留
    scheme://host/path），再掩码残留的敏感键值对。
    顺序不能反：掩码会引入 "<redacted>"，其中的 "<" 会截断 URL 正则的匹配，
    导致 query 剥不干净。签名直链与订阅 token 不会进日志文件。
    """

    def _strip_url(m: "re.Match[str]") -> str:
        url = m.group(0)
        try:
            parts = urlsplit(url)
            # netloc 含 userinfo（user:pass@host）必须剥掉（批D-9c）
            host = parts.hostname or ""
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            netloc = host
            try:
                if parts.port:
                    netloc = f"{host}:{parts.port}"
            except ValueError:
                netloc = host
            return urlunsplit((parts.scheme, netloc, parts.path, "", ""))
        except ValueError:
            return url

    text = _URL_RE.sub(_strip_url, text)
    text = _HEADER_RE.sub(lambda m: m.group(1) + ": <redacted>", text)
    text = _BEARER_RE.sub(lambda m: m.group(1) + " <redacted>", text)
    text = _JSON_SENSITIVE_RE.sub(r"\1<redacted>\2", text)
    text = _JSON_SENSITIVE_SQ_RE.sub(r"\1<redacted>\2", text)
    return _SENSITIVE_RE.sub(
        lambda m: m.group(0).split("=", 1)[0] + "=<redacted>", text)


class ScrubFormatter(logging.Formatter):
    """Formatter 层脱敏（批D-9c）：对格式化后的最终文本（含
    traceback/exc_info）统一脱敏。此前 Filter 只 scrub 消息本体，
    异常堆栈里带出的 URL userinfo/JSON/Bearer 明文直达日志文件。
    脱敏永不抛错：失败放行原文，不因日志丢业务。"""

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        try:
            return _scrub_text(text)
        except Exception:
            return text


# ---- 日志封顶（批D-9b）：大小+时间双轮转，总量有界 ----
LOG_MAX_BYTES = 10 * 1024 * 1024   # 单文件 10MB
LOG_BACKUP_COUNT = 7               # +当前文件总量 ≤80MB
CHILD_LOG_MAX_BYTES = 10 * 1024 * 1024
CHILD_LOG_KEEP = 3                 # uvicorn/resolver/engine 各 ≤40MB
CHILD_LOG_MAX_AGE = 7 * 86400      # 超 7 天未轮转也轮


class SizeTimeRotatingHandler(TimedRotatingFileHandler):
    """按天轮转 + 大小封顶双触发；写满/轮转失败降级不崩：
    handleError 静默吞（stderr handler 仍在），不向业务抛错、
    不刷屏 stderr。"""

    def __init__(self, *args, max_bytes: int = LOG_MAX_BYTES, **kwargs):
        super().__init__(*args, **kwargs)
        self.max_bytes = max(1024, int(max_bytes))

    def shouldRollover(self, record):  # noqa: N802 (logging 接口名)
        if super().shouldRollover(record):
            return True
        try:
            if self.stream is None:
                self.stream = self._open()
            self.stream.seek(0, 2)
            return self.stream.tell() >= self.max_bytes
        except (OSError, ValueError):
            return False

    def doRollover(self):  # noqa: N802
        # 不用 Timed 的日期后缀命名：同日多次大小轮转会撞名且
        # backupCount 按日期清理封不住总量。统一 .1/.2 顺移，
        # 总量 ≤ (backupCount+1) × max_bytes（单行溢出除外）。
        try:
            if self.stream:
                self.stream.close()
                self.stream = None
            base = Path(self.baseFilename)
            for i in range(self.backupCount, 0, -1):
                src = base.with_name(f"{base.name}.{i}")
                if i == self.backupCount:
                    src.unlink(missing_ok=True)
                elif src.exists():
                    src.replace(base.with_name(f"{base.name}.{i + 1}"))
            if base.exists() and self.backupCount > 0:
                base.replace(base.with_name(f"{base.name}.1"))
            elif base.exists():
                base.unlink(missing_ok=True)
            self.stream = self._open()
            # 时间轮转时钟同步推进，避免刚大小轮转完又时间轮转
            import time as _time
            self.rolloverAt = self.computeRollover(int(_time.time()))
        except OSError:
            pass  # 磁盘满等：降级继续写当前文件，不崩
            try:
                if self.stream is None:
                    self.stream = self._open()
            except OSError:
                pass

    def handleError(self, record):  # noqa: N802
        pass  # 写满降级：丢文件日志，不刷屏、不抛错


def rotate_log_file(path, *, max_bytes: int = CHILD_LOG_MAX_BYTES,
                    keep: int = CHILD_LOG_KEEP,
                    max_age: float = CHILD_LOG_MAX_AGE) -> bool:
    """子进程日志（uvicorn/resolver/engine）启动前轮转：超大小或
    超龄则 .1/.2/... 顺移，超 keep 删除，总量封顶。尽力而为，
    失败返回 False 不抛（写满降级不崩）。"""
    import time as _time
    p = Path(path)
    try:
        st = p.stat()
    except OSError:
        return False
    if st.st_size < max_bytes and _time.time() - st.st_mtime < max_age:
        return False
    try:
        for i in range(keep, 0, -1):
            src = p.with_name(f"{p.name}.{i}")
            if i == keep:
                src.unlink(missing_ok=True)
            elif src.exists():
                src.replace(p.with_name(f"{p.name}.{i + 1}"))
        p.replace(p.with_name(f"{p.name}.1"))
        return True
    except OSError:
        return False


class _ScrubFilter(logging.Filter):
    """集中脱敏过滤器（P1-D11）：挂在根 logger 上，覆盖全部 handler 与
    全部模块（含 uvicorn/httpx 等第三方库的日志）。每条记录在格式化后
    脱敏一次；脱敏本身永不抛错（失败时放行原文）。"""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            msg = record.getMessage()
            scrubbed = _scrub_text(msg)
            if scrubbed != msg:
                record.msg = scrubbed
                record.args = ()
        except Exception:
            pass
        return True


def get_logger(name: str) -> logging.Logger:
    """返回统一前缀的 logger；重复调用返回同一实例。"""
    name = name.removeprefix(_PREFIX)
    return logging.getLogger(f"{_PREFIX}{name}")


_WARN_SAMPLED: dict[str, list] = {}
# P2：采样表上限。key 由调用点拼出（可能含 guid/URL），长期运行会缓慢
# 增长；超过上限按插入顺序丢最旧一条，采样语义不受影响。
_WARN_SAMPLED_MAX = 512


def warn_sampled(logger: logging.Logger, key: str, msg: str, *args,
                 interval: float = 300.0) -> None:
    """降级类异常的采样 warning：同 key 每 interval 秒最多一条。

    全仓大量降级路径只记 debug（默认 INFO 不可见），等于静默降级；
    直接升 warning 又会被坏源刷屏。采样后首次必报、后续合并计数，
    排障时能看到「这条降级路径在持续触发」。
    """
    import time as _time
    now = _time.monotonic()
    slot = _WARN_SAMPLED.get(key)
    if slot is None:
        _WARN_SAMPLED[key] = [now, 0]
        while len(_WARN_SAMPLED) > _WARN_SAMPLED_MAX:
            _WARN_SAMPLED.pop(next(iter(_WARN_SAMPLED)), None)
        logger.warning(msg, *args)
        return
    slot[1] += 1
    if now - slot[0] >= interval:
        logger.warning(msg + "（%ds 内另有 %d 次同类降级）",
                       *(args + (int(interval), slot[1])))
        slot[0] = now
        slot[1] = 0


def log_dir() -> Path:
    return Path(__file__).resolve().parent.parent / "state" / "logs"


def setup_logging(level: str | None = None) -> None:
    """配置根 logger（幂等）。只在进程入口调用一次。"""
    global _CONFIGURED
    if _CONFIGURED:
        return
    _CONFIGURED = True
    lvl = (level or os.environ.get("FNMEDIA_LOG_LEVEL") or _DEFAULT_LEVEL).upper()
    try:
        numeric = getattr(logging, lvl)
    except AttributeError:
        numeric = logging.INFO
    fmt = ScrubFormatter(
        "%(asctime)s [fnmedia] %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    root = logging.getLogger()
    root.setLevel(numeric)
    root.addFilter(_ScrubFilter())
    if not root.handlers:
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        root.addHandler(sh)
    # 文件日志：尽力而为，失败不影响启动。
    try:
        log_dir = globals()["log_dir"]()
        log_dir.mkdir(parents=True, exist_ok=True)
        fh = SizeTimeRotatingHandler(
            log_dir / "fnstream.log", when="midnight",
            backupCount=LOG_BACKUP_COUNT, encoding="utf-8",
            max_bytes=LOG_MAX_BYTES,
        )
        fh.setFormatter(fmt)
        root.addHandler(fh)
    except (OSError, ValueError):  # 文件日志尽力而为，失败不影响启动
        pass
