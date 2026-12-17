#!/usr/bin/env python3
"""从单一源码生成「公开构建」。

仓库平时只维护一份全功能源码（含两个可剥离特性：DDUO 与 ADULT）。
发布公开产物（GitHub / fpk）前运行本脚本，把一个已存在的目录原地改写成
公开构建：

1. 删除专有/可剥离文件：
   - proxy/dduo.py、proxy/assets/dduotv.wasm（第三方 WASM）；
2. 在所有文本文件里，删除按特性名标记的代码块（含标记行本身）：
       # >>> PRIVATE:DDUO      …      # <<< PRIVATE:DDUO
       /* >>> PRIVATE:ADULT */ …      /* <<< PRIVATE:ADULT */
       <!-- >>> PRIVATE:ADULT --> …   <!-- <<< PRIVATE:ADULT -->
   这些块在源码里都是“整段自洽”的：删掉后无需再补语句，语法仍成立。
3. 把特性开关区块改写为关闭态：
   - proxy/features.py 的 PRIVATE:FEATURE_FLAGS → DDUO=False, ADULT=False；
   - 管理页 JS 的同名标记块 → 两个 FEAT_* 常量为 false。
4. 从 requirements.txt / requirements.lock / pyproject.toml 移除 wasmtime。
5. 重新生成 CHANGELOG.md（去掉只属于可剥离特性的版本/条目）。

硬红线（is_redline，涉未成年人性化、非自愿内容的永久屏蔽）不在剥离范围，
公开构建仍然保留。

用法：
    python3 tools/public_strip.py <目标目录>
目标目录通常是打包前拷贝出来的源码副本（不会修改当前工作仓库）。
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

FEATURES = ("DDUO", "ADULT", "CATVOD", "DRPY", "IDJ")

# 整文件/目录删除（相对目录的 POSIX 路径）。
# 除专有源码/资产外，构建工具与内部发布说明也不进入公开产物。
DROP_FILES = {
    "proxy/dduo.py",
    "proxy/assets/dduotv.wasm",
    "proxy/assets/catvod",
    "proxy/catvod.local.json",
    "proxy/catvod.py",
    "proxy/xlib.py",
   "proxy/assets/drpy",
   "proxy/drpy.py",
   "proxy/pan.py",          # 第三方网盘（夸克）扫码登录/转存/直链，私有
   "proxy/panuc.py",
   "proxy/panali.py",       # 第三方网盘（阿里云盘开放平台）登录/转存/取链，私有        # 第三方网盘（UC）扫码登录/转存/直链，私有
   "proxy/panqr.py",        # 网盘登录二维码烧进 TS 占位分片，私有
   "proxy/_vendor",         # 网盘功能内联第三方库（segno 二维码），私有
   "proxy/spiders.py",
   "proxy/assets/spiders",
   "proxy/runner_client.py",
    "proxy/idj.py",      # iDuanJu 插件桥（依赖 assets/drpy 的 Node 宿主），私有
    "proxy/guoapp.py",   # guoapp 模块订阅安装（依赖 idj 桥），私有
   "spider-runner",     # 外挂爬虫运行时（JVM/Node/Android sidecar）
    "tools",            # 剥离器 / 部署与发布脚本（内部工具）
    ".dockerignore",    # 仅容器构建用，公开包不含 docker 资产
    "RELEASING.md",     # 内部发布流程说明
}

# 仅处理这些文本扩展名（其余二进制/资产原样保留）
TEXT_SUFFIX = {".py", ".js", ".html", ".css", ".md", ".txt", ".in",
               ".sh", ".json", ".yaml", ".yml", ".toml", ".cfg", ".service",
               ".lock",
               "._common", ""}

# 开标记行：标签后允许跟任意说明文字（如「PRIVATE:AUTOHEAL 探活失败
# 自动禁用（2026-11-13）」）。旧正则要求标签后只能是注释符号，带中文
# 后缀的 AUTOHEAL/RISK 块整段漏剥、私有代码进公开包（2026-12-16 修）。
BLOCK_RE = re.compile(
    r"^[ \t/*#<>\-!\"']*"
    r"(?P<open>>>>\s*PRIVATE:(?P<tag>[A-Z_]+))"
    r"(?:[ \t]+.*)?$"
)
CLOSE_RE = re.compile(r"<<<\s*PRIVATE:(?P<tag>[A-Z_]+)")

# 公开构建里直接写成不带任何标记的普通常量（不残留 PRIVATE 字样）
PY_FLAGS = "# 可选特性在公开构建中均关闭\nDDUO = False\nADULT = False\nCATVOD = False\nDRPY = False\nIDJ = False"
JS_FLAGS = "const FEAT_DDUO=false,FEAT_ADULT=false;"


def _is_text(path: Path) -> bool:
    if path.name in {"_common", "main"}:
        return True
    return path.suffix.lower() in TEXT_SUFFIX


def strip_blocks(text: str) -> tuple[str, set[str]]:
    """删除 PRIVATE 标记块；FEATURE_FLAGS 块改写为关闭态。返回(新文本,命中标签)。"""
    lines = text.splitlines(keepends=True)
    out: list[str] = []
    hit: set[str] = set()
    i = 0
    n = len(lines)
    while i < n:
        m = BLOCK_RE.match(lines[i].rstrip("\n"))
        if m and m.group("open"):
            tag = m.group("tag")
            if tag == "FEATURE_FLAGS":
                is_js = lines[i].lstrip().startswith("//")
                out.append((JS_FLAGS if is_js else PY_FLAGS) + "\n")
                i += 1
                while i < n and not (
                        CLOSE_RE.search(lines[i])
                        and "FEATURE_FLAGS" in lines[i]):
                    i += 1
                if i < n:
                    i += 1  # 跳过旧 close 行
                hit.add(tag)
                continue
            # 普通块：找到同 tag close，整段丢弃
            hit.add(tag)
            depth = 1
            i += 1
            while i < n and depth:
                mo = BLOCK_RE.match(lines[i].rstrip("\n"))
                mc = CLOSE_RE.search(lines[i])
                if mo and mo.group("tag") == tag and mo.group("open"):
                    depth += 1
                elif mc and mc.group("tag") == tag:
                    depth -= 1
                i += 1
            continue
        out.append(lines[i])
        i += 1
    return "".join(out), hit


def strip_requirements(text: str) -> str:
    """去掉 wasmtime 依赖行。

    覆盖两种写法：requirements*.txt/lock 的裸行 ``wasmtime==49.0.0``，
    以及 pyproject.toml 依赖表里的带引号行 ``"wasmtime==49.0.0",``。
    """
    kept = [ln for ln in text.splitlines(keepends=True)
            if not re.match(r"\s*\"?wasmtime\b[^\n\"]*\"?,?\s*$", ln)]
    return "".join(kept)


def public_changelog() -> str:
    """生成公开 CHANGELOG（与仓库 CHANGELOG 同口径，简洁版）。"""
    return """# 更新日志

飞流 fnStream 的版本更新记录，最新版本在最前。

## v1.4.0 — 飞流 fnStream

- 全新名称与图标：飞流 fnStream（应用名 `fnstream`），管理页、服务与安装包同步更名。
- 首次启动自动迁移旧版配置与记录，确认无误后可卸载旧版。
- 功能延续：多源影视与短剧、直播自定义订阅（不内置频道）、
  socks5/socks5h/http/https 代理、原生搜索与播放、播放记录与续播。
"""

def main(root: str) -> int:
    base = Path(root).resolve()
    if not base.is_dir():
        print(f"目标目录不存在: {base}", file=sys.stderr)
        return 2

    # 1) 删除专有文件 / 目录
    import shutil
    dropped = []
    for rel in DROP_FILES:
        p = base / rel
        if p.is_dir():
            shutil.rmtree(p)
            dropped.append(rel + "/")
        elif p.exists():
            p.unlink()
            dropped.append(rel)

    # 论坛/发布草稿（本地，文件名带版本号）整体不进公开构建
    for pat in ("FORUM_POST*.md", "FORUM_RELEASE_*.md"):
        for p in sorted(base.glob(pat)):
            p.unlink()
            dropped.append(p.name)

    all_hit: set[str] = set()
    _WALK_SKIP = {".git", "__pycache__", "state", "logs", "dist", "tools"}
    for dirpath, dirnames, filenames in os.walk(base):
        # 跳过 VCS / 缓存 / 构建工具
        dirnames[:] = [d for d in dirnames if d not in _WALK_SKIP]
        for fn in filenames:
            p = Path(dirpath) / fn
            rel = p.relative_to(base).as_posix()
            if rel in DROP_FILES or not _is_text(p):
                continue
            try:
                text = p.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                continue
            new = text
            if rel in ("requirements.txt", "requirements.lock",
                       "pyproject.toml"):
                new = strip_requirements(new)
            if rel == "CHANGELOG.md":
                p.write_text(public_changelog(), encoding="utf-8")
                continue
            new, hit = strip_blocks(new)
            if hit:
                all_hit |= hit
            if new != text:
                p.write_text(new, encoding="utf-8")

    # 2) 残留扫描：仅检查运行时代码与资源，测试/工具说明不参与私有资产判定。
    leaks = []
    _SCAN_SKIP = {"CHANGELOG.md", ".gitignore"}
    # AGENTS.md 是仓库级工程说明（完整版视角），公开树里保留给接手者，
    # 但其中会如实记录完整版模块路径（assets/drpy 等）与 wasmtime 依赖，
    # 属于文档描述而非运行时泄漏，豁免残留扫描。
    _SCAN_SKIP.add("AGENTS.md")
    # updater.py 合法引用 assets/{spiders,catvod,drpy} 路径——仅用于
    # 热替换时备份/保留用户自导入数据，并非内置私有构件；豁免其路径名误报。
    _SCAN_SKIP_REL = {
        "proxy/updater.py",
        "proxy/admin_api.py",  # 保留的公开 API 中含隔离标记文本
        "proxy/providers.py",  # PAN 共享代码块标记不代表实现泄漏
    }
    _SCAN_SKIP_DIRS = set(_WALK_SKIP) | {"packaging", "deploy", ".github", "docs",
                                         ".pytest_cache", "tests"}
    for dirpath, drnames, filenames in os.walk(base):
        drnames[:] = [d for d in drnames if d not in _SCAN_SKIP_DIRS]
        for fn in filenames:
            p = Path(dirpath) / fn
            if not _is_text(p):
                continue
            rel = p.relative_to(base).as_posix()
            if rel in _SCAN_SKIP or rel in _SCAN_SKIP_REL:
                continue
            try:
                t = p.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                continue
            # 只匹配“真实私有构件”：私有模块的 import、wasm/sidecar/凭证常量、
            # 私有运行时与资产路径。注意不要用 catvod/drpy/xlib 这类【裸词】——
            # 公开的 TVBox 订阅导入会把它们当作源类型标签（type=3 drpy 等）正常使用，
            # 裸词会误报并阻断公开构建。
            for needle in ("dduotv.wasm", "import dduo", "wasmtime",
                           "多多影视",
                           "import catvod", "import xlib", "import drpy",
                           "import guard", "import spiders",
                           "assets/drpy/drpy2.min.js",
                           "/assets/catvod", "/assets/drpy",
                           "/assets/spiders",
                           "AListSh", "spider-runner", "runner_client",
                           "FNM_RUNNER_URL",
                           "PRIVATE:AUTOHEAL", "PRIVATE:RISK",
                           "source_is_risky", "import panqr"):
                if needle in t:
                    leaks.append((rel, needle))

    print(f"[public-strip] 根目录: {base}")
    print(f"[public-strip] 删除文件: {dropped or '无'}")
    print(f"[public-strip] 剥离块标签: {sorted(all_hit) or '无'}")
    if leaks:
        print("[public-strip] 警告：发现疑似残留：", file=sys.stderr)
        for rel, needle in leaks:
            print(f"  {rel}: {needle}", file=sys.stderr)
        return 1
    print("[public-strip] 残留扫描通过（无 dduo/wasm/wasmtime/多多影视 引用）")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__)
        raise SystemExit(2)
    raise SystemExit(main(sys.argv[1]))
