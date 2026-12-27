#!/usr/bin/env python3
"""冒烟暂存树 ↔ fpk 内 app.tgz 文件清单哈希对账（批A 防线，2026-12-26）。

背景：CI 先 ``build.sh --stage-only`` 组装暂存树跑冒烟，再跑一次正式
``build.sh`` 重新组装打包——验的树不是发的树，两次组装之间若有漂移
（rsync 规则、剥离、清洗任一处只在一边生效）CI 全绿也发错包。

用法（CI full/public 两 job 各一份）：
    # 组装暂存树后、冒烟前记录清单（冒烟会写 __pycache__/state，不污染清单）
    python3 tools/check_stage_vs_fpk.py record \
        --stage packaging/fpk/.build/fpk --out stage-manifest.json
    # 正式打包后对账，不一致非零退出
    python3 tools/check_stage_vs_fpk.py verify \
        --manifest stage-manifest.json --fpk dist/fnstream-<ver>.fpk

对账口径（文件级，目录条目不比——空目录在 tar 里的有无不影响运行）：
  - 记录侧：暂存树 ``app/repo`` → ``repo/``、``app/ui`` → ``ui/``、
    顶层 ``config`` → ``config/``（与 fpkpack/fnpack 把三者打进 app.tgz
    的布局对齐，见 packaging/fpk/fpkpack.py build_app_tgz）。
  - 显式白名单（允许的差异，改动须在此登记并说明）：
    1. stage-only 冒烟件不进正式包：``repo/tests/``、``repo/.github/``、
       ``repo/requirements-dev.txt``（build.sh 仅 --stage-only 时 include）；
    2. 构建戳 ``repo/proxy/build_info.py`` 两次组装 BUILD_TIME 不同，
       只要求两边都在，不比内容哈希；
    3. ``__pycache__/``、``*.pyc``、``.pytest_cache/`` 两边都忽略
       （冒烟/import 副产物，正式包 rsync 本就排除）。
  - 其余文件：清单集合必须完全一致且逐文件 sha256 相同；app.tgz 里出现
    repo/ui/config 之外的顶层条目也算不一致（新布局须先在此登记白名单）。
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import tarfile
from pathlib import Path

# 暂存树子目录 → app.tgz 内前缀
_STAGE_MAP = (("app/repo", "repo"), ("app/ui", "ui"), ("config", "config"))
# 白名单 1：stage-only 冒烟件（正式包不含）
_STAGE_ONLY_PREFIXES = ("repo/tests/", "repo/.github/")
_STAGE_ONLY_FILES = frozenset({"repo/requirements-dev.txt"})
# 白名单 2：构建戳只比存在不比内容
_CONTENT_WHITELIST = frozenset({"repo/proxy/build_info.py"})
_KNOWN_PREFIXES = ("repo/", "ui/", "config/")


def _force_utf8_stdout() -> None:
    """Windows GBK 控制台下 print 中文会 UnicodeEncodeError，强制 UTF-8
    （与 check_tag_version.py 同款，不改校验逻辑）。"""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError, OSError):
            pass


def _ignored(rel: str) -> bool:
    parts = rel.split("/")
    return ("__pycache__" in parts or ".pytest_cache" in parts
            or rel.endswith(".pyc"))


def _hash_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def record_stage(stage: Path) -> dict[str, str]:
    """暂存树文件清单：{app.tgz 内路径: sha256}（符号链接哈希其目标串）。"""
    manifest: dict[str, str] = {}
    for sub, prefix in _STAGE_MAP:
        base = stage / sub
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*")):
            rel = f"{prefix}/{path.relative_to(base).as_posix()}"
            if _ignored(rel):
                continue
            if path.is_symlink():
                manifest[rel] = _hash_bytes(
                    f"symlink:{path.readlink()}".encode("utf-8"))
            elif path.is_file():
                manifest[rel] = _hash_bytes(path.read_bytes())
    return manifest


def fpk_app_manifest(fpk: Path) -> dict[str, str]:
    """fpk 内 app.tgz 的文件清单：{路径: sha256}（符号链接哈希其目标串）。"""
    with tarfile.open(fpk, "r:gz") as outer:
        member = outer.extractfile("app.tgz")
        if member is None:
            raise ValueError(f"{fpk} 顶层没有 app.tgz")
        app_blob = member.read()
    manifest: dict[str, str] = {}
    with tarfile.open(fileobj=io.BytesIO(app_blob), mode="r:gz") as inner:
        for m in inner.getmembers():
            name = m.name.removeprefix("./").rstrip("/")
            if not name or _ignored(name):
                continue
            if m.issym() or m.islnk():
                manifest[name] = _hash_bytes(
                    f"symlink:{m.linkname}".encode("utf-8"))
            elif m.isfile():
                extracted = inner.extractfile(m)
                manifest[name] = _hash_bytes(
                    extracted.read() if extracted is not None else b"")
    return manifest


def compare(recorded: dict[str, str], actual: dict[str, str]) -> list[str]:
    """返回不一致清单（空 = 对账通过）。白名单见模块 docstring。"""
    expected = {k: v for k, v in recorded.items()
                if k not in _STAGE_ONLY_FILES
                and not k.startswith(_STAGE_ONLY_PREFIXES)}
    problems: list[str] = []
    for name in sorted(actual):
        if not name.startswith(_KNOWN_PREFIXES):
            problems.append(f"app.tgz 出现未登记顶层条目: {name}")
    for name in sorted(set(expected) - set(actual)):
        problems.append(f"冒烟树有、fpk 缺: {name}")
    for name in sorted(set(actual) - set(expected)):
        if name.startswith(_KNOWN_PREFIXES):
            problems.append(f"fpk 有、冒烟树无: {name}")
    for name in sorted(set(expected) & set(actual)):
        if name in _CONTENT_WHITELIST:
            continue
        if expected[name] != actual[name]:
            problems.append(f"内容哈希不一致: {name}")
    return problems


def main(argv: list[str] | None = None) -> int:
    _force_utf8_stdout()
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    rec = sub.add_parser("record", help="记录暂存树清单到 JSON")
    rec.add_argument("--stage", required=True)
    rec.add_argument("--out", required=True)
    ver = sub.add_parser("verify", help="fpk 内 app.tgz 与记录清单对账")
    ver.add_argument("--manifest", required=True)
    ver.add_argument("--fpk", required=True)
    args = parser.parse_args(argv)

    if args.cmd == "record":
        manifest = record_stage(Path(args.stage))
        if not manifest:
            print(f"[stage-check] FAIL: 暂存树为空或不存在: {args.stage}")
            return 1
        Path(args.out).write_text(
            json.dumps(manifest, ensure_ascii=False, sort_keys=True,
                       indent=1) + "\n", encoding="utf-8")
        print(f"[stage-check] 已记录冒烟暂存树清单: {len(manifest)} 个文件 "
              f"→ {args.out}")
        return 0

    try:
        recorded = json.loads(
            Path(args.manifest).read_text(encoding="utf-8"))
        actual = fpk_app_manifest(Path(args.fpk))
    except (OSError, ValueError, tarfile.TarError) as exc:
        print(f"[stage-check] FAIL: 读清单/fpk 失败: {exc}")
        return 1
    problems = compare(recorded, actual)
    if problems:
        print(f"[stage-check] FAIL: 冒烟树与 {args.fpk} 对账不一致 "
              f"({len(problems)} 处，前 30 处):")
        for line in problems[:30]:
            print(f"  - {line}")
        return 1
    print(f"[stage-check] OK: 冒烟树与 {args.fpk} 内 app.tgz 对账一致 "
          f"({len(actual)} 个文件，白名单差异除外)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
