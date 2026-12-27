#!/usr/bin/env python3
"""校验 CHANGELOG 顶部版本与 VERSION 一致（批A 防线，2026-12-26）。

用法：
    python3 tools/check_changelog_version.py
    python3 tools/check_changelog_version.py --version-file V --changelog C

规则：CHANGELOG 中第一个 ``## vX.Y.Z`` 标题的版本必须与 VERSION 第一行
（去空白）完全一致；找不到版本标题、读不到文件、版本不一致都以非零退出。
标题前的 ``## Unreleased`` 之类非版本小节不影响判定（取第一个版本标题），
但 VERSION 一旦升版而 CHANGELOG 顶部仍是旧版即失败——1.7.3 时 CHANGELOG
滞后是用户先发现的，本脚本把这条防线前移到 CI（test job，PR 也跑）。
风格与 tools/check_tag_version.py 一致。
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

_HEADING_RE = re.compile(r"^##\s+v(\d+\.\d+\.\d+)\b", re.M)


def _force_utf8_stdout() -> None:
    """Windows GBK 控制台下 print 中文会 UnicodeEncodeError，强制 UTF-8
    （与 check_tag_version.py 同款，不改校验逻辑）。"""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError, OSError):
            pass


def top_changelog_version(text: str) -> str | None:
    """CHANGELOG 第一个 ``## vX.Y.Z`` 标题的版本；没有则 None。"""
    match = _HEADING_RE.search(text)
    return match.group(1) if match else None


def main(argv: list[str] | None = None) -> int:
    _force_utf8_stdout()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version-file", default=None,
                        help="VERSION 文件路径；缺省为仓库根目录的 VERSION")
    parser.add_argument("--changelog", default=None,
                        help="CHANGELOG 路径；缺省为仓库根目录的 CHANGELOG.md")
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent
    version_file = Path(args.version_file) if args.version_file \
        else repo_root / "VERSION"
    changelog = Path(args.changelog) if args.changelog \
        else repo_root / "CHANGELOG.md"
    try:
        version = version_file.read_text(
            encoding="utf-8").splitlines()[0].strip()
    except (OSError, IndexError) as exc:
        print(f"[changelog-check] FAIL: 读不到 VERSION: {exc}")
        return 1
    if not version:
        print("[changelog-check] FAIL: VERSION 为空")
        return 1
    try:
        text = changelog.read_text(encoding="utf-8")
    except OSError as exc:
        print(f"[changelog-check] FAIL: 读不到 CHANGELOG: {exc}")
        return 1
    top = top_changelog_version(text)
    if top is None:
        print("[changelog-check] FAIL: CHANGELOG 里没有 '## vX.Y.Z' 版本标题")
        return 1
    if top != version:
        print(f"[changelog-check] FAIL: CHANGELOG 顶部版本 v{top} "
              f"≠ VERSION={version}（升版须同步写 CHANGELOG 顶部条目）")
        return 1
    print(f"[changelog-check] OK: CHANGELOG 顶部 v{top} 与 VERSION={version} 一致")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
