#!/usr/bin/env python3
"""CI 测试门禁：已知失败清单外的新失败才让 CI 变红（2026-12-16）。

背景：全量套件有既有基线失败（v1.5.0 时 56 例），CI 若按 pytest
退出码一刀切则永远红、等于没有门禁；若一律放行则新回归无人拦。
本脚本把判定改为：

1. 失败/错误集合必须是 tests/known_failures.txt 的子集，清单外
   出现任何失败 → 红，并逐条列出（新回归）。
2. 用例总数不得低于 --min-tests（默认 1900），防测试被静默删除/
   收集失败时“全绿”掩盖覆盖丢失。
3. 清单带到期日（文件头 ``# expires: YYYY-MM-DD``）：过期后门禁
   直接红，逼着清理或重新确认基线，不让已知失败无限期挂账。
4. 清单里已不再失败的条目只告警（stale），不红——修好一个已知
   失败不应反而挂 CI；但应顺手从清单删掉。

用法（CI，见 .github/workflows/build-fpk.yml）：
    python -m pytest tests/ -q --junitxml=pytest-junit.xml || true
    python tools/ci_gate.py --junit pytest-junit.xml

本地也可喂 pytest 日志：
    python tools/ci_gate.py --log pytest.log --min-tests 0

维护清单（全量跑完、确认失败均为既有基线后，人工执行并提交）：
    python tools/ci_gate.py --junit pytest-junit.xml --update-known

公开剥离冒烟（全面分析第一批③，日常门禁不只 tag 时跑）：
    python tools/ci_gate.py --public-import-smoke
把仓库运行时部分拷到临时目录、跑 public_strip.py 剥离、子进程
import app；剥离后私有符号残留引用（如无条件导入表）会让它变红。
此前公开树 import app 断裂长期无人发现，就是因为冒烟只在 tag
的 public job 跑、日常 push 不跑。
"""
from __future__ import annotations

import argparse
import datetime
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DEFAULT_KNOWN = REPO / "tests" / "known_failures.txt"
DEFAULT_MIN_TESTS = 1900


def junit_nodeid(classname: str, name: str) -> str:
    """JUnit classname/name → pytest nodeid。

    tests.test_x.ClassName + test_y → tests/test_x.py::ClassName::test_y
    tests.test_x + test_y[param]   → tests/test_x.py::test_y[param]
    """
    parts = classname.split(".") if classname else []
    for i, part in enumerate(parts):
        if part.startswith("test_"):
            path = "/".join(parts[:i + 1]) + ".py"
            return "::".join([path, *parts[i + 1:], name])
    return f"{classname}::{name}" if classname else name


def parse_junit(path: Path) -> tuple[set[str], int]:
    """返回 (失败/错误 nodeid 集合, 用例总数)。"""
    root = ET.parse(path).getroot()
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    failed: set[str] = set()
    total = 0
    for suite in suites:
        total += int(suite.get("tests") or 0)
        for case in suite.iter("testcase"):
            if case.find("failure") is not None or \
                    case.find("error") is not None:
                failed.add(junit_nodeid(case.get("classname") or "",
                                        case.get("name") or ""))
    return failed, total


def parse_log(path: Path) -> set[str]:
    """从 pytest -q 日志的 FAILED/ERROR 汇总行取 nodeid。"""
    failed = set()
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = re.match(r"^(?:FAILED|ERROR)\s+(\S+)", line)
        if m:
            failed.add(m.group(1))
    return failed


def parse_known(path: Path) -> tuple[set[str], datetime.date | None, list[str]]:
    """解析已知失败清单。返回 (条目, 到期日, 格式问题列表)。"""
    entries: set[str] = set()
    expires = None
    problems: list[str] = []
    for lineno, raw in enumerate(
            path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#"):
            m = re.match(r"#\s*expires:\s*(\d{4}-\d{2}-\d{2})\s*$", line)
            if m:
                try:
                    expires = datetime.date.fromisoformat(m.group(1))
                except ValueError:
                    problems.append(f"{path}:{lineno} expires 日期非法: {line}")
            continue
        nodeid = line.split("#", 1)[0].strip()
        if "::" not in nodeid:
            problems.append(f"{path}:{lineno} 不是 nodeid: {line}")
        elif nodeid in entries:
            problems.append(f"{path}:{lineno} 重复条目: {nodeid}")
        else:
            entries.add(nodeid)
    return entries, expires, problems


def update_known(path: Path, failed: set[str]) -> None:
    """用本次失败集合重写清单条目，保留文件头注释（含 expires）。"""
    header: list[str] = []
    if path.exists():
        for raw in path.read_text(encoding="utf-8").splitlines():
            if raw.strip().startswith("#") or not raw.strip():
                header.append(raw)
            else:
                break
    if not any("expires:" in ln for ln in header):
        raise SystemExit(
            f"{path} 缺少 '# expires: YYYY-MM-DD' 文件头，先手工补上再更新")
    body = "\n".join(sorted(failed))
    path.write_text("\n".join(header).rstrip() + "\n" + body + "\n",
                    encoding="utf-8")
    print(f"[ci-gate] 已更新 {path}：{len(failed)} 条已知失败")


# 公开剥离冒烟只需运行时树：proxy + 版本/依赖清单（剥离器会改写
# requirements 去 wasmtime、重写 CHANGELOG）。state/.git/tests 不拷，
# 避免把本机状态带进冒烟、也避免拷贝过慢。
_SMOKE_COPY = ("proxy", "VERSION", "requirements.txt", "requirements.lock",
               "pyproject.toml", "CHANGELOG.md", "AGENTS.md")


def public_import_smoke(repo: Path = REPO) -> int:
    """剥离树 import app 冒烟：拷运行时树→public_strip→子进程 import。

    返回 0 通过、1 失败。绝不对仓库本体跑剥离器（它原地删文件）。"""
    with tempfile.TemporaryDirectory(prefix="fnstream-public-smoke-") as td:
        root = Path(td) / "tree"
        root.mkdir()
        for rel in _SMOKE_COPY:
            src = repo / rel
            if not src.exists():
                continue
            if src.is_dir():
                shutil.copytree(
                    src, root / rel,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            else:
                shutil.copy2(src, root / rel)
        strip = subprocess.run(
            [sys.executable, str(repo / "tools" / "public_strip.py"),
             str(root)], capture_output=True, text=True)
        if strip.returncode != 0:
            print("[ci-gate] FAIL: public_strip 失败\n"
                  f"{strip.stdout}\n{strip.stderr}", file=sys.stderr)
            return 1
        check = subprocess.run(
            [sys.executable, "-c",
             "import app\n"
             "def _ar(rs):\n"
             " s=set()\n"
             " for r in rs:\n"
             "  s.add(r.path) if getattr(r,'path',None) else None\n"
             "  sub=getattr(r,'original_router',None)\n"
             "  s|=_ar(sub.routes) if sub is not None else set()\n"
             " return s\n"
             "routes=_ar(app.app.routes); "
             "assert '/v/api/v1/mediadb/list' in routes, routes; "
             "print('[ci-gate] public import app ok, routes:', len(routes))"],
            cwd=root / "proxy", capture_output=True, text=True)
        if check.returncode != 0:
            print("[ci-gate] FAIL: 公开剥离树 import app 失败\n"
                  f"{check.stdout}\n{check.stderr}", file=sys.stderr)
            return 1
        print(check.stdout.strip())
        return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="CI 已知失败门禁")
    ap.add_argument("--junit", type=Path, help="pytest --junitxml 输出")
    ap.add_argument("--log", type=Path, help="pytest 日志（FAILED 汇总行）")
    ap.add_argument("--known", type=Path, default=DEFAULT_KNOWN,
                    help="已知失败清单（默认 tests/known_failures.txt）")
    ap.add_argument("--min-tests", type=int, default=DEFAULT_MIN_TESTS,
                    help=f"用例总数下限（默认 {DEFAULT_MIN_TESTS}，0=不查）")
    ap.add_argument("--today", help="判定日期 YYYY-MM-DD（默认今天，测试用）")
    ap.add_argument("--update-known", action="store_true",
                    help="用本次失败集合重写清单（人工维护，CI 不要用）")
    ap.add_argument("--public-import-smoke", action="store_true",
                    help="公开剥离树 import app 冒烟（日常门禁，单独跑）")
    args = ap.parse_args(argv)

    if args.public_import_smoke:
        return public_import_smoke()
    if bool(args.junit) == bool(args.log):
        print("ERROR: --junit 与 --log 必须且只能给一个", file=sys.stderr)
        return 2
    try:
        if args.junit:
            failed, total = parse_junit(args.junit)
        else:
            failed, total = parse_log(args.log), 0
    except (OSError, ET.ParseError) as exc:
        print(f"ERROR: 读不到测试结果: {exc}", file=sys.stderr)
        return 2

    if args.update_known:
        update_known(args.known, failed)
        return 0

    if not args.known.exists():
        print(f"ERROR: 已知失败清单不存在: {args.known}", file=sys.stderr)
        return 2
    known, expires, problems = parse_known(args.known)
    today = (datetime.date.fromisoformat(args.today) if args.today
             else datetime.date.today())

    red: list[str] = []
    for problem in problems:
        red.append(f"清单格式问题: {problem}")
    if expires is None:
        red.append(f"清单缺少 '# expires: YYYY-MM-DD' 到期日: {args.known}")
    elif today > expires:
        red.append(f"已知失败清单已过期（expires {expires}，今天 {today}）："
                   "请清理已知失败或重新确认基线后更新到期日")
    elif (expires - today).days <= 14:
        print(f"[ci-gate] WARN: 已知失败清单 {expires} 到期，"
              f"剩 {(expires - today).days} 天")
    if args.min_tests and total and total < args.min_tests:
        red.append(f"用例总数 {total} 低于下限 {args.min_tests}"
                   "（测试被删或收集失败？）")
    if args.min_tests and args.log:
        print("[ci-gate] WARN: --log 模式无用例总数，跳过下限检查")

    new_failures = sorted(failed - known)
    stale = sorted(known - failed)
    print(f"[ci-gate] 总数={total or '?'} 失败={len(failed)} "
          f"已知清单={len(known)} 到期={expires}")
    if stale:
        print(f"[ci-gate] WARN: 清单中 {len(stale)} 条本次未失败"
              "（已修好或环境差异，请顺手删掉）:")
        for nodeid in stale:
            print(f"  stale: {nodeid}")
    if new_failures:
        red.append(f"清单外新失败 {len(new_failures)} 例")
        for nodeid in new_failures:
            print(f"  NEW-FAIL: {nodeid}")
    if red:
        for item in red:
            print(f"[ci-gate] FAIL: {item}", file=sys.stderr)
        return 1
    print("[ci-gate] OK: 失败均在已知清单内")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
