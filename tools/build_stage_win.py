#!/usr/bin/env python3
"""Windows 原生的 FPK 暂存组装（等价 packaging/fpk/build.sh --stage-only 的前半段）。

build.sh 依赖 bash + rsync + sed，Windows 上跑不了；本脚本用纯 Python 复刻
**完全构建（full）** 的暂存逻辑，逐条对齐 build.sh：

  1. rsync 拷贝仓库 → stage/app/repo（同样的 exclude 列表）
  2. 移除 spider-runner 的 Android 侧（android/ Dockerfile docker-compose
     android_bridge.py android_pool.py pool.py server.py）
  3. 移除 proxy/assets/{catvod,guard} 与已移除的红果资产
     proxy/assets/{hongguo,hongguo-resolver}
  4. 删掉维护者本地配置 proxy/*local.json
  5. 清洗【分发包内】CHANGELOG（tools/sanitize_changelog.py）
  6. 生成 proxy/build_info.py 构建戳
  7. manifest.in → stage/manifest（@VERSION@ 替换为三段式版本）
  8. 拷 ICON.PNG / ICON_256.PNG / app/ui / cmd / config / wizard

不做的事（与 build.sh --public 一致地保持 full 语义）：
  · 不执行 tools/public_strip.py（那是公开构建的剥离，full 不做）
  · 不排除 tests/（正式打包时排除，见 --with-tests）

用法：
    python tools/build_stage_win.py [--stage DIR] [--with-tests]
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
FPK_DIR = REPO_ROOT / "packaging" / "fpk"

# build.sh 里的 rsync --exclude 列表（按原样复刻；tests/ 由参数决定）。
EXCLUDE_DIRS = {
    ".venv", "__pycache__", ".git", "dist", "logs", ".tools",
    ".pytest_cache", ".mypy_cache", ".ruff_cache", "htmlcov", "state",
    "packaging/fpk/.build", ".release",
}
EXCLUDE_FILES = {
    ".coverage", "FORUM_POST.md", "FORUM_POST_CHANGELOG.md", "RELEASING.md",
}
EXCLUDE_SUFFIX = {".pyc", ".fpk", ".apk", ".DS_Store"}
# 这些名字是通配：build.sh 用 '*AppDataLocalTemp*' 排除被 rsync 压平的
# Windows 临时目录形态（如 C?UsersxuAppDataLocalTemppytest-of-xu...）。
EXCLUDE_SUBSTR = ("AppDataLocalTemp", "pytest-of-", "CUsers")

RUNNER_DROP_FILES = (
    "Dockerfile", "docker-compose.yml",
    "app/android_bridge.py", "app/android_pool.py",
    "app/pool.py", "app/server.py",
)


def _excluded(rel: Path) -> bool:
    parts = rel.parts
    for p in parts[:-1]:
        if p in EXCLUDE_DIRS:
            return True
    name = parts[-1]
    if name in EXCLUDE_DIRS or name in EXCLUDE_FILES:
        return True
    if any(name.endswith(sfx) for sfx in EXCLUDE_SUFFIX):
        return True
    if any(sub in name for sub in EXCLUDE_SUBSTR):
        return True
    if name.startswith("C?Users") or name.startswith("CUsers"):
        return True
    return False


def copy_repo(dst: Path, with_tests: bool) -> None:
    """rsync -a 的等价物：拷目录树 + 应用 exclude 规则。"""
    for src in sorted(REPO_ROOT.rglob("*")):
        rel = src.relative_to(REPO_ROOT)
        if not with_tests and rel.parts and rel.parts[0] == "tests":
            continue
        if _excluded(rel):
            continue
        target = dst / rel
        if src.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, target)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default=str(FPK_DIR / ".build" / "fpk"))
    ap.add_argument("--with-tests", action="store_true",
                    help="保留 tests/（暂存冒烟用，正式打包不要开）")
    ap.add_argument("--no-pycache", action="store_true",
                    help="打包前清理暂存树里的 __pycache__/*.pyc")
    args = ap.parse_args()

    stage = Path(args.stage).resolve()
    version = (REPO_ROOT / "VERSION").read_text(encoding="utf-8").split()[0]
    if not version:
        print("ERROR: 无法读取 VERSION", file=sys.stderr)
        return 1

    if stage.exists():
        shutil.rmtree(stage)
    (stage / "app" / "repo").mkdir(parents=True)
    (stage / "app" / "ui").mkdir(parents=True)

    print(f"[stage] 拷贝仓库 → {stage/'app'/'repo'} (version={version})")
    copy_repo(stage / "app" / "repo", args.with_tests)

    # FPK 不再带已移除的 CSP/JVM 与 Android runner；保留 spider-runner 的
    # Node 服务与共享 client/error 模块。
    runner = stage / "app" / "repo" / "spider-runner"
    if runner.is_dir():
        shutil.rmtree(runner / "android", ignore_errors=True)
        for rel in RUNNER_DROP_FILES:
            p = runner / rel
            if p.exists():
                p.unlink()

    # 红果模块已移除：引擎/resolver 资产不进 staging（与 build.sh 对齐）。
    for d in ("proxy/assets/catvod", "proxy/assets/guard",
              "proxy/assets/hongguo", "proxy/assets/hongguo-resolver"):
        p = stage / "app" / "repo" / d
        if p.exists():
            shutil.rmtree(p)

    # 维护者个人本地配置（含网盘账号）不进任何分发包。
    for p in (stage / "app" / "repo" / "proxy").glob("*local.json"):
        p.unlink()

    # 清洗【分发包内】CHANGELOG（只改暂存副本，源码保留完整开发记录）。
    san = stage / "app" / "repo" / "tools" / "sanitize_changelog.py"
    cl = stage / "app" / "repo" / "CHANGELOG.md"
    if san.is_file() and cl.is_file():
        subprocess.run([sys.executable, str(san), str(cl)], check=True)

    # 构建戳：管理页自报构建身份用（勿手改）。
    try:
        build_sha = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, check=False).stdout.strip() or "nogit"
        dirty = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "status", "--porcelain"],
            capture_output=True, text=True, check=False).stdout.strip()
        build_dirty = "True" if dirty else "False"
    except OSError:
        build_sha, build_dirty = "nogit", "False"
    build_time = time.strftime("%Y-%m-%d %H:%M")
    bi = stage / "app" / "repo" / "proxy" / "build_info.py"
    bi.write_text(
        '"""构建期生成：管理页自报构建身份用（勿手改）。"""\n'
        f"BUILD_TIME = '{build_time}'\n"
        f"BUILD_SHA = '{build_sha}'\n"
        f"BUILD_DIRTY = {build_dirty}\n"
        f"BUILD_LABEL = f\"v{version} {build_time} {build_sha}\"\n",
        encoding="utf-8")
    print(f"[stage] 构建戳: {version} {build_time} {build_sha} dirty={build_dirty}")

    # manifest：@VERSION@ 替换为三段式版本（1.2.14 → 1.2.14）。
    mf = (FPK_DIR / "manifest.in").read_text(encoding="utf-8")
    mf = re.sub(r"@VERSION@", re.sub(r"([0-9]+\.[0-9]+\.[0-9]+).*", r"\1", version),
                 mf)
    (stage / "manifest").write_text(mf, encoding="utf-8")

    for icon in ("ICON.PNG", "ICON_256.PNG"):
        src = FPK_DIR / icon
        if src.is_file():
            shutil.copy2(src, stage / icon)

    ui_src = FPK_DIR / "app" / "ui"
    if ui_src.is_dir():
        shutil.copytree(ui_src, stage / "app" / "ui", dirs_exist_ok=True)

    for sub in ("cmd", "config", "wizard"):
        src = FPK_DIR / sub
        if src.is_dir():
            shutil.copytree(src, stage / sub, dirs_exist_ok=True)

    # 清理暂存树里的字节码缓存：冒烟测试会在暂存树里 import app/segno 等模块，
    # 留下 __pycache__/*.pyc（几百 KB），这些不该进分发包。
    if args.no_pycache:
        n = 0
        for pc in sorted(stage.rglob("__pycache__"), reverse=True):
            if pc.is_dir():
                shutil.rmtree(pc, ignore_errors=True)
                n += 1
        for p in stage.rglob("*.pyc"):
            p.unlink()
        print(f"[stage] 清理 __pycache__ 目录: {n} 个")

    # cmd/* 在 Linux 上要可执行；Windows 上没有权限位，靠 tar 打包时统一补。
    print(f"[stage] 组装完成: {stage} (version={version})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
