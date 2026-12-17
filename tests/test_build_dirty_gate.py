"""dirty 打包门禁（2026-12-16）：正式打包拦截 dirty 工作树。

- packaging/fpk/build.sh：正式打包（非 --stage-only）时工作树 dirty
  直接失败；--allow-dirty / FNSTREAM_ALLOW_DIRTY=1 显式放行（测试包），
  且包内 build_info.py 如实写 BUILD_DIRTY=True；--stage-only 不拦截
  （本机 stage 后临时 sed 再打包的流程不变）。
- packaging/fpk/fpkpack.py：直打 BUILD_DIRTY=True 的暂存同样需显式
  放行；build_info 缺失（只 sed 暂存副本）不误拦。

用临时 git 仓库 + 最小骨架实跑 build.sh，不碰真实仓库与 dist/。
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    shutil.which("git") is None or shutil.which("rsync") is None
    or shutil.which("bash") is None,
    reason="需要 git/rsync/bash")


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(root), *args], check=True,
                   capture_output=True, text=True)


def _fake_repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    fpk = root / "packaging" / "fpk"
    (fpk / "app" / "ui").mkdir(parents=True)
    (fpk / "cmd").mkdir()
    (fpk / "config").mkdir()
    (root / "proxy").mkdir()
    shutil.copy(REPO / "packaging/fpk/build.sh", fpk / "build.sh")
    shutil.copy(REPO / "packaging/fpk/fpkpack.py", fpk / "fpkpack.py")
    (fpk / "manifest.in").write_text(
        "appname = fnstream\nversion = @VERSION@\ndisplay_name = 飞流\n"
        "desc = test\nplatform = all\nsource = thirdparty\n"
        "maintainer = test\nmaintainer_url = https://example.com\n",
        encoding="utf-8")
    (fpk / "app" / "ui" / "config").write_text("{}", encoding="utf-8")
    (fpk / "cmd" / "main").write_text("#!/bin/sh\n", encoding="utf-8")
    (fpk / "config" / "privilege").write_text("{}", encoding="utf-8")
    (fpk / "config" / "resource").write_text("{}", encoding="utf-8")
    (root / "proxy" / "app.py").write_text("x = 1\n", encoding="utf-8")
    (root / "VERSION").write_text("9.9.9\n", encoding="utf-8")
    (root / ".gitignore").write_text("dist/\npackaging/fpk/.build/\n",
                                     encoding="utf-8")
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "t@example.com")
    _git(root, "config", "user.name", "t")
    _git(root, "add", "-A")
    _git(root, "commit", "-qm", "init")
    return root


def _build(root: Path, *args: str, env_extra=None):
    env = dict(os.environ)
    env.pop("FNSTREAM_ALLOW_DIRTY", None)
    env["PYTHON"] = sys.executable
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        ["bash", "packaging/fpk/build.sh", *args], cwd=root, env=env,
        capture_output=True, text=True, timeout=120)


def _build_info(root: Path) -> str:
    return (root / "packaging/fpk/.build/fpk/app/repo/proxy"
            / "build_info.py").read_text(encoding="utf-8")


def test_clean_tree_packs_and_dirty_false(tmp_path):
    root = _fake_repo(tmp_path)
    proc = _build(root)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert (root / "dist/fnstream-9.9.9.fpk").is_file()
    assert "BUILD_DIRTY = False" in _build_info(root)


def test_dirty_tree_formal_pack_blocked(tmp_path):
    root = _fake_repo(tmp_path)
    (root / "proxy" / "app.py").write_text("x = 2\n", encoding="utf-8")
    (root / "untracked.txt").write_text("u\n", encoding="utf-8")
    proc = _build(root)
    assert proc.returncode != 0
    assert "dirty" in proc.stderr and "--allow-dirty" in proc.stderr
    assert not (root / "dist/fnstream-9.9.9.fpk").exists()


def test_dirty_tree_allow_dirty_flag_packs_with_marker(tmp_path):
    root = _fake_repo(tmp_path)
    (root / "proxy" / "app.py").write_text("x = 2\n", encoding="utf-8")
    proc = _build(root, "--allow-dirty")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert (root / "dist/fnstream-9.9.9.fpk").is_file()
    assert "BUILD_DIRTY = True" in _build_info(root)


def test_dirty_tree_env_allow_and_stage_only_not_blocked(tmp_path):
    root = _fake_repo(tmp_path)
    (root / "proxy" / "app.py").write_text("x = 2\n", encoding="utf-8")
    # stage-only（冒烟/临时 sed 流程）不拦截
    stage = tmp_path / "stage"
    proc = _build(root, "--stage-only", str(stage))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    bi = stage / "app/repo/proxy/build_info.py"
    assert "BUILD_DIRTY = True" in bi.read_text(encoding="utf-8")
    # 环境变量放行正式打包
    proc = _build(root, env_extra={"FNSTREAM_ALLOW_DIRTY": "1"})
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "BUILD_DIRTY = True" in _build_info(root)


def test_fpkpack_direct_dirty_stage_needs_opt_in(tmp_path):
    root = _fake_repo(tmp_path)
    (root / "proxy" / "app.py").write_text("x = 2\n", encoding="utf-8")
    stage = tmp_path / "stage"
    assert _build(root, "--stage-only", str(stage)).returncode == 0
    out = tmp_path / "out.fpk"
    env = dict(os.environ)
    env.pop("FNSTREAM_ALLOW_DIRTY", None)
    cmd = [sys.executable, str(root / "packaging/fpk/fpkpack.py"),
           "--stage", str(stage), "--out", str(out), "--verify"]
    proc = subprocess.run(cmd, capture_output=True, text=True,
                          timeout=60, env=env)
    assert proc.returncode != 0 and "BUILD_DIRTY" in proc.stderr
    proc = subprocess.run(cmd + ["--allow-dirty"], capture_output=True,
                          text=True, timeout=60, env=env)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert out.is_file()
