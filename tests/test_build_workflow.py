"""CI 发布防线：.github/workflows/build-fpk.yml + tools 校验脚本。

GitHub Actions 本地跑不了，这里分三层验：
- 发布步脚本原文取出，在桩 gh 下用 bash 真实执行，覆盖 tag push 与
  workflow_dispatch+publish 两条触发路径的 tag 派生（P0-5）；
- workflow 文本结构断言（批A 2026-12-26）：pull_request 触发、用例
  下限 MIN、setup-node 锁版本、timeout/concurrency/pip 缓存、汇总
  publish job needs 双包、public 跟随 publish、双包不齐拒绝发布；
- tools/check_changelog_version.py 与 tools/check_stage_vs_fpk.py
  正反例（临时拷贝/合成暂存树+fpk，不动仓库文件）。
只用标准库解析（CI 测试环境不装 PyYAML），按固定缩进取 run: 块。
"""
from __future__ import annotations

import hashlib
import io
import os
import re
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
WORKFLOW = REPO / ".github/workflows/build-fpk.yml"


def _workflow_text() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def _job_blocks() -> dict[str, str]:
    """按两空格缩进切 jobs: 下各 job 的文本块。"""
    lines = _workflow_text().splitlines()
    blocks: dict[str, list[str]] = {}
    job = None
    in_jobs = False
    for line in lines:
        if line == "jobs:":
            in_jobs = True
            continue
        if not in_jobs:
            continue
        match = re.match(r"^  ([A-Za-z0-9_-]+):$", line)
        if match:
            job = match.group(1)
            blocks[job] = []
        if job is not None:
            blocks[job].append(line)
    return {name: "\n".join(body) for name, body in blocks.items()}


def _release_scripts() -> dict[str, str]:
    """取出各 job 里 Release 步的 run: 脚本原文（批A 后只有 publish）。"""
    lines = _workflow_text().splitlines()
    scripts: dict[str, str] = {}
    job = ""
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("  ") and not line.startswith("   ") \
                and line.strip().endswith(":"):
            job = line.strip().rstrip(":")
        if line.strip().startswith("- name: 发布 Release"):
            j = i + 1
            while j < len(lines) and lines[j].strip() != "run: |":
                j += 1
            assert j < len(lines), f"Release 步缺少 run: 块（{job}）"
            body: list[str] = []
            k = j + 1
            while k < len(lines) and (lines[k].startswith("          ")
                                      or not lines[k].strip()):
                body.append(lines[k][10:] if lines[k].startswith("          ")
                            else lines[k])
                k += 1
            scripts[job] = "\n".join(body).rstrip("\n") + "\n"
            i = k
            continue
        i += 1
    assert scripts, "未在 build-fpk.yml 里找到 Release 步"
    return scripts


def _stub_gh(tmpdir: Path) -> Path:
    bindir = tmpdir / "bin"
    bindir.mkdir(exist_ok=True)
    gh = bindir / "gh"
    gh.write_text('#!/bin/sh\necho "GH-CALLED: $@"\nexit 0\n',
                  encoding="utf-8")
    gh.chmod(gh.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bindir


def _write_dist(tmpdir: Path, version: str, packages: int = 2) -> None:
    dist = tmpdir / "dist"
    dist.mkdir(exist_ok=True)
    names = [f"fnstream-{version}.fpk",
             f"fnstream-{version}-public.fpk"][:packages]
    for name in names:
        data = f"dummy-{name}".encode("utf-8")
        (dist / name).write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        (dist / f"{name}.sha256").write_text(
            f"{digest}  {name}\n", encoding="utf-8")


def _run_release_script(tmpdir: Path, script: str,
                        extra_env: dict) -> subprocess.CompletedProcess:
    bindir = _stub_gh(tmpdir)
    script_path = tmpdir / "run_release.sh"
    script_path.write_text(script, encoding="utf-8")
    env = dict(os.environ)
    env["PATH"] = f"{bindir}:{env['PATH']}"
    env.pop("GITHUB_REF", None)
    env.pop("GITHUB_REF_NAME", None)
    env.update(extra_env)
    return subprocess.run(["bash", "-e", str(script_path)], cwd=tmpdir,
                          env=env, capture_output=True, text=True,
                          timeout=60)


class BuildWorkflowTagTests(unittest.TestCase):
    def test_release_tag_is_version_fpk_on_both_paths(self):
        version = (REPO / "VERSION").read_text(
            encoding="utf-8").splitlines()[0].strip()
        expected = f"v{version}-fpk"
        scripts = _release_scripts()
        # 批A：只有汇总 publish job 有 Release 步，full/public 不再各发一份
        self.assertEqual(set(scripts), {"publish"})
        cases = [
            ("tag-push", {"GITHUB_REF": f"refs/tags/{expected}",
                          "GITHUB_REF_NAME": expected}),
            ("dispatch-分支", {"GITHUB_REF": "refs/heads/main",
                               "GITHUB_REF_NAME": "main"}),
            ("dispatch-未设REF_NAME", {"GITHUB_REF": "refs/heads/main"}),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            (tmpdir / "VERSION").write_text(version + "\n", encoding="utf-8")
            _write_dist(tmpdir, version, packages=2)
            for label, extra in cases:
                proc = _run_release_script(tmpdir, scripts["publish"], extra)
                self.assertEqual(proc.returncode, 0,
                                 f"{label}: {proc.stdout} {proc.stderr}")
                called = [ln for ln in proc.stdout.splitlines()
                          if ln.startswith("GH-CALLED:")]
                self.assertEqual(len(called), 1, f"{label}: {proc.stdout}")
                tag = called[0].split()[3]
                self.assertEqual(tag, expected, label)
                self.assertIn(f"--title fnStream {version}", called[0], label)

    def test_publish_refuses_single_package(self):
        # 批A：双包不齐（只下载到完整包）拒绝发布，不调用 gh。
        version = (REPO / "VERSION").read_text(
            encoding="utf-8").splitlines()[0].strip()
        script = _release_scripts()["publish"]
        with tempfile.TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            (tmpdir / "VERSION").write_text(version + "\n", encoding="utf-8")
            _write_dist(tmpdir, version, packages=1)
            proc = _run_release_script(
                tmpdir, script,
                {"GITHUB_REF": f"refs/tags/v{version}-fpk",
                 "GITHUB_REF_NAME": f"v{version}-fpk"})
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertNotIn("GH-CALLED:", proc.stdout)
            self.assertIn("双包不齐", proc.stderr)

    @unittest.skipUnless((REPO / "tools/check_tag_version.py").exists(),
                          "公开构建已剥离 tools/，校验脚本不存在时跳过")
    def test_check_tag_version_accepts_fpk_and_rejects_bare(self):
        version = (REPO / "VERSION").read_text(
            encoding="utf-8").splitlines()[0].strip()
        for tag, want_ok in ((f"v{version}-fpk", True),
                             (f"v{version}", False)):
            proc = subprocess.run(
                [sys.executable, "tools/check_tag_version.py",
                 "--tag", tag],
                cwd=REPO, capture_output=True, text=True, timeout=60, encoding="utf-8")
            if want_ok:
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertIn("OK", proc.stdout)
            else:
                self.assertNotEqual(proc.returncode, 0, proc.stdout)
                self.assertIn("FAIL", proc.stdout)

    @unittest.skipUnless((REPO / "tools/check_tag_version.py").exists(),
                          "公开构建已剥离 tools/，校验脚本不存在时跳过")
    def test_check_tag_version_no_tag_skips_ok(self):
        # P1-23(6)：无 tag 输入（且环境里无 GITHUB_REF_NAME）直接测脚本本身：
        # 返回 0 并打印 SKIP，不依赖 workflow 的 if 兜底。
        env = dict(os.environ)
        env.pop("GITHUB_REF_NAME", None)
        env["PYTHONIOENCODING"] = "utf-8"
        proc = subprocess.run(
            [sys.executable, "tools/check_tag_version.py"],
            cwd=REPO, capture_output=True, text=True, timeout=60, env=env, encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("SKIP", proc.stdout)

    @unittest.skipUnless((REPO / "tools/check_tag_version.py").exists(),
                          "公开构建已剥离 tools/，校验脚本不存在时跳过")
    def test_check_tag_version_rejects_bad_and_mismatched_tags(self):
        # P1-23(6)：非法格式与版本不匹配都返回非零并打印 FAIL。
        version = (REPO / "VERSION").read_text(
            encoding="utf-8").splitlines()[0].strip()
        env = dict(os.environ)
        env.pop("GITHUB_REF_NAME", None)
        env["PYTHONIOENCODING"] = "utf-8"
        for tag in ("v1.2-fpk", "v1.2.3", "not-a-tag",
                    "v9.9.9-fpk", f"v{version}-beta"):
            proc = subprocess.run(
                [sys.executable, "tools/check_tag_version.py",
                 "--tag", tag],
                cwd=REPO, capture_output=True, text=True, timeout=60,
                env=env, encoding="utf-8")
            self.assertNotEqual(proc.returncode, 0,
                                f"{tag}: {proc.stdout}")
            self.assertIn("FAIL", proc.stdout, tag)


class BatchACiDefenseTests(unittest.TestCase):
    """批A（2026-12-26）CI 防线结构断言。"""

    def test_pull_request_trigger_exists(self):
        text = _workflow_text()
        self.assertRegex(text, r"(?m)^  pull_request:$")
        # PR 只触发 test：构建/发布 job 的 if 不得认 pull_request
        for job in ("full", "public", "publish"):
            block = _job_blocks()[job]
            if_line = next(ln for ln in block.splitlines()
                           if ln.strip().startswith("if:"))
            self.assertNotIn("pull_request", if_line, job)

    def test_case_count_floor_reconciled(self):
        match = re.search(r"(?m)^\s*MIN=(\d+)$", _workflow_text())
        self.assertIsNotNone(match)
        # 2026-12-26 基线收集约 2681，下限对账 2600（旧 1600 防线失效）
        self.assertEqual(int(match.group(1)), 2600)

    def test_node_locked_timeout_concurrency_pip_cache(self):
        text = _workflow_text()
        blocks = _job_blocks()
        self.assertEqual(set(blocks), {"test", "full", "public", "publish"})
        for job, block in blocks.items():
            self.assertIn("timeout-minutes:", block, job)
        for job in ("test", "full", "public"):
            self.assertIn("actions/setup-node@v4", blocks[job], job)
            self.assertIn('node-version: "22"', blocks[job], job)
            self.assertIn("cache: pip", blocks[job], job)
        # concurrency：同 ref 取消旧跑，但 tag 发布永不取消
        self.assertIn("concurrency:", text)
        self.assertIn(
            "cancel-in-progress: ${{ !startsWith(github.ref, 'refs/tags/') }}",
            text)

    def test_publish_job_needs_both_packages(self):
        blocks = _job_blocks()
        self.assertIn("needs: [full, public]", blocks["publish"])
        self.assertIn("actions/download-artifact@v4", blocks["publish"])
        self.assertIn("merge-multiple: true", blocks["publish"])
        # 全 workflow 只有一处 gh release create（汇总发布，无竞态）
        self.assertEqual(len(re.findall(
            r"(?m)^\s+gh release create ", _workflow_text())), 1)
        for job in ("full", "public"):
            self.assertNotIn("gh release", blocks[job], job)
            self.assertIn("actions/upload-artifact@v4", blocks[job], job)
        publish_if = next(ln for ln in blocks["publish"].splitlines()
                          if ln.strip().startswith("if:"))
        self.assertIn("refs/tags/v", publish_if)
        self.assertIn("inputs.publish == true", publish_if)

    def test_public_follows_publish(self):
        # dispatch 只勾 publish 不勾 public 也产出公开包（双包默认）
        public_if = next(ln for ln in _job_blocks()["public"].splitlines()
                         if ln.strip().startswith("if:"))
        self.assertIn("inputs.public == true", public_if)
        self.assertIn("inputs.publish == true", public_if)

    def test_changelog_and_stage_checks_wired(self):
        blocks = _job_blocks()
        self.assertIn("tools/check_changelog_version.py", blocks["test"])
        for job in ("full", "public"):
            self.assertIn("check_stage_vs_fpk.py record", blocks[job], job)
            self.assertIn("check_stage_vs_fpk.py verify", blocks[job], job)
            # 清单放 RUNNER_TEMP，放仓库根会触发 build.sh dirty 门禁
            self.assertIn("$RUNNER_TEMP/stage-manifest-", blocks[job], job)


@unittest.skipUnless((REPO / "tools/check_changelog_version.py").exists(),
                      "公开构建已剥离 tools/，校验脚本不存在时跳过")
class CheckChangelogVersionTests(unittest.TestCase):
    def _run(self, version: str, changelog: str):
        with tempfile.TemporaryDirectory() as tmp:
            tmpdir = Path(tmp)
            (tmpdir / "VERSION").write_text(version + "\n", encoding="utf-8")
            (tmpdir / "CHANGELOG.md").write_text(changelog, encoding="utf-8")
            return subprocess.run(
                [sys.executable, str(REPO / "tools/check_changelog_version.py"),
                 "--version-file", str(tmpdir / "VERSION"),
                 "--changelog", str(tmpdir / "CHANGELOG.md")],
                capture_output=True, text=True, timeout=60, encoding="utf-8")

    def test_repo_changelog_matches_version(self):
        proc = subprocess.run(
            [sys.executable, "tools/check_changelog_version.py"],
            cwd=REPO, capture_output=True, text=True, timeout=60,
            encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("OK", proc.stdout)

    def test_match_and_unreleased_section_pass(self):
        proc = self._run("1.7.3", "# 更新日志\n\n## Unreleased\n\n- x\n\n"
                                  "## v1.7.3\n\n- y\n")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    def test_mismatch_and_missing_heading_fail(self):
        proc = self._run("1.7.4", "# 更新日志\n\n## v1.7.3\n\n- y\n")
        self.assertNotEqual(proc.returncode, 0, proc.stdout)
        self.assertIn("FAIL", proc.stdout)
        proc = self._run("1.7.3", "# 更新日志\n\n暂无条目\n")
        self.assertNotEqual(proc.returncode, 0, proc.stdout)
        self.assertIn("FAIL", proc.stdout)


def _make_fpk(path: Path, inner_files: dict[str, bytes]) -> None:
    inner_buf = io.BytesIO()
    with tarfile.open(fileobj=inner_buf, mode="w:gz") as tar:
        for name, data in sorted(inner_files.items()):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    with tarfile.open(path, "w:gz") as tar:
        manifest = b"appname = fnstream\n"
        info = tarfile.TarInfo("manifest")
        info.size = len(manifest)
        tar.addfile(info, io.BytesIO(manifest))
        blob = inner_buf.getvalue()
        info = tarfile.TarInfo("app.tgz")
        info.size = len(blob)
        tar.addfile(info, io.BytesIO(blob))


@unittest.skipUnless((REPO / "tools/check_stage_vs_fpk.py").exists(),
                      "公开构建已剥离 tools/，校验脚本不存在时跳过")
class CheckStageVsFpkTests(unittest.TestCase):
    def _stage(self, tmpdir: Path) -> Path:
        stage = tmpdir / "stage"
        files = {
            "app/repo/proxy/build_info.py": b"BUILD_TIME = '10:00'\n",
            "app/repo/proxy/app.py": b"# app\n",
            "app/repo/VERSION": b"1.7.3\n",
            # stage-only 冒烟件：正式包不含，对账应放行
            "app/repo/tests/test_x.py": b"# t\n",
            "app/repo/.github/workflows/build-fpk.yml": b"name: x\n",
            "app/repo/requirements-dev.txt": b"pytest\n",
            "app/ui/config": b"{}\n",
            "config/privilege": b"{}\n",
        }
        for rel, data in files.items():
            target = stage / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        return stage

    def _record_and_verify(self, tmpdir: Path, inner: dict[str, bytes]):
        stage = self._stage(tmpdir)
        manifest = tmpdir / "manifest.json"
        proc = subprocess.run(
            [sys.executable, str(REPO / "tools/check_stage_vs_fpk.py"),
             "record", "--stage", str(stage), "--out", str(manifest)],
            capture_output=True, text=True, timeout=60, encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        fpk = tmpdir / "fnstream-1.7.3.fpk"
        _make_fpk(fpk, inner)
        return subprocess.run(
            [sys.executable, str(REPO / "tools/check_stage_vs_fpk.py"),
             "verify", "--manifest", str(manifest), "--fpk", str(fpk)],
            capture_output=True, text=True, timeout=60, encoding="utf-8")

    def _inner(self, **overrides) -> dict[str, bytes]:
        inner = {
            # 构建戳时间不同：白名单只比存在
            "repo/proxy/build_info.py": b"BUILD_TIME = '10:05'\n",
            "repo/proxy/app.py": b"# app\n",
            "repo/VERSION": b"1.7.3\n",
            "ui/config": b"{}\n",
            "config/privilege": b"{}\n",
        }
        inner.update(overrides)
        return inner

    def test_matching_tree_passes_with_whitelist(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = self._record_and_verify(Path(tmp), self._inner())
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("OK", proc.stdout)

    def test_content_drift_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = self._record_and_verify(
                Path(tmp), self._inner(**{"repo/proxy/app.py": b"# changed\n"}))
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertIn("repo/proxy/app.py", proc.stdout)

    def test_missing_and_extra_files_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            inner = self._inner()
            del inner["repo/VERSION"]
            proc = self._record_and_verify(Path(tmp), inner)
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertIn("repo/VERSION", proc.stdout)
        with tempfile.TemporaryDirectory() as tmp:
            proc = self._record_and_verify(
                Path(tmp), self._inner(**{"repo/extra.py": b"x\n"}))
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertIn("repo/extra.py", proc.stdout)


if __name__ == "__main__":
    unittest.main()
