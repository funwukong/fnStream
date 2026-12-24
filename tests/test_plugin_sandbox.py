"""插件沙箱与权限声明：环境白名单、资源上限、导入确认门。"""
import subprocess
import sys

import admin_api
import drpy


def test_sidecar_env_allowlist_strips_secrets_and_node_options():
    base = {
        "PATH": "/usr/bin",
        "LANG": "zh_CN.UTF-8",
        "NODE_OPTIONS": "--require /tmp/evil.js",
        "HTTP_PROXY": "http://user:pass@127.0.0.1:7890",
        "SOME_API_KEY": "secret",
        "FNMEDIA_SIDECAR_ROOT": "1",
    }
    env = drpy._sidecar_env("drpy3", base=base)
    assert env["PATH"] == "/usr/bin"
    assert env["DRPY_ENGINE"] == "drpy3"
    assert env["HOME"] == "/tmp" and env["TMPDIR"] == "/tmp"
    for leaked in ("NODE_OPTIONS", "HTTP_PROXY", "SOME_API_KEY",
                   "FNMEDIA_SIDECAR_ROOT"):
        assert leaked not in env


def test_rlimits_applied_in_child_process():
    code = (
        "import drpy, resource;"
        "drpy._apply_rlimits();"
        "print(resource.getrlimit(resource.RLIMIT_CORE)[0],"
        "resource.getrlimit(resource.RLIMIT_NOFILE)[0],"
        "resource.getrlimit(resource.RLIMIT_FSIZE)[0])"
    )
    from pathlib import Path
    out = subprocess.run([sys.executable, "-c", code],
                         cwd=str(Path(drpy.__file__).parent),
                         capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    core, nofile, fsize = (int(x) for x in out.stdout.split())
    assert core == 0
    assert nofile <= 1024
    assert fsize == 256 * 1024 * 1024


def test_plugin_ack_gate_requires_explicit_true():
    for body in ({}, {"ack_plugin_risk": False},
                 {"ack_plugin_risk": "true"}, None, []):
        resp = admin_api._plugin_ack_gate(body)
        assert resp is not None and resp.status_code == 428
    assert admin_api._plugin_ack_gate({"ack_plugin_risk": True}) is None
    assert admin_api.PLUGIN_PERMISSIONS  # 声明清单非空
