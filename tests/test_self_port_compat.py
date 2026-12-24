"""全端口兼容：自调用走接管 socket，与对外端口解耦。"""
import os
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "proxy"))

import app_utils


def test_self_sock_is_plain_str():
    assert type(app_utils.SELF_SOCK) is str
    assert app_utils.SELF_SOCK


def test_self_url_via_sock_when_socket_exists(tmp_path):
    sock = tmp_path / "trim_media.sock"
    sock.touch()
    with patch.object(app_utils, "SELF_SOCK", str(sock)), \
            patch.dict(os.environ, {}, clear=False):
        os.environ.pop("FNM_SELF_BASE", None)
        assert app_utils._self_url("/v/media/online/x/main.m3u8") == \
            "http://fnstream.self/v/media/online/x/main.m3u8"


def test_self_url_env_tcp_fallback(tmp_path):
    sock = tmp_path / "trim_media.sock"
    sock.touch()
    with patch.object(app_utils, "SELF_SOCK", str(sock)), \
            patch.object(app_utils, "SELF_BASE", "http://127.0.0.1:9999"), \
            patch.dict(os.environ, {"FNM_SELF_BASE": "http://127.0.0.1:9999"}):
        # 非标准端口显式回退：走用户指定 TCP 基址，不走 socket
        assert app_utils._self_url("/v/x") == "http://127.0.0.1:9999/v/x"


def test_self_url_no_socket_legacy_fallback(tmp_path):
    with patch.object(app_utils, "SELF_SOCK", str(tmp_path / "nope.sock")), \
            patch.dict(os.environ, {}, clear=False):
        os.environ.pop("FNM_SELF_BASE", None)
        assert app_utils._self_url("/v/x") == \
            app_utils.SELF_BASE.rstrip("/") + "/v/x"


def test_self_url_external_unchanged(tmp_path):
    sock = tmp_path / "s.sock"
    sock.touch()
    with patch.object(app_utils, "SELF_SOCK", str(sock)):
        assert app_utils._self_url("https://cdn.example.com/a.m3u8") == \
            "https://cdn.example.com/a.m3u8"


def test_transport_mounts_uds_str():
    mounts = app_utils.self_transport_mounts()
    assert list(mounts) == ["http://fnstream.self"]
    transport = mounts["http://fnstream.self"]
    # httpx UDS transport 内部保存 socket 路径，必须是真实 str
    pool = getattr(transport, "_pool", None)
    uds = getattr(pool, "_uds", None) if pool is not None else None
    if uds is not None:
        assert type(uds) is str
