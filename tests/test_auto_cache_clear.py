"""运行缓存自动定时清理回归。"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "proxy"))


def test_defaults():
    import sys as _s
    _s.path.insert(0, str(ROOT / "proxy"))
    import config as cfgmod
    assert cfgmod.DEFAULTS["auto_cache_clear_enabled"] is True
    assert cfgmod.DEFAULTS["auto_cache_clear_hours"] == 6


def test_whitelist_and_validation():
    src = (ROOT / "proxy" / "admin_config.py").read_text(encoding="utf-8")
    assert '"auto_cache_clear_enabled"' in src
    assert '"auto_cache_clear_hours"' in src
    # 夹取 1-72
    assert "min(72, int(patch[\"auto_cache_clear_hours\"]))" in src


def test_loop_wired_and_cleans_search_charts_catalog():
    src = (ROOT / "proxy" / "app.py").read_text(encoding="utf-8") + (ROOT / "proxy" / "app_lifespan.py").read_text(encoding="utf-8")
    assert "_auto_cache_clear_loop" in src
    assert "auto-cache-clear" in src
    # v1.2.12 起改为「先重探、成功才替换」：不再先 catalog.reset()（那会清空
    # 内存路由并删掉 state/routes.json，90s 超时探不完 154 个源就只剩空目录树）。
    i = src.index("async def _auto_cache_clear_loop")
    body = src[i:i + 4200]
    # 搜索/聚合缓存已合并为一层（_search_cache 是 _AGG_CACHE 别名），
    # 清空统一走 _agg_cache_clear() 并同步清字节记账。
    assert "_agg_cache_clear()" in body
    assert "refresh_routes" in body
    assert "force=True" in body                    # 跳过盘上路由快速恢复
    assert "catalog.reset()" not in body           # 绝不再先破坏再重建
    # 榜单只在过期时清（不再每轮无条件 reset）
    assert "chart_cache.stale(" in body
    assert "chart_cache.reset()" in body
    # titles 不清（避免重启）、health 保留
    assert "titles" not in body
    assert "sourcehealth.reset" not in body


def test_status_endpoint_exists():
    src = (ROOT / "proxy" / "admin_api.py").read_text(encoding="utf-8")
    # 阶段 3 后状态域在 admin_status.py，路由装饰器随之迁移
    status_src = (ROOT / "proxy" / "admin_status.py").read_text(encoding="utf-8")
    assert '@router.get("/v/api/ext/cache/auto-clear")' in status_src
    assert "auto_cache_last_run" in status_src
    assert "auto_cache_next_run" in status_src


def test_ui_card_present():
    html = (ROOT / "proxy" / "assets" / "admin.html").read_text(encoding="utf-8")
    assert 'id="autoCacheClear"' in html
    assert 'id="autoCacheClearHours"' in html
    assert 'id="autoCacheClearNext"' in html
    assert "saveAutoCacheClear" in html
    assert "loadAutoCacheClear" in html
    # 手动清理按钮仍在
    assert "clearCaches(['search','charts','catalog'])" in html