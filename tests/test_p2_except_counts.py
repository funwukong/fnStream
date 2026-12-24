"""P2-except 收敛：计数回归 + 日志定义守门。

- 用 tools/count_except.py（与任务基线同一口径）统计 proxy/ 的宽捕获：
  总数不得超过基线 639，有日志比例不得低于 90%，app.py 不得低于 90%。
  基线 626 → 639（guardfix 合入，2026-11-12）：+16，逐项核实均为加固
  fail-open 路径——guard.py +7（全有日志）、sidecar_io.py 新文件 +7
  （stop_proc/_drain 的尽力清理吞错）、config.py +2（有日志）、app.py +2
  （有日志）、admin_api.py +1（有日志）、runner_errors.py 新文件 +1，
  抵消调用客户端模块 -2、catvod.py -1、drpy.py -1；有日志比 92.5%。
  2026-11-12 resumeposter：实测 638 → 639，+1 在 app.py（mediadb/list
  榜单冷缓存刷新守门：有界等待的 refresh 失败绝不能打崩库列表，有日志；
  海报 429 重试的 except 已收窄为 _POSTER_NETWORK_ERRORS，不计入）。
  2026-11-12 upstream-merge 去 guard：实测 639 → 520（删 guard.py /
  guard_native.py 及各模块 guard 分支；有日志比 91.0%，app.py 122）。
  2026-12-03 v1.2.28：实测 639 → 650，+11 全部有日志：
  catalog.py +4（dense 快照 load/save/call_later、state_matches 签名）、
  admin_api.py +3（路由刷新补跑、导出/导入 idj 脚本正文）、
  app.py +1（user/getData 请求体解析 fail-open）、config_export.py +2
  （导出/恢复内嵌 idj 脚本）、idj.py +1（导入时 base64 非法跳过）。
  都是“坏一个插件/坏一份快照不能影响主流程”的 fail-open 路径。
  2026-12-21 P2 收敛：实测 650 → 603，-47。纯解析/IO 型收窄 41 处
  （play_proxy 请求体 JSON×10、item_routes b64 token×2、poster_proxy×4、
  netutil host_of×2、adfilter urlsplit×2、sniff×3、tvbox/catalog_subcat/
  playlist_cache×2/pansou/fnusers/pan/panuc/panali/idj/admin_cache 各 1、
  状态 load charts/hot/chartbind/follow/subscriptions×5、状态 persist
  follow/chartbind×2 并 debug→warning），pan 三件套 _save 统一原子写层
  后删 replace 后 chmod 的宽捕获×3，fnmedia_authx 密钥加载收窄×1 并
  debug→warning（回退公开内置密钥不能埋没）；其余差额为同期树内变化。
  app 装配层口径同步收紧 301 → 100（app.py 拆分后实测值）。
- 守门：任何用到 ``_log.`` / ``logger.`` 的模块，必须在模块级定义了
  ``_log`` / ``logger``，否则脚本化插入的日志行会在异常时抛 NameError。
"""
import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROXY = ROOT / "proxy"


def _run_counter():
    out = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "count_except.py"), "proxy"],
        capture_output=True, text=True, check=True, cwd=str(ROOT),
    ).stdout
    m = re.match(r"TOTAL broad-except: (\d+)  with-log: (\d+)", out.splitlines()[0])
    assert m, f"unexpected counter output: {out.splitlines()[0]!r}"
    total, logged = int(m.group(1)), int(m.group(2))
    per_file = {}
    for line in out.splitlines()[1:]:
        bits = line.split()
        if len(bits) >= 4 and bits[0].isdigit():
            per_file[bits[-1]] = (int(bits[0]), int(bits[2]))
    return total, logged, per_file


def test_broad_except_totals_do_not_grow():
    total, logged, per_file = _run_counter()
    assert total <= 603, f"broad except grew past baseline 603: {total}"
    assert logged / total >= 0.90, f"logged ratio too low: {logged}/{total}"
    # app.py 已拆分：装配层 + 拆出模块合计口径（2026-12-19 阶段3）
    app_files = ["proxy/app.py", "proxy/viewer_acl.py", "proxy/mediadb_list.py",
                 "proxy/item_routes.py", "proxy/browse_probe.py",
                 "proxy/poster_serve.py", "proxy/app_lifespan.py",
                 "proxy/aggregate_search.py", "proxy/chart_bind.py",
                 "proxy/standalone_libs.py"]
    app_total = sum(per_file.get(f, (0, 0))[0] for f in app_files)
    app_logged = sum(per_file.get(f, (0, 0))[1] for f in app_files)
    assert app_total <= 100, f"app.py broad except grew past 100: {app_total}"
    assert app_logged / app_total >= 0.90, (
        f"app.py logged ratio too low: {app_logged}/{app_total}")


def test_every_module_using_log_defines_a_logger():
    for path in sorted(PROXY.glob("*.py")):
        if "_vendor" in path.parts:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
        defined = set()
        for node in tree.body:
            targets = []
            if isinstance(node, ast.Assign):
                targets = node.targets
            elif isinstance(node, ast.AnnAssign):
                targets = [node.target]
            for t in targets:
                if isinstance(t, ast.Name) and t.id in ("_log", "logger"):
                    defined.add(t.id)
        # 局部绑定（函数参数/赋值/导入）不是模块级 logger，如
        # fnlog.warn_sampled(logger, ...) 的参数——排除误报，
        # 真未定义的名字仍会被抓。
        bound = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.arg):
                bound.add(node.arg)
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
                bound.add(node.id)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                for a in node.names:
                    bound.add((a.asname or a.name).split(".")[0])
        used = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
                if node.value.id in ("_log", "logger") \
                        and node.value.id not in bound:
                    used.add(node.value.id)
        assert used <= defined, (
            f"{path.name} uses {sorted(used - defined)} without a module-level "
            "definition (NameError if the handler ever runs)")
