#!/usr/bin/env python3
"""可选特性开关（单源码 / 构建期剥离）。

本仓库维护一份源码，产出两种构建：

* **完整构建**：含全部能力（DDUO / ADULT / DRPY 等可选特性开启）。
* **公开构建**：由 `tools/public_strip.py` 在打包时删除标记块与相关专有
  文件，并把下面的开关区块改写为关闭态；产物中不含这些特性的任何代码
  或第三方资产。

硬红线（涉未成年人性化、非自愿内容的永久屏蔽）**不属于**可剥离特性，
公开构建同样保留。

代码用两种方式处理可选逻辑：

1. 整段自洽的独立语句，用注释包起来，剥离器按行删除：

       # >>> PRIVATE:DDUO
       ...
       # <<< PRIVATE:DDUO

2. 不便删块的分支，用运行时开关门控（公开构建里常量为 False）：

       if features.DDUO:
           ...
"""
from __future__ import annotations

# 完整构建：两个可选特性均开启。剥离器会把这一区块改写为 False。
# >>> PRIVATE:FEATURE_FLAGS
DDUO = True
ADULT = True
IDJ = True
# drpyS JS 爬虫运行时（Node 跑 TVBox type=3 的 drpy2 .js 站点）
DRPY = True
# <<< PRIVATE:FEATURE_FLAGS

# 无论何种构建都恒为真的安全红线开关（仅用于语义清晰，不参与剥离）
REDLINE = True

# 修 bug「红果模块很卡」：红果模块整体移除。放在 PRIVATE:FEATURE_FLAGS
# 块外——公开构建剥离该块时本开关仍在，恒为 False，所有红果入口
# （默认源/独立库/引擎/管理页）据此全关；存量配置里的红果源与
# hgdj_* 旧键只被忽略、不删除，回退旧包仍可恢复。
HONGGUO = False


def hongguo_source_blocked(source: dict | None) -> bool:
    """该源是否为已移除的红果源（存量配置回流时也要拦）。

    判定：id 恰为 ``hongguo``、kind 恰为 ``hongguo``，或 api 含
    ``hongguo_web`` / ``18821``（内嵌 resolver 地址）。idj/guoapp 的
    红果短剧插件 id 形如 ``idj-hongguo``、kind=idj，不命中、不受影响。
    """
    if HONGGUO or not isinstance(source, dict):
        return False
    if str(source.get("id") or "") == "hongguo":
        return True
    if str(source.get("kind") or "") == "hongguo":
        return True
    api = str(source.get("api") or "")
    return "hongguo_web" in api or "18821" in api


def pyspider_source_blocked(source: dict | None) -> bool:
    """该源是否为已移除的 Python Spider 源（存量配置回流时也要拦）。

    Python Spider 模块整体移除：存量 config.sources 里的 py 源行与
    registry 数据文件只被忽略、不删除（回退旧包仍可恢复），但源
    枚举（config.enabled_sources/all_sources 等）一律过滤，不进
    源列表/搜索/独立库。判定：kind 为 pyspider/pyscript、带
    pyscript 字段，或 api 为 pyspider:// 协议。drpy/idj 源不命中。
    """
    if not isinstance(source, dict):
        return False
    if str(source.get("kind") or "") in ("pyspider", "pyscript"):
        return True
    if source.get("pyscript"):
        return True
    return str(source.get("api") or "").startswith("pyspider://")


def live_source_blocked(source: dict | None) -> bool:
    """电视直播模块已切除：存量直播源行只忽略不删除。

    判定：kind/id/api 为 zhibo、虎牙/斗鱼 drpy 直播源、idj/guoapp
    的 live/zhibo/iptv 类型插件、guoapp 直播频道模块行。普通 CMS
    影视源（哪怕名字含直播）不命中。回退旧包时原始行仍在。
    """
    if not isinstance(source, dict):
        return False
    kind = str(source.get("kind") or "")
    sid = str(source.get("id") or "")
    api = str(source.get("api") or "")
    if kind == "zhibo" or sid in ("zhibo", "drpy-huya", "drpy-douyu"):
        return True
    if api.startswith("zhibo://") or api in ("drpy://huya.js", "drpy://douyu.js"):
        return True
    if kind == "idj" and str(source.get("type") or "").strip().lower() in (
            "live", "zhibo", "iptv"):
        return True
    if str(source.get("guoapp_module_id") or source.get("module_id")
           or "") == "zhibo":
        return True
    if str(source.get("engine") or "") == "guoapp" and str(
            source.get("name") or "").strip() in ("直播频道", "zhibo"):
        return True
    return False


def names() -> tuple[str, ...]:
    return ("DDUO", "ADULT", "DRPY", "IDJ", "HONGGUO")
