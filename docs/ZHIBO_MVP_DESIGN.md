# 直播频道（仅用户自定义订阅）— 设计与实现说明

状态：已实现（本地，未提交）。2026-12-15 池田决定去掉内置频道
避免法律问题：不内置、不分发、不推荐任何第三方直播清单，频道
全部来自用户在管理台添加的自定义订阅（json / m3u / txt）。
无可用订阅时不显示直播库卡片；旧版本内置清单缓存
（state/zhibo_channels.json / zhibo_epg.json）加载时清理。
EPG 仅当用户 json 订阅自带 "epg" 字段时保留。
频道类别勾选（2026-12-15 池田确认）：8 类（央视频道/卫视频道/
地方频道/港澳台/影视剧场/体育/少儿/其他），名称关键词优先、
订阅分组兜底，判定顺序央视 > 港澳台 > 卫视 > 少儿 > 体育 >
影视剧场 > 地方 > 其他；管理台勾选显示、没勾隐藏
（config.zhibo_categories，默认全勾），收藏回放不受影响。
以下为最初方案 A 设计稿，涉及内置上游清单的段落已被上述决定取代，
仅保留机制设计（隔离、选集切线、失效隐藏、直连/代理）供参考。

---

## 1. 目标与非目标

目标：把 zhibo 维护的 IPTV 频道清单与节目单数据，作为原生 Python 数据源
融入 fnmedia，飞牛影视里能浏览、搜索、播放直播频道，多线路自动选线。

非目标（MVP 不做）：
- 不移植 zhibo 的 JS 运行时语义（liveCategories/liveNow 等 api 3 接口）
- 不做本地全量探活（第二/三期）
- 不改飞牛客户端；不新增独立 App 页面
- 不把 886 个频道全量灌入影视库

## 2. 上游数据（2026-12-15 实测）

| 文件 | 地址 | 内容 |
|---|---|---|
| channels.json | （已移除内置源） | 886 频道 / 1706 线路 |
| epg.json | （已移除内置源） | 约 110 频道 48h 节目单，3h 自动更新 |

channels.json 结构：
```json
{ "generated": "2026-12-11T06:31:00Z",
  "channels": [ { "id": "live_9283474d", "name": "CGTN",
    "section": "央卫视", "group": "",
    "logo": "https://example.com/logo.png",
    "lines": [ { "url": "https://.../x.m3u8", "kind": "M3U8",
                 "ua": "", "alive": 1, "kbs": 3348 } ],
    "ms": 108 } ] }
```
分区分布：地方台 442 / 影视 279 / 央卫视 86 / 港澳台 79。
每台最多 4 条线路，按构建期实测吞吐 kbs 降序；alive=1 为探活通过，
兜底候选线路 alive 可能为 0。

epg.json 结构：
```json
{ "generated": "...",
  "channels": { "<频道 id>": [[开始毫秒, 分钟数, 标题, 简介?], ...] } }
```

时效风险：channels.json 的 generated 为 2026-12-11，距实测 4 天；
上游刷新节奏不稳定，fnmedia 侧必须能容忍清单过期（见 §7）。

## 3. 总体架构

新增 `proxy/zhibo.py`，与 `proxy/idj.py` 平级，职责单一：

```
上游 channels.json/epg.json
        │  定时拉取（raw 优先，jsdelivr 镜像兜底）
        ▼
proxy/zhibo.py
  ├─ fetch_and_cache()   拉取、校验、原子落盘、失败保留旧数据
  ├─ channels()          返回启用分区内的频道列表（内存缓存）
  ├─ channel(id)         单频道详情（含线路、EPG now/next）
  └─ status()            清单生成时间、频道数、上次拉取结果（管理台用）
        │
        ▼
现有链路复用
  ├─ catalog.py   「直播」分类已存在（catalog.py:132），分区映射为子分类
  ├─ providers    频道 → 伪剧集条目（1 集「直播」），logo 作海报
  ├─ hls_race.py  多线路赛马选线；直播清单短 TTL（120s）已支持
  ├─ play_proxy   http 明文线路与 UA 透传走现有代理
  └─ search_rank  频道名进搜索索引
```

不新增运行时依赖；只用标准库 + 现有 httpx/netutil 连接复用。

## 4. 数据映射

| zhibo 字段 | fnmedia 映射 | 说明 |
|---|---|---|
| channel.id | 条目 guid 前缀 `zhibo:<id>` | 与其他源隔离，避免收藏/历史串台 |
| channel.name | 标题 | 原样 |
| channel.section | 子分类 | 央卫视/地方台/港澳台/影视 |
| channel.logo | 海报 | jsdelivr 地址直用；加载失败回落默认图 |
| lines[] | 播放变体 | 按 kbs 降序即上游顺序；alive=0 的兜底线排最后 |
| lines[].ua | 请求 UA | 非空时播放/探活透传 |
| epg now/next | 简介 | 「正在播：<标题> HH:MM–HH:MM · 下一个：<标题>」；无 EPG 时简介为分区名 |

伪剧集形态：1 季 1 集，集名「直播」，时长 0/未知。
直播条目特殊处理：
- 不记续播进度、不进「继续观看」进度计算（收藏保留）
- 不参与观影统计的时长累计（或单独标记 live）
- 详情页不显示评分/年份等点播字段

## 5. 配置与开关（config.py 新增，默认保守）

| 配置 | 默认 | 说明 |
|---|---|---|
| `zhibo_enabled` | 关 | 总开关；关时不拉取、不进库 |
| `zhibo_sections` | （已废弃） | 不再按分区过滤自定义订阅 |
| `zhibo_refresh_hours` | 12 | 清单拉取间隔；EPG 单独 3h |
| `zhibo_source_base` | raw.githubusercontent | 可切 jsdelivr 镜像 |

管理台：开关、分区多选、手动刷新按钮、状态行
（清单 generated 时间 / 频道数 / 上次拉取成功与否）。

## 6. 播放链路

1. 用户点频道 → 详情返回 1 集，变体为该台全部线路
2. hls_race 对线路赛马：优先 alive=1 且 kbs 高者；首线失败自动切下一条
3. 直播清单（无 ENDLIST）走现有短 TTL 与滑动窗口逻辑，不剪片头片尾
   （config.py:271 已注明直播不剪）
4. http:// 线路经 play_proxy 转发，避免客户端明文拦截；UA 非空时透传

## 7. 容错与时效

- 拉取失败/校验失败：保留上一份落盘数据，管理台状态行标红提示
- 清单 generated 超过 7 天：状态行警告「上游清单已过期 X 天」
- 频道数骤降（< 上次 60%）：拒绝覆盖，沿用旧数据
  （与上游 probe.py 的保护一致）
- 单频道全部线路播放失败：条目保留，播放报错走现有诊断（live.py 记录）

## 8. 测试计划（tests/test_zhibo.py）

- 固定样本 channels/epg JSON（截取真实数据子集）做解析与映射单测
- 分区过滤、guid 前缀、线路排序（alive/kbs）、EPG now/next 拼接
- 拉取失败保留旧数据、频道数骤降拒绝覆盖
- 配置开关关时零拉取、零条目
- 不依赖网络：拉取层注入假响应

## 9. 分期

- MVP（本稿）：zhibo.py 数据层 + 伪剧集映射 + 央卫视/港澳台 +
  管理台开关与状态 + 单测。真机验收：浏览、搜索、起播、换线、收藏。
- 二期：EPG 简介完善、地方台/影视分区开关体验、节目单详情展示。
- 三期：本地轻量探活（借 probe.py 分片校验标准：下钻到真实媒体分片，
  TS 同步字节/MP4 ftyp/FLV 头，自引用 playlist 判死），
  失效频道自动下架、线路重排。

## 10. 待池田拍板

1. 默认分区是否只开央卫视+港澳台（165 台），还是四分区全开（886 台）
2. 直播条目是否进全局搜索（默认进）
3. EPG 简介文案格式是否按 §4
4. MVP 是否需要管理台手动刷新按钮（默认要）

## 11. 仓库硬规定对齐（AGENTS.md）

- 条目 guid 沿用在线条目约定 `md5("on_<provider>_<vodid>")`，
  provider=`zhibo`、vodid=频道 id，不自创 guid 格式（§4 的 `zhibo:<id>`
  仅作内部键，出口 guid 按此派生）。
- 新增源类型须同步三处：`providers._source_kind_of()`、
  `catalog._NON_CMS_KINDS`、`playback_target.mode()`；
  源注册进 `config.sources`（kind=`zhibo`），与 idj 同为唯一事实来源。
- 清单/EPG 落盘一律原子写（tmp+replace）到 `state/`；
  禁止 `except: pass`，宽捕获带 `_log.debug(..., exc_info=True)`
  （test_p2_except_counts 计数）。
- 后台拉取任务用 `_managed_task(coro, name="zhibo-refresh")` 登记。
- 新增管理接口须同步 `tests/test_app_split.py::BASELINE_ROUTES`；
  写端点带管理令牌（admin_api._require_admin_write）。
- 是否私有特性待拍板：若标 PRIVATE:ZHIBO，须同时加
  `tools/public_strip.py` DROP_FILES 与 features.py 开关，
  公开构建不留死入口；若公开，确认 IPTV 清单分发口径可接受。
- 管理页文案精简：状态行只给结论（频道数/清单时间/成功失败），
  不贴原始字典。
