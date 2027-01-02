# 电视直播（fpk）与 fnStream TV 对接

电视直播模块已恢复（1.7.6 曾切除）：管理台「直播频道」卡添加
自定义订阅（json/m3u/txt）或 guoapp 安装「直播频道 zhibo」，
飞牛影视出现独立「直播频道」库，与影视库隔离、不进全局搜索。
不内置任何频道源。

## 订阅后测活（只显示活线路）

- 触发：订阅添加/刷新/启用成功后，NAS 本地自动测一轮；
  管理台可「立即测活」；之后默认每 6 小时复测
  （`zhibo_probe_interval_hours` 1-72，管理台开关
  `zhibo_probe_enabled` 默认开）。
- 判定：http(s) 线路带 UA/Referer GET 首段（Range，读上限
  256KB），重定向逐跳 SSRF 校验；m3u8 清单 200 且含
  `#EXTM3U` 与至少一条分片/变体 URI 为活；其它流 200/206
  且读到字节为活。非 http(s) 线路记不支持、测活开时不显示。
- 并发 32、单线超时 6 秒。整轮结果原子落盘
  `state/zhibo_probe.json` 后一次性切换显示集：测活期间显示
  上一轮活线；首轮完成前显示未测线；完成后只显示活线，
  无活线频道不进直播库/TV 列表。
- 熔断：一轮 ≥20 条且活率 <10% 判定 NAS 网络环境异常，
  不切换显示集、保留上一轮，管理台状态行明示。
- 局域网线路（如 fnIPTV 输出）遵循既有私网口径：需开
  `allow_private_sources` 或把主机加入 `private_source_hosts`，
  否则测活按 SSRF 拦截记死。公网订阅不受影响。
- 关测活开关恢复旧口径（未测线也显示、全失效频道按
  「隐藏失效频道」开关处理）。

## TV 接口

```
GET /v/api/ext/device/zhibo/channels
Header: x-fnstream-device-token: <设备配对令牌>
```
管理令牌路（调试/脚本）：`GET /v/api/ext/zhibo/tv/channels`
带管理令牌。无/伪造/撤销设备令牌回 401。

响应 `data`：
```json
{
  "version": 123,
  "probe": {"enabled": true, "running": false, "last_at": 0,
            "total": 2862, "alive": 1900, "dead": 962,
            "interval_hours": 6, "circuit_breaker": false},
  "total": 800,
  "channels": [
    {"index": 1, "id": "...", "name": "CCTV-1",
     "category": "央视", "group": "央视", "logo": "https://…",
     "epg_now": "…", "epg_next": "…",
     "lines": [{"index": 0, "url": "https://…/x.m3u8",
                "kind": "M3U8", "ua": "Mozilla/5.0",
                "referer": "", "lat_ms": 120}]}
  ]
}
```

- 分组只用订阅实际分组名（有多少分组显示多少，原来的固定
  类不要；订阅没给分组的明示「订阅未分组」），勾选后显示：
  管理台未勾选的分组不进本接口，新分组默认未勾选，同台多
  分组须全部勾选。顺序稳定：央视/中央/CCTV 类分组最上、
  卫视类其次、其余按订阅出现序，组内央视台优先、其余保持
  订阅合并序；`index` 1 起连续频道号。TV 上下换台 = index ±1
  （首尾循环由 TV 端做），左右切线 = 同频道 `lines[index]`
  ±1 循环，默认播 lines[0]（测活延迟已参与排序靠前）。
- 只含活线（测活开且首轮完成后）；`probe.last_at=0` 表示
  首轮未完成，lines 为未测线，TV 不得当已验活。
- `version` 变化（订阅/测活/类别变更）时 TV 重新拉列表；
  建议进直播页拉一次、播放中不轮询，换台失败自动切下一条
  活线、再失败下一频道。
- 分组勾选与测试/成人默认隐藏口径同管理台；成人隔离跟随
  实际成人/测试分组勾选，TV 不另放宽。

## 与 TV 直接订阅并存

TV 设置里的直接订阅（m3u/txt 地址、扫码添加）与 fpk 直播
是两个来源、互不覆盖：fpk 列表经 NAS 测活只出活线，
适合做默认直播源；TV 直接订阅不经 NAS 测活、地址只存 TV。
TV 端建议：直播来源二选一或分组并列（「飞流直播」/
「我的订阅」），上下换台只在当前来源内循环，避免两边
同名频道混排。fpk 订阅地址与线路只在 NAS 与已配对设备
间流转，不外泄。
