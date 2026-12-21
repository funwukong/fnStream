"""快速 JSON：orjson 可用时用 orjson，否则回退标准库。

阶段 1 速赢：状态读写与 config 深拷贝是高频路径，orjson 实测
roundtrip 约为标准库 1/3.6。接口刻意收窄：dumps 返回 str
（与 json.dumps 一致，调用方无需改），loads 接受 str/bytes。
orjson 不支持 indent/ensure_ascii 等参数——需要格式化输出的
地方（如 config.json 人读）继续用标准库，不要走这里。
"""
from __future__ import annotations

import json as _json

try:
    import orjson as _orjson
except ImportError:  # pragma: no cover - 无 wheel 的平台回退
    _orjson = None

HAS_ORJSON = _orjson is not None


def dumps(obj) -> str:
    if _orjson is not None:
        return _orjson.dumps(obj).decode("utf-8")
    return _json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def dumps_bytes(obj) -> bytes:
    if _orjson is not None:
        return _orjson.dumps(obj)
    return _json.dumps(obj, ensure_ascii=False,
                       separators=(",", ":")).encode("utf-8")


def loads(data):
    if _orjson is not None:
        return _orjson.loads(data)
    return _json.loads(data)


def deepcopy(obj):
    """JSON roundtrip 深拷贝（config 全是 JSON 安全类型）。"""
    return loads(dumps_bytes(obj))
