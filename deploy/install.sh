#!/usr/bin/env bash
# 飞流 fnStream 安装：渲染 systemd 单元（路径自适应）并启用可逆接管。
# 用法：sudo bash deploy/install.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$ROOT/.venv/bin/python"
SRC_IN="$ROOT/deploy/fnstream.service.in"
DST="/etc/systemd/system/fnstream.service"

if [ ! -x "$PY" ]; then
  echo "ERROR: 未找到虚拟环境 $PY；请先：python3 -m venv .venv && .venv/bin/pip install -r requirements.txt" >&2
  exit 1
fi

# 停掉旧版与可能存在的同名单元，避免两个接管服务争抢官方 socket
# （supervise 会自动还原官方 socket）；旧版单元只停用不删除，便于回退。
systemctl stop fnmedia-ext.service 2>/dev/null || true
systemctl disable fnmedia-ext.service 2>/dev/null || true
systemctl stop fnstream 2>/dev/null || true

# 渲染绝对路径
sed -e "s#@ROOT@#$ROOT#g" "$SRC_IN" > "$DST"
chmod 0644 "$DST"
systemctl daemon-reload
# 按整机内存写 MemoryHigh/MemoryMax 兜底（幂等分档，失败不阻断安装）。
if [ -f "$ROOT/tools/apply-mem-limits.sh" ]; then
  bash "$ROOT/tools/apply-mem-limits.sh" || echo "[WARN] 内存上限设置失败（不影响运行）" >&2
  systemctl daemon-reload
fi
# 预编译字节码：首次启动免逐文件编译（云台实测冷导入 738ms→369ms），失败不阻断。
"$PY" -m compileall -q "$ROOT/proxy" >/dev/null 2>&1 || true
systemctl enable fnstream.service >> "${FNSTREAM_LOG}" 2>&1
systemctl restart fnstream.service >> "${FNSTREAM_LOG}" 2>&1

# 首次启动可能需要等待官方 trim_media.sock 恢复及大库索引加载；固定 6 秒
# 会把仍在启动中的服务误报成安装失败。最多等待 45 秒，并在失败时把
# systemd 状态和最近日志写入应用日志，应用中心弹窗可直接指向该文件。
_deadline=$(( $(date +%s) + 45 ))
while [ "$(date +%s)" -lt "${_deadline}" ]; do
  if systemctl is-active --quiet fnstream.service; then
    break
  fi
  sleep 1
done
if systemctl is-active --quiet fnstream.service; then
  echo "[OK] 飞流 fnStream 已安装并接管运行（ROOT=$ROOT）"
  echo "[OK] 管理页：https://<飞牛地址>/v/online-admin"
  echo "[OK] 卸载/还原：bash $ROOT/deploy/uninstall.sh"
else
  {
    echo "[install] systemd 服务启动失败，诊断如下"
    systemctl is-enabled fnstream.service 2>&1 || true
    systemctl is-active fnstream.service 2>&1 || true
    systemctl show fnstream.service -p ActiveState -p SubState -p ExecMainStatus -p ExecMainCode 2>&1 || true
    systemctl status fnstream.service --no-pager -l 2>&1 || true
    journalctl -u fnstream.service -n 80 --no-pager 2>&1 || true
  } >> "${FNSTREAM_LOG}" 2>&1
  echo "ERROR: 服务未正常启动；详见 ${FNSTREAM_LOG}" >&2
  exit 1
fi
