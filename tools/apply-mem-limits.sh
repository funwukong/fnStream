#!/usr/bin/env bash
# 按整机内存给 fnstream.service 写 MemoryHigh/MemoryMax drop-in（幂等）。
# 保守分档：≤1.1G 与 ≤2G 才限额，大内存机器不写（并清旧 drop-in），
# 默认不伤大内存性能。失败不阻断安装（调用方 || echo WARN）。
set -euo pipefail

DROPIN_DIR="/etc/systemd/system/fnstream.service.d"
DROPIN="$DROPIN_DIR/60-memory.conf"

mem_kb="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null || echo 0)"
mem_mb=$(( mem_kb / 1024 ))

if [ "$mem_mb" -le 0 ] || [ "$mem_mb" -gt 2000 ]; then
  rm -f "$DROPIN"
  echo "[OK] 内存 ${mem_mb}MB：不设 MemoryHigh/Max 限额"
  exit 0
fi

if [ "$mem_mb" -le 1100 ]; then
  high=$(( mem_mb * 70 / 100 )); max=$(( mem_mb * 85 / 100 ))
else
  high=$(( mem_mb * 75 / 100 )); max=$(( mem_mb * 90 / 100 ))
fi

mkdir -p "$DROPIN_DIR"
tmp="$(mktemp "$DROPIN_DIR/.60-memory.XXXXXX")"
cat > "$tmp" <<EOF
[Service]
# 小内存限额（上游 1.4.14 适配）：整机 ${mem_mb}MB，超 High 先回收缓存页，
# 超 Max 才 OOM 本服务，不拖死整机。重装/换机由 install.sh 重新分档。
MemoryHigh=${high}M
MemoryMax=${max}M
EOF
mv "$tmp" "$DROPIN"
chmod 0644 "$DROPIN"
echo "[OK] 内存 ${mem_mb}MB：MemoryHigh=${high}M MemoryMax=${max}M"
