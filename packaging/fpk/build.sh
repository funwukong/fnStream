#!/usr/bin/env bash
# 飞流 fnStream FPK 打包：组装骨架 + 项目主体 → fnpack build → dist/*.fpk
# 用法：packaging/fpk/build.sh [--public] [--stage-only DIR] [--fnpack /path] [--out dist] [--allow-dirty]
#   --public  公开包：只含通用公开能力（在全功能源码树上会先执行构建期裁剪）
#   --allow-dirty / FNSTREAM_ALLOW_DIRTY=1  工作树 dirty 时仍打包（测试包专用；
#     正式打包默认拦截 dirty，避免未提交改动混进正式包且无从追溯。
#     放行时构建戳 BUILD_DIRTY=True 如实写入包内 build_info.py。
#     --stage-only 暂存/冒烟不受拦截，本机 stage 后临时 sed 再 fpkpack 的
#     流程不变；fpkpack.py 直打 dirty 暂存同样需显式放行，见其 --help。）
set -euo pipefail

FPK_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${FPK_DIR}/../.." && pwd)"
VERSION="$(head -n1 "${REPO_ROOT}/VERSION" | tr -d '[:space:]')"
[ -n "${VERSION}" ] || { echo "ERROR: 无法读取 VERSION" >&2; exit 1; }

FNPACK_BIN="${FNPACK:-}"; STAGE=""; STAGE_ONLY=0; OUT_DIR="${REPO_ROOT}/dist"; PUBLIC=0
ALLOW_DIRTY=0; [ "${FNSTREAM_ALLOW_DIRTY:-}" = "1" ] && ALLOW_DIRTY=1
PY_FPKPACK="${PY_FPKPACK:-${REPO_ROOT}/packaging/fpk/fpkpack.py}"
while [ $# -gt 0 ]; do
  case "$1" in
    --stage-only) STAGE_ONLY=1; STAGE="$2"; shift 2 ;;
    --fnpack) FNPACK_BIN="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    --public) PUBLIC=1; shift ;;
    --allow-dirty) ALLOW_DIRTY=1; shift ;;
    *) echo "未知参数: $1" >&2; exit 1 ;;
  esac
done
[ -n "${STAGE}" ] || STAGE="${FPK_DIR}/.build/fpk"
command -v rsync >/dev/null 2>&1 || { echo "ERROR: 需要 rsync" >&2; exit 1; }

# dirty 门禁（2026-12-16）：正式打包前工作树必须干净。未跟踪文件也算
# dirty（git status --porcelain 含 ??）。非 git 树无法判定，放行并由
# BUILD_SHA=nogit 自报。拦截发生在 rm -rf 暂存之前，不破坏已有暂存。
DIRTY_LIST="$(cd "${REPO_ROOT}" && git status --porcelain 2>/dev/null || true)"
if [ -n "${DIRTY_LIST}" ]; then
  if [ "${STAGE_ONLY}" -eq 1 ]; then
    echo "[fpk] WARN: 工作树 dirty，--stage-only 暂存放行（BUILD_DIRTY=True）" >&2
  elif [ "${ALLOW_DIRTY}" -eq 1 ]; then
    echo "[fpk] WARN: 工作树 dirty，已显式放行打包（测试包，BUILD_DIRTY=True）" >&2
    echo "${DIRTY_LIST}" | head -20 >&2
  else
    echo "ERROR: 工作树 dirty，拒绝正式打包。未提交/未跟踪改动：" >&2
    echo "${DIRTY_LIST}" | head -20 >&2
    echo "正式包请先提交或清理；测试包请显式放行：" >&2
    echo "  bash packaging/fpk/build.sh --allow-dirty" >&2
    echo "  FNSTREAM_ALLOW_DIRTY=1 bash packaging/fpk/build.sh" >&2
    exit 1
  fi
fi

rm -rf "${STAGE}"
mkdir -p "${STAGE}/app/repo" "${STAGE}/app/ui"

# 暂存（--stage-only，冒烟用）保留 tests/ 与 requirements-dev.txt：冒烟要
# 在暂存树里装测试依赖并跑 pytest 子集（CI「安装冒烟依赖」指向暂存树内
# 的 requirements-dev.txt，其 -r requirements.txt 相对引用也靠暂存树满足）；
# 正式打包时排除两者，测试与开发依赖不进分发包（但无条件排除会让暂存树
# 里没有 tests/，冒烟 pytest 直接失败）。
# 默认使用仓库内纯 Python 打包器，避免外部 fnpack 下载端点失效；
# 传入 --fnpack 或 FNPACK 时仍保留原生 fnpack 流程。
USE_PY_FPK=0
if [ -z "${FNPACK:-}" ] && [ -z "${FNPACK_BIN}" ] && [ -f "${PY_FPKPACK}" ]; then
  USE_PY_FPK=1
fi

# 打包 allowlist：只进运行时需要的顶层条目，仓库里新增文件/目录默认
# 不进分发包（防 output/、个人文件等误打包）。新增运行时目录时在此登记。
# tests/ 仅 --stage-only 冒烟时进暂存树。
ALLOW_INCLUDES=(
  --include='/proxy/***' --include='/spider-runner/***'
  --include='/deploy/***' --include='/packaging/***' --include='/tools/***'
  --include='/VERSION' --include='/LICENSE' --include='/README.md'
  --include='/CHANGELOG.md' --include='/requirements.txt'
  --include='/requirements.lock' --include='/pyproject.toml'
  --include='/声明.md'
)
if [ "${STAGE_ONLY}" -eq 1 ]; then
  ALLOW_INCLUDES+=(--include='/tests/***' --include='/requirements-dev.txt' --include='/.github/***')
fi
rsync -a --delete \
  --exclude='.venv/' --exclude='__pycache__/' --exclude='*.pyc' \
  --exclude='.git/' --exclude='dist/' --exclude='logs/' \
  --exclude='.tools/' --exclude='.pytest_cache/' \
  --exclude='.coverage' --exclude='.coverage.*' --exclude='htmlcov/' \
  --exclude='.mypy_cache/' --exclude='.ruff_cache/' \
  --exclude='state/' --exclude='packaging/fpk/.build/' \
  --exclude='.release/' --exclude='*.fpk' --exclude='.DS_Store' \
  --exclude='*.apk' \
  --exclude='C:Users*' \
  --exclude='C?Users*' \
  --exclude='*AppDataLocalTemp*' \
  --exclude='pytest-of-*' \
  "${ALLOW_INCLUDES[@]}" \
  --exclude='*' \
  "${REPO_ROOT}/" "${STAGE}/app/repo/"

# FPK no longer ships the removed CSP/JVM or Android runner. Keep the
# spider-runner Node service and shared client/error modules intact.
RUNNER="${STAGE}/app/repo/spider-runner"
if [ -d "${RUNNER}" ]; then
  rm -rf "${RUNNER}/android"
  rm -f "${RUNNER}/Dockerfile" "${RUNNER}/docker-compose.yml"
  rm -f "${RUNNER}/app/android_bridge.py" "${RUNNER}/app/android_pool.py"
  rm -f "${RUNNER}/app/pool.py" "${RUNNER}/app/server.py"
fi
rm -rf "${STAGE}/app/repo/proxy/assets/catvod" \
       "${STAGE}/app/repo/proxy/assets/guard"
# 红果模块已移除（修 bug「红果模块很卡」）：引擎与 resolver 资产不进包，
# 源码树保留仅供回退对照，staging 一律删除。
rm -rf "${STAGE}/app/repo/proxy/assets/hongguo" \
       "${STAGE}/app/repo/proxy/assets/hongguo-resolver"

# 维护者个人本地配置（含网盘账号）不进任何分发包。
LOCAL_CFG="local.json"
rm -f "${STAGE}/app/repo/proxy/"*"${LOCAL_CFG}"

# 清洗【分发包内】CHANGELOG：去除维护者私源名、内置 jar 路径、限制级能力描述。
# 仅改暂存副本，源码 CHANGELOG.md 保留完整开发记录。
if [ -f "${STAGE}/app/repo/tools/sanitize_changelog.py" ]; then
  "${PYTHON:-python3}" "${STAGE}/app/repo/tools/sanitize_changelog.py" \
    "${STAGE}/app/repo/CHANGELOG.md"
fi

# 公开构建：从暂存副本移除可选特性（非标准源适配 / 扩展分类）。
# 全功能源码树里有构建剥离器时执行剥离；若工作树本身已是公开树
# （剥离器已不存在），则内容本就干净，直接跳过。
if [ "${PUBLIC}" -eq 1 ] && [ -f "${STAGE}/app/repo/tools/public_strip.py" ]; then
  PY3="${PYTHON:-python3}"
  "${PY3}" "${STAGE}/app/repo/tools/public_strip.py" "${STAGE}/app/repo"
  # 构建工具不进包；剥空的 assets 目录也清掉
  rm -rf "${STAGE}/app/repo/tools"
  rmdir "${STAGE}/app/repo/proxy/assets" 2>/dev/null || true
fi

# 构建戳：让运行中的包能在管理页自报身份（所有构建同为 v0.2.39 时，
# 否则用户无法区分新旧包，也就无法确认一次升级到底生没生效）。
BUILD_SHA="$(cd "${REPO_ROOT}" && git rev-parse --short HEAD 2>/dev/null || echo nogit)"
if [ -n "${SOURCE_DATE_EPOCH:-}" ]; then
  BUILD_TIME="$(date -u -d "@${SOURCE_DATE_EPOCH}" '+%Y-%m-%d %H:%M' 2>/dev/null || date -u '+%Y-%m-%d %H:%M')"
else
  BUILD_TIME="$(date '+%Y-%m-%d %H:%M')"
fi
BUILD_DIRTY="$(cd "${REPO_ROOT}" && git status --porcelain 2>/dev/null | head -1 | grep -q . && echo True || echo False)"
printf '"""构建期生成：管理页自报构建身份用（勿手改）。"""\nBUILD_TIME = %s\nBUILD_SHA = %s\nBUILD_DIRTY = %s\nBUILD_LABEL = f"v%s {BUILD_TIME} {BUILD_SHA}"\n' \
  "'${BUILD_TIME}'" "'${BUILD_SHA}'" "${BUILD_DIRTY}" "${VERSION}" \
  > "${STAGE}/app/repo/proxy/build_info.py"
echo "[fpk] 构建戳: ${VERSION} ${BUILD_TIME} ${BUILD_SHA} dirty=${BUILD_DIRTY}"

MANIFEST_VER="$(echo "${VERSION}" | sed -E 's/([0-9]+\.[0-9]+\.[0-9]+).*/\1/')"
sed "s/@VERSION@/${MANIFEST_VER}/" "${FPK_DIR}/manifest.in" > "${STAGE}/manifest"
cp "${FPK_DIR}/ICON.PNG" "${FPK_DIR}/ICON_256.PNG" "${FPK_DIR}/ICON_128.PNG" "${STAGE}/" 2>/dev/null || true
cp -a --no-preserve=ownership "${FPK_DIR}/app/ui/." "${STAGE}/app/ui/"
cp -a --no-preserve=ownership "${FPK_DIR}/cmd" "${STAGE}/cmd"
cp -a --no-preserve=ownership "${FPK_DIR}/config" "${STAGE}/config"
# 安装向导（安装时展示免责声明，需用户同意）
if [ -d "${FPK_DIR}/wizard" ]; then
  mkdir -p "${STAGE}/wizard"
  cp -a --no-preserve=ownership "${FPK_DIR}/wizard/." "${STAGE}/wizard/"
fi
chmod +x "${STAGE}"/cmd/*

echo "[fpk] 组装完成: ${STAGE} (version=${VERSION})"
[ "${STAGE_ONLY}" -eq 1 ] && exit 0

if [ "${USE_PY_FPK}" -eq 1 ]; then
  mkdir -p "${OUT_DIR}"
  FINAL="${OUT_DIR}/fnstream-${VERSION}$([ "${PUBLIC}" -eq 1 ] && echo '-public' || true).fpk"
  FNSTREAM_ALLOW_DIRTY="${ALLOW_DIRTY}" "${PYTHON:-python3}" "${PY_FPKPACK}" --stage "${STAGE}" --out "${FINAL}" --verify
  ( cd "$(dirname "${FINAL}")" && sha256sum "$(basename "${FINAL}")" > "$(basename "${FINAL}").sha256" )
  echo "[fpk] Python fallback 打包完成: ${FINAL}"
  exit 0
fi

if [ -z "${FNPACK_BIN}" ]; then
  if command -v fnpack >/dev/null 2>&1; then FNPACK_BIN="$(command -v fnpack)"; else
    case "$(uname -m)" in x86_64) A=amd64;; aarch64|arm64) A=arm64;; *) echo "不支持的架构" >&2; exit 1;; esac
    FNPACK_BIN="${REPO_ROOT}/.tools/fnpack"; mkdir -p "$(dirname "${FNPACK_BIN}")"
    [ -x "${FNPACK_BIN}" ] || curl -fsSL -o "${FNPACK_BIN}" "https://static2.fnnas.com/fnpack/fnpack-1.2.3-linux-${A}"
    chmod +x "${FNPACK_BIN}"
  fi
fi

# fnpack 校验：期望值见 packaging/fpk/fnpack.sha256（amd64 实测值）。
# 无论二进制是外部传入（--fnpack / CI 下载）还是本脚本现下载的，都在
# 使用前比对；不一致直接失败。校验按本机架构决定：x86_64 跑的就是
# amd64 二进制，必校验；arm64 暂无已核验的期望值，仅告警跳过（不静默
# 放行 amd64——x86_64 上永远走校验分支）。
FNPACK_SHA_FILE="${FPK_DIR}/fnpack.sha256"
case "$(uname -m)" in
  x86_64)
    if [ -f "${FNPACK_SHA_FILE}" ]; then
      _EXPECTED_SHA="$(awk '{print $1}' "${FNPACK_SHA_FILE}")"
      _ACTUAL_SHA="$(sha256sum "${FNPACK_BIN}" | awk '{print $1}')"
      [ "${_ACTUAL_SHA}" = "${_EXPECTED_SHA}" ] || { echo "ERROR: fnpack sha256 不一致: 实际 ${_ACTUAL_SHA}，期望 ${_EXPECTED_SHA}（见 ${FNPACK_SHA_FILE}）" >&2; exit 1; }
      echo "[fpk] fnpack sha256 OK: ${_ACTUAL_SHA}"
    else
      echo "[fpk] WARN: 缺期望值文件 ${FNPACK_SHA_FILE}，跳过 fnpack 校验" >&2
    fi
    ;;
  *)
    echo "[fpk] WARN: 非 x86_64 架构（$(uname -m)），暂无期望 sha256，跳过 fnpack 校验" >&2
    ;;
esac

WORK="$(mktemp -d)"; trap 'rm -rf "${WORK}"' EXIT
( cd "${WORK}" && "${FNPACK_BIN}" build --directory "${STAGE}" )
BUILT="$(find "${WORK}" "${STAGE}" -maxdepth 2 -name '*.fpk' -print -quit 2>/dev/null || true)"
[ -n "${BUILT}" ] || { echo "ERROR: fnpack 未产出 .fpk" >&2; exit 1; }
mkdir -p "${OUT_DIR}"
SUFFIX=""; [ "${PUBLIC}" -eq 1 ] && SUFFIX="-public"
FINAL="${OUT_DIR}/fnstream-${VERSION}${SUFFIX}.fpk"
mv "${BUILT}" "${FINAL}"
( cd "$(dirname "${FINAL}")" && sha256sum "$(basename "${FINAL}")" > "$(basename "${FINAL}").sha256" )
echo "[fpk] 打包完成: ${FINAL}"
