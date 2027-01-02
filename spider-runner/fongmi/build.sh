#!/usr/bin/env bash
# 构建飞牛蜘蛛 jar（classes.dex）：javac 对 compile-only stub 编译，
# d8 转 dex，jar 只含 FnStream 类（宿主提供 Spider 基类）。
# 用法：JDK_HOME=... ANDROID_SDK=... bash build.sh
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "${HERE}/../.." && pwd)"
JDK="${JDK_HOME:-${HOME}/workspace/tools/jdk-21.0.13.1+2}"
SDK="${ANDROID_SDK:-${HOME}/workspace/tools/android-sdk}"
ANDROID_JAR="$(ls "${SDK}"/platforms/android-*/android.jar | sort -V | tail -1)"
D8="$(ls "${SDK}"/build-tools/*/d8 | sort -V | tail -1)"
OUT="${REPO}/proxy/assets/fongmi/fnstream-spider.jar"
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT
"${JDK}/bin/javac" -encoding UTF-8 -source 8 -target 8 \
  -cp "${ANDROID_JAR}" -d "${WORK}/classes" \
  "${HERE}/stubs/com/github/catvod/crawler/Spider.java" \
  "${HERE}/src/com/github/catvod/spider/FnStream.java"
mkdir -p "${WORK}/dex" "$(dirname "${OUT}")"
PATH="${JDK}/bin:${PATH}" "${D8}" --release --output "${WORK}/dex" \
  "${WORK}/classes/com/github/catvod/spider/FnStream.class"
(cd "${WORK}/dex" && zip -q -X "${OUT}" classes.dex)
echo "built ${OUT}"
md5sum "${OUT}" 2>/dev/null || md5 "${OUT}"
