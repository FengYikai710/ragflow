#!/usr/bin/env bash
# TAPD 需求/缺陷一键导出（tools/tapd-export/tapd_export.py 的包装器）。
#
# 用法：
#   1) 编辑下方「Config」区，填好 WORKSPACE_ID / API_USER / API_PASSWORD
#   2) ./export.sh
#
# 所有变量均可用同名环境变量临时覆盖（优先级：环境变量 > 脚本内默认值），
# 不改文件就能换行为，例如：
#   TYPES=bug ./export.sh              # 只导缺陷
#   DRY_RUN=1 ./export.sh              # 先预览数量，不写文件
#   SINCE=2026-11-01 ./export.sh       # 只导 11 月以来有变动的条目
#   FORCE=1 ./export.sh                # 全量重新导出（刷新评论用）
#
# 布尔开关：1 开 / 0 或留空 关。
# TAPD API 账号在 TAPD 后台「安全设置 -> API 账号」里开通。

set -euo pipefail

# ========== Config (edit for your environment) ==========

# TAPD 工作空间 ID（必填）
WORKSPACE_ID="${WORKSPACE_ID:-${TAPD_WORKSPACE_ID:-}}"

# TAPD API 账号（必填）
API_USER="${API_USER:-${TAPD_API_USER:-}}"
API_PASSWORD="${API_PASSWORD:-${TAPD_API_PASSWORD:-}}"

# 本地输出目录（相对路径按执行时所在目录解析）
OUTPUT_DIR="${OUTPUT_DIR:-./tapd_docs}"

# 导出类型：bug / story / bug,story
TYPES="${TYPES:-bug,story}"

# 每种类型最多导出的条数（0 = 不限；先试跑预览时用）
LIMIT="${LIMIT:-0}"

# 时间过滤：只导「最后修改时间」在范围内的条目（北京时间，
# YYYY-MM-DD 或 YYYY-MM-DD HH:MM:SS），留空不过滤
SINCE="${SINCE:-}"
UNTIL="${UNTIL:-}"

# 状态过滤（逗号分隔），留空不过滤
STATUS="${STATUS:-}"
EXCLUDE_STATUS="${EXCLUDE_STATUS:-}"

# 人员过滤（逗号分隔；OWNER 匹配 TAPD 多人协作字段），留空不过滤
OWNER="${OWNER:-}"
REPORTER="${REPORTER:-}"

# ---- 布尔开关：1 开，0/留空 关 ----
NO_COMMENTS="${NO_COMMENTS:-0}"  # 1 = 不拉评论（大幅提速）
NO_IMAGES="${NO_IMAGES:-0}"      # 1 = 不下载内嵌图片
FORCE="${FORCE:-0}"              # 1 = 无视增量，全部重新导出
PRUNE="${PRUNE:-0}"              # 1 = 删掉工作空间中已不存在条目的本地文件
DRY_RUN="${DRY_RUN:-0}"          # 1 = 只预览数量，不写文件
QUIET="${QUIET:-0}"              # 1 = 只输出警告和错误

# 请求节流与超时
THROTTLE="${THROTTLE:-0.1}"      # 相邻两次 TAPD API 请求最小间隔（秒），防限流
TIMEOUT="${TIMEOUT:-60}"         # 单请求超时（秒）
IMAGE_WORKERS="${IMAGE_WORKERS:-4}"  # 图片并发下载线程数（图片走签名 CDN 链接，不吃 API 配额）

# Python 解释器（留空自动探测：项目 .venv -> python3）
PYTHON_BIN="${PYTHON_BIN:-}"

# ========== Nothing to edit below ==========

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY_SCRIPT="$SCRIPT_DIR/tapd_export.py"

if [ ! -f "$PY_SCRIPT" ]; then
    echo "错误：找不到 $PY_SCRIPT" >&2
    exit 1
fi

if [ -z "$WORKSPACE_ID" ] || [ -z "$API_USER" ] || [ -z "$API_PASSWORD" ]; then
    echo "错误：请先在 $0 顶部的 Config 区配置 WORKSPACE_ID / API_USER / API_PASSWORD" >&2
    exit 1
fi

# 凭证经环境变量传给 python（不出现在命令行参数里，避免被 ps 看到）
export TAPD_WORKSPACE_ID="$WORKSPACE_ID"
export TAPD_API_USER="$API_USER"
export TAPD_API_PASSWORD="$API_PASSWORD"

if [ -z "$PYTHON_BIN" ]; then
    for candidate in "$(cd "$SCRIPT_DIR/../.." && pwd)/.venv/bin/python" python3; do
        if command -v "$candidate" >/dev/null 2>&1; then
            PYTHON_BIN="$candidate"
            break
        fi
    done
fi
if [ -z "$PYTHON_BIN" ]; then
    echo "错误：找不到可用的 python，请在 Config 区设置 PYTHON_BIN" >&2
    exit 1
fi
if ! "$PYTHON_BIN" -c "import requests" >/dev/null 2>&1; then
    echo "错误：$PYTHON_BIN 缺少 requests 依赖，请执行：" >&2
    echo "  $PYTHON_BIN -m pip install -r $SCRIPT_DIR/requirements.txt" >&2
    exit 1
fi

# 组装参数（空值不传，凭证已走环境变量）
ARGS=()
[ -n "$OUTPUT_DIR" ]     && ARGS+=(--output-dir "$OUTPUT_DIR")
[ -n "$TYPES" ]          && ARGS+=(--types "$TYPES")
if [ -n "$LIMIT" ] && [ "$LIMIT" != "0" ]; then
    ARGS+=(--limit "$LIMIT")
fi
[ -n "$SINCE" ]          && ARGS+=(--since "$SINCE")
[ -n "$UNTIL" ]          && ARGS+=(--until "$UNTIL")
[ -n "$STATUS" ]         && ARGS+=(--status "$STATUS")
[ -n "$EXCLUDE_STATUS" ] && ARGS+=(--exclude-status "$EXCLUDE_STATUS")
[ -n "$OWNER" ]          && ARGS+=(--owner "$OWNER")
[ -n "$REPORTER" ]       && ARGS+=(--reporter "$REPORTER")
[ -n "$THROTTLE" ]       && ARGS+=(--throttle "$THROTTLE")
[ -n "$TIMEOUT" ]        && ARGS+=(--timeout "$TIMEOUT")
if [ -n "$IMAGE_WORKERS" ] && [ "$IMAGE_WORKERS" != "1" ]; then
    ARGS+=(--image-workers "$IMAGE_WORKERS")
fi

on() { [ "$1" = "1" ] || [ "$1" = "true" ] || [ "$1" = "yes" ]; }
on "$NO_COMMENTS" && ARGS+=(--no-comments)
on "$NO_IMAGES"   && ARGS+=(--no-images)
on "$FORCE"       && ARGS+=(--force)
on "$PRUNE"       && ARGS+=(--prune)
on "$DRY_RUN"     && ARGS+=(--dry-run)
on "$QUIET"       && ARGS+=(--quiet)

echo "==> $PYTHON_BIN $PY_SCRIPT ${ARGS[*]}"
exec "$PYTHON_BIN" "$PY_SCRIPT" ${ARGS[@]+"${ARGS[@]}"}
