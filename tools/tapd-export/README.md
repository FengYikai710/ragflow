# TAPD 需求/缺陷导出工具

从 TAPD 工作空间把**需求（story）和缺陷（bug）**拉取到本地指定文件夹，导出为 Markdown 文件（含评论、内嵌图片）。

实现参考 `common/data_source/tapd_connector.py`：接口地址、分页方式（每页 200 条）、评论 `entry_type`（`bug|bug_remark` / `story|story_remark`）、HTML→Markdown 转换均与其保持一致；区别在于本脚本不依赖 RAGFlow 工程代码，写入本地文件而非知识库索引。

## 输出结构

```
<output_dir>/
├── bugs/                         <缺陷ID>_<标题>.md
├── stories/                      <需求ID>_<名称>.md
├── images/                       描述/评论里的 TAPD 内嵌图片（自动下载）
└── .tapd_export_manifest.json    增量导出状态（记录每条的 modified）
```

每个 Markdown 文件包含字段表和描述、评论。缺陷的字段表含：状态、严重程度、缺陷类型、优先级、负责人、模块、迭代、报告人、解决结果、**发现版本（version_report）**、修复版本（version_fix）、创建/修改时间；需求为通用字段（无版本族字段）。

## 依赖

```bash
pip install -r tools/tapd-export/requirements.txt   # 仅需 requests
```

## 使用

### 一键运行（推荐）：export.sh

直接编辑 `export.sh` 顶部的 Config 区填好变量，然后执行：

```bash
./tools/tapd-export/export.sh
```

Config 区可配置：`WORKSPACE_ID`、`API_USER`、`API_PASSWORD`（凭证）、`OUTPUT_DIR`、`TYPES`、`LIMIT`、`SINCE`/`UNTIL`、`STATUS`/`EXCLUDE_STATUS`、`OWNER`/`REPORTER`、布尔开关（`NO_COMMENTS`/`NO_IMAGES`/`FORCE`/`PRUNE`/`DRY_RUN`/`QUIET`，`1` 开）、`THROTTLE`/`TIMEOUT`、`PYTHON_BIN`。

所有变量都可用同名环境变量临时覆盖（不改文件换行为），布尔开关也接受 `yes`/`true`：

```bash
TYPES=bug DRY_RUN=1 ./tools/tapd-export/export.sh   # 先预览缺陷数量
SINCE=2026-11-01 ./tools/tapd-export/export.sh      # 只导 11 月以来有变动的条目
FORCE=1 ./tools/tapd-export/export.sh               # 全量重新导出（刷新评论）
```

凭证经环境变量传给 python（不出现在命令行参数里，避免被 `ps` 看到）；Python 解释器自动探测（`PYTHON_BIN` > 项目 `.venv` > `python3`），缺少 `requests` 时会给出安装提示。

### 凭证

TAPD API 账号密码（公司后台「安全设置 → API 账号」开通）：

- 命令行：`--api-user` / `--api-password`
- 环境变量：`TAPD_API_USER` / `TAPD_API_PASSWORD` / `TAPD_WORKSPACE_ID`

### 直接调 python 脚本

### 常用示例

```bash
# 全量导出需求和缺陷
TAPD_API_USER=xxx TAPD_API_PASSWORD=yyy \
python tools/tapd-export/tapd_export.py \
    --workspace-id 123456 \
    --output-dir ./tapd_docs

# 只导 2026-11-01 之后有变动的条目（增量常用）
python tools/tapd-export/tapd_export.py \
    --workspace-id 123456 --output-dir ./tapd_docs \
    --since 2026-11-01

# 只导某人负责的未关闭缺陷
python tools/tapd-export/tapd_export.py \
    --workspace-id 123456 --output-dir ./tapd_docs \
    --types bug --owner zhangsan \
    --exclude-status closed,rejected

# 先预览会导出多少条，不写文件
python tools/tapd-export/tapd_export.py \
    --workspace-id 123456 --output-dir ./tapd_docs --dry-run

# 工作空间删了条目后，把本地多余文件也清掉（全量、无过滤条件时生效）
python tools/tapd-export/tapd_export.py \
    --workspace-id 123456 --output-dir ./tapd_docs --prune
```

### 参数一览

| 参数 | 说明 | 默认 |
|------|------|------|
| `--workspace-id` | TAPD 工作空间 ID（必填，可用环境变量） | - |
| `--api-user` / `--api-password` | TAPD API 账号（必填，可用环境变量） | - |
| `--output-dir` | 本地输出文件夹 | `./tapd_export` |
| `--types` | 导出类型，逗号分隔：`bug,story` | `bug,story` |
| `--since` / `--until` | 按「最后修改时间」过滤，**北京时间**，`YYYY-MM-DD[ HH:MM:SS]` | 不过滤 |
| `--status` / `--exclude-status` | 按状态包含/排除（逗号分隔） | 不过滤 |
| `--owner` / `--reporter` | 按负责人/报告人过滤（逗号分隔；owner 支持多人协作格式） | 不过滤 |
| `--no-comments` | 不拉评论（大幅提速） | 拉评论 |
| `--no-images` | 不下载内嵌图片 | 下载到 `images/` |
| `--image-workers` | 图片并发下载线程数（图片走签名 CDN 链接，不占 TAPD API 配额） | `4` |
| `--force` | 无视增量状态，全部重新导出 | 增量 |
| `--limit` | 每种类型最多导出的条数，`0` 不限（预览用） | `0` |
| `--prune` | 全量导出时删除工作空间中已不存在的条目对应的本地文件 | 关 |
| `--dry-run` | 只统计会导出什么，不写任何文件 | 关 |
| `--throttle` | 相邻两次 TAPD 请求最小间隔秒数（防限流） | `0.1` |
| `--timeout` | 单请求超时秒数 | `60` |
| `--quiet` | 只输出警告和错误 | 关 |

## 增量说明

- 首次运行全量导出；再次运行时，**未发生变更**（`modified` 没变且文件还在）的条目自动跳过，只导新增/变更的。
- ⚠️ TAPD 的**新增评论不一定更新条目的 `modified`**，想刷新评论内容请定期带 `--force` 跑一次。
- ⚠️ 切换 `--no-comments` / `--no-images` 后，已导出的条目不会自动重写，同样需要 `--force`。
- 中断（Ctrl+C）时会保存已导出部分的清单，下次接着增量。

## 限流与重试

- 所有请求带节流（默认 0.1s/次）与 3 次重试（网络错误、HTTP 429/5xx 指数退避）。
- 评论、迭代、图片接口失败时**降级继续**（只打 warning，不中断导出）。
- 大工作空间条目多时每条缺陷/需求会额外请求一次评论接口，耗时线性增长；想先快速拿到正文可用 `--no-comments`。
