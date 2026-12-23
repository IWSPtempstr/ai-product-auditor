# AI Product Auditor Platform

[![CI](https://github.com/IWSPtempstr/ai-product-auditor/actions/workflows/ci.yml/badge.svg)](https://github.com/IWSPtempstr/ai-product-auditor/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.136-009688?logo=fastapi&logoColor=white)
![Vue 3](https://img.shields.io/badge/Vue-3%20%2B%20TypeScript-4FC08D?logo=vuedotjs&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue)

面向电商商品包装、附签与资质证书的多模态合规 AI 审核与 Agent 运行时平台：FastAPI 异步后端负责安全入库、并发调度、可观测追踪与门禁发布治理，Vue 3 控制台提供证据框定位、SSE 队列监控与版本治理视图。支持 **`local` 单机零依赖（SQLite WAL）** 与 **`distributed` 分布式生产（PostgreSQL 16 + RabbitMQ 3.13 + Redis 7 + MinIO）** 双模式部署。仓库内置自包含原创规则引擎与 Pillow 动态合成演示数据集，克隆后无需任何外部数据或 API Key 即可端到端运行。

## 核心工程设计亮点

- **可控 Agent Runtime 与四重护栏（`service/runtime/`）**：手写极简确定性状态机 `AgentRuntime` 与 `ToolRegistry`，基于单任务隔离工作记忆 `RunContext` 与四重 `ExecutionPolicy`（步数 / VLM 调用次数 / Token 预算 / 超时上限）驱动执行，统一产出 `RuntimeEvent` 轨迹，拒绝失控多轮自由聊天。
- **单事务原子落库与 CAS 状态机（`service/db.py`、`service/worker.py`）**：基于 SQLite WAL 构建异步并发 Worker 池；`queued → running / cancelled / completed` 全部通过数据库 CAS 原子条件更新消除竞态；任务终态与 `audit_traces` 在同一 `BEGIN IMMEDIATE` 事务中原子提交（失败整体回滚），并支持同键并发 Single-Flight 合并与服务重启僵尸任务持久恢复。
- **流式安全入库与实时 SSE（`service/intake.py`、`service/api/batches.py`）**：单图/ZIP 上传按 chunk 共享流式总字节预算（防 OOM 与 ZipSlip / 符号链接 / 伪造魔数），失败零残留；SSE 实时流通过 `try/finally` 确保客户端中途强断后订阅数归零。
- **三值语义隔离与网关熔断韧性（`service/observability.py`）**：严格区分 `execution_status=error`（`label=null`）与业务三值 `pass / reject / ambiguous`；内置 `X-Request-ID` 脱敏 JSON 日志、Prometheus `/api/v1/metrics` 指标端点、以及 VLM `429/5xx` 指数退避与 `CircuitBreaker` 熔断器（客户端 `400/401` 快速失败不盲目重试）。
- **门禁驱动评估与热切换回滚（`service/governance.py`、`scripts/eval_harness.py`）**：结论/证据双插件独立评估，通过进程内共享门闩协调新批次入队与候选引擎切换，未过保护集门禁返回 `409`；配套声明式 `Eval Harness` 回归门禁 CLI 直接接入 GitHub Actions CI。
- **多模态 PP-OCRv4 + 模型协同架构（可选，默认关闭）**：内置保守高置信 OCR Fast Path（仅覆盖原创 3 条纯文本规则，低置信 / 缺字段 / 置信冲突 / OCR 不可用时带 `fallback_reason` 自动降级）与文本证据 `bbox` Grounding 精修；两开关默认关闭，安装可选 `requirements-ocr.txt` 后通过 `AUDIT_OCR_*` 开启（见下方消融参考与配置说明）。

## 界面

![工作台](docs/figures/ui-workbench.png)

![审核队列](docs/figures/ui-queue.png)

![版本治理](docs/figures/ui-governance.png)

## 快速开始

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-service.txt

# 运行测试与静态检查（干净克隆需显式指定 standalone 模式与引擎后端）
python -m ruff check service scripts tests
AUDIT_ENGINE_BACKEND=standalone AUDIT_MODE=standalone python -m pytest -q tests/service

# 启动服务（默认 standalone 后端，自动生成演示数据集）
AUDIT_ENGINE_BACKEND=standalone AUDIT_MODE=standalone python -m service.main
# 或直接执行：make run
# 浏览器打开 http://127.0.0.1:8080
```

可选启用本地 PP-OCRv4 Fast Path 与 OCR Grounding 精修（默认关闭，未安装时自动降级，不会阻塞默认 CI）：

```bash
pip install -r requirements-ocr.txt
# 然后在 .env 中设置 AUDIT_OCR_FAST_PATH=true 与/或 AUDIT_OCR_GROUNDING=true
```

`rapidocr-onnxruntime` 仅在首次真实识别时惰性导入；未安装或识别失败时，Fast Path 会记录 `ocr_unavailable` / `ocr_error` 等 `fallback_reason` 并安全回退到模型抽取慢路径，Grounding 则保留原始证据框。

前端单独开发：

```bash
cd frontend
npm ci
npm run dev   # 开发服务器，/api/v1 代理到 127.0.0.1:8080
npm run build # 产物输出到 frontend/dist，由后端静态托管
```

Docker：

```bash
docker build -t ai-product-auditor:local .
docker compose up -d
```

## 演示流程

1. 打开控制台，点击「创建演示批次」，系统克隆内置数据集并派发 16 个审核任务。
2. 在队列中查看每个任务的结论、适用性、证据与运行时事件。
3. 在评估面板运行 `conclusion` 与 `evidence` 插件，得到准确率与证据完整率。
4. 提交一条教师反馈，生成候选版本；候选版本只有在门禁通过后才会被激活。
5. 激活后可一键回滚到基线版本，回滚前后探针标签必须一致。

## 双模式部署：单机零依赖 vs 分布式生产

公开版同时支持两种运行形态，默认仍是零外部依赖的 `local` 模式：

| 模式 | 中间件依赖 | 启动方式 | 适用场景 |
| --- | --- | --- | --- |
| `local`（默认） | 无，SQLite WAL + 本地文件存储 | `pip install -r requirements-service.txt && python -m service.main` 或 `docker compose up -d` | 本地演示、开发、无依赖回归 |
| `distributed` | PostgreSQL 16 + RabbitMQ 3.13 + Redis 7 + MinIO | `pip install -r requirements-distributed.txt` 后设置 `AUDIT_BACKEND=distributed` 并执行 `python -m service.bootstrap_release`，或 `make prod-up`（需 `docker-compose.prod.yml` 与 `.env.prod.example` 中的显式凭据） | 多 API 副本、独立 Worker 副本、Outbox Relay、跨进程 SSE 与版本治理 |

```mermaid
flowchart LR
  UI[Vue 3 Console] -->|REST / SSE| API[API Replicas]
  API --> PG[(PostgreSQL Authority)]
  API --> MQ[(RabbitMQ Outbox/Retry/DLQ)]
  API --> RD[(Redis Coordination/SSE Wakeup/Cache)]
  API --> S3[(MinIO Materials/Artifacts)]
  Relay[Outbox Relay] --> PG
  Relay --> MQ
  MQ --> Worker[Worker Replicas]
  Worker --> PG
  Worker --> RD
  Worker --> S3
  Worker --> Engine[Standalone Rules Engine]
```

分布式模式的关键不变量：PostgreSQL 是任务、租约、重试、版本指针与发布事件的唯一权威；RabbitMQ 只做至少一次投递，重复/旧代次消息由数据库 Fencing 与代次校验安全 ACK 丢弃；Outbox 与业务事务同一提交，Relay 发布确认后再 CAS 标记；Redis 仅承载协调、熔断/Single-Flight、SSE 唤醒与可丢弃缓存，故障时降级到 PostgreSQL 校正；MinIO 存放不可变材料与制品，API 与 Worker 不共享本地 intake 卷；分布式版本激活/回滚必须经过 Redis 发布锁与 PostgreSQL 指针 CAS，Worker 心跳与任务执行前校验 `release_pointer` 的 SHA256。

管理面与优先级：`distributed` 模式下 `AUDIT_ADMIN_TOKEN` 默认 fail-closed（未配置返回 `503`），保护 `/api/v1/ops/dlq`、`/api/v1/ops/outbox`、`POST /api/v1/ops/outbox/{event_id}/requeue`、`POST /api/v1/jobs/{job_id}/retry` 及版本激活/回滚接口；建单接口支持 `priority`（0–10 严格整数）。首次启动由 `bootstrap-release` 服务执行 `python -m service.bootstrap_release` 显式初始化版本指针。

端到端验证：

```bash
make prod-smoke          # 隔离 Compose 项目与隔离卷，启动真实全栈并清理
AUDIT_ENGINE_BACKEND=standalone AUDIT_MODE=standalone python -m pytest -q tests/service/
```

`docker-compose.prod.yml` 中的 PostgreSQL、RabbitMQ、Redis、MinIO 均使用命名持久卷与内部网络；RabbitMQ 管理台与 MinIO Console 只绑定 `127.0.0.1`；API 与 Worker 均为非 root 运行，Worker 材料缓存为每副本独立的临时/匿名卷，不共享 intake 目录。MinIO 默认镜像为 `minio/minio:RELEASE.2025-04-22T22-12-26Z`（支持 `MINIO_IMAGE` 覆盖）；`scripts/distributed_smoke.sh` 在官方镜像不可拉取时使用 `bitnamilegacy/minio:latest` 执行真实 MinIO 烟测。

## 架构

```mermaid
flowchart LR
  UI[Vue 3 Console] -->|REST / SSE| API[FastAPI Routers]
  API --> Worker[Worker Manager]
  Worker --> Engine[Standalone Rules Engine]
  Engine --> FS[(Task / Material Files)]
  Engine --> DB[(SQLite WAL)]
  API --> Gov[Evaluation & Release Governance]
  Gov --> Engine
  Gov --> DB
  Harness[Eval Harness] --> Engine
```

| 层 | 位置 | 说明 |
| --- | --- | --- |
| HTTP | `service/api/` | 批次、任务、材料（含 PDF 渲染 PNG）、评估、发布与 `/api/v1/ops/*` 管理路由 |
| 存储与入库 | `service/db.py`、`service/intake.py` | SQLite WAL 单事务状态机、流式上传预算与 ZIP 安全解包 |
| 调度 | `service/worker.py` | 本地异步并发池、CAS 竞态防护、重试、取消与僵尸恢复 |
| 分布式后端 | `service/backends/` | PostgreSQL 仓储、MinIO 存储/缓存、RabbitMQ 拓扑与 Relay、Redis SSE/熔断/锁/Single-Flight、`JobCommandService` |
| 独立进程角色 | `service/worker_main.py`、`service/outbox_main.py`、`service/bootstrap_release.py` | 分布式 Worker 消费器、Outbox Relay 发布器、版本指针显式初始化 |
| 引擎 | `service/standalone_kernel.py` | 原创规则、Pillow 数据集、评估与释放治理 |
| 运行时 | `service/runtime/` | 工具注册、四重预算守卫、事件与中止语义 |
| 治理 | `service/governance.py` | 评估插件、候选版本、门禁与回滚 |
| 可观测 | `service/observability.py` | JSON 日志脱敏、Prometheus `/api/v1/metrics`、熔断 |
| 烟测与门禁 | `scripts/distributed_smoke.sh`、`scripts/eval_harness.py` | 隔离全栈分布式烟测与声明式回归门禁 |
| 控制台 | `frontend/` | Vue 3 + TypeScript + Vite |

## 验证与 CI 状态

最近一次绿色全量 GitHub Actions CI：Run [`51363737834`](https://github.com/IWSPtempstr/ai-product-auditor/actions/runs/51363737834)（全部 `success`）。

| 检查项 | 真实结果 |
| --- | --- |
| `backend-and-harness`（零分布式依赖） | ✅ `success`（23s）：`ruff check`、`pytest`、`eval_harness.py --mode standalone` |
| `distributed`（完整分布式全栈） | ✅ `success`（1m30s）：`ruff check`、含驱动 `pytest`、`bash scripts/distributed_smoke.sh` |
| `frontend-build` | ✅ `success`（19s）：`npm ci && npm run build`（`vue-tsc` + Vite） |
| 公开仓导出校验（93 files） | `pytest 239 passed, 2 skipped`（跳过项为源仓导出器用例）；`eval_harness.py --mode standalone` 四项门禁 PASS |
| 分布式全栈烟测 | `public_distributed_smoke_ok`：`bootstrap-release`、16 任务建单/评估/材料校验、MinIO 对象 SHA256 一致（烟测覆盖 `bitnamilegacy/minio:latest`） |

## 评测门禁

```bash
python scripts/eval_harness.py --mode standalone
```

报告写入 `local-runs/evals/eval-standalone.json`，包含准确率、协议合规率、执行错误率、P50/P95 延迟、逐任务用例与门禁结果。默认门禁要求准确率与协议合规率均为 `1.0`、执行错误率为 `0`；可用 `--policy`、`--min-accuracy`、`--max-p95-ms` 等参数覆盖。

## 跨模型多模态架构消融参考

在同上下文多模态合规基准（64 个四级难度审核单元）上，将本平台 **Neuro-Symbolic + PP-OCRv4 协同 AgentRuntime** 与单 Prompt 端到端 Pure-VLM 进行了四模型跨基座对照：

| 基座模型 | Pure-VLM 准确率 | 架构方案准确率（差值） | 质量分 `Q` | 总 Token 变化（vs Pure） | 证据可验证率（NFKC + IoU≥0.5） |
|---|---:|---:|---:|---:|---:|
| **`gpt-6-luna`** | 95.31%（61/64） | **100.00%（64/64，+4.69 pp）** | **1.0000** | **−31.2%** | 17.06%（vs 0%） |
| **`google/gemini-3.8-flash`** | 93.75%（60/64） | **98.44%（63/64，+4.69 pp）** | **0.9833** | **−28.3%** | **36.65%**（vs 0%） |
| **`deepseek/deepseek-v4-flash-vision-exp`** | 90.63%（58/64） | **96.88%（62/64，+6.25 pp）** | 0.9666 | 耗时比无 OCR 降 **44.1%** | 35.60%（vs 0%） |
| **`stealth/crux-alpha:free`** | 84.38%（54/64） | **87.50%（56/64，+3.12 pp）** | 0.8663 | **−26.1%** | **48.76% → 50.41%**（vs 0%） |

> 注：上述 64 题跨模型消融基于私有离线评测环境执行，属于私有评测口径，仅用于展示架构在不同视觉基座下的泛化表现；本公开仓库不包含该私有评测数据集，也不随仓库分发消融参考数据。公开仓库只包含自包含的原创 3 规则引擎、Pillow 动态合成样例、可选本地 PP-OCRv4 接线（默认关闭）与独立门禁测试。

## 配置

复制 `.env.example` 为 `.env` 并按需修改。所有配置项都有安全的默认值；不配置任何密钥也能以 standalone 模式完整运行。

- `AUDIT_OCR_FAST_PATH` / `AUDIT_OCR_GROUNDING`（默认 `false`）与 `AUDIT_OCR_MIN_CONFIDENCE` / `AUDIT_OCR_FAST_MIN_CONFIDENCE`：控制本地 PP-OCRv4 Fast Path 与证据框精修，未安装 `requirements-ocr.txt` 时自动降级。
- `AUDIT_LIVE_MAX_RETRIES`、`AUDIT_BACKOFF_BASE_SECONDS`、`AUDIT_BACKOFF_MAX_SECONDS`、`AUDIT_CIRCUIT_FAILURE_THRESHOLD`、`AUDIT_CIRCUIT_COOLDOWN_SECONDS`：控制模型抽取工具路径的有界指数退避与 `CircuitBreaker` 熔断 / 半开恢复。
- 四重运行护栏（步数 / VLM 调用次数 / Token 预算 / 超时上限）由 `service/runtime/` 的 `ExecutionPolicy` 在每次工具调用前后强制检查，超出即记录 `guardrail_tripped` 并安全中止。

## 原创与数据声明

本仓库内的规则、文案、代码与演示数据均为原创。演示图片由 Pillow 在首次运行时动态合成，不包含任何真实商品、个人信息或第三方数据集。本仓库不包含任何私有参考内核、线上凭据或历史运行产物。

## License

[MIT](LICENSE)
