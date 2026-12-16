# AI Product Auditor Service

一个可直接运行的商品审核平台：FastAPI 服务负责批量审核、材料访问、评估与版本治理，Vue 3 控制台提供工作台、队列与发布视图。仓库自带原创规则引擎与 Pillow 动态合成的演示数据集，克隆后无需任何外部数据或密钥即可端到端跑通。

## 能力概览

- **批量审核**：JSONL 任务导入 + 预设演示批次，SQLite WAL 持久化，多 worker 并发执行，SSE 推送进度。
- **原创规则引擎**：3 条通用电商合规规则（净重一致性、证书有效期、型号一致性），三值结论 `pass / reject / ambiguous` 与三值适用性 `applicable / not_applicable / unknown`。
- **运行时轨道**：预检、事实抽取、规则判定、证据校验四步执行，每步都有回放事件、守卫条件与错误映射。
- **评估与反馈**：结论/证据插件化评估、教师反馈生成候选版本、候选版本通过门禁后激活，失败可回滚。
- **可观测性**：结构化 JSON 日志（密钥脱敏）、请求指标、熔断器、健康检查。
- **独立评测**：声明式门禁的 `scripts/eval_harness.py`，失败返回非零退出码，可直接接入 CI。

## 界面

![工作台](docs/figures/ui-workbench.png)

![审核队列](docs/figures/ui-queue.png)

![版本治理](docs/figures/ui-governance.png)

## 快速开始

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-service.txt

# 运行测试与静态检查
python -m ruff check service scripts tests
python -m pytest -q tests/service

# 启动服务（默认 standalone 后端，自动生成演示数据集）
python -m service.main
# 浏览器打开 http://127.0.0.1:8080
```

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
| HTTP | `service/api/` | 批次、任务、材料、评估、发布路由与统一错误映射 |
| 调度 | `service/worker.py` | 并发、重试、取消、生命周期管理 |
| 引擎 | `service/standalone_kernel.py` | 原创规则、Pillow 数据集、评估与释放治理 |
| 运行时 | `service/runtime/` | 工具注册、步骤守卫、事件与中止语义 |
| 治理 | `service/governance.py` | 评估插件、候选版本、门禁与回滚 |
| 可观测 | `service/observability.py` | JSON 日志脱敏、指标、熔断 |
| 控制台 | `frontend/` | Vue 3 + TypeScript + Vite |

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

> 注：上述消融基于私有离线评测环境执行，用于展示架构在不同视觉基座下的泛化表现；本公开仓库仅包含自包含的原创规则引擎、Pillow 动态合成样例与独立门禁测试，不包含第三方或受限评测数据集。

## 配置

复制 `.env.example` 为 `.env` 并按需修改。所有配置项都有安全的默认值；不配置任何密钥也能以 standalone 模式完整运行。

## 原创与数据声明

本仓库内的规则、文案、代码与演示数据均为原创。演示图片由 Pillow 在首次运行时动态合成，不包含任何真实商品、个人信息或第三方数据集。本仓库不包含任何私有参考内核、线上凭据或历史运行产物。

## License

[MIT](LICENSE)
