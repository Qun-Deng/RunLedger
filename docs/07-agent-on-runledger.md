# M4 之后真实应用验证：在 RunLedger 上运行未改核心代码的 `nanobot`

> 实测日期：2026-12-21（UTC `2026-12-21T00:57:17Z`，run tag `356a1414`）  
> Agent：未修改核心代码的官方 **`HKUDS/nanobot` `v0.5.1`**（`nanobot-ai==0.5.1`，仅通过 `providers.custom` 配置指向本地 `runledger-bridge`）  
> 桥接层：[examples/runledger-bridge/](../examples/runledger-bridge/)（`runledger_bridge.py` + `deepseek_adapter.py`）  
> 网关：RunLedger `0.1.0-SNAPSHOT`（Eclipse Temurin JDK 25.0.5.1 / `-XX:+UseZGC` / Spring Boot 4.2.0 / PostgreSQL 16.16）  
> 真实上游 LLM：DeepSeek 官方 API（`https://api.deepseek.com/v1`，请求模型 `deepseek-chat` → 实际路由 `deepseek-flash`）  
> 本报告全部轨迹、Token、费用、对账与 Prometheus 指标均来自本次本机真实一次运行，无估算、无修饰。

---

## 1. 目标与集成架构

M4 交付的 `RunawayAgentDemo` 与 `RunLedgerBenchmark`（见 [docs/06-benchmark-and-demo.md](06-benchmark-and-demo.md)）使用本地 Mock 上游验证了网关不变量与性能基线。为验证 RunLedger 在**真实 Agent 运行时 + 真实外部 LLM** 下的端到端行为，本验证不修改 `nanobot` 核心源码，而是：

1. 将官方 `nanobot v0.5.1` 的 `providers.custom` 指向一个极薄的本地 OpenAI 兼容桥接服务 **`runledger-bridge`**（[examples/runledger-bridge/runledger_bridge.py](../examples/runledger-bridge/runledger_bridge.py)）；
2. 由 `runledger-bridge` 承担 Run 生命周期管理、Run-Scoped Key 隔离（ADR-0009）、确定性 `Idempotency-Key` 推导、流式断连后的同 key Capture 接续回放与逐跳轨迹记录；
3. 在 RunLedger 与 DeepSeek 之间放置一个仅 ~200 行的上游适配/故障注入 sidecar（[examples/runledger-bridge/deepseek_adapter.py](../examples/runledger-bridge/deepseek_adapter.py)），一方面在不破坏 RunLedger Core v1 严格 `openai_chat_v1` 用量契约的前提下规范化 DeepSeek 扩展字段（详见 §8.1），另一方面用于对**真实 DeepSeek 流量**做可复现的 `429` / `409` / 上游断流演练。

```mermaid
flowchart LR
    NB["nanobot v0.5.1 (核心代码零修改)<br/>providers.custom -> 127.0.0.1:8787/v1"]
    BR["runledger-bridge (127.0.0.1:8787)<br/>Run 生命周期 / Run-Scoped Key<br/>内容哈希 Idempotency-Key / 断流回放接续"]
    RL["RunLedger Gateway (127.0.0.1:8090)<br/>JDK 25 + Spring Boot 4.2 + PG16<br/>硬预算账本 / 延迟提交 / Loop Guard / Capture"]
    AD["deepseek_adapter (127.0.0.1:8788)<br/>DeepSeek usage -> 严格 openai_chat_v1<br/>可控 429 / 延迟 / 上游断流注入"]
    DS["DeepSeek API (HTTPS)<br/>api.deepseek.com/v1 (deepseek-chat)"]

    NB -- "OpenAI Chat SSE<br/>include_usage=true" --> BR
    BR -- "Bearer run_scoped_key<br/>X-Run-Id + Idempotency-Key" --> RL
    RL -- "Strict openai_chat_v1" --> AD
    AD -- "Real HTTPS + DEEPSEEK_API_KEY" --> DS
```

### 1.1 `nanobot` 零代码改造配置

模板见 [examples/runledger-bridge/nanobot.config.template.json](../examples/runledger-bridge/nanobot.config.template.json)：

```json
{
  "providers": {
    "custom": {
      "apiKey": "runledger-bridge-local",
      "apiBase": "http://127.0.0.1:8787/v1",
      "api": {
        "supportedApis": ["chat_completions"],
        "preferredApi": "chat_completions"
      },
      "useProxy": false
    }
  },
  "agents": {
    "defaults": {
      "provider": "custom",
      "model": "nanobot-research",
      "maxTokens": 2048,
      "temperature": 0.1,
      "maxToolIterations": 20,
      "langfuseEnabled": false,
      "dream": { "enabled": false }
    }
  },
  "tools": {
    "restrictToWorkspace": true
  }
}
```

> **源码核查发现（未改一行 `nanobot` 代码）**：阅读 `nanobot v0.5.1` 的 `nanobot/providers/openai_compat_provider.py` 与 `nanobot/providers/base.py` 可知：
> - `nanobot` 默认以 `stream=true` + `stream_options={"include_usage": true}` 调用 `/v1/chat/completions`，且将 `AsyncOpenAI(..., max_retries=0)` 的重试统一交给 `LLMProvider._run_with_retry()`；
> - `LLMProvider._sdk_error_response()` 原生解析 **`x-should-retry`** 与 **`Retry-After`** 响应头，且 `_RETRYABLE_STATUS_CODES = {408, 409, 429}`、将 `402` 归类为不可重试的 `is_arrearage_response`；
> - `chat_stream()` 若在未收到 `finish_reason` 时 EOF，会抛出 `ConnectionError("Model stream ended before a finish reason was received")`，并且若已输出正文增量则拒绝静默重试拼接。  
> 这意味着 `nanobot` 天然与 RunLedger 的 **ADR-0003（终态合同）** 和 **ADR-0007（`x-should-retry` 契约）** 对齐。

### 1.2 一键复现命令

```powershell
# 1) 启动 PostgreSQL 16 并打包 RunLedger JAR
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\scripts\start-deps.ps1
. .\scripts\env.ps1
.\mvnw.cmd -B -ntp package -DskipTests

# 2) 用 uv 创建干净隔离 Python 环境并安装 nanobot-ai==0.5.1 / aiohttp（仅首次）
uv venv examples\runledger-bridge\.venv
uv pip install --python examples\runledger-bridge\.venv\Scripts\python.exe -r examples\runledger-bridge\requirements.txt

# 3) 运行 runledger-bridge 与 deepseek_adapter 离线协议单测（7 tests，无需外部 Key）
examples\runledger-bridge\.venv\Scripts\python.exe -m unittest discover -s examples\runledger-bridge -p "test_*.py" -v

# 4) 运行全套真实 nanobot + DeepSeek 端到端验证（需已配置 $env:DEEPSEEK_API_KEY）
& examples\runledger-bridge\.venv\Scripts\python.exe examples\runledger-bridge\run_validation.py
```

### 1.3 控制面初始化与定价配置

本次验证全部通过 RunLedger M4 真实双信任边界 Admin HTTP API 完成租户初始化（`tenant = 2392fd06-1169-496e-873d-9b4e9246bbf9`，`project = 6d512ee7-8933-4373-89e4-e22384f79542`）：

| 资源 | 配置值 | 说明 |
|---|---|---|
| Tenant / Project 预算账户 | `$50.00`（`50,000,000` micros）/ `$10.00`（`10,000,000` micros） | 三层有上限账本（Tenant → Project → Run） |
| PriceBook（`deepseek-flash-offpeak-356a1414` v1 USD） | Input miss `150,000` / Cache hit `3,000` / Output `600,000` micros/Mtok | 对应 DeepSeek `deepseek-flash` 闲时参考价（`$0.15` / `$0.003` / `$0.60` per 1M tokens） |
| Route（`ds-flash-primary-356a1414`） | `upstream_model = deepseek-chat`，`terminal_mode = require_done`，`cache_domain = deepseek-api-v1` | 固定于单一 cache domain |
| Routing Policy（alias `nanobot-research`） | `max_attempts = 3`，`default_max_output_tokens = 2048`，`max_output_tokens_cap = 8192` | `allow_output_clamp = false` |
| 信任边界（ADR-0009） | Orchestrator Key 仅用于 `POST /v1/runs` 与 `/complete`；数据面 `/v1/chat/completions` 仅持 `run_scoped_key` | Agent 无法自建 Run 绕过预算 |

---

## 2. 场景 1：真实多步研究任务（Step/Attempt 轨迹、工具调用、缓存与账本）

### 2.1 任务与执行摘要

向未改核心代码的 `nanobot` 下发真实工程调研任务：在隔离工作区中列出文件、研读 RunLedger 的 `README.md`、`docs/06-benchmark-and-demo.md` 与 `ADR-0003 / 0007 / 0008`，撰写结构化技术简报 `research_report.md` 并输出 5 条要点总结。

| 维度 | 实测结果 |
|---|---|
| `run_id` | `a7ab066f-2764-42bc-aa91-33779e88df8b`（`state = completed`） |
| `nanobot` CLI 退出码 / 总耗时 | `exit = 0` / **`65,554 ms`** |
| 产出文件 | `research_report.md`（**7,769 字符**，111 行，完整引用全部 5 份源文档与 M4 实测数字） |
| 路由固定（`run_events`） | `route_pinned`：`ds-flash-primary-356a1414`（`cache_domain = deepseek-api-v1`），全程未发生抖动 |
| 准入 Steps / 上游真实调用 | `13 Steps`（全部 `Attempt 1` 一次成功）/ `13` 次 DeepSeek 调用 |
| 累计 Token（Prompt / Cached / Completion / Total） | `253,771` / **`231,296`（91.1% 缓存命中）** / `11,597` / `265,368` |
| 累计保守预留 vs 实际结算费用 | 预留合计 `60,940 micros`（`$0.060940`） vs 实扣 **`11,041 micros`（`$0.011041`）** |
| Prompt Cache 实际省费 | 若无缓存需 `45,034 micros`（`$0.045034`）；缓存节省 **`33,993 micros`（`$0.033993`）**，输入费用下降 **89.3%**、总费用下降 **75.5%** |
| 账本与对账（`/v1/runs/{id}/ledger`） | `117` 条 append-only 账本条目（`13 steps × 3 accounts × 3 entries`），`matches = true`，`attempt_parity_mismatches = []`，`overshoot = 0` |

### 2.2 完整 13 步 Step / Attempt / 工具调用 / 费用轨迹

下表数据直接来自 `GET /v1/runs/a7ab066f-2764-42bc-aa91-33779e88df8b/steps` 与 `runledger-bridge` 逐跳 trace：

| Step | Idempotency-Key | Step ID | Att / State | `in_bound` | Prompt (Cached / %) | Out | `finish_reason` | 预留 (μ$) | 实扣 (μ$) | 缓存省 (μ$) | 耗时 (ms) | `nanobot` 真实工具调用 |
|---:|---|---|---|---:|---|---:|---|---:|---:|---:|---:|---|
| 1 | `nb-s01-97e6f7b6c18b` | `7a5c4ff4` | 1 / `succeeded` | 6,169 | 6,442 (0 / 0.0%) | 99 | `tool_calls` | 2,155 | 1,027 | 0 | 1,840 | `list_dir(workspace)` |
| 2 | `nb-s02-1574c11a3486` | `67314115` | 1 / `succeeded` | 6,495 | 6,710 (6,528 / 97.3%) | 153 | `tool_calls` | 2,204 | 140 | 959 | 675 | `read_file(README.md)`, `read_file(06-benchmark-and-demo.md)` |
| 3 | `nb-s03-3ec173c25cfd` | `6fb8a68d` | 1 / `succeeded` | 18,109 | 15,760 (6,784 / 43.0%) | 174 | `tool_calls` | 3,946 | 1,473 | 996 | 850 | `read_file(ADR-0003)`, `read_file(ADR-0007)` |
| 4 | `nb-s04-c69529363ec5` | `01aff2e8` | 1 / `succeeded` | 21,442 | 18,318 (15,872 / 86.6%) | 88 | `tool_calls` | 4,446 | 468 | 2,333 | 633 | `read_file(ADR-0008)` |
| 5 | `nb-s05-62e1a7ef8ad6` | `4a62a9ad` | 1 / `succeeded` | 23,461 | 19,845 (18,304 / 92.2%) | 2,048 | `length` | 4,749 | 1,516 | 2,690 | 6,003 | `write_file`（2048 token 截断） |
| 6 | `nb-s06-911435c5589e` | `ddf96602` | 1 / `succeeded` | 23,577 | 19,928 (19,712 / 98.9%) | 2,048 | `length` | 4,766 | 1,322 | 2,897 | 6,256 | `write_file`（2048 token 截断） |
| 7 | `nb-s07-376cf7d2fc38` | `9b649ed8` | 1 / `succeeded` | 23,640 | 19,985 (19,840 / 99.3%) | 1,052 | `tool_calls` | 4,775 | 714 | 2,916 | 3,825 | `write_file(research_report.md)` |
| 8 | `nb-s08-fe35560bdbbb` | `9d9252ab` | 1 / `succeeded` | 25,208 | 21,099 (20,864 / 98.9%) | 1,206 | `tool_calls` | 5,011 | 823 | 3,066 | 4,345 | `apply_patch(research_report.md)` |
| 9 | `nb-s09-e0fcada44310` | `bf3c74fe` | 1 / `succeeded` | 26,673 | 22,329 (22,144 / 99.2%) | 1,878 | `tool_calls` | 5,230 | 1,222 | 3,255 | 5,551 | `apply_patch`（大段补丁参数修整） |
| 10 | `nb-s10-93b5693fcd9f` | `fc072d44` | 1 / `succeeded` | 29,183 | 24,279 (23,808 / 98.1%) | 820 | `tool_calls` | 5,607 | 635 | 3,499 | 2,627 | `apply_patch(research_report.md)` |
| 11 | `nb-s11-5c9d561443cd` | `2bf7d58d` | 1 / `succeeded` | 30,270 | 25,123 (24,960 / 99.4%) | 1,157 | `tool_calls` | 5,770 | 795 | 3,669 | 3,079 | `apply_patch(research_report.md)` |
| 12 | `nb-s12-552be39f0ed6` | `386594b8` | 1 / `succeeded` | 31,839 | 26,304 (26,112 / 99.3%) | 110 | `tool_calls` | 6,005 | 174 | 3,838 | 730 | `read_file(research_report.md)` |
| 13 | `nb-s13-b462e45a8b16` | `256f47fa` | 1 / `succeeded` | 33,644 | 27,649 (26,368 / 95.4%) | 764 | `stop` | 6,276 | 732 | 3,875 | 3,173 | 最终 5 点研究总结（无工具调用） |
| **合计** | — | — | **13 / 13** | — | **253,771 (231,296 / 91.1%)** | **11,597** | — | **60,940** | **11,041** | **33,993** | — | **15 次工具调用** |

> 每一行的实扣费用与 RunLedger 向上取整定价公式（`ceil(uncached * 150000 / 1e6) + ceil(cached * 3000 / 1e6) + ceil(out * 600000 / 1e6)`）误差均为 **0 micros**。

---

## 3. 场景 2：同 key 幂等重放（Encrypted Capture Replay）

在 `run_id = 97f4d026-e7f1-43fb-994c-bf0289076b14` 上，经 `runledger-bridge` 发送一次流式请求至真实 DeepSeek，再以完全相同的请求体发送第二次请求（bridge 推导出完全相同的 `Idempotency-Key = nb-s01-904300918b13`）：

| 指标 | 首次调用 | 同 key 重放 | 验证结论 |
|---|---|---|---|
| HTTP 状态码 | `200` | `200` | 命中幂等快速路径 |
| `Idempotency-Replayed` | `null` | **`true`** | 从 AES-256-GCM 加密 Capture 直接解密回放 |
| 响应体逐字节对比 | 47 SSE blocks | 47 SSE blocks（**逐字节完全一致**） | 无重新生成漂移 |
| 延迟 | `616.21 ms` | **`22.03 ms`**（28× 加速） | 本地 Postgres Capture 读回 |
| DeepSeek 上游新增调用 | `+1` | **`+0`** | 零重复生成 |
| 账本条目数（`/v1/runs/{id}/ledger`） | `9` | **`9`**（零新增） | 零重复扣费（单步实扣 `32 micros`） |

---

## 4. 场景 3：真实 `nanobot` 工具调用与 Loop Guard 触发（`warn` 与 `block`）

在隔离工作区放置持续返回 `STATUS: PENDING` 的轮询文件 `job_status.txt`，引导未修改的 `nanobot` 以相同参数 `{"path": "job_status.txt", "force": true}` 轮询读取，分别验证 `warn`（`window=6, threshold=2, max_steps=4`）与 `block`（`window=6, threshold=3, max_steps=10`）两种策略。

### 4.1 `warn` 模式（`run_id = d74731c8-4419-4aec-ae3f-52ba94ddf183`）

| Hop | Idempotency-Key | HTTP | `X-RunLedger-Loop-Signal` | `x-should-retry` | 工具调用 / 结果 |
|---:|---|---:|---|---|---|
| 1 | `nb-s01-2edd1cb01142` | `200` | — | — | `read_file({"path":"job_status.txt","force":true})` |
| 2 | `nb-s02-d2b194fa7663` | `200` | — | — | 同指纹第 2 次 → 结算事务写入 `run_events(loop_suspected, count=2)` |
| 3 | `nb-s03-f20bc037c7fd` | `200` | **`repeated_tool_call; count=2; window=6`** | — | 放行并带告警头；结算再记 `loop_suspected(count=3)` |
| 4 | `nb-s04-51f904454ded` | `200` | **`repeated_tool_call; count=3; window=6`** | — | 放行并带告警头；结算再记 `loop_suspected(count=4)` |
| 5 | `nb-s05-7dc8167d3181` | **`409`** | — | **`false`** | `max_steps_exceeded`（静态硬步数兜底，`nanobot` 立即停机，零重试） |

实耗 `368 micros`，`real_deepseek_calls = 4`；印证 ADR-0008 原则：`warn` 仅提供观测信号，硬上限（`max_steps` / 预算 / 截止时间）始终是最终安全边界。

### 4.2 `block` 模式（`run_id = 3cf13dac-8d77-4a81-bac4-c5026a6667a3`）

| Hop | Idempotency-Key | HTTP | Error Code | `x-should-retry` | 轨迹与事件 |
|---:|---|---:|---|---|---|
| 1 | `nb-s01-2edd1cb01142` | `200` | — | — | `read_file({"path":"job_status.txt","force":true})`（`route_pinned`） |
| 2 | `nb-s02-0dc07352a290` | `200` | — | — | `read_file({"path":"job_status.txt","force":true})`（第 2 次） |
| 3 | `nb-s03-d53bd67be5c4` | `200` | — | — | 同指纹第 3 次 → Step 3 正常结算并在 Run 行锁内原子写入 **`loop_suspected` + `loop_blocked`**，置 `runs.loop_blocked_at` |
| 4 | `nb-s04-3a99a7ec8438` | **`409`** | **`run_loop_detected`** | **`false`** | 准入事务回滚（**0 新 Step、0 新 Attempt、0 预留、0 上游调用**） |

真实 `nanobot` 终端与日志摘录：

```text
🐈 nanobot
I'll check the job status file.
  ↳ read job_status.txt
Still pending — polling again.
  ↳ read job_status.txt
Still pending — polling again.
  ↳ read job_status.txt
The model request failed. Check the provider configuration or service status and try again.

[nanobot stderr]
LLM returned error: Error: {'message': 'Run blocked by Loop Guard after repeated identical tool calls (window=6, threshold=3)', 'type': 'runledger_error', 'code': 'run_loop_detected'}
```

关键验证点：`steps_admitted = 3`，`real_deepseek_calls = 3`，`spent_micros = 239`，且 **Step 4 仅出现 1 次 HTTP 请求（`blocked_409_hops = 1`）** —— `nanobot` 原生遵守了 RunLedger 的 `x-should-retry: false`，没有对终态 `409` 发起任何无效重试风暴。

---

## 5. 场景 4：`429` / `409` / 客户端断流 / 上游断流后的恢复

### 5.1 `429 upstream_rate_limited` → `nanobot` 原生重试 → 同 key 原子认领 Attempt 2

在 `deepseek_adapter` 注入 1 次 `429`（`Retry-After: 1`），`runledger-bridge` 设为 **`retry_mode = passthrough`**（透传 429 给 `nanobot`，由 `nanobot` 自身重试循环驱动）：

- `run_id = 1d9bf9e5-df7d-425d-86aa-2d62a1dfa6e9`，`nanobot` 退出码 **`0`**，最终回复：`"Recovered cleanly after the transient rate limit — ready to continue."`
- Step/Attempt 轨迹（`GET /v1/runs/{id}/steps`）：**仅 1 个 Step（`5d2d5ab6`，`idempotency_key = nb-s01-47b3f0d599d0`）下挂 2 个 Attempt**：
  1. `Attempt 1`（`7cc4f81c`）：`state = failed_pre_commit`，`error_class = upstream_429`，`upstream_status = 429`，`reserved = 1046` → **全额释放、`cost_micros = 0`**，Step 转 `retryable_failed`；RunLedger 返回 `429` + `x-should-retry: true` + `Retry-After: 1`。
  2. `nanobot` 等待 `~2 s` 后重发完全相同的请求体 → `runledger-bridge` 复用同一 `Idempotency-Key`（`key_reused = true`）→ RunLedger 在单事务中原子认领 `Attempt 2`（`98cc8e69`）：`state = succeeded`，`cost_micros = 78`（`6228 in / 5888 cached / 15 out`）。
- 实际调用 DeepSeek：**1 次**；重复扣费：**0**。

### 5.2 并发重复请求 `409 step_in_progress` → `Retry-After` → Capture 回放

在 `run_id = d51ae4fd-694d-4670-bd52-1dbef5604d91` 中向 `deepseek_adapter` 注入 `2000 ms` 延迟，并并发发送两个相同请求（共用 `nb-s01-a86ccf59e1a4`）：

1. 主请求（`primary`）：耗时 `2,378.88 ms`，返回 `200 OK`（`"CONCURRENT_OK"`，`X-RunLedger-Attempt: 1`，实扣 `5 micros`）；
2. 在途重复请求（`duplicate_in_flight`，延迟 `400 ms` 抵达）：`20.76 ms` 内立即返回 **`409 step_in_progress`** + **`x-should-retry: true`** + **`Retry-After: 1`**（绝不二次派发上游）；
3. 退避后重试（`duplicate_after_retry_after`）：`19.71 ms` 内返回 **`200 OK`** + **`Idempotency-Replayed: true`**；
4. 实际调用 DeepSeek：**1 次**，Step 数：**1**。

### 5.3 真实 `nanobot` 流式客户端断流 → Detached Continue → `409` → 无重复 SSE 接续回放

在 `run_id = f42505fe-12fe-4fe4-8089-ecb29107be1d` 中，真实的 `nanobot` 发起流式问答（生成 6 点清单），`runledger-bridge` 在收到第 2 个语义 SSE chunk（共 3 个 SSE block，`552.96 ms`）后**主动 `transport.abort()` 切断 bridge ↔ RunLedger TCP 连接**：

1. **RunLedger 侧（ADR-0004）**：Tomcat 写响应失败捕获 `IOException`，获取 `detachedStreamPermits` 信号量，**不取消上游 DeepSeek 请求**（`runledger_detached_streams_total{outcome="continued"} = 1.0`），后台继续读完 DeepSeek 全部 364 个 SSE block，按真实 usage 精确结算 **`288 micros`**（而非按 `1,201 micros` 预留上限暂估！），并将完整 SSE 密文写入 `step_responses`；
2. **`runledger-bridge` 侧**：保持 `nanobot` 下游 SSE 连接不断开，使用**同一 `Idempotency-Key`（`nb-s01-4a8a236f8f80`）** 轮询 RunLedger：
   - Poll 1–5（`20–34 ms`/次）：均收到 **`409 step_in_progress`**（`x-should-retry: true, Retry-After: 1`），说明上游仍在后台继续生成；
   - Poll 6（`64.82 ms`）：收到 **`200 OK`** + **`Idempotency-Replayed: true`**，拿到完整 364 个 SSE block；
   - Bridge 自动跳过已向 `nanobot` 发出的前 3 个 block，将剩余 **361 个 block + `[DONE]`** 无缝续传给 `nanobot`（总耗时 `2,818.35 ms`）；
3. **`nanobot` 侧**：`exit = 0`，完整收到 6 点清单且无任何重复片段；DeepSeek 实际调用仅 **1 次**，账本仅 **1 个 Step / 1 个 Attempt**。

### 5.4 提交后上游断流 → 保守暂估 → `409 step_terminal_no_retry` → 显式新 key 恢复

在 `run_id = fe06c837-9303-4578-96cf-474d257295ea` 中，向 `deepseek_adapter` 注入 `drop_after_chunks = 2`（放行 2 个真实 DeepSeek 语义 chunk 后直接 `transport.abort()` 切断上游连接）：

1. **Step 1（`nb-s01-e7d65cb03f2c`）**：
   - RunLedger 已过语义提交点（已发 HTTP 200），检测到上游非正常中断后：**不换模型、不发 `[DONE]`**，向客户端发送流内错误帧：
     ```json
     {"error":{"message":"Upstream stream interrupted after commit (upstream_io_error)","type":"runledger_stream_error","code":"upstream_interrupted","run_id":"fe06c837-9303-4578-96cf-474d257295ea","step_id":"7385e784-0699-4e1f-a124-e72bafbb5757","attempt":1}}
     ```
   - 账本按 ADR-0005 保守暂估：`state = interrupted`，`estimated = true`，`settlement_reason = incomplete_usage`，`reserved_micros = 169` → **`cost_micros = 169`**（不把未知当 0，不乐观释放）。
2. **同 key 重试验证**：再次提交相同请求体（沿用 `nb-s01-e7d65cb03f2c`）→ RunLedger 在 `13.71 ms` 内返回 **`409 step_terminal_no_retry`** + **`x-should-retry: false`**，拒绝静默二次派发；
3. **显式新 key 恢复**：`runledger-bridge` 记录 `explicit_new_key_recovery` 审计事件，显式分配新键 **`nb-s01-e7d65cb03f2c-r1`** → 作为 Step 2（`19274a66`）成功完成（174 SSE blocks，含 `[DONE]`，精确结算 `107 micros`）；Run 总消费 `169 + 107 = 276 micros`，两笔账完全可审计。

---

## 6. 场景 5：硬预算拦截（`402`）、11 账户零误差对账与 Prometheus 快照

### 6.1 硬预算拦截（`run_id = f40577ea-5703-4894-a3a2-57398c6fae58`）

创建 `limit_micros = 500`（`$0.0005`）的紧凑 Run（低于单步 `max_tokens=2048` 所需保守预留 `~1,229+ micros`）并运行 `nanobot`：

- RunLedger 准入事务直接拒绝：**`402 run_budget_exceeded`** + **`x-should-retry: false`**（`52.34 ms`）；
- `nanobot` 将 `402` 识别为计费配额不足（输出 `"The model provider has no quota available. Check the provider account's billing and try again."`），**仅发起 1 次 HTTP 请求即停机**；
- `steps_admitted = 0`，`real_deepseek_calls = 0`，`spent_micros = 0`，`remaining_micros = 500`。

### 6.2 全租户 11 账户逐账本零误差对账（`GET /v1/admin/reconcile`）

| 账户范围 | 账户 ID（前缀） | 对应场景 | `actual_spent` (μ$) | `rebuilt_spent` (μ$) | `reserved` / `unknown` | `matches` |
|---|---|---|---:|---:|---:|:---:|
| **Tenant** | `e8f7fcb3` | 全部 9 个 Run 汇总 | **12,327** | **12,327** | 0 / 0 | `true` |
| **Project** | `29e8e229` | 全部 9 个 Run 汇总 | **12,327** | **12,327** | 0 / 0 | `true` |
| Run | `454eebcb` | S1 多步研究任务（13 Steps） | 11,041 | 11,041 | 0 / 0 | `true` |
| Run | `3c19152d` | S2 同 key 重放（1 Step + 1 Replay） | 32 | 32 | 0 / 0 | `true` |
| Run | `0f9cae76` | S3a Loop Guard `warn`（4 Steps） | 368 | 368 | 0 / 0 | `true` |
| Run | `46ce2e58` | S3b Loop Guard `block`（3 Steps + 409） | 239 | 239 | 0 / 0 | `true` |
| Run | `e28de23d` | S4a `429` 重试（1 Step / 2 Attempts） | 78 | 78 | 0 / 0 | `true` |
| Run | `a346ca20` | S4b-1 并发 `409` + Replay（1 Step） | 5 | 5 | 0 / 0 | `true` |
| Run | `8501372b` | S4b-2 断流 Continue + Replay（1 Step） | 288 | 288 | 0 / 0 | `true` |
| Run | `de32675c` | S4c 上游断流 + 恢复（169 + 107） | 276 | 276 | 0 / 0 | `true` |
| Run | `1f92d4d6` | S5 `402` 硬预算拦截（0 Steps） | 0 | 0 | 0 / 0 | `true` |

验证：`11,041 + 32 + 368 + 239 + 78 + 5 + 288 + 276 + 0 = 12,327 micros`（`$0.012327`），与 Tenant / Project 账户精确相等；**`accounts_checked = 11`，`all_matched = true`**。

### 6.3 `/actuator/prometheus` 实测指标快照

```text
runledger_admissions_total{code="ok",outcome="admitted"}                 = 27.0
runledger_admissions_total{code="run_loop_detected",outcome="rejected"}  = 1.0
runledger_admissions_total{code="run_budget_exceeded",outcome="rejected"}= 1.0
runledger_admissions_total{code="max_steps_exceeded",outcome="rejected"} = 1.0
runledger_pin_events_total{type="route_pinned"}                          = 8.0
runledger_loop_guard_total{action="warn"}                                = 1.0
runledger_loop_guard_total{action="block"}                               = 1.0
runledger_detached_streams_total{outcome="continued"}                    = 1.0
runledger_idempotency_total{outcome="in_progress"}                       = 6.0
runledger_idempotency_total{outcome="replay"}                            = 3.0
runledger_idempotency_total{outcome="retry_claimed"}                     = 1.0
runledger_idempotency_total{outcome="terminal"}                          = 1.0
runledger_settlements_total{reason="actual_usage"}                       = 25.0
runledger_settlements_total{reason="incomplete_usage"}                   = 1.0
runledger_settlements_total{reason="pre_commit_release"}                 = 1.0
runledger_budget_overshoot_total                                         = 0.0
runledger_inflight_attempts                                              = 0.0
runledger_capture_skipped                                                = 0.0
```

> 注：本机复用开发库 `runledger-pg16` 启动时，`RecoverySweeper` 顺带清除了历史开发遗留的 2 条过期 `unknown_hold`（日志可见 `unknownResolved=2`），使进程级 `runledger_settlements_total{reason="unknown_charged"}` 显示为 `2.0`；本次隔离租户 `2392fd06` 内 `unknown_hold` 为 0。

---

## 7. 真实接入暴露的工程发现与诚实边界

把未改代码的真实 Agent（`nanobot`）和真实第三方 OpenAI-compatible 供应商（DeepSeek）接入 RunLedger 后，暴露出 4 条在纯 Mock 测试中容易被忽略的真实工程边界：

1. **DeepSeek `usage` 扩展字段撞上 RunLedger 的 fail-closed 契约（`unsupported_usage_profile`）**  
   真实 DeepSeek 响应在 `usage` 顶层同时返回 `prompt_cache_hit_tokens` 与 `prompt_cache_miss_tokens`（即使已经提供了标准 `prompt_tokens_details.cached_tokens`）。RunLedger Core v1 的 `CanonicalUsage.fromOpenAiUsage()` **故意 fail-closed 拒绝未声明字段**（并由 `OpenAiProtocolKernelTest` 锁定），以防止未知计费维度导致静默错账。本次验证不放宽 Core v1 内核，而是通过 `deepseek_adapter.py` 在边界处校验并剥离这 2 个冗余字段（25 次真实完整响应均触发规范化）；这也明确了 **v1.1 路线图需求**：按 Route 声明显式 `usage_profile`（如 `deepseek_chat_v1`），而不是把核心解析器改成 ignore-unknown。
2. **跨 Tokenizer 的保守预留漂移（JTokkit vs DeepSeek BPE）**  
   RunLedger Core v1 使用 JTokkit `max(o200k_base, cl100k_base) + 5% + 64` 估算输入上界。在场景 1 的 Step 1–2（英文 system prompt + 大段 JSON tool schema），DeepSeek 实际 `prompt_tokens` 比 `in_tokens_bound` 略高 `+3.3% ~ +4.4%`（`6442 vs 6169`、`6710 vs 6495`）；而在 Step 3–13（中文 Markdown 文档进入上下文后），`in_tokens_bound` 反而高出实际 `+12% ~ +22%`。本次全部 27 次准入 `overshoot = 0`（输出预留占据主导），但实证了 `PricingEngine.java` 注释中的边界声明：**非 OpenAI 家族模型在 v1.1 需绑定独立 tokenizer 估算器或更高安全系数**。
3. **ADR-0010 默认输出上限 `2048` 对单次大文件工具调用的影响**  
   场景 1 将 `nanobot` 的 `maxTokens` 对齐 RunLedger 默认 `2048` 后，在 S05、S06 尝试一次 `write_file` 写出 7.7 KB 完整报告时命中 `finish_reason = length`；随后 `nanobot` 自主拆分为 `write_file` + 多次 `apply_patch`（S07–S11）顺利完成。这直观验证了 ADR-0010 的权衡：较小默认输出上限能把保守预留放大控制在可控范围内，但面向长代码/长文档生成 Agent 需按场景显式上调 `max_tokens`（并在策略 Cap 范围内）或开启 `allow_output_clamp`。
4. **`runledger-bridge` 的适用边界**  
   - 内容哈希派生的 `Idempotency-Key` 完美适配 `nanobot` 这种多步对话增长型 Agent（同步重试 payload 字节一致 → 同 key；下一步历史消息追加 → 新 key），但若上层客户端有意对完全相同的 payload 发起两次**独立**生成，需显式传入 `X-Bridge-Idempotency-Key` 或 `X-Bridge-Force-New-Key: true`；
   - Bridge 侧断流后“跳过前 N 个已发 SSE block 再续传”的前提是 RunLedger 开启了 `capture.response = true` 且响应未超 Capture 上限（默认 1 MiB）。若关闭 Capture 或响应超限，同 key 重试将按 ADR-0004 返回 `409 step_already_succeeded (x-should-retry: false)`，不会重复生成，但客户端无法拿到完整重放内容。
