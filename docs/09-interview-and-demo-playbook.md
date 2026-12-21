# RunLedger 简历项目描述、面试防御边界与 5 分钟演示脚本

> 整理日期：2026-12-21 · 对应代码版本：Core v1（M0–M4 交付完毕 + `nanobot v0.5.1` 真实 Agent 集成与评测）  
> 所有引用数字均直接来自本仓库已实跑产物：[docs/06-benchmark-and-demo.md](06-benchmark-and-demo.md)、[docs/07-agent-on-runledger.md](07-agent-on-runledger.md)、[docs/08-agent-evaluation.md](08-agent-evaluation.md)。

---

## 1. 简历项目描述（可直接选用）

### 1.1 精简版（推荐：1 页简历，4 条高密度 Bullet）

**RunLedger — 面向 Agent Run 的高可靠 AI Gateway**（Java 25 / Spring Boot 4.2 / PostgreSQL 16 / OpenAI-Compatible）

- **单事务多层级硬预算账本**：针对现有 AI Gateway（LiteLLM / Agent Router 等）响应后计费在并发与流式场景下穿透预算的缺口，基于 Postgres 固定锁序（Tenant → Project → Run）条件 `UPDATE` 实现 `reserve-if-fits` 与逐账户 append-only 不可变账本；通过租约 + `unknown_hold` + 幂等 `resolve_unknown` 防止崩溃丢账或重复入账，无上限父层级跳过热路径锁（基准 `S4a` vs `S4b` 配置对比呈现 `172.3` vs `21.7 req/s`），全量 110 项测试与 62 账户压测对账误差为 **0**。
- **流式语义提交点与 Step 幂等 / Capture 回放**：基于原生 Servlet + 虚拟线程实现延迟提交——首段语义输出前缓冲并支持透明 Failover，提交后不换模型、不伪造 `[DONE]`，无终态 usage 按预留保守暂估；强制 Step 级 `Idempotency-Key` + 独立连接池加密 Capture 回放 + 客户端断连 Detached Continue，并按 OpenAI SDK 重试契约精确输出 `x-should-retry` / `Retry-After`（经真实 OpenAI Java SDK 5.10.0 与 `nanobot` 验证）。
- **Run 级路由固定、轻量 Loop Guard 与双信任边界控制面**：准入事务内固定 Run 路由与 `cache_domain` 保护 Prompt Cache 亲和；旁路解析流式 `tool_calls` 做规范化 JSON HMAC 指纹检测（默认 `warn`、可选 `block`）；实现 Platform Operator / Tenant Admin / Run-Scoped Key 三层隔离与注册期+DNS 运行期双层 SSRF 防护，以及跨副本 `LISTEN/NOTIFY` 取消（实测 `82 ms`）。
- **未修改真实 Agent 端到端验证**：用**未改一行核心代码的 `nanobot v0.5.1`** 经轻量 OpenAI-compatible bridge（[examples/runledger-bridge](../examples/runledger-bridge/)）接入真实 DeepSeek API，完成 13–17 步多工具调研/长报告/工具失败自愈任务（5 任务加权 Prompt Cache 命中率 **88.6%**、单研究任务 **91.1%**），并端到端实证同 key 28× 加速回放、Loop Guard `warn`/`block`、`429`/`409`/流式断流/上游中断恢复（100% 恢复、**0** 重复生成、**0** 重复扣费）、`402` 零上游调用拦截及 11 / 15 账户零误差对账。

### 1.2 展开版（适合 GitHub 置顶 / 面试自我介绍补充）

- **问题定义**：主流网关都在卷多模型接入与代理转发，但真正导致 Agent 生产事故的是请求生命周期缝隙——并发流式超支、首段输出后中断语义不清、无 provider 幂等导致重试重复扣费、每步切模型击穿前缀缓存。
- **技术栈与工程质量**：Eclipse Temurin JDK 25（虚拟线程 + `-XX:+UseZGC` 实测 `0 ms` STW 停顿）+ Spring Boot 4.2.0 + Flyway（V1–V4）+ 双 HikariCP 池隔离（账本池 / Capture 池）+ Micrometer/Prometheus；GitHub Actions CI 同时覆盖 110 项 Java（含 PG16 Testcontainers + 真实 Tomcat + OpenAI Java SDK）测试、Docker 镜像构建与 Python bridge 离线协议单测。

---

## 2. 诚实边界与面试追问防御清单（必背）

面试官最看重“知道自己方案的边界在哪里”。以下 **4 条硬边界**必须如实主动说明，绝不夸大：

| # | 话题 | 诚实表述（应该怎么说） | 切忌误述（绝对不要说） |
|---|---|---|---|
| **1** | **DeepSeek `usage` 兼容性** | DeepSeek 顶层返回非标准 `prompt_cache_hit_tokens` / `prompt_cache_miss_tokens`；RunLedger Core v1 的 `CanonicalUsage` **故意 fail-closed**（防未知计费维度导致静默错账），因此本次实跑在边界侧由 `deepseek_adapter.py` 校验并规范化；v1.1 计划按 Route 声明显式 `usage_profile`（如 `deepseek_chat_v1`）。 | ~~“RunLedger Core 自动兼容并忽略所有厂商的扩展 usage 字段。”~~ |
| **2** | **跨 Tokenizer 预留漂移** | Core v1 使用 JTokkit（`o200k_base`/`cl100k_base` + 5% + 64）估算输入上界。实测在 DeepSeek 英文工具场景略低估 `+3.3%–4.4%`、中文 Markdown 场景高估 `+12%–22%`（因输出预留占主导，本次 `overshoot = 0`）。**非 OpenAI 模型家族的独立 tokenizer 估算器或安全系数标定是已知 v1.1 改进点**。 | ~~“用 JTokkit 就能精确估算所有开源/国产模型的输入 Token 上界。”~~ |
| **3** | **Bridge 内容哈希 `Idempotency-Key` 边界** | `runledger-bridge` 基于 canonical 请求体哈希派生 `Idempotency-Key`，天然契合 `nanobot` 这类对话历史单调增长的 Agent（重试 payload 字节一致 → 同 key；下一步追加工具结果 → 新 key）；但如果上层需要**有意对完全相同的 payload 发起两次独立生成**，必须显式传入新 key（`X-Bridge-Idempotency-Key` 或 `X-Bridge-Force-New-Key: true`）。 | ~~“Bridge 内容哈希幂等键可以无条件替代所有业务幂等键。”~~ |
| **4** | **M4 基准 `7.94×` / `17.9×` 的准确含义** | [docs/06-benchmark-and-demo.md](06-benchmark-and-demo.md) 实测的 **`7.94×` 吞吐（`172.3` vs `21.7 req/s`）与 `17.9×` P99（`170.32` vs `3052.31 ms`）**，是 **`S4a`（无上限 Tenant 跳过热路径锁）与 `S4b`（20 并发共享同一 Tenant/Project 行锁的 3-tier 追踪）两种架构配置之间的差异**，证明了 ADR-0002 跳过无上限层级行锁的设计必要性，**不是**同条件下的代码调优收益。若生产存在超高并发有上限单租户，v1.1 需引入分片子账户（Striped Budget Accounts）。 | ~~“通过性能优化把同条件网关吞吐提升了 7.94× / 9.25×。”~~ |

**补充 4 条常被追问的架构底线**：
- **不假设 Provider 幂等 / 不承诺外部工具 Exactly-Once**：OpenAI/DeepSeek 推理 API 不提供推理幂等键；网关保证的是“单步不静默二次派发”和“已派发未知结果不乐观释放”，不能消除外部工具自身的副作用。
- **网关进程崩溃的 EOF 边界（ADR-0003）**：若 RunLedger 自身在提交后进程被 `kill -9`，客户端收到的是无 `[DONE]` 的 TCP EOF，依赖客户端做终态校验（`nanobot` 原生会抛 `ConnectionError`）。
- **Loop Guard 是启发式，不是硬边界（ADR-0008）**：它只抓精确重复的 `(tool_name, canonical_args)` 指纹，抓不住参数微调的语义死循环；T3b 长报告评测中也实际观测到 1 次正常编辑触发 `warn`，证明默认 `warn` + 硬预算/`max_steps`/deadline 兜底的必要性。
- **防绕过边界在 Project/Tenant 而非单 Run（ADR-0009）**：Run 上限是委派预算；Agent 仅持 `run-scoped key` 无法自建 Run，多 Run 总花费由 Project/Tenant 上限与 Orchestrator `max_active_runs` 兜底。

---

## 3. 5 分钟现场演示脚本（Live Demo Path）

> 目标：在 5 分钟内向面试官完整呈现 **“Mock 5 幕不变量 → 真实 `nanobot` 调研 → Loop Guard `block` → 断流续传恢复 → 全租户零误差对账”**。  
> 会前准备（提前 1 分钟执行，不计入 5 分钟）：确认 Docker Desktop 与 `runledger-pg16` 运行中、`target/runledger-0.1.0-SNAPSHOT.jar` 已打包、`examples/runledger-bridge/.venv` 已用 `uv` 装好、`$env:DEEPSEEK_API_KEY` 已注入当前终端。

### 第 1 幕（`0:00 – 1:10`）：一键 5 幕失控 Agent 演示（零外部依赖开场）

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\scripts\run-demo.ps1
```

- **展示重点**：约 15 秒内跑完 5 幕，指向终端里的 5 行结论：
  1. `[Act 1]` Loop Guard 连续 3 次同工具调用后第 4 步 `409 (x-should-retry=false)`、`upstream_hits=3`；
  2. `[Act 2]` 12 并发抢 3 步预算 → 精确放行 `3`、拒绝 `9` 个 `402`；
  3. `[Act 3]` 提交前透明 Failover 切换至备用 route 且 `fallback_route_switch=true`；
  4. `[Act 4]` 客户端断连 Continue + 加密 Capture 重放（`Idempotency-Replayed=true`，`upstream_hits=1`）；
  5. `[Act 5]` 跨副本 `LISTEN/NOTIFY` 取消 `~82 ms` + `7/7` 账户零误差对账。
- **过渡话术**：“Mock 证明了机制本身，接下来我用**未改一行代码的开源 Agent `nanobot v0.5.1`** 连真实 DeepSeek 跑端到端验证。”

### 第 2 幕（`1:10 – 2:30`）：展示零代码接入与真实 `nanobot` 多步研究任务

- 打开 [nanobot.config.template.json](../examples/runledger-bridge/nanobot.config.template.json)（10 秒）：指出仅把 `providers.custom.apiBase` 指向 `http://127.0.0.1:8787/v1`，未修改 `nanobot` 核心源码。
- 运行（或现场展示已执行好的实时日志，若现场网速稳定可直接运行 `run_validation.py` 全套约 2.5 分钟；时间紧时先跑单任务或展示实时输出 + 对应 `eval_report.json`）：

```powershell
. .\scripts\env.ps1
& examples\runledger-bridge\.venv\Scripts\python.exe examples\runledger-bridge\run_validation.py
```

- **展示重点（场景 1 输出）**：
  - 真实多步研究（13 Steps / 15 次真实文件工具调用 / 产出 7.7 KB `research_report.md`）；
  - `route_pinned` 全程不切换 → DeepSeek Prompt Cache 命中率 **`91.1%`**（5 任务评测均值 **`88.63%`**），实际花费仅 `11,041 μ$`（`$0.011`），比无缓存省 **75.5%**；
  - `/v1/runs/{id}/steps` 完整记录每步 `Idempotency-Key`、预留 vs 实扣、工具调用与耗时。

### 第 3 幕（`2:30 – 3:20`）：真实 `nanobot` 触发 Loop Guard `block`

- **指向场景 3b 输出**（实时或日志回放）：
  - `nanobot` 连续 3 次调用相同参数 `read_file({"path": "job_status.txt", "force": true})`；
  - Step 3 正常结算并在 Run 行锁内原子置 `loop_blocked_at`；
  - Step 4 准入直接返回 **`409 run_loop_detected`** + **`x-should-retry: false`**；
  - **关键数字**：`steps_admitted = 3`、`real_deepseek_calls = 3`、`blocked_409_hops = 1`（`nanobot` 原生识别 `x-should-retry: false` 立刻停机，零重试风暴）。

### 第 4 幕（`3:20 – 4:15`）：真实 `nanobot` 流式断流恢复（Detached Continue → Capture 续传）

- **指向场景 4b-2 输出**：
  - 真实 `nanobot` 生成长清单流式响应时，Bridge 在收到第 2 个语义 SSE 块后主动 `transport.abort()` 切断到 RunLedger 的 TCP 连接；
  - RunLedger 后台继续读完 DeepSeek 全部响应、按真实 usage 精确结算并加密落盘 Capture（`runledger_detached_streams_total{outcome="continued"} = 1`）；
  - Bridge 保持 `nanobot` 连接不断，用**同一 `Idempotency-Key`** 轮询 RunLedger：先收到数次 `409 step_in_progress (Retry-After: 1)`，完成后收到 `200 Idempotency-Replayed: true`，跳过已发前 3 个 SSE block 后无缝续传剩余全部内容；
  - **关键数字**：`nanobot` 退出码 `0`、回复完整无重复片段、DeepSeek 实际调用 **`1` 次**、重复扣费 **`0`**。

### 第 5 幕（`4:15 – 5:00`）：全租户零误差对账与诚实收尾

- **指向 `GET /v1/admin/reconcile` 与 `/actuator/prometheus` 输出**：
  - `accounts_checked = 11`（`docs/07`）/ `15`（`docs/08`），**`all_matched = true`**，Tenant = Project = 所有 Run 账户之和，`reserved = 0`、`unknown_held = 0`、`overshoot = 0`；
  - **一句话收尾（展现工程成熟度）**：“这个项目刻意没有做 100 家模型转发或语义缓存，而是把预算、幂等、提交点与崩溃恢复四条正确性不变量用 Postgres 事务和真实 Agent 跑通，同时把 DeepSeek usage profile、跨 tokenizer 估算和有上限单租户分片留给 v1.1。”

---

## 4. 远端仓库安全与 CI 复核记录（2026-12-21）

| 复核项 | 检查方式 | 结果 |
|---|---|---|
| **GitHub Actions CI（最新 `main` `81434d7`）** | GitHub API 查询 `Qun-Deng/RunLedger/actions/runs` | ✅ **`completed / success`**（run `50765798065`） |
| **Python 桥接离线测试纳入 CI** | `.github/workflows/ci.yml` 新增 `python-bridge` job（仅安装 `aiohttp`，无需 DeepSeek Key 或完整 `nanobot`） | ✅ 本地全新 `uv` 环境 `7/7` 通过（`0.567s`），YAML 校验通过 |
| **历史敏感文件检查** | `git log --all --name-only` 扫描 `.runledger-secrets.env`、`examples/runledger-bridge/artifacts/`、`.venv/`、`.nanobot-home/` | ✅ **0 命中** |
| **历史密钥正则检查** | `git log --all -G` 扫描 `sk-*`、真实 `lg_k*` 与明文 `DEEPSEEK_API_KEY` 赋值 | ✅ **0 命中** |
| **`.gitignore` 保护范围** | 核查根目录 `.gitignore` | ✅ 已覆盖 `.venv/`、`artifacts/`、`.nanobot-home/`、`.runledger-secrets.env`、`__pycache__/`、`*.pyc` |
