# 多任务真实评测与故障注入汇总报告（`nanobot v0.5.1` on RunLedger）

> 评测日期：2026-12-21（UTC `2026-12-21T10:25:03Z`，`eval_tag = c1e9254e`）  
> 运行环境：全新 `uv` 隔离环境安装的官方 **`nanobot-ai==0.5.1`**（核心代码零修改、`aiohttp==3.14.5`）+ [runledger-bridge](../examples/runledger-bridge/) + RunLedger `0.1.0-SNAPSHOT`（Eclipse Temurin **JDK 25.0.5.1** / `-XX:+UseZGC` / Spring Boot **4.2.0** / PostgreSQL **16.16**）+ 真实 DeepSeek API（`https://api.deepseek.com/v1`，`deepseek-chat` → `deepseek-flash`）  
> 定价基准：沿用 [docs/07-agent-on-runledger.md](07-agent-on-runledger.md) 的 `deepseek-flash` 闲时参考 PriceBook（Input miss `150,000` / Cache hit `3,000` / Output `600,000` micros/Mtok，即 `$0.15 / $0.003 / $0.60` per 1M tokens；若处于 DeepSeek 工作日高峰窗口，实际供应商账单为 2×，网关账本严格按所配置 PriceBook 精确结算）。  
> **数据真实性声明**：本报告全部数字均来自单次隔离租户（`tenant = 8e1077ed`，`project = 4e7d6d58`）的真实执行产物 `eval_report.json`，无估算、无筛选剔除失败样本。

---

## 1. 核心评测指标汇总（Executive Summary）

| 指标维度 | 实测结果 | 详细说明与验证结论 |
|---|---|---|
| **任务成功率（真实 `nanobot` 任务）** | **`4 / 5`（80.0%）** 全集<br/>**`4 / 4`（100.0%）** 调优配置 | 覆盖简单调研（T1 ✅）、多文件对照（T2 ✅）、长报告撰写的 `max_tokens=2048` vs `4096` A/B 对照（T3a ⚠️ 部分完成 / T3b ✅ 完整完成）、工具失败自主恢复（T4 ✅） |
| **平均 Step 数 & `max_steps` 约束** | 均值 **`11.0` Steps**（范围 `2–17`）<br/>越界数 **`0`** | 全部 5 个任务严格落于各自 `max_steps`（`8 / 12 / 18 / 18 / 12`）之内；F5a 中 `max_steps=4` 在第 5 步精确拦截（`409 max_steps_exceeded`, `x-should-retry: false`） |
| **平均耗时（CLI 总耗时）** | 均值 **`52.2 s`**（`52,242 ms`） | 含 `nanobot` 进程冷启动 + 全部工具执行 + 真实 DeepSeek 流式生成（范围 `12.85 s – 108.09 s`） |
| **真实 Token 与费用（5 真实任务）** | Prompt **`1,103,813`** / Cached **`978,304`**<br/>Completion **`58,456`** / 实扣 **`56,910 μ$`**（`$0.056910`） | 含全部 8 项演练在内的 13 个 Run 合计实扣 **`58,053 μ$`**（`$0.058053`）；全部 69 次准入 `overshoot = 0` |
| **缓存命中率（Run Pin + Cache 亲和）** | 加权命中率 **`88.63%`**<br/>（单任务 `77.83% – 92.95%`） | 12 / 12 准入 Run 全部单次 `route_pinned`（`cache_domain = deepseek-api-v1`）且 **0 次路由抖动**；相比无缓存估算（`200,646 μ$`）节省 **`143,736 μ$`**（总费用下降 **71.6%**） |
| **故障恢复成功率** | **`5 / 5`（100.0%）** 故障恢复<br/>**`8 / 8`（100.0%）** 全部演练 | 覆盖 `429` 重试（F1）、并发 `409`（F2）、`nanobot` 流式断流接续（F3）、提交后上游断流 + 显式 `-r1` 恢复（F4）、同 key Capture 回放（F7） |
| **重复上游调用 / 重复扣费** | **`0` / `0`** | 在 `429` 重试、并发 `409`、流式断流 4 次 `409` 轮询与同 key 重放中，均未产生任何多余 DeepSeek 生成或重复账本扣费 |
| **Loop Guard 触发（`warn` / `block`）** | `warn` ✅ / `block` ✅<br/>T4 零误报 ✅ | F5a `warn` 发出 2 次 `X-RunLedger-Loop-Signal`；F5b `block` 在 Step 3 阻断、Step 4 返回 `409 run_loop_detected (x-should-retry: false)` 零重试风暴；T4 开启 `block` 零误报；T3b 自然触发 1 次 `warn`（见 §4.2） |
| **硬预算拦截（`402`）** | **`402 run_budget_exceeded`**<br/>上游调用 **`0`** / 扣费 **`0 μ$`** | F6（`limit_micros = 500`）在准入事务直接拒绝，`x-should-retry: false`，`nanobot` 单次请求即停机 |
| **全租户账本零误差对账** | **`15 / 15` 账户 `all_matched = true`** | Tenant（`58,053 μ$`）= Project（`58,053 μ$`）= 13 个 Run 账户精确求和；`reserved = 0`、`unknown_held = 0` |

---

## 2. 真实 `nanobot` 多任务明细（T1–T4）

全部 5 项任务均使用同一份未改核心代码的 `nanobot v0.5.1`（从 `uv pip install -r examples/runledger-bridge/requirements.txt` 干净安装）通过 `providers.custom -> http://127.0.0.1:8787/v1` 执行，工作区仅挂载该任务所需的真实 RunLedger 文档副本：

| 任务 ID | 任务类型 | `max_tokens` / `max_steps` | 结果 | Steps / 工具调用 | `length` 截断 | CLI 耗时 (ms) | Prompt / Cached (命中率) | Completion | 预留 / 实扣 (μ$) | 缓存省费 (μ$) | 产出物 / 备注 |
|---|---|---:|:---:|---:|---:|---:|---|---:|---:|---:|---|
| **T1** | 简单调研（ADR-0001/0002 事实查询） | `1024` / `8` | ✅ 通过 | `2` / `2` | `0` | `12,850` | `15,788` / `12,288` (**77.83%**) | `321` | `3,690` / **`758`** | `1,803` | 直接回答锁序、`NULL` 跳过与不可变触发器 |
| **T2** | 多文件阅读与对照（ADR-0002/0005/0010） | `2048` / `12` | ✅ 通过 | `9` / `11` | `3` | `49,838` | `98,501` / `91,136` (**92.52%**) | `9,486` | `27,241` / **`7,083`** | `13,384` | `budget_comparison.md`（**11,290 字符**） |
| **T3a** | 长报告撰写（7 篇文档，默认输出上限对照） | `2048` / `18` | ⚠️ 部分 | `17` / `20` | `2` | `60,587` | `397,919` / `352,896` (**88.69%**) | `12,192` | `92,264` / **`15,149`** | `51,854` | 首版写出 19.6 KB 全 5 节后主动重写压缩，受 `max_tokens=2048` + `maxToolIterations=16` 限制停在重写第 1 节（2,327 字符） |
| **T3b** | 长报告撰写（同 Prompt，显式上调输出上限） | `4096` / `18` | ✅ 通过 | `17` / `20` | `1` | `108,087` | `495,899` / `433,024` (**87.32%**) | `30,985` | `128,447` / **`29,345`** | `63,631` | `architecture_report.md`（**15,534 字符**，全 5 节 + 准确 M4 基准数字完整交付；触发 1 次 `warn`） |
| **T4** | 工具失败自主恢复（+ Loop Guard `block`） | `1536` / `12` | ✅ 通过 | `10` / `10` | `2` | `29,849` | `95,706` / `88,960` (**92.95%**) | `5,472` | `24,394` / **`4,575`** | `13,064` | 读不存在的 `0099-capture-policy.md` 报错后 `list_dir` 自愈，写出 `recovery_notes.md`（**7,052 字符**），`loop_blocked = false` |
| **合计 / 均值** | **5 个真实任务** | — | **4/5 (80%)** | **均值 11.0** / 63 | **8** | **均值 52,242** | **`1,103,813` / `978,304` (88.63%)** | **`58,456`** | **`276,036` / `56,910`** | **`143,736`** | 5/5 账本 `matches = true`，`overshoot = 0` |

> **关键实证（T4 工具失败恢复 + `block` 零误报）**：T4 在 `loop_guard.mode = block`（`window=6, threshold=3`）下运行；`nanobot` 第 1 步调用 `read_file("docs/adr/0099-capture-policy.md")` 收到文件不存在错误后，立即切换为 `list_dir("docs/adr")` 并读取真实存在的 `ADR-0004` 与 `ADR-0009`，全程未重复失败调用、未触发误拦截，完整输出 `recovery_notes.md`。

---

## 3. 故障注入与治理演练矩阵（F1–F7）

在同一隔离租户与真实 DeepSeek 上游上执行 8 项受控演练（其中 F1、F3、F5a、F5b、F6 均由真实 `nanobot` CLI 驱动）：

| 演练 ID | 场景与注入故障 | Run ID（前缀） | 结果 | Steps / Attempts | 真实上游调用 | 重复调用 / 重复扣费 | 实扣 (μ$) | 关键可验证行为 |
|---|---|---|:---:|---:|---:|:---:|---:|---|
| **F1** | `429 upstream_rate_limited`（`Retry-After: 1`） | `4ce33c3a` | ✅ | `1` / `2` | `1` | `0` / `0` | `51` | Attempt 1 `failed_pre_commit` 全额释放（`0 μ$`）；`nanobot` 原生退避后同 key 原子认领 Attempt 2 成功 |
| **F2** | 并发重复同 key（上游延迟 `2000 ms`） | `ef232806` | ✅ | `1` / `1` | `1` | `0` / `0` | `8` | 在途副本收到 `409 step_in_progress (x-should-retry: true)`；退避后收到 `200 Idempotency-Replayed: true` |
| **F3** | 真实 `nanobot` 流式断流（第 2 个语义块后 `abort`） | `2ffeda09` | ✅ | `1` / `1` | `1` | `0` / `0` | `172` | RunLedger `detached_streams{continued}=1` 后台精确结算；Bridge 同 key 轮询 **4 次 409** 后第 5 次 `200` 去重续传，`nanobot` `exit=0` |
| **F4** | 提交后上游断流（第 2 个语义块后上游 `abort`） | `d5bb9d2e` | ✅ | `2` / `2` | `2` | `0` / `0` | `260` | Step 1 发 `runledger_stream_error` 且无 `[DONE]`，保守暂估 `169 μ$`（=预留）；同 key 重试返 `409 step_terminal_no_retry (x-should-retry: false)`；显式新 key `-r1` 作为 Step 2（`91 μ$`）恢复 |
| **F5a** | 真实 `nanobot` 重复读盘 Loop Guard `warn` | `6a57275b` | ✅ | `4` / `4` | `4` | `0` / `0` | `360` | `window=6, threshold=2, max_steps=4`；放行并附带 2 次 `X-RunLedger-Loop-Signal`，第 5 步由 `409 max_steps_exceeded` 硬边界停机 |
| **F5b** | 真实 `nanobot` 重复读盘 Loop Guard `block` | `bea808d5` | ✅ | `3` / `3` | `3` | `0` / `0` | `273` | `window=6, threshold=3, max_steps=10`；Step 3 置 `loop_blocked_at`，Step 4 返回 `409 run_loop_detected (x-should-retry: false)`，仅 1 次被拒请求（零重试风暴） |
| **F6** | 硬预算上限拦截（`limit_micros = 500`） | `03857453` | ✅ | **`0` / `0`** | **`0`** | `0` / `0` | **`0`** | `max_tokens=2048` 保守预留超过 `500 μ$`，准入事务直接返回 `402 run_budget_exceeded (x-should-retry: false)`，零上游调用 |
| **F7** | 显式同 key 流式 Capture 回放 | `4dce4c5f` | ✅ | `1` / `1` | `1 + 0` | `0` / `0` | `19` | 首次 `560.06 ms` → 重放 **`19.72 ms`**（**28.4× 加速**），响应体逐字节一致，账本条目保持 `9 -> 9` 零新增 |

---

## 4. 评测中观察到的真实工程现象（非 Mock 暴露的细节）

把未改代码的真实 Agent 放在多任务负载下连续跑完 69 次准入与 68 次真实 DeepSeek 调用后，出现了 3 个极具说服力的工程观测：

1. **ADR-0010 `max_tokens` 权衡的受控实证（T3a vs T3b）**  
   在相同的 7 文档长报告任务中：T3a（默认 `max_tokens=2048`）虽然首次增量拼出了 19.6 KB 报告，但在尝试按字数要求精简重写时因受 `2048` 输出上限与 `maxToolIterations=16` 双重约束而中途停止；将 `max_tokens` 显式上调至 `4096`（仍在策略上限 `8192` 内）后，T3b 一次完整交付全 5 节（15,534 字符），`length` 截断次数减半（`2 -> 1`），代价是保守预留从 `92,264 μ$` 升至 `128,447 μ$`（实扣 `29,345 μ$`）。这印证了 ADR-0010 的判断：**默认 `2048` 适合防预留放大，长文本/长代码生成场景应按策略显式调高 `max_tokens` 或开启 `allow_output_clamp`**。
2. **为什么 ADR-0008 把 Loop Guard 默认模式定为 `warn` 而非 `block`（T3b 真实观测）**  
   在 T3b 长报告撰写中（`warn` 模式，`window=8, threshold=3`），`nanobot` 在正常编辑/核查流程里合法触发了 1 次 `loop_suspected`（使进程级 `runledger_loop_guard_total{action="warn"}` 达到 `2.0`：T3b + F5a 各 1 次）。如果默认开启 `block`，这类合法高频检查就会产生误拦截；默认 `warn` 输出观测信号 + 由 `max_steps` / 预算 / 截止时间兜底、`block` 仅作为 opt-in 策略，是经过真实 Agent 轨迹验证的稳健边界。
3. **有界 Capture 内存保护在真实长流下生效（`runledger_capture_skipped = 6.0`）**  
   在 T3b（`max_tokens=4096`）的超大 SSE 响应中，有 6 个 Step 的流式载荷超过了 ADR-0004 的有界 Capture 字节阈值。RunLedger 严格执行“有界降级不阻塞结算”原则：跳过 Capture 存储、递增 `runledger_capture_skipped`、正常完成精确结算，且结束后 `runledger_capture_memory_bytes = 0.0`（零内存泄漏）。

---

## 5. 全租户 15 账户对账与 Prometheus 快照

`GET /v1/admin/reconcile`（租户 `8e1077ed-ccbb-4742-b3ee-419817b0ac00`）：

- **`accounts_checked = 15`**（1 Tenant + 1 Project + 13 Runs），**`all_matched = true`**；
- **Tenant / Project 账户**：`actual_spent = rebuilt_spent = 58,053 μ$`（`$0.058053`），`reserved = 0`，`unknown_held = 0`；
- **13 个 Run 账户逐项求和**：`758 + 7,083 + 15,149 + 29,345 + 4,575 + 51 + 8 + 172 + 260 + 360 + 273 + 0 + 19 = 58,053 μ$`，误差 **0 μ$**。

`/actuator/prometheus` 关键计数器：

```text
runledger_admissions_total{code="ok",outcome="admitted"}                  = 69.0
runledger_admissions_total{code="max_steps_exceeded",outcome="rejected"}  = 1.0
runledger_admissions_total{code="run_budget_exceeded",outcome="rejected"} = 1.0
runledger_admissions_total{code="run_loop_detected",outcome="rejected"}   = 1.0
runledger_pin_events_total{type="route_pinned"}                           = 12.0
runledger_loop_guard_total{action="warn"}                                 = 2.0
runledger_loop_guard_total{action="block"}                                = 1.0
runledger_detached_streams_total{outcome="continued"}                     = 1.0
runledger_idempotency_total{outcome="in_progress"}                        = 4.0
runledger_idempotency_total{outcome="replay"}                             = 3.0
runledger_idempotency_total{outcome="retry_claimed"}                      = 1.0
runledger_idempotency_total{outcome="terminal"}                           = 1.0
runledger_settlements_total{reason="actual_usage"}                        = 67.0
runledger_settlements_total{reason="incomplete_usage"}                    = 1.0
runledger_settlements_total{reason="pre_commit_release"}                  = 1.0
runledger_budget_overshoot_total                                          = 0.0
runledger_inflight_attempts                                               = 0.0
runledger_capture_memory_bytes                                            = 0.0
runledger_capture_skipped                                                 = 6.0
```

---

## 6. 一键复现命令与评测边界

```powershell
# 1) 启动 PostgreSQL 16 并打包 RunLedger JAR
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\scripts\start-deps.ps1
. .\scripts\env.ps1
.\mvnw.cmd -B -ntp package -DskipTests

# 2) 使用 uv 创建干净 Python 环境并验证 7 个离线桥接单测
uv venv examples\runledger-bridge\.venv
uv pip install --python examples\runledger-bridge\.venv\Scripts\python.exe -r examples\runledger-bridge\requirements.txt
examples\runledger-bridge\.venv\Scripts\python.exe -m unittest discover -s examples\runledger-bridge -p "test_*.py" -v

# 3) 运行完整 5 任务 + 8 项故障演练真实评测（需设置 $env:DEEPSEEK_API_KEY）
& examples\runledger-bridge\.venv\Scripts\python.exe examples\runledger-bridge\run_evaluation.py
```

**诚实评测边界**：
1. 本评测样本规模为 **5 个真实任务 + 8 项故障/治理演练（69 次准入、68 次真实上游调用）**，旨在做真实 Agent 行为与网关不变量验证，并非大规模 Benchmark 榜单；
2. 上游仅覆盖单一模型家族（DeepSeek `deepseek-chat` → `deepseek-flash`），且通过 `deepseek_adapter.py` 将 DeepSeek 顶层扩展 usage 字段规范化为严格 `openai_chat_v1`；
3. 由于 LLM 采样与工具规划存在固有波动，重复运行时的 Step 数与报告字数会略有浮动，但所有网关不变量（`overshoot = 0`、重复调用/扣费 = `0`、对账 `all_matched = true`）均应 100% 保持。
