# M4 端到端演示与可复现 Mock 基准报告

> 实测日期：2026-12-19 · 分支：`feature/m4-observability-demo-bench`  
> 运行时：Eclipse Temurin **JDK 25.0.5.1**（`-XX:+UseZGC -Xms256m -Xmx512m`）+ Spring Boot **4.2.0**（Virtual Threads）+ PostgreSQL **16.16**（Docker Desktop WSL2）  
> 硬件/系统：Windows + 24 逻辑 CPU；本报告全部数据来自本机真实一次运行，无估算、无修饰。

---

## 1. 一键复现命令

```powershell
# 1) 全量测试（110 tests：单元 + SSRF + 属性测试 + Testcontainers PG16 + 真实 Tomcat + OpenAI Java SDK 5.10.0）
.\scripts\start-deps.ps1; . .\scripts\env.ps1; .\mvnw.cmd -B -ntp clean test

# 2) 5 幕端到端失控 Agent 演示（内置本地 Mock 上游，无需外部 API Key）
.\scripts\run-demo.ps1

# 3) 可复现 Mock 基准（直连基线 vs RunLedger 同步/SSE vs 三层热点锁对比 + ZGC/RSS）
.\scripts\run-bench.ps1

# 4) Docker Compose 一键栈（PostgreSQL 16 + RunLedger + Prometheus）
#    如需用 seeded demo-agent 调用真实 OpenAI 上游，请先设置 $env:OPENAI_API_KEY="sk-..."；
#    如需指向自托管/本地 Mock 上游，请设置 RUNLEDGER_DEV_SEED_UPSTREAM_BASE_URL 并将其主机名加入 RUNLEDGER_SECURITY_ALLOWED_PRIVATE_HOSTS。
docker compose up --build
```

### Docker Compose 本地栈：Seeder Key 引导

`DevBootstrapSeeder` 出于安全考虑**不会把明文 API Key 写入日志**（只记录 key prefix）。默认的本地 Operator Token 是 `dev-operator-token-change-me`（可通过 `RUNLEDGER_ADMIN_OPERATOR_TOKEN` 覆盖，非本地环境必须更换）。启动后可从日志拿到 Seeder 创建的 `tenant` 与 `project` ID，再用 Operator Token 引导租户管理员 Key，随后创建编排器 Key：

```powershell
docker compose up --build -d
$line = (docker logs runledger-gateway 2>&1 | Select-String 'Dev bootstrap seeded').Line
$tenantId  = [regex]::Match($line, 'tenant=([0-9a-f-]{36})').Groups[1].Value
$projectId = [regex]::Match($line, 'project=([0-9a-f-]{36})').Groups[1].Value

$admin = Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/v1/admin/tenants/$tenantId/admin-keys" `
  -Headers @{ Authorization = 'Bearer dev-operator-token-change-me' } `
  -ContentType 'application/json' -Body '{"name":"compose-admin"}'

$orch = Invoke-RestMethod -Method Post `
  -Uri 'http://localhost:8080/v1/admin/api-keys' `
  -Headers @{ Authorization = "Bearer $($admin.token)" } `
  -ContentType 'application/json' `
  -Body (@{ name = 'compose-orch'; project_id = $projectId;
             scopes = @('runs:create','runs:read','runs:cancel','chat:invoke') } | ConvertTo-Json)
```

也可以设置 `RUNLEDGER_DEV_SEED_OUTPUT_FILE` 将 Seeder 生成的 Key 写入显式指定的本地文件（仅限开发环境）。本地栈的启动验收：`runledger-gateway` 为 `healthy`，`/actuator/health` 返回 UP，Prometheus 的 `runledger` target 为 `up`。

---

## 2. 端到端失控循环 Agent 演示（`RunawayAgentDemo`）

源码：[RunawayAgentDemo.java](file:///C:/Users/29146/orca/workspaces/my—chat/Gateway/src/test/java/com/runledger/demo/RunawayAgentDemo.java)

实跑输出摘要（2026-12-19）：

```text
[Act 1] Runaway Loop Guard (FR-18: canonical JSON tool_call fingerprint)
  Step 1 -> HTTP 200 | x-should-retry=null | upstream_hits=1
  Step 2 -> HTTP 200 | x-should-retry=null | upstream_hits=2
  Step 3 -> HTTP 200 | x-should-retry=null | upstream_hits=3
  Step 4 -> HTTP 409 | x-should-retry=false | upstream_hits=3

[Act 2] Concurrent Hard Budget Cap (I1: 12 concurrent steps vs budget for 3)
  12 concurrent requests -> admitted(200)=3, budget_rejected(402)=9

[Act 3] Pre-Commit Transparent Failover & Run Pin Switch (I4/C4/C11)
  Client saw HTTP 200 | Attempt=2 | Route=demo-fo-rb-301962 | Events contain fallback_route_switch=true

[Act 4] Client Disconnect Continue + Encrypted Capture Replay (I5/C6)
  Replay HTTP 200 | Idempotency-Replayed=true | upstream_hits=1 | has_final_token=true

[Act 5] Live LISTEN/NOTIFY Cancel + Audit API + Prometheus + Zero-Discrepancy Reconcile
  LISTEN/NOTIFY cancel propagation = 82 ms
  Audit /v1/runs/{id}/ledger -> HTTP 200 | entries=9
  Admin /v1/admin/reconcile  -> accounts_checked=7 | all_matched=true
  Actuator /actuator/prometheus -> HTTP 200 (53360 bytes)

ALL 5 ACTS PASSED WITH ZERO LEDGER DISCREPANCIES
```

---

## 3. 可复现 Mock 压测基准（`RunLedgerBenchmark`）

源码：[RunLedgerBenchmark.java](file:///C:/Users/29146/orca/workspaces/my—chat/Gateway/src/test/java/com/runledger/bench/RunLedgerBenchmark.java)

### 测试配置

- Warmup：`50` 请求 / 场景；Measured：`300` 请求 / 场景；并发度：`20` 虚拟线程
- Mock 上游：`ScriptedUpstream` 本地零人工延迟，隔离出纯网关 + Postgres 账本开销
- 数据库：Docker Desktop（WSL2 虚拟磁盘）上的 `postgres:16-alpine` 默认 `synchronous_commit=on`
- 网关连接池：`runledger-ledger` 最大 20 连接、`runledger-capture` 独立 4 连接（基准中关闭 capture 聚焦账本热路径）

### 实测结果

| Scenario | Req/s | P50 Total (ms) | P95 Total (ms) | P99 Total (ms) | P50 TTFT (ms) | P99 TTFT (ms) | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| S1a Direct Mock (non-stream) | 3604.4 | 4.64 | 10.90 | 15.30 | 4.64 | 15.30 | 0 |
| S1b Direct Mock (SSE stream) | 4099.0 | 4.52 | 9.14 | 11.60 | 3.42 | 10.42 | 0 |
| S2 RunLedger (non-stream, 10 runs) | 139.2 | 140.07 | 192.67 | 228.91 | 140.07 | 228.87 | 0 |
| S3 RunLedger (SSE stream, 10 runs) | 167.3 | 114.70 | 139.55 | 154.64 | 83.78 | 123.39 | 0 |
| S4a Contention: Untracked Tenant (20 runs) | 172.3 | 108.71 | 164.22 | 170.32 | 108.71 | 170.31 | 0 |
| S4b Contention: 3-Tier Tracked (20 runs) | 21.7 | 705.60 | 2331.24 | 3052.31 | 705.60 | 3052.31 | 0 |

### 关键衍生指标与一致性校验

- **非流式网关开销（S2 vs S1a）**：P50 `+135.43 ms`，P99 `+213.61 ms`
- **流式 SSE TTFT 开销（S3 vs S1b）**：P50 `+80.36 ms`，P99 `+112.97 ms`
- **无上限父层级跳过优化收益（S4a vs S4b，ADR-0002）**：吞吐提升 **7.94×**（`172.3` vs `21.7 req/s`），P99 降低 **17.9×**（`170.32 ms` vs `3052.31 ms`）
- **账本零误差对账**：`checked = 62 accounts | all_matched = true | errors = 0`

### JVM / ZGC / 内存占用（诚实报告）

```text
JVM Heap:                    used=272.0 MiB / committed=512.0 MiB / max=512.0 MiB
JVM Non-Heap:                used=103.0 MiB / committed=104.3 MiB
GC [ZGC Minor Cycles]:       count=5,  total_time=527 ms
GC [ZGC Minor Pauses]:       count=16, total_time=0 ms
GC [ZGC Major Cycles]:       count=6,  total_time=2057 ms
GC [ZGC Major Pauses]:       count=29, total_time=0 ms
OS Process RSS (WorkingSet): 724.5 MiB
```

---

## 4. 瓶颈归因与诚实边界

1. **为什么单请求网关开销在 80–140 ms（而非几毫秒）？**
   - 每次受治理调用执行 3 次同步写事务（`admitNewStep`、`markDispatchingChecked`、`settleSuccess`，流式外加 `markPrelude`/`markStreaming`）+ 读路径查询；
   - 本机 Postgres 跑在 Windows Docker Desktop WSL2 虚拟磁盘上，每次默认 `synchronous_commit=on` 的 WAL fsync 在 20 并发下产生明显排队；
   - 真实 LLM 推理 TTFT 通常为 300–2000 ms、完整生成 2–30 s，相比之下 RunLedger 的持久化账本开销占比很小，且换来的是可证明的不超支与崩溃不丢账。
2. **S4b 为什么掉到 21.7 req/s、P99 3.05 s？**
   - 20 个并发 Run 全部共享**同一条** `tenant` 与 `project` `budget_accounts` 行锁，且每个事务都做同步 WAL fsync，串行化上限就是单行 Postgres 写事务吞吐；
   - 这直接验证了 ADR-0002 中“`limit_micros IS NULL` 无上限层级完全跳过热路径锁与 ledger”的必要性（实测带来 **7.94×** 吞吐收益）；若生产存在超高并发的有上限单租户，v1.1 可进一步演进为租户分片子账户（Striped Budget Accounts）或批次预分配额度。
3. **JVM RSS（724.5 MiB）高于 Go 单二进制**：
   - 如 ADR-0011 预期，本基准进程同时承载了 Spring Boot + Tomcat + OkHttp 压测客户端 + Mock 上游 + ZGC 512 MiB 堆；独立生产容器运行态（`-Xms256m -Xmx512m`）仍会高于 Go（~30–80 MiB），但在 16 核/32 GiB 标准后端节点上换来的是 ZGC 0 ms 级 STW 停顿与 Java 生态一致性。
