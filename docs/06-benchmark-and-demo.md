# 本地演示与基准

[五分钟视频](demo/RunLedger-5min.mp4) 的本地部分使用 [RunawayAgentDemo](../src/test/java/com/runledger/demo/RunawayAgentDemo.java)。网关、Tomcat 和 PostgreSQL 实际运行，上游由 `ScriptedUpstream` 模拟。下面的性能数据来自另一轮独立基准，不是视频计时结果。

## 复现

按[环境说明](05-environment.md)准备 JDK 25 和 Docker，在仓库根目录运行：

```powershell
.\scripts\run-demo.ps1
.\scripts\run-bench.ps1
```

项目的两个设计用例来自 [LiteLLM 并发预算问题 #34732](https://github.com/BerriAI/litellm/issues/34732) 和 [Agent Router 的用量限流说明](https://theagentrouter.ai/docs/capabilities/traffic/usage-based-ratelimiting/)。若只在响应后累计费用，并发请求可能在余额更新前全部获准，已放行的流也可能继续消费。演示分别检查转发前的预算预留，以及输出提交后能否避免二次生成。这不是对其他网关当前版本的横向压测。

| 场景 | 检查点 |
| --- | --- |
| 重复工具调用 | 参数顺序改变仍识别为同一调用；前三次成功，第四次 `409` 且 `x-should-retry=false` |
| 并发预算 | 预算 35,000 微美元，12 个并发请求中 3 个成功、9 个 `402` |
| 提交前回退 | 客户端收到 `200`；第二个 Attempt 成功，事件包含 `fallback_route_switch` |
| 客户端断开 | 回放含最后一个语义块，`Idempotency-Replayed=true`，上游只收一次请求 |
| 取消与审计 | 流以 `run_cancelled` 结束，无 `[DONE]`；7 个账户一致。视频中耗时 105 ms，非延迟承诺 |

## M4 基准配置

[RunLedgerBenchmark](../src/test/java/com/runledger/bench/RunLedgerBenchmark.java) 于 2026-12-19 在 Windows、24 个逻辑 CPU、Docker Desktop WSL2 上运行。Temurin 25.0.5.1、Spring Boot 4.2.0、PostgreSQL 16.16，JVM 参数 `-XX:+UseZGC -Xms256m -Xmx512m`。

每组预热 50 次，测量 300 次，并发度 20。模拟上游不加人工延迟；关闭 Capture，账本连接池上限 20，PostgreSQL 保持 `synchronous_commit=on`。表中延迟单位为毫秒，TTFT 是收到首个 token 的耗时。

| 场景 | 请求/秒 | P50 | P95 | P99 | TTFT P50 | TTFT P99 | 错误 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| S1a 直连，非流式 | 3604.4 | 4.64 | 10.90 | 15.30 | 4.64 | 15.30 | 0 |
| S1b 直连，SSE | 4099.0 | 4.52 | 9.14 | 11.60 | 3.42 | 10.42 | 0 |
| S2 网关，非流式，10 Runs | 139.2 | 140.07 | 192.67 | 228.91 | 140.07 | 228.87 | 0 |
| S3 网关，SSE，10 Runs | 167.3 | 114.70 | 139.55 | 154.64 | 83.78 | 123.39 | 0 |
| S4a 跳过无上限父账户，20 Runs | 172.3 | 108.71 | 164.22 | 170.32 | 108.71 | 170.31 | 0 |
| S4b 三层记账，20 Runs | 21.7 | 705.60 | 2331.24 | 3052.31 | 705.60 | 3052.31 | 0 |

## 如何解读

- 与直连相比，网关非流式 P50 增加 135.43 ms，流式首 token 的 P50 增加 80.36 ms。准入、派发和结算涉及多次数据库写入，结果受本机存储与锁竞争影响。
- S4b 的 20 个 Run 共享租户和项目预算行。S4a 跳过无上限的父账户，吞吐量之比为 **7.94×**，P99 之比为 **17.9×**。两组执行的记账工作不同，不能把差值解释为同配置的优化收益。
- 对账结果：`checked = 62 accounts | all_matched = true | errors = 0`。
- 基准进程同时包含压测客户端、Mock 上游和网关，RSS 为 724.5 MiB，堆使用 272.0 MiB。ZGC Minor / Major Pauses 分别为 16 / 29 次，两个计数器累计均显示 0 ms；毫秒精度的记录不能证明完全没有停顿。
