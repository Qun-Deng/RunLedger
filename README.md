# RunLedger

**面向 Agent 任务的 AI 网关。** RunLedger 在 OpenAI Chat Completions 接口前管理整次任务的预算、重试和流式响应。它用 PostgreSQL 记录每次模型调用的预留与结算，让一次任务的费用可以逐笔核对。

[**观看 5 分钟演示**](docs/demo/RunLedger-5min.mp4) · [下载 MP4](https://github.com/Qun-Deng/RunLedger/raw/refs/heads/main/docs/demo/RunLedger-5min.mp4) · [中文字幕](docs/demo/RunLedger-5min.zh-CN.srt) · [架构与源码](docs/architecture.md) · [真实 Agent 评测](docs/08-agent-evaluation.md)

[![演示画面：相同工具连续调用三次，第四步在到达上游前被拒绝](docs/demo/preview.jpg)](docs/demo/RunLedger-5min.mp4)

视频从 **00:30** 开始演示五个本地故障场景，**01:40** 回放 nanobot 调用 DeepSeek 的研究任务，**03:00** 对比不同重试策略，**03:50** 说明压测配置与限制。

## 在本地跑一次

需要 **JDK 25、Docker Desktop（Linux 容器）和 PowerShell**。在仓库根目录执行：

```powershell
.\scripts\run-demo.ps1
```

脚本使用 Maven Wrapper 启动真实的 Spring Boot 网关和 PostgreSQL 16，模型由本地 HTTP 服务模拟，**不需要模型密钥**。首次运行会下载依赖，并启动开发用数据库和 Docker API 转发容器。端口、停止方式及跨平台部署见[环境说明](docs/05-environment.md)。

看到 `ALL 5 ACTS PASSED WITH ZERO LEDGER DISCREPANCIES` 表示以下检查全部通过：

| 场景 | 应看到的结果 |
| --- | --- |
| 连续三次用相同参数调用同一工具 | 第四步返回 `409 run_loop_detected`，上游调用数停在 3 |
| 12 个并发请求争抢只够预留 3 次的预算 | 3 个请求通过，9 个返回 `402` |
| 主线路在首段语义输出前断开 | 备用线路完成响应，审计事件记录路由切换 |
| 客户端收到部分内容后断线 | 同键重试回放完整响应，上游只调用一次 |
| 主动取消正在生成的响应 | 流以取消错误结束，租户、项目和 5 个 Run 共 7 个账户对平 |

## 一次请求如何记账

**Run** 是一次任务，**Step** 是任务中一次逻辑请求，**Attempt** 是实际向上游发起的一次尝试。一次 Step 可能有多个 Attempt，但回放已经保存的响应不会新增 Attempt。

1. 编排器调用 `POST /v1/runs`，指定预算、步数和截止时间。Agent 只拿绑定该 Run 的密钥。
2. Agent 调用 `POST /v1/chat/completions`，携带 `X-Run-Id` 和 `Idempotency-Key`。网关在同一事务中检查有上限的租户、项目和 Run 账户，预留成功才向上游派发。
3. 收到完整用量后，网关释放预留并按价目表入账。已输出正文但上游缺失终态用量时，按预留额暂估，不把未知费用当成零。
4. 通过 `/v1/runs/{id}/steps`、`/events` 和 `/ledger` 查看尝试、路由事件与对账结果。参见[可运行的请求示例](docs/05-environment.md#调用网关)。

网关支持 OpenAI Chat 协议子集。提交正文后不会拼接其他模型的输出；响应未保存或已过期时，同键重试不保证能回放。工具循环检测默认告警，只识别精确重复，不能替代预算和步数限制，也不保证外部工具只执行一次。

## 验证与复现

| 资料 | 结果与适用范围 |
| --- | --- |
| [本地基准](docs/06-benchmark-and-demo.md) | 20 并发下，两种账户配置分别为 172.3 和 21.7 req/s。7.94 倍是配置差异，不是同配置优化收益。62 个账户对账一致。 |
| [视频中的研究任务](docs/07-agent-on-runledger.md) | nanobot 在一个 Run 内完成 15 步，输入缓存命中率 94.01%，按测试价目表记账 0.011980 美元。 |
| [多任务与故障评测](docs/08-agent-evaluation.md) | 独立评测中 5 个任务完成 4 个，8 项故障与治理演练通过。报告包含未完成样本。 |
| [接入 nanobot](examples/runledger-bridge/) | 配置 OpenAI 兼容桥接层、运行离线单测及可选的付费 DeepSeek 验证。 |

核心实现使用 Java 25 虚拟线程、Spring Boot 4.2、PostgreSQL 16 和 Flyway。设计取舍见 [11 份架构决策](docs/adr/)，自动化验证见 [CI](.github/workflows/ci.yml)。

[MIT License](LICENSE)
