# 架构决策

从[请求生命周期](../architecture.md)了解整体流程。以下记录说明具体约束、实现取舍与验证方式。

| 主题 | 决策记录 | 要解决的问题 |
| --- | --- | --- |
| 账本 | [0001 锁顺序与只追加账本](0001-postgres-ledger-and-lock-order.md) | 如何在同一事务中预留多层额度？ |
| 账户 | [0002 账户周期与 Run 绑定](0002-budget-account-epochs-and-run-bindings.md) | 预算周期切换时，旧 Run 向哪个账户结算？ |
| 流式响应 | [0003 语义提交与终态](0003-streaming-commit-and-terminal-contract.md) | 哪个时刻之后不能再切换线路？ |
| 幂等 | [0004 结果保存与断线](0004-idempotency-capture-and-disconnect.md) | 同键重试如何避免二次生成？ |
| 异常恢复 | [0005 未知结果与租约](0005-unknown-outcomes-leases-and-incomplete-usage.md) | 进程崩溃或用量缺失时如何记账？ |
| 路由 | [0006 固定路由与缓存亲和](0006-run-pin-and-cache-affinity.md) | 并行首步如何共享路由？ |
| 客户端 | [0007 SDK 重试契约](0007-sdk-retry-contract-and-errors.md) | 如何区分在途与终态冲突？ |
| 工具调用 | [0008 Loop Guard](0008-runaway-loop-guard.md) | 哪些重复可以检测，何时阻断？ |
| 授权 | [0009 Run 专用密钥](0009-trust-model-and-run-scoped-keys.md) | 为什么不让 Agent 自行创建 Run？ |
| 计价 | [0010 输出上限与预留](0010-output-limits-and-reservation-inflation.md) | 如何控制长上下文带来的预留放大？ |
| 运行时 | [0011 Java 与 Web 栈](0011-java-runtime-and-web-stack.md) | 为什么使用虚拟线程、Servlet 和 JDBC？ |

数据库当前结构以 [Flyway 迁移](../../src/main/resources/db/migration/)为准。相关回归测试见 [Java 测试目录](../../src/test/java/com/runledger/)。
