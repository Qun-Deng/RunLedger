# 一次模型请求的生命周期

RunLedger 用 PostgreSQL 同时保存 Run 状态、预算余额和只追加的账本。模型调用不在数据库事务中执行：派发前预留，返回后结算，中间的故障由 Attempt 状态与租约处理。

```mermaid
flowchart LR
    O[编排器] -->|创建 Run| G[RunLedger]
    O -->|Run 专用密钥| A[Agent]
    A -->|Run ID + 幂等键| G
    G -->|准入与结算| P[(PostgreSQL)]
    G -->|固定路由| M[模型上游]
    G -.->|仅提交前允许回退| B[备用路由]
    O -->|审计与取消| G
```

## 准入与幂等

[RunService](../src/main/java/com/runledger/run/RunService.java) 校验项目和 Run 的所属关系，编排器持有 `runs:create`，Agent 只获得绑定当前 Run 的 `chat:invoke` 和 `runs:read` 权限。单个 Run 的预算是委派额度，跨任务总额由租户和项目上限约束。

[GovernedChatController](../src/main/java/com/runledger/api/GovernedChatController.java) 在查找回放之前完成授权。同一 Run 内，幂等键表示一次逻辑请求。不能拿旧键提交不同请求，也不能把传输失败一律当成「尚未生成」。

| 情况 | 客户端应如何处理 |
| --- | --- |
| `409 step_in_progress` | 按 `Retry-After` 等待，用原键重试 |
| 成功且有可用 Capture | 读取原响应，检查 `Idempotency-Replayed: true`，不新增派发或扣款 |
| 成功但 Capture 已过期、关闭或超限 | 接受 `409`；不要为了拿回响应而自动换键 |
| 已确认未生成、未计费的临时失败 | 按重试指示使用原键；只有一个并发请求能认领新 Attempt |
| `402` 预算不足、`409 run_loop_detected` 或终态失败 | 停止重试，将决策交给编排器 |

`x-should-retry` 是扩展响应头。客户端库若忽略它，需要自行区分在途与终态冲突。网关不能替外部工具保证 Exactly-Once。

## 预算与结算

[PricingEngine](../src/main/java/com/runledger/pricing/PricingEngine.java) 根据输入估算、输出上限和路由价目表计算预留金额。金额使用整数 micros，1 美元等于 1,000,000 微美元。默认输出上限为 2,048，策略可以另行配置。

[LedgerService](../src/main/java/com/runledger/ledger/LedgerService.java) 先锁 Run 行，再按租户、项目、Run 的顺序处理有上限的账户。对每个这样的账户，必须满足：

```text
已入账 + 在途预留 + 未知结果冻结额 + 本次预留 <= 账户上限
```

任一层失败，整个准入事务回滚。无上限的父账户不进入同步记账路径。首个获准的请求固定路由与缓存域；后续请求优先沿用，但不能保证供应商缓存一定命中。

- **正常完成**：释放预留，按终态用量入账。三层分别记账，不要把三个层级的支出相加。
- **已产生输出但用量不全**：按预留额暂估。预留依赖分词器和价目表，实际费用超出预留时记录超额并阻止继续准入。
- **派发结果未知**：租约过期后由 [RecoverySweeper](../src/main/java/com/runledger/runtime/RecoverySweeper.java) 接管，先冻结额度，再幂等结算。不能仅凭连接超时就释放全部预留。

[LedgerReconciler](../src/main/java/com/runledger/ledger/LedgerReconciler.java) 从账本重建各账户余额。它检验的是网关内部一致性，不是供应商发票对账。

## 流式提交与断线

[ChatStreamAssembler](../src/main/java/com/runledger/protocol/ChatStreamAssembler.java) 区分角色标记等前导事件和首段语义输出。只有在尚未向客户端提交语义内容且策略允许时，网关才可切换到备用路由。提交后上游中断，不拼接其他模型输出，不伪造 `[DONE]`。若网关自身崩溃，客户端仍需识别无结束标记的 EOF。

客户端断开不是取消。已派发的请求在资源限制内继续执行，[CaptureService](../src/main/java/com/runledger/capture/CaptureService.java) 保存有大小与时效限制的加密响应。回放返回完整结果，示例桥接层负责跳过客户端已收到的块。主动取消使用 `POST /v1/runs/{id}/cancel`。

## 如何定位问题

| 想知道什么 | 查询 |
| --- | --- |
| 请求是重试、回放还是新的上游尝试？ | `GET /v1/runs/{id}/steps` |
| 为什么切换线路或触发循环告警？ | `GET /v1/runs/{id}/events` |
| 预留是否释放，余额能否逐笔重建？ | `GET /v1/runs/{id}/ledger` |
| 租户内所有账户是否一致？ | `GET /v1/admin/reconcile`，需要租户管理权限 |
| 系统是否出现持续拒绝、回退或冻结？ | `GET /actuator/prometheus`，结合事件和账本排查 |

[架构决策索引](adr/) · [数据库迁移](../migrations/) · [集成测试](../src/test/java/com/runledger/)
