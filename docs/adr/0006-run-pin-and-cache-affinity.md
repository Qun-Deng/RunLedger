# ADR-0006: Run 级路由 pin 与缓存亲和

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0001, `docs/02-first-principles-and-design.md` §6.5

## Context

Agent 多轮会重复发送很长的前缀。每请求按价格/延迟重新选 route 会击穿供应商 prompt cache、改变模型行为、破坏可审计性。若在 Step 到达提交点后再竞争写 pin，并发 fan-out 首步可能分别用不同 route 完成，违背“Run 级固定”。

## Decision

1. **首次派发前固定**：新 Step 准入事务在锁 Run 行时用 `pinned_route_id = COALESCE(pinned_route_id, $selected_route_id)`、`cache_domain = COALESCE(cache_domain, $selected_cache_domain)` 原子确定 pin，返回最终 pin。若返回 pin 与预选不同（并发首步输家），本事务改用返回 pin 重算价格/预留；**只允许 O(1) 内存快照计算，不查 DB、不重新 tokenize、不访问网络**；缓存失效则回滚后锁外重试。
2. **并发首步共享同一 pin**：Step 准入锁 Run 行使并发首步只有一个 pin 赢家；所有 Step 使用返回的同一 route/cache domain。`route_pinned` 事件只在 pin 首次从 NULL 变为非 NULL 时写一次。
3. **稳态承诺**：无 fallback 切换时，同一 Run 所有 Step 使用同一 pinned route；不因单次价格/延迟变化而切换。若 pinned route 不满足某 Step 的能力要求，返回 `409 run_route_incompatible`（不自动换 route）。
4. **回退是显式例外**：
   - pinned route 不可用且策略 `allow_fallback=true` 时，可在提交前用下一候选 B 派发。
   - B 到达提交点时：流式路径在**向客户端写首个语义事件前的短事务**中锁 Run 行，若仍 `pinned_route_id=$old` 则条件更新为 B、写 `cache_affinity_broken` / `fallback_route_switch` 并把 Attempt 标为 `streaming`（失败则不提交流）；**非流式路径**仅在校验完整 usage 后于 `settleSuccess` 同一事务内原子条件切换 pin，usage 不完整返 502 时绝不改变 pin。
   - 已在旧 route 上提交/在途的 Step 允许完成并记录 `concurrent_old_route_step`；B 提交之后的新 Step 使用新 pin。若 pin CAS 失败（另一 fallback 先改），当前 Step 正常完成并记录 `pin_race_lost`，最终 pin 仍为之后新 Step 的唯一权威。
   - 允许回退=false 且 pin 不可用 → 503。
5. **能力与显式路由**：请求显式指定不同别名/route → `409 run_route_pinned`；能力不匹配 → `409 run_route_incompatible`；要换 route 必须取消后新建 Run。
6. **工具 schema hash**：对每个 Step 的 `tools` 计算 HMAC/SHA-256 指纹，**保留数组顺序，只对对象 key 排序**；与 Run 记录的上一指纹比较，变化时写 `tool_schema_changed`，提示缓存前缀可能失效。不把排序后的 tools 发给上游。
7. **缓存提示与计价**：v1 `openai_chat_v1` 只透传 `prompt_cache_key` 等已声明字段；不做自动缓存断点规划；不做响应/语义缓存。usage 归一化缓存读/写 token，`cache_saved_micros` 按价格快照估算，不把缓存读折扣当成确定收益。
8. **被动健康**：每副本按 route 记录失败/熔断；v1 进程内，P1 可共享；不做主动合成探针。

## Consequences

- 首步若 pin 到某 route 后该 route 一直不可用且策略不允许 fallback，Run 会停在 503；需 cancel 后新建（或未来 re-pin 管理操作）。
- 显式 fallback 期间同 Run 可短暂多 route，但每个例外有事件与账本；不声称完全没有多 route。
- 自托管副本的前缀亲和（有界负载一致性哈希）是 v1.1 扩展，不混入云端 pin 语义。

## Verification

- C11：并发 fan-out 首步共享 pin；稳态不切换；fallback pin 切换/竞争事件；incompatible；tools 重排触发 `tool_schema_changed`；C4 回退账务。
