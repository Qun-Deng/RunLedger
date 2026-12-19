# ADR-0010: 保守预留、输出上限与 opt-in clamp

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0002, ADR-0005, `docs/02-first-principles-and-design.md` §6.2.1

## Context

硬预算要求请求前按“输入上界 + 最大输出”预留；但 Agent 长上下文常命中 Prompt Cache、实际输出远短于 `max_tokens`，保守预留可能远高于真实花费。若为了利用率而按缓存命中/预计输出预留，就不再是硬上限。需要一个显式且有量化依据的政策。

## Decision

1. **保持保守预留公式**（不假设缓存命中、不假设输出短）：
   - `in_bound = tokenizer_upper_bound(messages, tools, system) + safety_margin`；route 无可靠 tokenizer 时必须配置 `max_input_tokens` 上界；超过 → 422。
   - `out_req = client max_tokens/max_completion_tokens`；缺省用 `policy.default_max_output_tokens`（默认 **2048**）；超过 `policy.max_output_tokens_cap`（默认 **8192**）→ 400。不再“不传就回退到模型最大输出”。
   - `p_in_max = max(input, 可能适用的 cache_write 单价)`；`p_out = output`（v1 OpenAI Chat profile 声明 output cap 覆盖推理 token）。
   - `reserve = ceil(in_bound*p_in_max/1e6) + ceil(out_eff*p_out/1e6) + fixed_margin`；`out_eff = out_req` 除非 clamp 触发。
2. **量化 ADR（写进面试）**：80K 输入、90% 缓存读、非缓存/写 $3.75/M、缓存读 $0.30/M、输出 $15/M、`max_tokens=8192`、实际输出 300：
   - 预留 `80,000×$3.75/M + 8,192×$15/M = $0.42288`；
   - 实际 `72,000×$0.30/M + 8,000×$3.75/M + 300×$15/M = $0.0561`；
   - 约 **7.5×** 放大（不是 14×）；即使 `max_tokens` 降到 2048，预留仍约 $0.331——**主要虚高来自输入预留，clamp 输出只能缓解**。这是硬上限的固有代价，不偷偷按缓存命中预留。
3. **默认策略**：`default_max_output_tokens=2048`、`max_output_tokens_cap=8192`、`min_output_tokens=256`、`allow_output_clamp=false`。
4. **opt-in `allow_output_clamp`（Core v1）**：
   - 触发：按 `out_req` 预留失败（任一绑定账户余额不足），但为同一请求按 `min_output_tokens` 计算的预留可被所有绑定账户满足。
   - 行为：同一事务中把 `out_eff` 降到可负担的最大输出（对绑定账户的最小 headroom 取整），将 `out_eff` 注入上游；响应头 `X-RunLedger-Output-Clamped: true`、`X-RunLedger-Effective-Max-Output: N`；Step/Attempt 记录 `requested_max_output_tokens`/`effective_max_output_tokens`（DDL 可后补列，或写 `run_events`/payload；M0 可将其放入 attempt usage/metadata）。
   - 若连 `min_output_tokens` 都不可负担 → 402 `run_budget_exceeded`；若输入预留本身超过 headroom → 402（clamp 无济于事）。
   - **默认关闭**：关闭时超额直接 402；不允许静默降低输出上限。
   - 实现：clamp 路径使用“同事务按固定顺序锁定绑定账户 → 读余额 → 计算可负担输出 → 精确更新”；非 clamp 路径继续用条件 UPDATE `reserve-if-fits`。Run 锁内不得做 tokenizer 计算/DB 价格查询/网络调用；价格/上界在事务前算好或来自内存快照。
5. **透明性**：Run 摘要/错误体暴露 `reserved_micros`、`reserve_breakdown`、`needed`/`remaining`；长上下文 Agent 的编排器应设置合理 Run 上限。
6. **不完整 usage 暂估**：无终态 usage 合同按预留上限暂估；clamp 开启时该上限更小，降低中断成本（ADR-0005）。
7. **不做**：Core v1 不默认按缓存命中预留、不自动软上限/透支、不默认 clamp、不基于 tokenizer 估算释放预留。P1 再评估供应商对账或显式软模式。

## Consequences

- 同一 Agent 在长上下文/高缓存命中场景下可用 Run 上限可能远低于“实际花费对应值”；这是有意的安全偏好。应通过提高 Run 上限/降低默认输出/opt-in clamp 缓解，而非放松不变量。
- clamp 改变生成长度，必须显式 opt-in 且加头；有头条/元数据才允许作为产品行为。
- 测试需覆盖数字例子的预留/实际计算，防实现偏离公式。

## Verification

- C1 并发预算/overshoot；C1b clamp 开/关、默认 2048、上限 8192、低于 min 402、无锁内 DB/tokenizer 调用；C8 价格/usage 精确计算。
