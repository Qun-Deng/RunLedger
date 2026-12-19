# ADR-0009: 信任模型与 run-scoped key

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0002, `docs/02-first-principles-and-design.md` §2.4

## Context

Run 级预算对“被委托的那次执行”是硬的，但任何拥有 `runs:create` 的 key 都可以开新 Run。若把 Run 预算宣传成不可绕过的安全边界，面试官一句“Agent 再开一个 Run 呢？”就会击穿。另一面，Agent 进程常暴露在不可信输入（prompt injection）下，不应持有创建/放宽 Run 的权限。

## Decision

1. **三类凭据边界（Core v1 + M4 补齐）**：
   - **平台运维凭据（Platform Operator，M4）**：独立配置的 `runledger.admin.operator-token`（默认空 = fail-closed 禁用），独占全局控制面资源写权限（`POST /v1/admin/tenants`、`/tenants/{id}/admin-keys`、`/providers`、`/price-books`、`/routes`）；租户级 API Key 试图写全局资源直接返回 `403 forbidden_platform_scope`。注册 Provider 与运行期 OkHttp DNS 解析均强制经过 `OutboundUrlValidator` SSRF 防护（默认拒绝 loopback/RFC1918/169.254 云元数据/CGNAT/ULA，仅显式配置 `allowed-private-hosts` 才放行自托管私网）。
   - **租户管理员 / 编排器 key**：非 run-scoped API key；租户管理员持 `admin:write`/`admin:read`（V4 迁移新增，且 DB CHECK 禁止 run-scoped key 持有），严格限定在自身 `tenant_id` 内管理 Project、Budget Epoch、Routing Policy、API Key、租户对账与 `admin_audit_log`；编排器持 `runs:create` 为任务创建 Run，受 `max_run_limit_micros`、`max_run_steps`、`max_run_deadline_seconds`、`max_active_runs` 约束。
   - **run-scoped key**：`api_keys.run_id` 非空；只能调用该 Run 的 `/v1/chat/completions` 与可选 `runs:read`/`runs:cancel`；**不能有 `runs:create` / `admin:read` / `admin:write`**（DDL CHECK 强制）；不能改 Run 上限/路由；调用其他 Run 或已结束 Run → 403/409。
   - 兼容模式：单 key 同时有 `runs:create` + `chat:invoke` 时，创建的每个 Run 受 key 创建限制；此时强制外层边界是 Project/Tenant 上限 + 创建策略，不把 Run cap 宣传成不可绕过。
2. **Run 上限定位**：委派预算/封顶（也是 Agent 可提前处理 402 的依据），不是防绕过边界；**Project/Tenant 上限 + `runs:create` 权限 + 创建策略** 才是外层边界。
3. **创建策略校验**：`limit_micros` 不得大于绑定 key 的 `max_run_limit_micros`；`max_steps`/deadline 不超过 key 上限；活跃 Run 数 ≤ `max_active_runs`；可选的严格模式在创建时检查 Project/Tenant 当前 headroom（不冻结全额）。
4. **项目/Tenant 绑定**：Run 的 `tenant_id` 来自 key；若 key 有 `project_id`，Run 的 project 必须与其一致；Run 只能绑定本 tenant 的账户 epoch（应用层校验，DDL 用 FK 指向账户行；需补集成测试防跨租户绑定）。
5. **key 存储与返回安全**：只存 prefix + SHA-256(secret+pepper)；明文只显示一次且响应强制 `Cache-Control: no-store` / `Pragma: no-cache`；Dev Seeder 绝不把明文 token 写入应用日志；`admin_audit_log` 只记 prefix 与配置摘要，不存明文密钥；run-scoped key 可随 Run 结束过期/撤销。
6. **权限矩阵（v1）**：
   - `POST /v1/admin/tenants`、`/tenants/{id}/admin-keys`、`/providers`、`/price-books`、`/routes`：Platform Operator token（+ Provider SSRF 校验）
   - `POST /v1/admin/projects`、`/budget-accounts/rotate`、`/routing-policies`、`/api-keys`：Tenant `admin:write`（非 run-scoped，强制 `caller.tenantId()` 隔离）
   - `GET /v1/admin/reconcile`、`/audit-logs`：Tenant `admin:read`/`admin:write`（仅本租户；Platform Operator 查 `/audit-logs` 可见全局）
   - `POST /v1/runs`：`runs:create`
   - `POST /v1/chat/completions`：`chat:invoke` + 匹配的 `X-Run-Id`（run-scoped key 还要匹配其 `run_id`）
   - `GET /v1/runs/{id}`、`/steps`、`/events`、`/ledger`：`runs:read` + 租户/项目/Run 归属校验
   - `POST /v1/runs/{id}/cancel`：`runs:cancel`（或本 Run 的 run-scoped key 若授予）
   - `POST /v1/runs/{id}/complete`：`runs:create`（非 run-scoped）
7. **DDL 强制**：`api_keys` 表 CHECK scopes 白名单（V4 含 `admin:read`/`admin:write`）、run-scoped 不含 `runs:create`/`admin:read`/`admin:write` 且含 `chat:invoke`；`runs.*_account_id` FK 到 `budget_accounts`；跨租户归属、Operator 分离与 SSRF 防护由集成测试验证。

## Consequences

- Agent 即使被 prompt injection 控制，也无法通过 run-scoped key 新开 Run 放大预算；但它仍能在该 Run 内消费到上限（硬上限仍是 Run cap）。
- 想给 Agent 更多预算必须由编排器创建新 Run（受 Project/Tenant 上限与创建策略约束）——责任边界清晰。
- 不实现完整企业 IAM/OIDC；P1 再加。

## Verification

- C12：run-scoped key 不能 `POST /v1/runs`；多个 Run 总花费受 Project/Tenant 上限；run-scoped key 不能跨 Run 调用；取消/完成权限。
