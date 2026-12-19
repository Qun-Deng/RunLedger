# 本地开发环境（已配置）

> 配置/验证日期：2026-12-19。环境已配置完成，M1 已实现并通过全量测试（详见 §3.1）；本文件记录工具链版本、启动/检查命令与排障注意事项。

## 1. 已验证的工具链

| 组件 | 实际位置/版本 | 说明 |
|---|---|---|
| **JDK 25 LTS** | `C:\Users\29146\.jdks\temurin-25.0.5.1`（Temurin `25.0.5.1+2-LTS`） | 便携安装；不改系统默认 JDK。环境脚本优先选它 |
| 其他已装 JDK | JDK 21（Microsoft，`JAVA_HOME` 原值）、JDK 27（`C:\Program Files\Java\jdk-27.0.1.1`） | 仅作为 fallback；ADR-0011 目标仍是 JDK 25 |
| **Maven Wrapper** | 项目根 `mvnw.cmd` / `mvnw`；Maven **3.10.2** | 由 `.mvn/wrapper/maven-wrapper.properties` 固定；`.mvn/maven.config` 把本地仓库固定到项目内 `.m2/repository` |
| Maven Wrapper 分发缓存 | `.m2/wrapper/dists/apache-maven-3.10.2/...` | 已移入项目目录，wrapper 无需重新下载 Maven |
| **Docker Desktop** | 29.5.2（daemon 已启动） | `scripts/start-deps.ps1` 会在 daemon 未运行时尝试自动启动 Docker Desktop |
| **Docker API 桥接** | 容器 `runledger-docker-proxy`（`alpine/socat`），仅绑定 `127.0.0.1:2375` | **Testcontainers 2.0.5 在 Windows 上硬编码寻找 `docker_engine` 管道，无法识别 Docker Desktop 29 的 `dockerDesktopLinuxEngine`**；此容器把 `/var/run/docker.sock` 桥接到本地 TCP。仅限 localhost 开发用，不要暴露到外网。`env.ps1` 在未设置 `DOCKER_HOST` 时使用该地址 |
| **PostgreSQL 16** | Docker 容器 `runledger-pg16`（`postgres:16-alpine`，PostgreSQL 16.16） | `localhost:55432`；卷 `runledger_pgdata`；`--restart unless-stopped` |
| 数据库 | `runledger` / 用户 `runledger` / 密码 `runledger` | **仅本地开发**，不要复用到任何共享环境 |
| M0 Schema / Flyway | 应用已通过 Flyway 执行 `V1__init.sql` + `V2__steps_completed_at_terminal_only.sql` | 17 张应用表 + `flyway_schema_history`；M0 独立 SQL 见 `migrations/0001_init.sql`；V2 使 `retryable_failed` 成为非终态（`completed_at IS NULL`） |
| Maven Central | 可达（wrapper 及依赖下载已验证） | 首次拉依赖可能较慢 |
| 本机 psql | 未安装 | 通过 `docker exec -it runledger-pg16 psql -U runledger -d runledger` 使用容器内 psql |

> 说明：JDK 25 ZIP 从 Adoptium 官方 GitHub 下载（Temurin 25.0.5.1，141 MB）。没有改动系统 `JAVA_HOME`；环境变量只在运行 `. .\scripts\env.ps1` 的那个 shell 会话中生效。

## 2. 一键命令

在项目根目录打开 PowerShell（Windows PowerShell 5.1 或 PowerShell 7 均可）。

### 2.1 启动数据库 / 首次建 schema

```powershell
# 若执行策略阻止 .ps1，先用 Bypass 启动一个会话，或仅对当前进程放行：
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

# 启动 Docker Desktop（如未运行）、启动/创建 runledger-pg16 容器与 runledger-docker-proxy 桥接；
# 若空库，则原子应用 migrations/0001_init.sql
.\scripts\start-deps.ps1 -Migrate

# 已有 schema 时再运行 -Migrate 会跳过并提示，不会破坏数据
.\scripts\start-deps.ps1
```

也可以不通过 `-File` 方式：

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-deps.ps1 -Migrate
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\check-env.ps1
```

### 2.2 加载 Java/Maven/DB 环境变量

```powershell
# 必须用点（dot-source）才会进入当前 shell
. .\scripts\env.ps1

# 等效的 Bypass 会话（交互式）
powershell.exe -NoProfile -ExecutionPolicy Bypass -NoExit -Command ". .\scripts\env.ps1"
```

`env.ps1` 设置：

- `JAVA_HOME` / `PATH`：优先 JDK 25；找不到时 fallback 到 JDK 27/21 并给出警告；
- `MAVEN_USER_HOME=<repo>\.m2`（Maven Wrapper 分发缓存也落在项目内）；
- `DOCKER_HOST=tcp://127.0.0.1:2375`（仅当调用环境尚未设置 `DOCKER_HOST` 时；供 Testcontainers 与 Docker CLI 走本地桥接）；
- `SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:55432/runledger`、`SPRING_DATASOURCE_USERNAME=runledger`、`SPRING_DATASOURCE_PASSWORD=runledger`；
- `PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD` 与 `RL_DB_*`。

### 2.3 检查环境

```powershell
.\scripts\check-env.ps1
```

2026-12-19 实际运行结果：

- `[OK] JDK 25 active`（Temurin 25.0.5.1）
- `[OK] Maven 3.10.2 via wrapper, running on Java 25`
- `[OK] Docker 29.5.2`
- `[OK] container runledger-pg16 is running` + `PostgreSQL 16.16`
- `[OK] M0 schema present (17 tables)`

### 2.4 psql 与连接

```powershell
docker exec -it runledger-pg16 psql -U runledger -d runledger
# 或
docker exec -it runledger-pg16 psql -U runledger -d runledger -c "\dt"
```

JDBC URL（已写入环境变量）：

```text
jdbc:postgresql://localhost:55432/runledger
```

## 3. M0 Schema 行为与 M1 验证

1. **迁移可原子执行**：空 schema 下 `psql -v ON_ERROR_STOP=1 -1 -f migrations/0001_init.sql` 成功；得到 17 张表。
2. **10 项负向冒烟测试全部按预期失败**（用最小夹具验证后已清空夹具，数据库现在是干净 schema + 空表）：
   - 无上限账户原地改为有限额 → 触发器拒绝（`budget account tracked mode is immutable`）；
   - 已关闭账户重开 → 触发器拒绝；
   - `ledger_entries` UPDATE → append-only 触发器拒绝；
   - `price_books` UPDATE → 不可变触发器拒绝；
   - 活跃 Attempt 清空 lease → CHECK 拒绝；
   - 同 Step 插入第二个活跃 Attempt → 部分唯一索引拒绝；
   - run-scoped key 带 `runs:create` → CHECK 拒绝；
   - `loop_blocked_at` 非空但 `loop_suspected_at` 为空 → CHECK 拒绝；
   - capture 密文超过 4 MiB + 64 B → CHECK 拒绝；
   - `state='in_progress'` 但 `completed_at` 非空 → CHECK 拒绝。
3. 本地 dev 库已通过真实应用启动由 Flyway 应用 V1+V2（`flyway_schema_history` 两条成功记录，18 张表含历史表），可用于直接运行 `RunLedgerApplication`；M1 集成测试仍使用独立 Testcontainers `postgres:16-alpine` 实例，不污染 dev 数据。

### 3.1 M1 已实现并验证（2026-12-19）

M1 工程已落地（`Spring Boot 4.2.0` / Java 25 / Maven Wrapper 3.10.2），并完成以下实跑验证：

- `mvnw.cmd -B -ntp clean test`：**47 tests，0 failures / 0 errors**（Flyway 3、ErrorResponses 3、C10b SDK 4、协议内核 11、SSE 单元 11、SSE jqwik 1、真实 Tomcat harness + C4 探针 14）。
- `maven-enforcer-plugin` 校验 JDK ≥ 25 通过；Spring Boot/Tomcat 在随机端口真实启动；**Flyway** 将 V1 + V2 应用到 Testcontainers PostgreSQL 16（17 张应用表 + Flyway 历史表）。
- **C4 延迟提交探针**：裸 socket 证明首个语义事件前网关没有发出任何 HTTP 字节；上游 prelude 后 EOF → 502 JSON；prelude 事件数超过 64 / 字节数超过 256 KiB → 502 `prelude_limit_exceeded`；空内容 `[DONE]` 在终态提交；refusal delta 立即提交；提交后 EOF → 200 SSE + 流内错误且无 `[DONE]`。
- **请求/响应边界**：请求体 > 10 MiB → 413；非流式上游响应 > 16 MiB → 502；流式客户端未请求 `stream_options.include_usage` 时，网关向上游注入 `include_usage=true` 但对客户端隐藏合成的 usage-only chunk；客户端写断连与上游读失败已分开处理。
- **C10 差分**：直连上游与经网关的 SSE 事件 data 序列逐条一致；文本、reasoning、tool_calls（含分片 arguments）、finish_reason、usage 重建一致。
- **OpenAI Java SDK 5.10.0** 经真实 harness 完成 non-stream、stream、工具调用；C10b 验证 SDK 默认重试 409、遵循 `x-should-retry: false/true`、402 不重试（含“裸 409 会被重试”的负向对照）。
- Harness 默认关闭（`runledger.m1.protocol-harness.enabled=false`）；当前测试通过属性开启，数据面完整鉴权/账本接入属于 M2/M3。

> 说明：Testcontainers 2.0.5 在 Windows 的 Npipe 探测与 Docker Desktop 29 的 `dockerDesktopLinuxEngine` 不兼容；`runledger-docker-proxy` 本地桥接是已采用的 workaround。真实 Linux/CI 环境仍可直接使用原生 Docker socket，届时无需设置 `DOCKER_HOST`。

## 4. 常用维护命令

```powershell
# 查看容器日志/状态
docker ps -a --filter name=runledger-pg16
docker logs --tail 50 runledger-pg16

# 重置本地 schema（仅 dev，会丢数据）
docker exec runledger-pg16 psql -U runledger -d runledger -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"
.\scripts\start-deps.ps1 -Migrate

# 停止/启动容器（保留数据卷）
docker stop runledger-pg16
docker start runledger-pg16

# 彻底删除（含数据卷；谨慎）
docker rm -f runledger-pg16
docker volume rm runledger_pgdata
```

## 5. 环境注意事项

- **执行策略**：本机 PowerShell 默认阻止未签名 `.ps1`；脚本通过 `powershell.exe -ExecutionPolicy Bypass -File ...` 或当前进程 `Set-ExecutionPolicy -Scope Process Bypass` 运行。不要为此永久降低系统策略。
- **沙箱**：某些 agent 沙箱无法访问 Docker 命名管道；`check-env.ps1`/`start-deps.ps1` 需在普通用户 PowerShell 或带 Docker 访问权限的 shell 中运行。本文档中的验证是在有 Docker 访问权限下执行的。
- **Maven 仓库**：`.mvn/maven.config` 将 `maven.repo.local` 设为相对路径 `.m2/repository`，所以请在项目根目录运行 `mvnw`；`.m2/` 已在 `.gitignore` 中。
- **Maven Wrapper**：`MAVEN_USER_HOME` 指向项目 `.m2`，wrapper 分发包已在其中；如果删除了 `.m2/wrapper`，wrapper 会从 Maven Central 重新下载（已验证网络可达）。
- **Docker 自动启动**：没有修改 Docker Desktop 的全局 AutoStart 设置；但容器设置了 `--restart unless-stopped`。机器重启后若 daemon 未运行，执行一次 `start-deps.ps1` 即可；该脚本也会恢复 `runledger-docker-proxy`。Docker Desktop 可能在一段时间空闲后退出，若 `mvnw test` 报 Testcontainers 找不到 Docker，先运行 `start-deps.ps1` 并重新 dot-source `env.ps1`。
- **Testcontainers 运行方式**：需要先运行 `scripts/start-deps.ps1`（启动桥接容器），再在已加载 `env.ps1` 的 shell 中运行 `.\mvnw.cmd test`，否则测试 JVM 拿不到 `DOCKER_HOST=tcp://127.0.0.1:2375`。
- **JDK 选择**：JDK 27 在本机已安装且晚于 25，但 ADR-0011 目标是 25 LTS；如果安装/配置 JDK 25 后仍显示别的版本，先执行 `. .\scripts\env.ps1` 再运行命令（新开的终端也要重新 dot-source）。
- **M0 DDL 与 Flyway**：M1 已将 M0 DDL 原样纳入 `src/main/resources/db/migration/V1__init.sql`；`migrations/0001_init.sql` 保留为 M0 契约快照，后续 schema 变更必须新增 Flyway 版本迁移，不要修改已应用迁移。
