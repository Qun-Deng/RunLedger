# ADR-0011: Java 运行时、Web 栈与工程约束（替代原 Go 方案）

- Status: Accepted (supersedes the earlier Go runtime choice in design docs)
- Date: 2026-12-19
- Related: ADR-0001, ADR-0003, ADR-0004, ADR-0007

## Context

项目原设计默认 Go + Postgres 单二进制。用户明确希望以 **Java** 完成项目，求职主栈也是 Java。RunLedger 的瓶颈是**事务正确性、状态机与流式协议语义**，而非微秒级转发；Java 25 LTS 的虚拟线程已能自然承载大量长连接 SSE。关键在于：

- 必须继续使用 PostgreSQL 的精确行锁、`UPDATE ... RETURNING`、`FOR UPDATE SKIP LOCKED`、`LISTEN/NOTIFY` 和 `advisory lock`；
- 延迟提交点（prelude 缓冲、首段语义事件前不发 200）不能被 Web 框架提前 flush 破坏；
- 流式转发期间绝不能持有 JDBC 连接/事务；
- 真实 OpenAI Java SDK 同样默认重试 `408/409/429/>=500` 并识别 `x-should-retry`（ADR-0007/C10b）。

## Decision

1. **JDK 与构建**
   - **JDK 25 LTS**（2025-09，当前 LTS）为默认目标；如环境限制，可退回 JDK 21 LTS（但 JDK 21 仍存在 `synchronized` 虚拟线程 pinning；JEP 491 在 JDK 24 交付，基本消除该 pinning）。
   - JVM 参数使用 `-XX:+UseZGC` 即可；ZGC 自 JDK 24 起默认分代，`-XX:+ZGenerational` 已废弃/移除，**不要照抄旧版参数**。压测报告记录堆、RSS、GC pause 曲线，不把“低内存/毫秒启动”当作 Java 版目标。
   - 构建用 Maven（带 wrapper；Gradle 等价），产出一个 Spring Boot 可执行 jar/容器镜像，不做 GraalVM Native Image（v1）。
2. **Web/HTTP 栈**
   - **Spring Boot 4.2.x（截至 2026-11 的稳定线；上线前锁具体 patch）+ Spring MVC + 虚拟线程**，不引入 WebFlux/R2DBC。
   - SSE 流式端点**直接写 `HttpServletResponse`**，在虚拟线程上阻塞读上游、逐事件 flush；在首个语义事件到达前不设置/提交 200、不写任何字节，也不使用会提前提交的 `SseEmitter` / `StreamingResponseBody` / 返回 `Flux<ServerSentEvent>`。
   - 若 MVC/Tomcat 的响应机制在测试中仍提前提交，退回原生 Servlet（或 Jetty/Undertow handler）实现流式端点；该点由 C4 在真实容器上验证。
   - 非流式端点和控制面可用常规 Spring MVC；错误在提交前通过正常状态码返回，提交后只能流内错误/终止，不得伪造 `[DONE]`。流式控制器必须自行捕获异常：提交前 `response.reset()` 后写错误状态/JSON，提交后写流内错误并关闭，绝不让异常冒泡到 Spring 默认错误处理再次写已提交响应。
3. **上游 HTTP 客户端**
   - 默认 **OkHttp**（显式 `followRedirects(false)`/`followSslRedirects(false)`）：`readTimeout` 表达 idle-chunk timeout，`Call.cancel()` 传播取消；TTFT 超时、单次尝试超时、Run deadline 用调度器触发 `Call.cancel()` 并关闭响应体。
   - `java.net.http.HttpClient` 也可行，但必须自行实现首语义超时/idle 读超时的可靠取消与竞态测试；不作为默认，避免在“读超时/取消”上引入额外实现风险。
   - 流读取用 SSE 增量字节解析器（复用 byte buffer，避免逐字节 `String` 拼接）；事件在语义提交前仅进入 prelude 缓冲（上限/超限规则见 ADR-0003）。
4. **数据库与事务**
   - PostgreSQL 16+，**pgjdbc** + HikariCP；SQL 用 Spring `JdbcClient`（或 jOOQ，二选一，不混用 ORM）。**禁止 JPA/Hibernate** 作为账本/状态机访问路径。
   - **两个连接池**：账本池（示例 20，短事务）+ capture 池（示例 4–8，短连接超时，独立事务）；流式转发期间不占用任何连接。`step_responses` 绝不进入账本事务。
   - 每个副本用一个专用**平台线程** + 非池化 `PGConnection` 执行 `LISTEN run_events`（pgjdbc `getNotifications()`）；断线重连后全量重载活跃 Run；同时保留对本地在途 Run 的 1s 兜底轮询（ADR-0003/取消语义）。
   - Migrations 用 **Flyway**；M0 的 `migrations/0001_init.sql` 进入 M1 时作为 `V1__init.sql` 迁移内容纳入资源目录，执行前在 PG16 冒烟。
   - 账本金额用 `long` micros，禁止浮点；SQL 层保留 `FOR UPDATE` 固定锁序、`UPDATE ... RETURNING`、`FOR UPDATE SKIP LOCKED`。
5. **并发/取消模型**
   - 每个 HTTP 请求/流在虚拟线程上执行；每个 Attempt 维护独立取消句柄（`AtomicBoolean`/`Call`/`ScheduledFuture`），取消来源：客户端断连、Run cancel 的 LISTEN 通知、deadline、idle/TTFT 超时、关闭信号。
   - 客户端断连语义按 ADR-0004：`IOException`/写失败视作客户端已断开；默认继续读上游到终态（受 `detached_stream_limit` 信号量约束），拿不到名额才取消上游。是否用 Servlet 异步监听提前感知断连作为实现优化，不改变语义。
   - 不使用 `synchronized` 包裹阻塞 IO；共享状态用不可变对象/显式锁；lease 续期用调度器，不依赖虚拟线程调度细节。
6. **测试栈**
   - JUnit 5 + AssertJ + Testcontainers（真实 PostgreSQL 16）+ MockWebServer/WireMock + jqwik（属性/fuzz）+ Awaitility。
   - **C10b 主测 OpenAI Java SDK（当前 5.x）**：默认重试 409、遵循 `x-should-retry`；如 CI 方便，加 Python/TypeScript SDK 作为跨语言负向对照（不阻塞主线）。
   - 崩溃注入可用 failpoint/子进程强杀、Testcontainers 网络故障；性能用 k6/wrk 对网关，JVM 侧收集 GC（`-Xlog:gc*`）/JFR/RSS。
7. **明确不做**
   - 不引入 WebFlux+R2DBC、JPA/Hibernate、GraalVM Native Image、Spring Cloud 网关、消息队列；不为了“像 Go”而自造 HTTP 服务器。
8. **语言无关部分**
   - 账本/状态机/DDL/ADR 的协议与数据库契约不变；语言仅影响数据面实现与测试脚手架。若未来切换 Go，只需重写运行时与 Web/HTTP 客户端层，语义契约保持一致。

## Consequences

- 启动与基础内存高于 Go（JVM 常见秒级启动、百 MB 级 RSS），但这是长生命周期多副本服务；基准报告需给出实际 RSS、GC pause 与吞吐/尾延迟，不用 Go 的单二进制数字作为目标。
- 必须显式验证 Spring/Tomcat 的延迟提交行为；这是 M1 的硬门槛（C4）。
- 依赖 OkHttp、Spring Boot、pgjdbc、Flyway、HikariCP、OpenAI Java SDK；版本锁定在 M1 build 文件中。
- Java 虚拟线程 + 阻塞 JDBC 的模式成立的前提仍是“流式期间不持连接/事务”，不能因虚拟线程看起来便宜而破坏。

## Rejected alternatives

- **继续 Go**：用户主栈不符；Java 25 已解决虚拟线程 pinning，正确性项目无需为微秒级转发切换语言。
- **WebFlux + R2DBC**：账本需要复杂行锁事务、LISTEN/advisory lock 与同步状态机；R2DBC 生态/可读性成本高，收益不匹配。
- **JPA/Hibernate**：难以精确表达固定锁序、`SKIP LOCKED`、条件 UPDATE、`RETURNING` 与部分索引语义。
- **SseEmitter/StreamingResponseBody**：易提前提交 200，破坏提交前透明 failover。

## Verification

- C4（Spring MVC/Tomcat 真实容器上提交前无 200/字节泄漏、可回退）、C6（断开/继续/孤儿流）、C7（LISTEN/NOTIFY 跨副本取消 + 1s 兜底）、C9/C10/C10b（SSE fuzz、OpenAI Java SDK 重试契约）、基准（RSS/GC/尾延迟）。
