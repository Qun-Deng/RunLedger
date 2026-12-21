# ADR-0011: Java 运行时与 Web 栈

- Status: Accepted
- Date: 2026-12-19
- Related: ADR-0001, ADR-0003, ADR-0004, ADR-0007

## 约束

上游模型可能长时间持续输出。网关必须控制客户端收到 HTTP 200 的时点，同时避免让长连接占用数据库事务。账本需要行锁、条件更新和可独立验证的结算顺序。

## 决策

- **Java 25、Spring Boot 4.2 和虚拟线程**：用阻塞式请求处理表达流式状态机。通过 Maven Wrapper 构建，依赖版本见 [pom.xml](../../pom.xml)。
- **Spring MVC 与 Servlet**：直接控制 `HttpServletResponse`。在首个语义事件出现之前只缓冲前导事件，不提前写入成功状态或字节。提交前仍可返回正常错误状态，提交后只允许流内报错或终止。
- **OkHttp 与增量 SSE 解析**：禁用自动重定向，保留每次 Attempt 的取消句柄。断线与主动取消分开处理，详见 [ADR-0004](0004-idempotency-capture-and-disconnect.md)。
- **PostgreSQL 16、JdbcClient 和 Flyway**：通过 SQL 直接表达固定锁序、`UPDATE ... RETURNING` 与 `FOR UPDATE SKIP LOCKED`。账本与 Capture 各自使用 HikariCP 连接池；等待上游输出期间不持有账本连接或跨网络事务。
- **取消传播**：使用独立的 PostgreSQL 连接接收 `LISTEN/NOTIFY`，以轮询补偿通知中断。取消的是在途请求，不是回滚已经发生的模型费用。

## 取舍与验证

虚拟线程降低等待网络时的平台线程占用，但不会消除数据库锁竞争。使用直接 SQL，而不是由 ORM 推断加锁和写入顺序。流式响应也不依赖可能提前提交 HTTP 头的自动输出机制。

[真实容器测试](../../src/test/java/com/runledger/harness/ProtocolHarnessIntegrationTest.java)检查提交点，[生命周期测试](../../src/test/java/com/runledger/runtime/M3ResilienceAndLifecycleIntegrationTest.java)覆盖取消与恢复，[SDK 测试](../../src/test/java/com/runledger/protocol/OpenAiJavaSdkRetryContractTest.java)检查重试行为。基准使用 `-XX:+UseZGC`，内存与停顿记录见[实测报告](../06-benchmark-and-demo.md)。
