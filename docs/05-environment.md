# 本地运行与 API 示例

本地演示和 Compose 服务是两条独立路径。前者自动运行五项检查并退出；后者持续提供 HTTP 接口。两者默认都占用 PostgreSQL 主机端口 `55432`，不要直接同时启动。

## 运行演示与测试

在 Windows 上安装 JDK 25、PowerShell 和 Docker Desktop，切到 Linux 容器。在仓库根目录按需执行：

```powershell
.\scripts\run-demo.ps1
.\scripts\run-bench.ps1
```

脚本会调用 [start-deps.ps1](../scripts/start-deps.ps1)，保留数据库容器 `runledger-pg16` 和数据卷 `runledger_pgdata`。另一个容器 `runledger-docker-proxy` 把 Docker API 转发到 `127.0.0.1:2375` 供 Testcontainers 使用。该端口能控制本机 Docker，仅在可信开发机上使用。脚本将两个容器设为自动重启；不用时可在未加载 `env.ps1` 的新终端执行 `docker stop runledger-docker-proxy runledger-pg16`。

运行 Java 测试：

```powershell
.\scripts\start-deps.ps1
. .\scripts\env.ps1
.\mvnw.cmd -B -ntp clean test
```

若 JDK 选择错误，先将 `RL_JAVA_HOME` 指向 JDK 25 安装目录。Linux 上使用 JDK 25 和可访问的 Docker daemon，直接执行 `./mvnw -B -ntp clean test`。测试通过 Testcontainers 创建自己的数据库，不需要手动导入 SQL。

## 启动 Compose 服务

[Compose 配置](../docker-compose.yml) 会启动 PostgreSQL、网关和 Prometheus。它包含开发用凭据、示例价目表和初始化策略，端口默认不只绑定回环地址。只在隔离开发环境使用，不要直接暴露到公网。

```sh
docker compose up --build -d
docker compose ps
curl http://localhost:8080/actuator/health
```

健康状态应为 `UP`。访问 [Prometheus](http://localhost:9090/targets) 检查抓取状态。若另一个数据库已占用端口，在启动前用 `PG_PORT` 指定其他主机端口。`docker compose down` 停止服务并保留数据卷。

## 调用网关

以下 PowerShell 示例针对**首次启动、空数据卷**的 Compose 环境。先通过环境变量提供 `OPENAI_API_KEY`，实际生成可能产生费用。只想运行本地模拟上游时请使用上面的 `run-demo.ps1`。如果已经启动过 Compose，初始化器不会覆盖已有租户的上游配置，也不会重新签发明文密钥。

在首次 `docker compose up` **之前**设置：

```powershell
$env:RUNLEDGER_ADMIN_OPERATOR_TOKEN = [guid]::NewGuid().ToString('N')
$env:RUNLEDGER_DEV_SEED_OUTPUT_FILE = '/tmp/runledger-dev.env'
docker compose up --build -d
```

等待网关就绪。初始化器在容器内写入开发密钥，以下命令只取编排器密钥，不把它打印到终端。不要把密钥文件提交到仓库。

```powershell
$base = 'http://localhost:8080/v1'
$line = docker compose exec -T runledger cat /tmp/runledger-dev.env |
    Where-Object { $_ -like 'ORCHESTRATOR_API_KEY=*' }
if (-not $line) { throw '未找到首次初始化生成的编排器密钥' }
$auth = @{ Authorization = "Bearer $($line.Split('=', 2)[1])" }
$runBody = @{
    agent = 'quickstart'
    budget = @{ limit_micros = 100000; currency = 'USD' }
    limits = @{ max_steps = 3; deadline_seconds = 300 }
    routing = @{ alias = 'demo-agent' }
    mint_run_scoped_key = $true
} | ConvertTo-Json -Depth 4
$run = Invoke-RestMethod -Method Post -Uri "$base/runs" -Headers $auth `
    -ContentType 'application/json' -Body $runBody
```

编排器保留 `$auth`，只向 Agent 交付本次 Run 的凭据。相同请求重试时复用原键；新一步必须生成新键。

```powershell
$headers = @{
    Authorization = "Bearer $($run.run_scoped_key)"
    'X-Run-Id' = $run.id
    'Idempotency-Key' = [guid]::NewGuid().ToString('N')
}
$chat = @{
    model = 'demo-agent'
    stream = $false
    max_tokens = 64
    messages = @(@{ role = 'user'; content = 'Reply with OK.' })
} | ConvertTo-Json -Depth 4
Invoke-RestMethod -Method Post -Uri "$base/chat/completions" -Headers $headers `
    -ContentType 'application/json' -Body $chat
Invoke-RestMethod -Uri "$base/runs/$($run.id)/steps" -Headers $auth
Invoke-RestMethod -Uri "$base/runs/$($run.id)/ledger" -Headers $auth
Invoke-RestMethod -Method Post -Uri "$base/runs/$($run.id)/complete" -Headers $auth
```

查看 `reconciliation.matches` 确认逐笔重建的金额与账户一致。这里的金额来自开发价目表，不代表供应商发票。需要中途终止时使用 `POST /v1/runs/{id}/cancel`，关闭客户端连接并不等价于取消。
