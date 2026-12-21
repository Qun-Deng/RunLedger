# 数据库迁移

应用启动时由 Flyway 按顺序应用 [运行时迁移](../src/main/resources/db/migration/)。新环境使用空的 PostgreSQL 16 数据库即可，**不要先手工导入 SQL**。

| 版本 | 内容 |
| --- | --- |
| [V1](../src/main/resources/db/migration/V1__init.sql) | 初始表、约束与账本不可变触发器 |
| [V2](../src/main/resources/db/migration/V2__steps_completed_at_terminal_only.sql) | 限制 Step 的完成时间只能出现在终态 |
| [V3](../src/main/resources/db/migration/V3__runs_idle_ttl_seconds.sql) | Run 空闲超时 |
| [V4](../src/main/resources/db/migration/V4__api_keys_admin_scopes.sql) | 限制 Run 专用密钥的管理权限 |

此目录的 [0001_init.sql](0001_init.sql) 是初始结构快照，保留给开发脚本的显式 `-Migrate` 模式，不能代替完整的 Flyway 版本链。变更结构时追加新版本，不要修改已应用的迁移。
