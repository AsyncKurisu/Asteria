# MySQL 数据模型

Broker 启动时通过 Flyway 初始化或升级 MySQL。迁移按版本号执行，包含 [SQL 迁移](../asteria-storage/src/main/resources/db/migration)（V1–V7、V23）和 [Java 迁移](../asteria-storage/src/main/java/db/migration)（V8–V22）。[V23](../asteria-storage/src/main/resources/db/migration/V23__manual_request_keys.sql) 为手动请求增加映射表，无需回填历史 Run。

## 主要表与约束

| 表 | 数据与约束 |
|---|---|
| `ast_manual_requests` | `request_key VARBINARY(128)` 主键，按字节区分大小写。`run_id CHAR(36)` 唯一外键指向 `ast_runs.id`。与 Run、Job 和 Task 同一事务插入。无自动清理，删除 Run 前须考虑映射的外键和重试期限 |
| `ast_applications`、`ast_workers`、`ast_worker_presence` | 应用和 Worker 定义、启停及 Broker 视角的在线信息。连接状态不决定业务结果 |
| `ast_triggers`、`ast_trigger_revisions` | 触发器、草稿及发布快照。运行按绑定版本解释 |
| `ast_workflows`、`ast_workflow_revisions` | 工作流定义及发布的 DAG 快照 |
| `ast_schedules`、`ast_occurrences` | 版本计划、触发时点。`(schedule_id, fire_time_ms)` 唯一，手动触发不占用定时记录 |
| `ast_runs`、`ast_jobs` | 根聚合与普通 Job 或 DAG 节点。`occurrence_id` 唯一防止同一非空 Occurrence 创建多个根 Run |
| `ast_tasks` | 逻辑身份、执行状态、重试窗口、当前授权、延期和版本。广播目标各有独立 Task |
| `ast_task_attempts` | 按 Task 和 attempt_no 追溯已授权尝试、执行租约、续租序号、令牌及授权桶 Epoch |
| `ast_task_manual_retries` | 人工重试版本、操作元数据与审计 |
| `ast_cluster_config`、`ast_brokers`、`ast_buckets` | 集群配置、Broker 会话、桶 owner、epoch、过期时间和状态 |
| `ast_bucket_transfers`、`ast_rebalance_control`、`ast_rebalance_intents` | 迁移记录、协调租约和持久意图。协调 Epoch 与桶 Epoch 分开 |

## 对账与恢复

从 Run 沿 Job、Task、Attempt 查询。分别按逻辑任务、去重的物理授权和终态计数。`DELAYED` 是持久等待状态，不能折算成已执行次数。重试不新增逻辑 Task。先查看授权桶和最新 Attempt，再判断是否在租约内、等待退避、已撤权或已终结。关键更新需要事务内所有权与版本校验，切勿直接更新状态或手动增加 Epoch。

升级前请备份 Flyway 历史、任务定义、全部执行记录和集群表。在同一份一致性快照中保留请求键与 Run 的对应关系。恢复时避免让多个集群同时写入同一个数据库。
