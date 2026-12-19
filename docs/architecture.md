# 系统架构

Asteria 将调度和业务执行分开。Broker 接收管理请求、生成执行计划、选择 Worker，并将任务状态写入 MySQL。Worker 主动连接各个 Broker，在本地执行处理器。业务应用只需接入 Worker，无需直接访问调度数据库。

```mermaid
flowchart LR
    client[调用方] -->|HTTP| broker[Broker 集群]
    broker <-->|事务与租约| db[(MySQL)]
    broker <-->|Netty RPC| workers[Worker 集群]
    workers --> handlers[业务处理器]
```

## 从任务定义到执行结果

1. **发布配置**　Trigger 保存草稿。发布时校验配置并生成版本，执行记录引用该版本。启用后的 Trigger 可以按计划运行，也可以通过 HTTP 手动触发。
2. **确定触发时点**　定时任务的 Schedule 生成持久化的 Occurrence。Broker 认领到期记录，并通过唯一约束防止同一个时点重复创建根 Run。手动触发直接创建 Run，可以使用请求键去重。
3. **创建执行记录**　Run 表示一次完整运行。普通任务包含一个 Job，工作流中的 Job 对应 DAG 节点。单目标 Job 创建一个 Task，广播 Job 按目标创建多个 Task。
4. **授权与分发**　Broker 选择合格的 Worker，在事务内创建 TaskAttempt 并分配令牌，提交后再发送 RPC。重试沿用逻辑 Task 的 `executionId`，换用新的尝试编号和令牌。
5. **结果聚合**　Worker 上报状态，Broker 验证当前授权并持久化结果。广播只汇总本次固定的目标集合。DAG 根据前置节点的结果推进后继，全部节点收敛后确定 Run 的最终状态。

## 接入业务处理器

在 Spring Boot 应用中引入 `dev.asteria:asteria-worker-starter`，使用与 Broker 相同的项目版本。将实现 `TaskExecutor` 的类注册为 Spring Bean，并通过 `@AsteriaExecutor("echo")` 指定应用内唯一的处理器名。

处理器从 `TaskContext.getParameters()` 读取 JSON 参数，用 `setResult()` 写入结果。业务方可从上下文读取 `executionId` 和 `attemptNo`，分别用于去重和追踪单次尝试。可运行的实现见 [EchoExecutor](../asteria-example/src/main/java/dev/asteria/example/EchoExecutor.java)。

## 时间计划

| 类型 | 下一次触发的依据 |
|---|---|
| `MANUAL` | 调用方发起手动执行 |
| `CRON` | Cron 表达式和时区，默认 UTC |
| `FIXED_RATE` | 上一个计划时点加固定间隔，执行变慢时可能产生积压 |
| `FIXED_DELAY` | 上一次运行完成后的反馈时间加固定间隔 |

补窗线程按未来 10 秒筛选需要生成时点的计划。认领线程每轮最多读取 64 个候选时点，预读未来 400 毫秒内的最近时点以安排下次唤醒。没有候选时最多等待 400 毫秒。已认领任务且本页没有未来时点时，100 毫秒后继续查询。未到期的记录在唤醒后重新查询，不提前授权。不同桶可由最多 4 个线程并行处理，同一批中的同桶记录依次认领。每次认领独立检查计划版本、桶授权和到期条件，创建 Run 的事务提交后才交给派发线程。

切换 Broker 后，新节点从持久化记录恢复未决工作。实际分发时间还受扫描间隔、事务耗时和可用执行容量影响。

## 多 Broker 协作

集群将调度所有权划分为 64 个桶。每个桶记录当前 Broker、进程实例、租约截止时间和所有权版本 Epoch。同名 Broker 重启后获得新的实例身份。写入业务状态前，事务按数据库时间校验会话和桶授权。同一进程中，查询发出前已经排队的会话检查可以共享一次专用连接的身份查询。查询期间或之后到达的检查需要新查询。桶行加锁后和提交前分别校验授权。

同一 Broker 可将已就绪的 `ACTIVE` 桶按每组最多 8 个续租。批次跳过正被其他事务锁定的桶，未确认的桶按单桶路径复核。每个桶仍单独匹配持有者、实例、Epoch、状态和原到期时间。Worker 的执行租约独立续期，每个请求按当前 Attempt 与令牌确认。

正常再均衡先排空待迁移桶的工作，再转移所有权。若规划器看到交接意图已完成，但先前读取的桶仍属于同一来源实例和原 Epoch，则推迟到下一次刷新重新规划，避免将已交接的桶计入原节点的保留配额。故障接管则等待原租约失效，取得新 Epoch 后先恢复未决工作，桶进入 `ACTIVE` 后才接受正常调度。协调再均衡的租约、桶租约和单次任务的执行租约相互独立。

## Worker 选路与背压

Broker 根据应用名、处理器、标签和在线状态筛选候选 Worker。支持随机、轮询、指定节点、一致性哈希和自适应选路。自适应策略使用心跳中的容量和执行指标，并考虑当前 Broker 尚未被心跳反映的派发量。

Worker 使用有界执行池。容量不足时，Broker 可以将 Task 持久化为 `DELAYED`，等到下次允许派发的时间再尝试。桶的延期额度或任务的延期次数耗尽后会明确拒绝或终止。不同 Broker 之间没有全局实时容量预约，最终仍需 Worker 检查本地容量。

## 模块

| 模块 | 职责 |
|---|---|
| `asteria-common` | 通用类型、时间、序列化和可观测性 |
| `asteria-protocol`、`asteria-remote` | 消息契约、帧编解码、连接与请求应答 |
| `asteria-storage` | MySQL 数据访问、Flyway 迁移、事务授权与状态转换 |
| `asteria-broker-core`、`asteria-broker-server` | 调度、集群管理、HTTP 接口与 Broker 启动入口 |
| `asteria-worker-core`、`asteria-worker-starter` | 执行、心跳、结果上报和 Spring Boot 自动配置 |
| `asteria-example` | 可运行的 Worker 与回显处理器 |
| `asteria-test` | 跨模块集成、真实进程和故障恢复测试 |

参见 [HTTP API](api.md)、[数据模型](database-schema.md)和[故障恢复语义](reliability-guarantees.md)。
