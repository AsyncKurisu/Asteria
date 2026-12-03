# 架构

Asteria 以 MySQL 持久化业务状态与调度所有权，以 Netty 双向连接执行任务。Phase 1 借鉴 Fluxion 的职责和业务层次后独立实现；当前仓库不包含 Fluxion 副本。

## 模块

| 模块 | 职责 |
|---|---|
| asteria-common | JSON、时间与线程基础工具 |
| asteria-protocol | 消息类型、DTO 和 wire 契约 |
| asteria-remote | Netty 帧编解码、请求响应和连接管理 |
| asteria-storage | JDBC Repository、状态转换、所有权事务和 Flyway |
| asteria-broker-core | Trigger、Schedule、Task、Workflow、Worker 选择与恢复 |
| asteria-broker-server | Spring Boot 启动、HTTP 管理入口和 Broker 生命周期 |
| asteria-worker-core | Executor、执行上下文、执行控制、报告和续租 |
| asteria-worker-starter | Worker 的 Spring Boot 接入与配置 |
| asteria-example | 可运行示例 Worker 与 Handler |
| asteria-test | 真 MySQL/Netty/多 JVM 场景和 HA 证据工具 |

模块是代码组织边界；业务能力可跨模块推进。后续开发仍须指定单一里程碑和 DESIGN/IMPLEMENT 模式。

## 业务链

```text
Trigger 草稿 → 发布不可变 Revision → 启用 Schedule
                                  ↓
Schedule → Occurrence → Run → Job → Task → TaskAttempt
                          ↑
                    Manual / Workflow
```

`TriggerService` 管理触发配置和发布；`ScheduleService` 与 `ScheduleCalculator` 计算并推进调度，Occurrence 保留一次到期事实，再生成聚合 Run。五段 Cron 先补秒 `0`，内部按六段处理；Fixed Delay 的下一次调度依赖完成反馈，不能简单改成 Fixed Rate。

Run 是一次触发的聚合；Job 是普通执行单元或 DAG 节点；Task 是逻辑 Worker 工作单元；TaskAttempt 是一次物理尝试。`TaskService` 负责分发、结果、重试和恢复衔接；`WorkflowService` 管理工作流定义与发布，`JdbcTaskStore.advanceWorkflow()` 在运行事务中检查依赖并推进节点。普通 Job 通常一个 Task；Broadcast 由 Broker 确定目标并创建多个 Task，全部成功才使 Job 成功。

Workflow 支持手动和定时触发及普通节点 DAG，不支持广播节点。重复和旧 Attempt 回调不得重复释放后继节点；Broadcast 重试不得重跑已经成功的目标 Task。

## 通信

Worker 主动连接配置中的每个 Broker，并分别注册、心跳。Broker 通过这些已有长连接下发任务；Worker 不提供供 Broker 主动连接的任务监听端口，配置中的 Worker port 是元数据。

协议当前为 v3，共 15 类消息：REGISTER/ACK、HEARTBEAT/ACK、DISPATCH_TASK/ACK、TASK_STARTED、TASK_SUCCESS、TASK_FAILED、CANCEL_TASK、CANCEL_RESULT、TASK_STOPPED、REPORT_ACK、LEASE_RENEW/ACK。协议版本及稳定消息码属于兼容契约，不能通过枚举顺序推导 wire code。

RPC ACK、业务开始、业务结束和结果入库是不同事实。断连或 ACK 超时不能直接证明执行失败；不确定状态由租约与恢复链处理。

## 存储和所有权

使用 MySQL、Flyway 与 JDBC，没有引入 MQ 或 Outbox。已发布 Migration 为 V1～V19：V1～V7 建立基础业务，V8 引入 Bucket，V9～V11 引入 Attempt 与人工重试，V12～V14 引入执行租约/LOST，V15～V19 增加 Bucket Lease/Epoch、Fencing、接管、恢复和自动 Rebalance。

V1～V7 是 SQL migration，V8～V19 包含 Java migration；部署时必须使用完整产物执行 Flyway，不能只复制 SQL 文件。升级只增加新 migration，不改旧 checksum，不通过重建数据库规避升级。

Broker `BrokerSession`、`BucketWriteGuard` 与持久化 Bucket 授权共同约束写操作。`BucketLeaseManager` 续租；`BrokerFailoverScanner` 接管过期 Bucket；`RecoveryScanner` 恢复过期执行。正常 Rebalance 通过协调租约、迁移意图与排空推进，详见 [Broker HA](broker-ha.md)。

Bucket Epoch、TaskAttempt Fencing Token、Rebalance 协调 Epoch 属于不同层次，不能互相替代。所有权时间判断采用数据库时间。应用启动完成、HTTP 可访问、Broker ready 和拥有可写 Bucket 也不是同一条件。

## 管理入口与边界

HTTP 位于 `/api/v1`，涵盖 Trigger 发布/启停/触发、Workflow 定义、Run 详情、Task/Attempt/DEAD 查询与人工重试、Worker 启停、Broker/Bucket 状态、迁移和 drain。具体缺口见 [能力清单](capabilities.md)。

管理 API 没有完整认证授权层，应只在受控私网或由外部访问控制保护的入口使用。当前没有 Console、RBAC、通用插件平台、Task Sharding 或性能容量保证。
