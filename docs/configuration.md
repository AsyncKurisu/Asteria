# 配置参考

Broker 和 Worker 都使用 Spring Boot 配置。命令行参数写作 `--属性名=值`，时长请带单位。单机示例见[快速启动](../README.md#快速启动)。

## 集群连接

- 同一集群的 Broker 使用同一个 MySQL 库，各自设置稳定且唯一的 `asteria.broker.id`。首次建库时各节点使用相同的 `initial-broker-ids`，例如 `broker-a,broker-b`。
- `server.address` 和 `rpc-host` 分别控制 HTTP 和 RPC 的监听地址。`http-address` 填写调用方可访问的完整地址，用于所有权冲突时定位当前节点。管理接口、RPC 和指标端口只向可信网络开放。
- Worker 使用独立的 `worker-id`，将 `asteria.worker.brokers` 设为全部 Broker 的 RPC 地址，例如 `broker-a:9081,broker-b:9081`。应用名和处理器名必须与任务草稿一致。

## 常用属性

| 前缀 | 关键参数与默认值 | 含义 |
|---|---|---|
| 环境 | `ASTERIA_MYSQL_URL`、`ASTERIA_MYSQL_USER`、`ASTERIA_MYSQL_PASSWORD` | 同集群共用 MySQL。Broker 内置 Hikari 最大池 10，Flyway 开启 |
| `server` | `port=8081`，明确设置 `address` | 控制面 HTTP |
| `asteria.broker` | `id`、`initial-broker-ids`、`http-address` | 唯一身份、首建成员和对外 HTTP 地址。不要把初始化列表当作动态成员发现 |
| 同上 | `rpc-host=127.0.0.1`、`rpc-port=9081`、`request-timeout=3s` | Worker 连接的 Netty 端点与请求超时 |
| 同上 | `lease-duration=30s`、`recovery-scan-interval=500ms`、`recovery-batch-size=100` | 执行租约、恢复扫描。与 Bucket 续约无关 |
| 同上 | `bucket-count=64`、`bucket-lease-duration=30s`、`bucket-renew-interval=10s`、`bucket-renew-batch-size=8` | 固定分片、所有权有效期和续约批量 |
| 同上 | `failover-enabled=true`、`failover-scan-interval=1s`、`failover-batch-size=8`、`failover-max-concurrent-claims=2` | 过期接管。批量控制每轮认领数，并发参数限制同时执行的认领数 |
| 同上 | `rebalance-enabled=true`、`rebalance-check-interval=5s`、`rebalance-membership-stable-duration=30s`、`rebalance-drain-timeout=5m` | 正常迁移，与过期接管分开 |
| `asteria.worker` | `application-name`、`worker-id`、`brokers` | Worker 的应用、身份、逗号分隔的 RPC 地址 |
| 同上 | `max-concurrency=4`、`queue-capacity=0` | Starter 执行槽和等待槽。example 显式设为 2 和 4 |
| 同上 | `heartbeat-interval=3s`、`reconnect-interval=3s`、`request-timeout=3s`、`report-max-attempts=5`、`report-retry-interval=1s` | 心跳、重连与上报。传输重试不增加业务 Attempt |
| `asteria.scheduler.adaptive` | `metrics-max-age=9s`、`latency-reference=1s` | 利用率、排队、延迟、错误权重依次 0.35、0.30、0.25、0.10 |
| `asteria.scheduler.admission` | `enabled=true`、`max-running-utilization=0.90`、`max-queue-utilization=0.85`、`capacity-max-age=9s` | 容量快照不等于全局原子预约。建议保持开启 |
| 同上 | `delay-min-interval=250ms`、`delay-max-interval=1s`、`delay-scan-interval=250ms`、`delay-batch-size=64` | 持久延期和扫描节奏 |
| 同上 | `max-delayed-tasks=4096`、`max-delay-count=20` | 延期总量预算按桶分配，单桶可能先耗尽 |
| 同上 | `prefetch-enabled=false`、`target-queued-tasks=1` | 可选预取，受容量和等待槽约束 |
| `asteria.metrics` | `enabled=false`、`bind-address=127.0.0.1`、`path=/metrics` | 开启时指定可用 `port`，Prometheus 拉取 |

执行租约由 Worker 续约，桶租约由 Broker 续约。设置期限时应为 JVM 暂停、网络抖动和数据库事务保留余量。正常迁移与故障接管的差异见[系统架构](architecture.md#多-broker-协作)。

## 选路与准入

通过 Trigger 草稿的 `dispatch.loadBalanceType` 选择策略。修改后需重新发布。

| 取值 | 行为 |
|---|---|
| `RANDOM` | 默认，从候选 Worker 中随机选择 |
| `ROUND_ROBIN` | 在候选 Worker 间轮询 |
| `CONSISTENT_HASH` | 按 `dispatch.hashKey` 做一致性哈希 |
| `APPOINT` | 指定 `dispatch.workerId` |
| `ADAPTIVE` | 综合利用率、排队、执行耗时和错误率。所有候选都有样本且均过期时退回轮询 |

容量准入默认开启，预取默认关闭。准入使用心跳快照和当前 Broker 的在途信息。可延期的任务会持久化等待，超过额度时可能收到 HTTP 429。调用方应限制重试次数并按[受理规则](api.md#手动请求幂等)查询结果。

## 指标

在需要监控的进程上添加 `--asteria.metrics.enabled=true --asteria.metrics.port=9401`，通过 `curl http://127.0.0.1:9401/metrics` 检查 Prometheus 输出。同一台主机上每个进程需使用独立端口。
