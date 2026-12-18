# Asteria

Asteria 是一个基于 Java 17、Spring Boot、MySQL 和 Netty 的分布式任务调度平台。应用通过 HTTP 发布任务，Broker 负责决定何时执行、由谁执行，Worker 在业务进程中运行处理器并上报结果。

> *项目仍处于开发过程中……*

## 核心能力

- **调度**　支持手动触发、Cron、固定频率和固定延迟。发布后的配置生成独立版本，修改草稿不会影响已有执行。
- **任务编排**　普通任务交给一个 Worker，广播任务按目标分别记录结果，DAG 工作流根据节点依赖推进。
- **可靠执行**　每次执行尝试单独授权。执行租约失效后，Broker 可以恢复未完成的任务，并拒绝过期结果。
- **多节点协作**　Broker 按桶分担调度工作，用会话、租约和所有权版本隔离旧节点的写入。
- **负载控制**　支持多种选路策略、容量准入、有界队列和持久化延期，可通过 Prometheus 采集运行指标。

Asteria 采用至少一次执行语义。对支付、发信等有外部副作用的操作，业务方应使用稳定的 `executionId` 去重。手动触发时可以携带 [Idempotency-Key](docs/api.md#手动请求幂等)，避免重发同一请求时创建多个 Run。

## 快速启动

以下示例在本机启动一个 Broker 和一个 Worker，执行一次回显任务。需要 JDK 17、Maven 3.9、MySQL 8.0、Bash、curl 和 Python 3。所有命令均从仓库根目录执行。

### 1. 启动 Broker

在 MySQL 中创建空库 `asteria_demo`，给本机账号 `asteria` 授予该库的建表、迁移和读写权限。Broker 启动时由 Flyway 初始化表结构。

```bash
mvn clean package
export ASTERIA_MYSQL_URL='jdbc:mysql://127.0.0.1:3306/asteria_demo?serverTimezone=UTC&allowPublicKeyRetrieval=true&useSSL=false'
export ASTERIA_MYSQL_USER=asteria
read -rs -p 'MySQL password: ' ASTERIA_MYSQL_PASSWORD
export ASTERIA_MYSQL_PASSWORD
java -jar asteria-broker-server/target/asteria-broker-server-0.1.0-SNAPSHOT-exec.jar \
  --server.address=127.0.0.1 --server.port=8081 \
  --asteria.broker.id=demo --asteria.broker.initial-broker-ids=demo \
  --asteria.broker.rpc-port=9081 --asteria.broker.http-address=http://127.0.0.1:8081
```

### 2. 启动 Worker

在另一个终端运行示例 Worker。它通过 RPC 连接 Broker，无需数据库凭据。

```bash
java -jar asteria-example/target/asteria-example-0.1.0-SNAPSHOT-exec.jar \
  --asteria.worker.application-name=asteria-demo --asteria.worker.brokers=127.0.0.1:9081
```

### 3. 发布并触发任务

等 Worker 注册并发送首次心跳后，在第三个终端运行[示例脚本](run-demo.sh)。脚本等待 64 个桶就绪，发布并触发一次 [echo 任务](asteria-example/src/main/java/dev/asteria/example/EchoExecutor.java)，随后查询运行结果。

```bash
./run-demo.sh
```

成功时 Run 的状态为 `SUCCESS`，Task 结果中包含输入、Worker 身份和执行标识。HTTP 202 仅表示受理。如果脚本等待超时，用 `curl` 查询它打印的 Run 地址。重新运行脚本会创建新任务。结束示例时先停止 Worker，再停止 Broker。

## 文档

| 主题 | 内容 |
|---|---|
| [系统架构](docs/architecture.md) | 模块职责、执行流程、分桶与选路 |
| [配置参考](docs/configuration.md) | 集群、线程池、租约、准入和指标 |
| [HTTP API](docs/api.md) | 发布任务、幂等请求、结果查询和集群管理 |
| [Netty 协议](docs/protocol.md) | 帧格式、消息类型和连接生命周期 |
| [数据库模型](docs/database-schema.md) | 表关系、唯一性与迁移 |
| [可靠性与限制](docs/reliability-guarantees.md) | 重试、故障恢复、业务幂等和使用边界 |

项目仍在开发中，接入前请核对当前版本的配置和接口。
