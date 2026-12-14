# Linux 部署

本文提供 Linux JVM 部署步骤与 systemd 模板。模板尚未在 Linux 实机验证；现有全量 E2E 仍受 Windows 测试夹具限制，状态为 DEFERRED，详见 [验证](validation.md)。生产运行配置与测试平台移植是两个独立工作。

## 环境与构建

保持已验证版本基线：完整 JDK 17、Maven 3.9.11、MySQL 8.0.43。Python 3 用于 HA 报告工具；故障测试还需要完整 JDK 的 JDI 与 jcmd。升级版本需另行验证。

用户自行发布和克隆仓库后，从包含 `pom.xml` 的项目根目录构建：

```bash
git clone <repository-url> asteria
cd asteria
mvn clean package
```

本次整理没有配置远程地址、创建首次提交或推送。Maven 使用运行主机自己的 `~/.m2` 与 settings；仓库不再强制本机镜像或缓存目录。若主机全局 settings 注入无效镜像，应修正该主机设置，不把本地路径重新写入项目。

构建生成 Broker 和示例 Worker 的 `*-exec.jar`；无 `-exec` 的 jar 是普通模块产物。可将版本产物放到 `/opt/asteria/releases/<revision>`，并用 `/opt/asteria/current` 指向当前版本：

```bash
sudo useradd --system --home-dir /opt/asteria --shell /usr/sbin/nologin asteria
sudo mkdir -p /opt/asteria/releases/<revision> /etc/asteria
sudo cp asteria-broker-server/target/asteria-broker-server-0.1.0-SNAPSHOT-exec.jar /opt/asteria/releases/<revision>/broker.jar
sudo cp asteria-example/target/asteria-example-0.1.0-SNAPSHOT-exec.jar /opt/asteria/releases/<revision>/worker.jar
sudo ln -sfn /opt/asteria/releases/<revision> /opt/asteria/current
```

`<revision>` 和 URL 均需替换为实际值；已有系统用户或目录无需重复创建。源码构建与服务运行分开，systemd 使用非 root 用户 `asteria`。

## MySQL 与升级

生产数据库需预先创建，Broker 的 `ASTERIA_MYSQL_URL` 指向该库，账号拥有当前 Flyway 迁移和运行所需权限。所有 Broker 连接同一个实际 MySQL 服务；命名锁要求保持连接语义，不使用读副本分流或破坏会话语义的代理。

首次启动先运行一个 Broker 完成 Flyway V1～V22，确认迁移成功后再启动第二个 Broker。Migration 包含 Java 实现，不要用手工执行部分 SQL 代替 Flyway。两个 Broker 的 `initial-broker-ids`、`bucket-count` 和 `asteria.scheduler.admission.max-delayed-tasks` 必须与持久化初始化契约一致。V21 要求停止旧 Broker 后执行并回填现有延期占用，首次配置应覆盖每桶已有积压。V22 同样在停止旧 Broker 后执行，保留既有运行数据。各 Broker 使用相同的 `asteria.scheduler.admission.max-delay-count`。Broker 和 Worker 均升级后才启用完整队满反馈语义。

从旧环境迁移时先停止旧环境写入，备份完整数据库及 Flyway 历史，使用 MySQL 逻辑导出/导入或受支持的数据库备份恢复流程。不要把 Windows datadir 直接复制到 Linux。保留 owner、Epoch、Attempt、租约与校验和事实，不能手改 owner 来猜测恢复结果；无法安全转换的状态应中止并调查。

保留旧产物与备份便于诊断，但数据库已升级后不能仅切回旧 jar 就假定兼容；回退需按实际 migration 评估。

## 实例配置

示例位于 `deploy/examples`，systemd 模板位于 `deploy/systemd`。以同机两个 Broker、三个 Worker 为例，每个实例分别准备 properties 和 env：

```bash
sudo cp deploy/examples/broker.properties.example /etc/asteria/broker-a.properties
sudo cp deploy/examples/broker.env.example /etc/asteria/broker-a.env
sudo cp deploy/examples/broker.properties.example /etc/asteria/broker-b.properties
sudo cp deploy/examples/broker.env.example /etc/asteria/broker-b.env
sudo cp deploy/examples/worker.properties.example /etc/asteria/worker-a.properties
sudo cp deploy/examples/worker.env.example /etc/asteria/worker-a.env
sudo cp deploy/examples/worker.properties.example /etc/asteria/worker-b.properties
sudo cp deploy/examples/worker.env.example /etc/asteria/worker-b.env
sudo cp deploy/examples/worker.properties.example /etc/asteria/worker-c.properties
sudo cp deploy/examples/worker.env.example /etc/asteria/worker-c.env
sudo chmod 600 /etc/asteria/*.env
```

在启动前编辑这些文件；环境文件中的密码只在目标主机保存，不提交 Git。systemd 由服务管理器读取 env；若手动以服务用户加载，需另行配置最小必要读取权限。

| 实例 | 必须确认 |
|---|---|
| broker-a | `asteria.broker.id=broker-a`、HTTP 8081、RPC 9081、正确 http-address |
| broker-b | 改为 `broker-b`、HTTP 8082、RPC 9082、对应 http-address；initial-broker-ids 仍为 `broker-a,broker-b` |
| worker-a/b/c | worker-id 分别唯一；application-name 为 `phase1-demo`；brokers 均列出两个 Broker |

Broker env 使用 `ASTERIA_MYSQL_URL`、`ASTERIA_MYSQL_USER`、`ASTERIA_MYSQL_PASSWORD`；`JAVA_TOOL_OPTIONS` 可设置 JVM 参数。Worker env 只需 JVM 参数，Worker 不直接使用生产 MySQL 凭据。Worker 示例使用 `asteria.worker.max-concurrency=2` 和 `queue-capacity=4`，属于静态执行边界，不是集群容量预留或背压。

同机示例默认绑定 loopback。跨主机部署须把 Broker HTTP/RPC 绑定到适当私网接口，http-address 使用其他 Broker 可访问的地址，全部 Worker 的 brokers 改为两个可达私网端点。Worker 主动连接全部 Broker，无需开放 Worker 任务监听端口。管理 HTTP 无完整认证层，不能直接暴露公网。

## systemd 启动

```bash
sudo cp deploy/systemd/asteria-broker@.service /etc/systemd/system/
sudo cp deploy/systemd/asteria-worker@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start asteria-broker@a
sudo journalctl -u asteria-broker@a -f
```

确认首个 Broker Flyway 成功后，在另一终端继续：

```bash
sudo systemctl start asteria-broker@b
sudo systemctl start asteria-worker@a asteria-worker@b asteria-worker@c
sudo systemctl status asteria-broker@a asteria-broker@b
curl --fail http://127.0.0.1:8081/api/v1/health
curl --fail http://127.0.0.1:8081/api/v1/brokers
curl --fail http://127.0.0.1:8081/api/v1/buckets
```

`@a` 对应 `/etc/asteria/broker-a.properties` 与 `broker-a.env`；Worker 同理。模板工作目录是 `/opt/asteria/current`，分别执行 `/usr/bin/java -jar broker.jar` 或 `worker.jar` 的绝对路径，并通过 `--spring.config.additional-location=file:/etc/asteria/...` 加载外部配置。

HTTP 健康、进程存活、Broker ready、Bucket 可写和业务成功分别检查。升级或停机前按管理面 drain 观察迁移及排空，不能以 `systemctl stop` 返回替代任务停止证据。

## 验证范围

同机 2 Broker/3 Worker 只能证明进程级 HA。跨物理主机、网络分区、MySQL 故障和容量限制需在目标环境单独验收。

测试使用独立的 `ASTERIA_TEST_MYSQL_URL/USER/PASSWORD`，不得指向生产库；夹具会创建和删除一次性 schema，账号需相应权限。当前 Linux 全量测试必须先适配 OwnedMysqlServer 的 Windows 可执行路径/参数和 ClusterFixture 的诊断工具路径；不能通过跳过测试宣称已移植。
