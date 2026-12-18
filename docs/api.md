# HTTP API

所有路径相对于 Broker 的 `/api/v1`。请求体使用 `application/json`。管理端点缺少完整鉴权，调用方和网络必须受控。[快速启动](../README.md#快速启动)和[示例脚本](../run-demo.sh)展示如何创建、发布、触发和查询任务。

## 触发与执行

| 方法与路径 | 输入和结果 |
|---|---|
| POST `/triggers`、GET `/triggers/{id}` | 创建传 `{"name":"demo-echo"}`，返回的 `id` 用于后续操作 |
| PUT `/triggers/{id}/draft` | 普通任务例如 `{"applicationName":"asteria-demo","executorName":"echo","parameters":{"message":"hello"}}`。编辑草稿不改已发布快照 |
| POST `/triggers/{id}/publish` | 返回 `revision`。修改草稿后须重新发布 |
| POST `/triggers/{id}/enable` 或 `/disable` | 启停触发，返回 Trigger。不会撤回已发生的业务副作用 |
| POST `/triggers/{id}/fire` | 按已发布配置手动执行，无动态参数覆盖。202、Run 和 `Location` 只表示受理 |
| GET `/runs/{id}` | 查看聚合状态以及下属 Job、Task |
| GET `/tasks/{id}`、GET `/tasks/{id}/attempts` | 详情与历史。历史用 `afterAttemptNo`（默认 0）和 `limit`（默认 50） |
| GET `/tasks/dead` | 可选 `triggerId`、ISO 时间 `from` / `to`、`error`、`cursor`、`limit`（默认 50） |
| POST `/tasks/{id}/manual-retry` | 例如 `{"expectedVersion":7,"reason":"下游恢复","operator":"oncall"}`。使用实际版本号。reason 非空且最多 1024 字符，operator 可省略且最多 128 字符，无身份认证含义。符合条件返回 202 |
| POST `/workflows`、GET `/workflows/{id}` | 创建传 name 和 description。201 响应带位置 |
| PUT `/workflows/{id}/metadata`、PUT `/workflows/{id}/draft`、POST `/workflows/{id}/publish` | 分别保存元数据、节点依赖配置和发布版本。通过 Trigger 执行已发布工作流 |

## 任务草稿

向 `PUT /triggers/{id}/draft` 提交完整配置。以下草稿使用上海时区，每五分钟触发一次回显任务。保存后调用 `publish`，再用 `enable` 启用计划。

```json
{
  "applicationName": "asteria-demo",
  "executorName": "echo",
  "parameters": {"message": "hello"},
  "schedule": {"type": "CRON", "cron": "0 */5 * * * ?", "timeZone": "Asia/Shanghai"},
  "dispatch": {"loadBalanceType": "ROUND_ROBIN"}
}
```

- 省略 `schedule` 时默认为手动触发。`CRON` 支持五或六个字段，五字段表达式会补上秒值 0。默认时区为 UTC。
- 固定频率和固定延迟分别使用 `FIXED_RATE` 和 `FIXED_DELAY`。设置正数 `intervalMillis` 和可选的非负 `initialDelayMillis`，单位为毫秒。
- 单目标执行可配置[选路策略](configuration.md#选路与准入)。广播任务指定 `"executionMode": "BROADCAST"`，每个目标各有一个 Task。
- 运行工作流时使用 `"targetType": "WORKFLOW"`，指定已发布的 `workflowId` 和 `workflowRevision`。工作流草稿的字段见 [WorkflowConfiguration](../asteria-broker-core/src/main/java/dev/asteria/broker/workflow/WorkflowConfiguration.java)。

## 集群与错误

- `GET /health` 返回 `{"ready":true}` 或未就绪的 503。`GET /brokers`、`GET /buckets`、`GET /rebalance` 查询会话、分片与迁移状态。
- `POST /workers/{workerId}/disable` 或 `/enable` 控制后续选路。`POST /brokers/{id}/drain` 或 `/drain/cancel` 管理排空。
- `POST /bucket-transfers` 传 `bucketId` 与 `targetBrokerId`。`GET /bucket-transfers/{id}` 查进度，`POST /bucket-transfers/{id}/cancel` 申请取消。迁移受所有权及当前状态限制。
- 校验失败、找不到对象或状态冲突要结合 `message` 处理。所有权冲突为 409，检查 `ownerBrokerId`、`ownerHttpAddress`，Bucket 冲突另含 `bucketId`、`epoch`、`leaseExpireAt`、`state`、`valid`。向可信当前 owner 重发前先核对是否已产生业务记录，系统不做隐式转发。
- 容量拒绝为 429，带 `Retry-After: 1`。做好有界退避。数据库故障 503、连接中断或调用超时可能发生在提交后。无键 fire 无法安全重放。带键请求按下述规则查询或重试。

精确字段和异常映射以 [Controller 与 TriggerErrors](../asteria-broker-server/src/main/java/dev/asteria/server) 为准。

## 手动请求幂等

`POST /api/v1/triggers/{id}/fire` 可选单个 `Idempotency-Key` 请求头。带键时仅支持路径指定 Trigger，无请求体、查询串或动态参数。键为 1–128 个 ASCII 字母、数字、点、下划线、冒号或连字符，区分大小写。建议每次新操作生成随机 UUID，并在第一次发送前持久保存，不要把敏感业务内容作为键。幂等域是整个 MySQL schema，多个应用应避免撞键。

```bash
# 同一逻辑操作只执行一次生成键的语句
base=http://127.0.0.1:8081
id=替换为已启用的触发器ID
key=$(python3 -c 'import uuid; print(uuid.uuid4())')
curl -i -X POST -H "Idempotency-Key: $key" "$base/api/v1/triggers/$id/fire"
curl -i -H "Idempotency-Key: $key" "$base/api/v1/manual-requests"
```

`base` 为 Broker 的协议、主机和端口。首次提交由当前 owner 写入，成功返回 202、Run 和 Location。相同键及同一 Trigger 的后续请求可以在其他 Broker 读取原 Run，202 响应的状态字段可能已变化。版本固定为首次受理时的已发布版本。之后即使停用或重新发布 Trigger，重放也不会创建另一份 Run 或再次派发。确需新执行请用新键。

|观察|处理|
|---|---|
|GET 200|按返回的 Run ID 跟踪执行结果。即使任务 DEAD 也已受理|
|GET 404|当前未见已提交映射，仍可能有在途事务。保留键，有界退避复查或重发同一请求|
|400|修正无效键、请求体或查询串。无键请求不提供请求去重|
|409|若提示键已用于另一 Trigger，停止重试并检查调用方。若为所有权或状态冲突，按响应核对后查询原键，再向可信 owner 重试|
|429|本次入口容量拒绝，遵守 Retry-After，原键可以再次尝试。已受理后因积压满终止另计|
|503、请求超时、连接断开|结果可能未知。查询原键，同键同路径有限重试。切勿自动换键重提|

启用请求键前，确认所有接收请求的 Broker 都支持该请求头，数据库已完成 [V23 迁移](database-schema.md)。映射随 Run 保留。无键请求无法事后补查映射。
