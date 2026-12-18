# Netty 协议

Worker 主动向配置中的每个 Broker 建立 TCP 连接，双向请求与应答在相应 Channel 上关联。帧采用大端序，固定头长 18 字节。详见 [协议类型与负载](../asteria-protocol/src/main/java/dev/asteria/protocol) 和 [FrameCodec](../asteria-remote/src/main/java/dev/asteria/remote/FrameCodec.java)。

| 偏移 | 字节 | 字段 |
|---|---:|---|
| 0 | 4 | magic `0x41535452` |
| 4 | 1 | version 3 |
| 5 | 1 | MessageType 显式代码 |
| 6 | 8 | 正数 requestId，关联本次传输请求与应答 |
| 14 | 4 | 负载字节数，1 至 1,048,576 |
| 18 | 可变 | 与消息类型对应的 UTF-8 JSON |

## 消息与连接

| 代码 | 方向及语义 |
|---|---|
| 1 / 2 | Worker 注册 REGISTER / REGISTER_ACK |
| 3 / 4 | Worker 心跳与容量快照 HEARTBEAT / HEARTBEAT_ACK |
| 5 / 6 | Broker 授权 DISPATCH_TASK / DISPATCH_ACK，接收不等于成功 |
| 7 / 8 / 9 | Worker 上报 TASK_STARTED、TASK_SUCCESS、TASK_FAILED |
| 10 / 11 | Broker 请求 CANCEL_TASK，Worker 回 CANCEL_RESULT |
| 12 / 13 | TASK_STOPPED 是停止上报。REPORT_ACK 用于上报确认，检查拒绝码 |
| 14 / 15 | Worker 在原连接发送 LEASE_RENEW，Broker 返回 LEASE_RENEW_ACK |

分发包含 runId、jobId、taskId、executionId、attemptNo、fencingToken、executorName、parameters、timeoutMillis 及执行租约信息。`requestId` 不能代替业务身份。重试保留 executionId，授权按 Attempt 隔离。Bucket Epoch 由 Broker 在存储事务中校验，不靠 Worker 自报获得所有权。

非法帧、未知版本和无法解析的负载不能被当作成功。RPC 超时只结束等待。上报可能重复，旧令牌会被拒绝。断连重建后不跨连接延长旧授权。取消应答不能证明 Handler 已停。时序边界见[可靠性与恢复](reliability-guarantees.md)。
