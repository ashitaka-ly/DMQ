# DMQ — Minimal Go Message Queue



# DMQ — 简易消息队列（log + offset demo）

这是一个最小化的消息队列 demo，采用 append-only 日志和每订阅者 offset 的设计（类似 Pulsar 的消费模型）。

核心组件
- `internal/logstore`：按 topic 的 append-only 日志（文件持久化，启动时重建索引）。
- `internal/offset`：按 `topic+subscription` 持久化 committed offset。
- `cmd/broker`：TCP 服务，提供 framed 协议供客户端发布/拉取/确认消息。
- `cmd/client`：示例 CLI 客户端，支持 `pub` 与 `sub`（轮询）模式。

协议（优化说明）
- 为支持任意二进制 payload 与避免换行歧义，消息使用长度前缀 framing：

客户端 -> Broker

- PUBLISH <topic>\n
	接着发送 4 字节 big-endian 的 uint32 payloadLen，然后紧接 payloadLen 字节的 payload。
	Broker 返回：`OK <offset>\n` 或 `ERR <msg>\n`。

- PULL <topic> <subscription> <maxBytes>\n
	Broker 返回若干消息，每条消息格式为：
	- `MSG <offset> <timestamp> <payloadLen>\n`，随后紧跟 payloadLen 字节的原始 payload。
	- 重复若干次后发送：`END <nextOffset>\n` 表示下一次应从该 offset 开始拉取。

- ACK <topic> <subscription> <offset>\n
	Broker 将该 offset 持久化为 committed offset，返回 `OK\n`。

快速使用示例

1) 启动 broker（在项目根目录）：

```bash
go run cmd/broker/main.go
```

2) 发布消息（使用内置 client）：

```bash
go run cmd/client/main.go pub mytopic "hello world"
# 返回示例: OK 1
```

3) 订阅并自动 ACK（轮询）：

```bash
go run cmd/client/main.go sub mytopic
```

说明与下一步
- 目前 `cmd/client` 演示使用 framed 协议与 broker 交互；你可以直接用 `nc` 或自定义脚本模拟协议，但需发送二进制长度前缀。
- 建议后续添加：单元测试、基于 segment 的滚动/回收、以及更强健的元数据持久化（如 BoltDB/Badger）。
