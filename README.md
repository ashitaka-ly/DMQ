# DMQ — Minimal Go Message Queue

这是一个用于学习的最小消息队列实现（受 Pulsar 启发），使用 Go 实现：

- 一个基于内存的简单 broker（TCP 文本协议）
- 一个简单的 CLI 客户端用于发布和订阅

运行说明：

1. 启动 broker：

```bash
go run ./cmd/broker
```

2. 发布消息：

```bash
go run ./cmd/client pub mytopic "hello world"
```

3. 订阅消息（会阻塞并打印收到的消息）：

```bash
go run ./cmd/client sub mytopic
```

协议（最小）：

- PUBLISH <topic> <message>\n  — 发布消息，broker 返回 `OK`。
- SUBSCRIBE <topic>\n — 订阅后 broker 会把同 topic 的消息按行发回客户端。
- QUIT\n — 断开连接。

下一步建议：实现持久化、确认机制、以及用 rust/zig 实现客户端。
