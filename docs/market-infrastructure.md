# Market Infrastructure 公共行情连接层

## 目的与边界

`market_infrastructure`负责连接 Binance BTCUSDT U 本位永续合约公共 WebSocket，给每条原始文本帧标记本地接收时间和连接身份，然后交给下一阶段的 `market_data`。当前支持`bookTicker`和`depth@100ms`，每种流使用独立连接。

```text
Binance bookTicker
→ WebSocket连接
→ 原始JSON文本
→ 本地UTC与单调时间
→ RawFrame
→ market_data（后续实现）
```

该模块不需要 API Key，不解析 JSON、不转换价格或数量、不维护订单簿，也不产生交易信号。

## 默认连接

默认`bookTicker`流地址：

```text
wss://fstream.binance.com/public/ws/btcusdt@bookTicker
```

`MarketStreamConfig`会将 symbol 转为小写，并验证连接地址、超时、消息上限、底层接收队列和重连参数。可配置字段如下：

| 字段 | 默认值 | 含义 |
|---|---:|---|
| `symbol` | `btcusdt` | Binance 合约符号 |
| `stream` | `BOOK_TICKER` | `BOOK_TICKER`或`DEPTH_100MS` |
| `endpoint` | `wss://fstream.binance.com/public/ws` | 公共原始流入口 |
| `receive_timeout` | 15 秒 | 无行情后主动重连 |
| `open_timeout` | 10 秒 | 建立连接超时 |
| `max_message_size` | 1 MiB | 单帧大小上限 |
| `max_queue` | 32 | WebSocket 底层有界接收队列 |
| `initial_retry_delay` | 1 秒 | 首次重连等待 |
| `max_retry_delay` | 30 秒 | 重连等待上限 |
| `retry_jitter` | 20% | 最大随机抖动比例 |

TLS 使用 Python 默认的证书验证。协议级 ping/pong 由 `websockets` 自动处理。Binance 主动关闭、网络异常、接收超时或意外二进制帧都会进入重连流程。

## RawFrame

`RawFrame`是不可变且使用 slots 的值对象：

| 字段 | 含义 |
|---|---|
| `text` | Binance 文本帧原文，未经解析或修改 |
| `metadata.event_id` | 当前原始帧的唯一 ID |
| `metadata.correlation_id` | 当前处理链 ID，供后续行情事件继承 |
| `metadata.connection_id` | 产生该帧的 WebSocket 连接 ID |
| `metadata.source` | 固定为 `binance.usdm.book_ticker` |
| `metadata.exchange_time` | 保持 `None`，下一阶段解析字段 `E` 后填写 |
| `metadata.received_time` | 收到帧后立即采样的本地 Unix 纳秒时间 |
| `metadata.monotonic_time` | 同一边界采样的单调纳秒时间，用于测量延迟 |

同一连接的所有帧共享 `ConnectionId`；重新建立连接后生成新 ID。每条帧拥有新的 `EventId` 和 `CorrelationId`。

## 重连策略

连续失败的基础等待时间是 `1、2、4、8、16、30、30...` 秒，再增加不超过 20% 的随机抖动。成功收到第一条文本帧后，失败计数归零，因此下一次断线重新从 1 秒开始。

配置错误在创建 `MarketStreamConfig` 时直接抛出。任务取消会立即向上传播，不会被当作连接故障重试。日志只记录连接状态、错误类别、重试次数和 `ConnectionId`，不记录完整行情正文。

`frames()`是异步迭代器，不增加业务队列；下游消费速度会自然形成背压。

## 使用方式

程序代码：

```python
from quant_system.market_infrastructure import MarketStreamClient


async def consume() -> None:
    async for frame in MarketStreamClient().frames():
        print(frame.metadata.connection_id, frame.text)
```

安全调试（收到 10 帧后退出）：

```powershell
uv run python -m quant_system.market_infrastructure --limit 10
```

输出仅包含连接 ID、接收时间、消息字节数和截断预览。

公网冒烟测试默认跳过，需要显式开启：

```powershell
$env:RUN_BINANCE_LIVE_TEST = "1"
uv run pytest tests/market_infrastructure/test_live.py
```

长期运行和性能验证应在 Linux 环境完成；Windows 用于本地开发和功能验证。
