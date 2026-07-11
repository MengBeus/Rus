# MD-04 有界事件管线

## 1. 模块目的

`event_pipeline`位于可信行情与策略、风控、订单管理之间。它不计算交易信号，而是把不同重要程度的事件按确定顺序交给订阅者。

```text
OrderBookSnapshot ─┐
AccountEvent ──────┼→ 有界优先级队列 → 确定性分发 → 策略 / 风控 / OMS
ControlCommand ────┘
```

当前实时入口接收MD-03发布的`OrderBookSnapshot`。账户事件模型将在OMS阶段加入，但ACCOUNT通道和故障语义已经稳定。

## 2. 三类通道

| 通道 | 默认容量 | 优先级 | 用途 |
|---|---:|---:|---|
| `CONTROL` | 64 | 最高 | 停止开仓、恢复开仓、Kill Switch、对账和停机 |
| `ACCOUNT` | 256 | 中 | 订单、成交、余额和仓位事件 |
| `MARKET` | 1024 | 最低 | 可信行情和订单簿快照 |

每个通道内部保持FIFO。一次取事件时固定检查`CONTROL → ACCOUNT → MARKET`，所以控制事件不会被大量行情长期阻塞。

队列必须有界，防止消费者变慢后内存无限增长。不同队列满载时采取不同措施：

- MARKET满载：拒绝当前事件，将状态设为`DEGRADED`，自动发布`STOP_OPENING`。完成上游重同步后，调用`restore_market()`发布`RESUME_OPENING`并恢复`HEALTHY`。
- ACCOUNT满载：拒绝当前事件，将状态设为`FAULTED`，自动发布`RECONCILE_ACCOUNT`。账户事件不能静默丢弃。
- CONTROL满载：抛出`CriticalQueueFullError`并进入`FAULTED`，因为系统已无法保证安全指令可被保留。

## 3. 确定性顺序

发布操作由一个异步锁串行编号：

- `publish_sequence`表示事件成功进入管线的顺序；
- `dispatch_sequence`表示事件实际被分发的顺序。

两个编号都从0递增且使用强类型`DispatchSequence`。优先级可能使分发顺序不同于发布顺序，两个编号同时保存可以准确回放和解释这一变化。

同一通道的订阅者按注册顺序串行执行。首版不并行调用订阅者，避免共享状态的执行顺序随调度变化。

## 4. 时间与延迟

`TimestampingUnit`只使用`MonotonicNanos`计算延迟，避免系统UTC时间校准导致负延迟。

| 指标 | 计算方式 |
|---|---|
| `source_to_publish_ns` | 上游事件单调时间 → 进入队列 |
| `queue_latency_ns` | 进入队列 → 开始分发 |
| `max_handler_duration_ns` | 单个订阅者处理耗时的最大值 |

管线快照还记录当前队列深度、历史最高深度、成功发布数、拒绝数、分发数和订阅者错误数。

## 5. 订阅者故障

订阅者默认必须在10毫秒内返回，也可以在注册时单独配置。超时或抛出异常时：

1. 增加`subscriber_errors`；
2. 管线进入`FAULTED`；
3. 抛出`SubscriberError`并停止继续分发。

订阅者不能在异常后被静默跳过，否则策略、风控和订单状态可能产生分歧。耗时保存、报表等工作应使用后续独立的有界异步通道。

## 6. 生命周期

`EventPipeline.run()`启动分发循环。`SHUTDOWN`控制事件会先正常交给控制订阅者，然后把状态设为`STOPPED`并退出。已停止的实例不能重新启动，应创建新实例完成完整初始化。

状态含义：

- `HEALTHY`：正常接收和分发；
- `DEGRADED`：行情发生背压，禁止继续开仓；
- `FAULTED`：账户、控制或订阅者安全条件失效；
- `STOPPED`：已处理停机事件。

## 7. 运行验证

下面的命令会加载BTCUSDT动态规则、同步本地订单簿，再将10条可信快照通过MD-04分发：

```powershell
uv run python -m quant_system.event_pipeline --limit 10
```

每行会显示发布序号、分发序号、排队延迟、订单簿更新ID、最佳买卖价和价差。成功结束应看到：

```text
pipeline health=stopped market_dispatched=10 ... market_rejected=0 subscriber_errors=0
```

## 8. 使用示例

```python
from quant_system.event_pipeline import EventChannel, EventPipeline

pipeline = EventPipeline()

async def on_market(event):
    snapshot = event.payload
    # 将可信OrderBookSnapshot交给策略

pipeline.subscribe(EventChannel.MARKET, name="trend", handler=on_market)
await pipeline.publish_market(order_book_snapshot)
await pipeline.run()
```

## 9. 兼容规则

- 下游只依赖不可变事件、强类型ID、`schema_version`和定点数，不依赖`asyncio.Queue`本身。
- 新事件必须公开`EventMetadata`，保留`CorrelationId`与来源时间。
- Rust实现必须保持通道优先级、满载语义、发布/分发编号和停机顺序一致。
- Rust可以把队列替换为bounded channel或SPSC ring buffer，但必须用录制事件验证与Python输出一致。
- ACCOUNT事件的具体schema可以扩展，队列满载和对账规则不能弱化。
