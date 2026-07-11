# Market Data 行情解析模块

## 目的与边界

`quant_system.market_data`把 Binance BTCUSDT U 本位永续合约的原始 `bookTicker` JSON 转换为强类型、不可变的标准行情事件。

```text
RawFrame.text
→ orjson解析
→ 字段和交易对校验
→ 定点数转换
→ BookTickerEvent
```

该模块是纯解析层：不连接网络、不保存数据、不维护订单簿、不计算中间价或价差，也不判断重复、乱序和更新ID回退。

## 原始字段映射

Binance当前公共流还包含合约对字段`ps`和合约类型字段`st`。

| Binance字段 | 含义 | 标准字段 |
|---|---|---|
| `e` | 事件类型，必须为`bookTicker` | 仅校验 |
| `u` | 订单簿更新ID | `update_id` |
| `E` | 交易所事件时间（Unix毫秒） | `metadata.exchange_time` |
| `T` | 交易时间（Unix毫秒） | `transaction_time` |
| `s` | 合约symbol | `symbol` |
| `ps` | 合约pair | `pair` |
| `b` | 最优买价 | `bid_price` |
| `B` | 最优买量 | `bid_quantity` |
| `a` | 最优卖价 | `ask_price` |
| `A` | 最优卖量 | `ask_quantity` |
| `st` | 合约类型，U本位为`1` | 仅校验 |

未知附加字段会被忽略，以避免 Binance 增加字段时破坏兼容性；所有已列出的字段都是必填字段。

字段语义参考 Binance [BookTicker文档](https://developers.binance.com/legacy-docs/derivatives/usds-margined-futures/websocket-market-streams/All-Book-Tickers-Stream)。

## 交易规则与定点数

解析器必须接收`BookTickerRules`：

- `symbol`和`pair`：预期的交易标的，创建时规范为大写。
- `tick_size`：价格最小变动单位。
- `step_size`：数量最小变动单位。
- `symbol_type`：预期合约类型，首版默认U本位`1`。

`tick_size`和`step_size`必须是正数、有限的`Decimal`，不能使用`float`。它们不能永久写死在解析器中，因为交易所可能调整规则；启动入口通过`exchange_metadata`从`/exchangeInfo`动态读取并注入。规则含义参考 Binance [PRICE_FILTER与LOT_SIZE](https://developers.binance.com/zh-CN/docs/products/derivatives-trading-usds-futures/common-definition)。

例如价格`60000.1`在`tick_size=0.1`时转换为`PriceTicks(600001)`；数量`0.003`在`step_size=0.001`时转换为`QtyLots(3)`。不能精确整除时直接失败，不会四舍五入。

## 标准事件与元数据

`BookTickerEvent`包含更新ID、symbol、pair、最优买卖价格和数量、交易时间及`EventMetadata`。所有模型都使用`@dataclass(frozen=True, slots=True)`。

从`RawFrame`转换时：

- 生成新的`EventId`，因为标准事件是新的事件。
- 继承`CorrelationId`，保持原始帧与标准事件属于同一处理链。
- 继承`ConnectionId`、`received_time`和`monotonic_time`，保存真实网络到达边界。
- 使用字段`E`填充`exchange_time`。
- 将来源设置为`binance.usdm.book_ticker.normalized`。

字段`T`作为`transaction_time`单独保存，不能与字段`E`混用。

## Python示例

```python
from decimal import Decimal

from quant_system.domain import EventMetadata
from quant_system.market_data import BookTickerDecoder, BookTickerRules
from quant_system.market_infrastructure import RawFrame

rules = BookTickerRules(
    symbol="BTCUSDT",
    pair="BTCUSDT",
    tick_size=Decimal("0.1"),
    step_size=Decimal("0.001"),
)
raw = RawFrame(
    text=(
        '{"e":"bookTicker","u":123,"E":1700000000010,"T":1700000000009,'
        '"s":"BTCUSDT","ps":"BTCUSDT","b":"60000.1","B":"0.003",'
        '"a":"60000.2","A":"0.004","st":1}'
    ),
    metadata=EventMetadata.create(source="binance.usdm.book_ticker"),
)

event = BookTickerDecoder(rules).decode(raw)
assert event.bid_price.value == 600_001
assert event.bid_quantity.value == 3
assert event.metadata.correlation_id == raw.metadata.correlation_id
```

## 实时可视化验证

调试入口先动态加载交易规则，再连接公共行情，把十进制值和转换后的定点整数并排显示：

```powershell
uv run python -m quant_system.market_data --limit 10
```

示例输出：

```text
BTCUSDT update=123 bid=64225.8 -> PriceTicks(642258) bid_qty=1.784 -> QtyLots(1784) ask=64225.9 -> PriceTicks(642259) ask_qty=7.982 -> QtyLots(7982)
```

箭头左侧是恢复出的十进制值，右侧是系统内部用于计算的定点整数。收到指定数量的有效事件后程序自动退出。

## 有界处理管线

`BookTickerPipeline`把网络读取和标准化拆成两个独立异步任务，中间使用默认容量为`1024`的`asyncio.Queue`：

```text
MarketStreamClient
→ 有界RawFrame队列
→ BookTickerDecoder
→ BookTickerQualityGate
→ 可信BookTickerEvent
```

队列满时生产者执行`await queue.put()`等待消费者，不扩大队列，也不主动丢弃旧事件。标准事件输出队列同样有界，因此下游消费速度会逐级形成背压。取消或提前结束`events()`时，接收和标准化任务都会被取消，原始WebSocket生成器会被关闭。

`MarketDataPipelineSnapshot`提供当前Feed健康状态和以下计数：收到原始帧、成功标准化、解析拒绝、质量拒绝及队列最高深度。日志只记录事件ID和错误类别，不写入原始正文。

## BookTicker质量检查

`BookTickerQualityGate`只允许可信事件进入下游：

- 更新ID等于上一条时判定重复，小于上一条时判定乱序。
- 交易所事件时间`E`或交易时间`T`小于上一条时判定时间回退；相同时间允许。
- 最优买价高于最优卖价时判定交叉盘口；两者相等允许。
- 从本机接收时间到完成检查超过1秒时判定过期，使用单调时钟计算。
- `ConnectionId`变化时重置更新ID和时间基线，第一条合法报价即可建立新基线。

`bookTicker.u`是订单簿更新ID，但相邻最优报价事件不保证数值连续，因此允许更新ID跳跃。真正的深度缺口检测要等Depth流接入后使用对应序号规则完成。

解析或质量检查失败后，该事件不会输出，Feed状态变为`DEGRADED`；下一条合法事件恢复`HEALTHY`。快照保留最近一次问题类别，便于后续监控模块读取。

## 错误处理

| 异常 | 场景 |
|---|---|
| `MarketDataError` | 行情解析错误基类 |
| `InvalidPayloadError` | JSON非法、缺字段、类型错误或数值无法精确转换 |
| `UnexpectedStreamEventError` | 事件类型、symbol、pair或合约类型与规则不符 |

解析器只负责抛出错误。未来实时消费管线负责记录错误指标、保存必要上下文并决定丢弃或停止交易；解析器本身不记录完整行情正文。

## 后续兼容规则

1. `exchange_metadata`通过`exchangeInfo`动态构建`BookTickerRules`，不改变解码器接口。
2. `BookTickerQualityGate`检查最优报价的重复、乱序、时间回退、过期和盘口交叉；Depth缺口检查后续实现。
3. 深度事件和成交事件使用独立模型与解码器，不向`BookTickerEvent`堆叠无关字段。
4. 保存层分别接收原始`RawFrame`和标准事件，不在解码热路径同步写磁盘。
5. Rust版本保持相同整数单位、字段语义、ID继承和错误边界。

BTCUSDT`depth@100ms`增量解析和连接内序号检查见[Depth深度增量行情](./depth-market-data.md)。
