# Domain稳定内核

`quant_system.domain`定义所有模块共同使用、且不应随策略频繁变化的基础类型。它只依赖Python标准库，不连接Binance、不访问数据库，也不包含行情、策略、订单或风控逻辑。

## 设计边界

- 金融数值使用定点整数，禁止在交易域使用`float`。
- 值对象不可修改并使用`slots`，避免动态字段和意外共享状态。
- ID、时间和金额使用不同类型，防止语义相同的整数或字符串被错误混用。
- Binance DTO、JSON、Parquet和SQLite转换由外部适配模块负责。

## 定点类型

| 类型 | `value`含义 | 约束 |
|---|---|---|
| `PriceTicks` | 价格包含多少个最小tick | 必须大于0 |
| `QtyLots` | 数量包含多少个最小step | 允许0，不允许负数 |
| `MoneyUnits` | 资金包含多少个指定最小单位 | 允许正负数和0 |
| `BasisPoints` | 基点数量，1 bp等于0.0001 | 允许正负数和0 |

BTCUSDT示例：价格`60000.1`、tick size为`0.1`时，内部表示为`PriceTicks(600001)`；数量`0.003 BTC`、step size为`0.001 BTC`时，内部表示为`QtyLots(3)`。

转换函数只接受`str`或`Decimal`。数值不能被quantum精确整除时会抛出`PrecisionError`，系统不会自动四舍五入。

## ID类型

| 类型 | 用途 | 生命周期 |
|---|---|---|
| `EventId` | 唯一标识一条事件 | 每条事件不同 |
| `CorrelationId` | 串联同一处理链路 | 行情、信号、风控、订单和成交共享 |
| `ConnectionId` | 标识一次网络连接 | 每次WebSocket重连后更换 |

三种ID都使用UUID4，但它们是不同Python类型，不能互相替代。例如一次连接可以产生大量事件；一次交易链路也会包含多个具有不同`EventId`的事件。

## 时间类型

| 类型 | 含义 | 用途 |
|---|---|---|
| `UnixMillis` | UTC Unix毫秒时间 | 保存Binance事件时间 |
| `UnixNanos` | UTC Unix纳秒时间 | 保存本机接收时间和日志对时 |
| `MonotonicNanos` | 进程单调纳秒时间 | 测量本机处理耗时 |

UTC时间可能因系统校时而改变，不适合精确测量持续时间。单调时间不会倒退，但不能转换为日期。不同时间类型不得直接相减或比较。

## EventMetadata字段

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema_version` | `int` | 事件结构版本，首版固定为1 |
| `event_id` | `EventId` | 当前事件唯一ID |
| `correlation_id` | `CorrelationId` | 当前处理链路ID |
| `source` | `str` | 事件来源，例如`binance.market.depth` |
| `connection_id` | `ConnectionId | None` | 来源网络连接；内部事件可以为空 |
| `exchange_time` | `UnixMillis | None` | 交易所事件时间；内部事件可以为空 |
| `received_time` | `UnixNanos` | 本机创建或收到事件的UTC时间 |
| `monotonic_time` | `MonotonicNanos` | 本机延迟测量起点 |

`EventMetadata.create()`会自动生成`EventId`、缺省的`CorrelationId`和两个本地时间。后续事件应显式传入已有`CorrelationId`，从而保持整条处理链路可追踪。

## Python示例

```python
from decimal import Decimal

from quant_system.domain import (
    ConnectionId,
    EventMetadata,
    PriceTicks,
    QtyLots,
    UnixMillis,
)

price = PriceTicks.from_decimal("60000.1", Decimal("0.1"))
quantity = QtyLots.from_decimal("0.003", Decimal("0.001"))
metadata = EventMetadata.create(
    source="binance.market.depth",
    connection_id=ConnectionId.new(),
    exchange_time=UnixMillis(1_700_000_000_000),
)

assert price.value == 600_001
assert quantity.value == 3
assert metadata.schema_version == 1
```

## 错误类型

- `DomainError`：领域错误基类。
- `InvalidValueError`：值违反领域约束。
- `PrecisionError`：十进制值不能精确转换为定点整数。
- `InvalidIdentifierError`：ID格式或UUID版本错误。
- `InvalidTimestampError`：时间戳类型、单位或数值错误。

## 扩展与Rust兼容规则

1. 行情、策略、风控和OMS对象只在对应模块开始开发时新增。
2. 新对象组合现有值对象，不重新使用裸`int`、`str`或`float`表达相同语义。
3. 已发布字段的语义或单位发生变化时必须提升`schema_version`。
4. 不向领域对象加入网络客户端、数据库连接、回调或任意动态字典。
5. Python字段必须能直接映射为Rust的`struct`、`enum`和整数newtype。
6. 序列化格式由适配层决定，领域对象不绑定JSON、MessagePack或Protobuf。
