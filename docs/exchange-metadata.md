# Exchange Metadata 动态交易规则

## 目的与数据流

`quant_system.exchange_metadata`在行情启动前读取 Binance USDⓈ-M Futures 的公开`exchangeInfo`，验证目标合约并生成`BookTickerRules`。

```text
Binance /fapi/v1/exchangeInfo
→ 官方Python SDK
→ 查找BTCUSDT
→ 验证TRADING和PERPETUAL
→ PRICE_FILTER.tickSize
→ LOT_SIZE.stepSize
→ BookTickerRules
→ WebSocket行情启动
```

该公共接口不需要 API Key。模块不加载账户信息、不签名、不缓存规则到磁盘，也不解析完整下单约束。

## SDK与配置

首版使用`binance-sdk-derivatives-trading-usds-futures`官方SDK，并把SDK类型隔离在适配层内部。默认配置：

| 配置 | 默认值 | 含义 |
|---|---:|---|
| `base_url` | `https://fapi.binance.com` | USDⓈ-M生产REST入口 |
| `timeout_ms` | 3000 | 单次请求超时 |
| `retries` | 3 | SDK重试次数 |
| `backoff_ms` | 1000 | SDK重试退避 |

SDK的同步请求由`asyncio.to_thread`执行，避免阻塞行情事件循环。每次程序启动重新获取规则，不使用旧缓存或手工精度兜底。

## 验证规则

加载器对目标symbol执行以下检查：

- symbol在响应中必须唯一存在。
- `status`必须为`TRADING`。
- `contractType`必须为`PERPETUAL`。
- `pair`必须是非空字符串。
- 必须恰好存在一个`PRICE_FILTER`和一个`LOT_SIZE`。
- `tickSize`与`stepSize`必须是正数、有限的十进制字符串。

`pricePrecision`和`quantityPrecision`不会被当作交易步长；价格使用`PRICE_FILTER.tickSize`，数量使用`LOT_SIZE.stepSize`。`MARKET_LOT_SIZE`、最小最大下单值和名义价值留给后续订单规则模块。

过滤器含义参考 Binance [PRICE_FILTER与LOT_SIZE](https://developers.binance.com/zh-CN/docs/products/derivatives-trading-usds-futures/common-definition)。

## 失败关闭

| 异常 | 含义 |
|---|---|
| `ExchangeMetadataError` | 动态规则错误基类 |
| `ExchangeInfoTransportError` | SDK、网络、超时或Binance服务错误 |
| `ExchangeInfoPayloadError` | 响应结构或过滤器值非法 |
| `SymbolNotFoundError` | 目标symbol不存在或重复 |
| `SymbolNotTradableError` | 合约未交易或不是永续合约 |

任何加载或验证失败都会中止启动，WebSocket不会建立。系统不会退回写死的`tickSize`或`stepSize`，避免规则过期后继续处理或交易。

## 使用方式

程序接口：

```python
from quant_system.exchange_metadata import BinanceExchangeInfoLoader

rules = await BinanceExchangeInfoLoader().load_book_ticker_rules("BTCUSDT")
print(rules.tick_size, rules.step_size)
```

自动加载规则并显示10条标准行情：

```powershell
uv run python -m quant_system.market_data --limit 10
```

启动时先显示实际加载的规则：

```text
rules symbol=BTCUSDT pair=BTCUSDT tick_size=0.1 step_size=0.001
```

公网冒烟测试默认关闭，需要显式开启：

```powershell
$env:RUN_BINANCE_LIVE_TEST = "1"
uv run pytest tests/exchange_metadata/test_exchange_info_live.py
```

如果 Binance 因网络或地区策略拒绝当前地址，请求会表现为`ExchangeInfoTransportError`并中止启动；不得使用手工规则绕过。
