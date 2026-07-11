# Depth 深度增量行情

## 目的与边界

`quant_system.market_data.depth`接收并标准化 Binance BTCUSDT U本位永续合约的`depth@100ms`增量事件：

```text
Binance depth@100ms
→ MarketStreamClient
→ RawFrame
→ DepthUpdateDecoder
→ DepthUpdateEvent
→ DepthSequenceGate
```

本模块只处理增量事件和连接内连续性，不请求REST深度快照、不合并价格档位，也不维护可供策略读取的订单簿。快照同步与订单簿状态属于下一阶段MD-03。

## 连接配置

`MarketStreamConfig`使用`MarketStreamKind`选择公共流：

| 类型 | 流名称 | RawFrame来源 |
|---|---|---|
| `BOOK_TICKER` | `btcusdt@bookTicker` | `binance.usdm.book_ticker` |
| `DEPTH_100MS` | `btcusdt@depth@100ms` | `binance.usdm.depth_100ms` |

首版每种流使用独立WebSocket连接，分别获得`ConnectionId`、超时和重连生命周期；暂不引入Combined Stream复用。

## 字段映射

| Binance字段 | 含义 | 标准字段 |
|---|---|---|
| `e` | 必须为`depthUpdate` | 仅校验 |
| `E` | 事件时间 | `metadata.exchange_time` |
| `T` | 交易时间 | `transaction_time` |
| `s` / `ps` | symbol / pair | `symbol` / `pair` |
| `U` | 当前事件首个更新ID | `first_update_id` |
| `u` | 当前事件最终更新ID | `final_update_id` |
| `pu` | 上一个事件最终更新ID | `previous_final_update_id` |
| `b` | 买方价格档位更新 | `bids` |
| `a` | 卖方价格档位更新 | `asks` |
| `st` | 合约类型，U本位为`1` | 仅校验 |

`DepthLevel`由`PriceTicks`和`QtyLots`组成。价格必须大于0，数量允许为0；数量0表示删除该价格档位。事件中的数量是该价格档位的绝对数量，不是相对增量。

买卖数组可以为空，也可以包含任意数量的二元字符串数组。未知附加字段会被忽略；字段缺失、类型错误、非法定点精度或`U > u`会抛出类型化行情错误。

字段语义参考 Binance [Diff Book Depth Streams](https://developers.binance.com/legacy-docs/derivatives/usds-margined-futures/websocket-market-streams/Diff-Book-Depth-Streams)。

## 连续性检查

`DepthSequenceGate`维护单个流的连接内序号基线：

1. 第一条合法事件建立`u`、`E`和`T`基线。
2. 后续事件必须满足`pu == 上一条已接受事件的u`。
3. 相同`u`判定重复，更小`u`判定乱序。
4. `E`或`T`倒退以及本机处理超过1秒的事件会被拒绝。
5. `ConnectionId`改变时清除旧连接基线。

发现`pu`缺口后状态锁定为`DEGRADED`，后续事件继续拒绝。只有订单簿同步流程开始新的快照同步周期时，才能显式调用`reset()`；重连本身不能证明订单簿已经恢复。

当前`HEALTHY`只表示从本连接建立的基线开始连续，不代表已经拥有完整订单簿。Binance官方本地订单簿流程还要求缓存事件、获取REST快照并用`lastUpdateId`对齐，然后持续验证`pu`。[本地订单簿同步规则](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)

## 可视化调试

```powershell
uv run python -m quant_system.market_data.depth --limit 10
```

输出示例：

```text
BTCUSDT U=100 u=102 pu=99 bids=2 asks=1 first_bid=60000.1@0.003 first_ask=60000.2@0.004 continuity=healthy
```

`first_bid`和`first_ask`只是当前增量数组的第一项，并不代表已经构建完成的订单簿最优价。检测到序号缺口时调试程序停止，避免继续展示不连续数据。

## 后续MD-03

MD-03`order_book`已经实现：

- 在接收Depth事件的同时请求`/fapi/v1/depth`快照。
- 根据`lastUpdateId`丢弃过旧缓存事件并选择首个可应用事件。
- 将绝对数量更新应用到`PrimaryOrderBook`。
- 数量0时删除档位。
- 发生缺口时使订单簿失效并重新同步。
- 使用回放版`ShadowRecoveryBook`检查一致性。

完整设计见[Primary Order Book](./order-book.md)。
