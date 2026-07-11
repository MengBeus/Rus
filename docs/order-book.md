# MD-03 Primary Order Book

## 目的与数据流

`quant_system.order_book`把REST深度快照和`depth@100ms`增量流同步成可供下游读取的本地订单簿：

```text
启动Depth WebSocket并缓存增量
→ 请求REST order_book快照（1000档）
→ 使用lastUpdateId寻找衔接事件
→ 构建PrimaryOrderBook
→ 持续应用增量
→ 发布前20档不可变OrderBookSnapshot
```

只有状态为`READY`的快照可以交给未来策略。`SYNCING`与`INVALID`状态只用于监控，不会发布可交易盘口。

## 快照加载

`DepthSnapshotLoader`通过Binance官方USDⓈ-M Futures SDK调用`order_book(symbol, limit=1000)`，同步SDK调用由`asyncio.to_thread`执行。

REST响应被转换为`DepthSnapshot`：

- `lastUpdateId`转换为`DepthUpdateId`。
- `E`保存为交易所事件时间，`T`保存为交易时间。
- 买卖价格和数量转换为`PriceTicks`与`QtyLots`。
- 快照档位数量必须大于0，价格不能重复，两侧不能为空，订单簿不能交叉。

网络、SDK和响应错误使用类型化异常。普通测试注入Fake Provider，不访问公网。

## Binance对齐流程

每个同步周期严格执行：

1. 先建立新的Depth WebSocket并启动容量2048的有界缓存。
2. 再请求1000档REST快照。
3. 丢弃所有`u < lastUpdateId`的缓存事件。
4. 首个应用事件必须满足`U <= lastUpdateId <= u`。
5. 后续事件必须满足`pu == 本地last_update_id`。

同步等待最多10秒。如果缓存已经前进到`U > lastUpdateId`仍未找到桥接事件，则该快照过旧。系统保留该候选事件并在同一条WebSocket连接上重新获取快照，最多刷新3次；仍无法桥接时才关闭连接并进入外层恢复退避。

规则依据Binance [本地订单簿同步说明](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)。

## PrimaryOrderBook

内部使用两个价格到数量的字典保存绝对档位，同时维护买方最大堆和卖方最小堆。删除档位采用惰性堆清理：

- 数量为0：删除价格档位；不存在时忽略。
- 数量非0：新增或覆盖该价格档位的绝对数量。
- 一个Depth事件的所有更新先在字典副本中完成并验证，再整体提交。

内部每侧最多保留最接近市场的1000档。出现空单边、交叉盘口、连接变化、ID不前进或`pu`缺口时，更新不会提交，订单簿切换到`INVALID`。

`OrderBookSnapshot`每侧最多发布20档，并包含：

- 最终更新ID与最后事件的ConnectionId。
- 最佳买卖价和`TickDistance`价差。
- 前10档买卖数量合计。
- imbalance有符号分子`bid_lots - ask_lots`和分母`bid_lots + ask_lots`。

imbalance保留整数分子和分母，不使用float或隐式舍入。价差允许0，但不允许负数。

## 自动恢复

`OrderBookSynchronizer`发现快照错误、解析失败、连接切换、序号缺口或非法盘口后：

1. 将当前订单簿置为`INVALID`并停止发布。
2. 关闭当前Depth生成器和接收任务。
3. 按`1、2、4、8、16、30`秒退避并增加最多20%随机抖动。
4. 使用新WebSocket和新REST快照重新执行完整对齐。
5. 成功进入`READY`后重置重试计数。

重连本身不恢复可信状态；只有重新完成快照对齐才会再次发布。

恢复日志同时输出异常类型和具体`reason`，可区分桥接超时、快照持续落后、Depth解析失败和实时序号缺口。

## ShadowRecoveryBook

`ShadowRecoveryBook`只用于测试与录制事件回放。它使用独立`PrimaryOrderBook`重放相同快照和事件，然后生成确定性的BLAKE2b状态摘要。

相同输入必须产生相同摘要；缺少事件或修改档位后摘要必须不同。Python首版不在实时路径运行Shadow，避免双倍内存和更新开销。

## 调试

```powershell
uv run python -m quant_system.order_book --limit 10
```

示例输出：

```text
status=ready update=123 bid=64143.4 ask=64143.5 spread_ticks=1 levels=20/20 imbalance_lots=12000/15000 imbalance_ratio=-3000/27000
```

该命令加载动态交易规则，启动Depth流，完成REST快照对齐，然后输出10个READY快照并退出。

## 后续边界

本模块不执行策略、不保存磁盘、不发送订单，也不实现MD-04事件总线。下一阶段由Event Pipeline接收不可变`OrderBookSnapshot`并进行确定性分发。
