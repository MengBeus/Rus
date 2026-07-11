# Rus

面向Binance BTCUSDT U本位永续合约的事件驱动量化交易系统。项目采用Python先行、Rust渐进优化的开发路线。

## 当前状态

已完成：

- `domain`稳定内核：定点金额、强类型ID、时间戳和事件元数据。
- `market_infrastructure`公共行情连接层：接收 Binance BTCUSDT `bookTicker`原始帧、标记时间并自动重连。
- `market_data`行情管线：通过有界队列完成解析、质量检查并输出可信`BookTickerEvent`。
- `market_data.depth`深度行情：解析`depth@100ms`增量并检查连接内序号连续性。
- `exchange_metadata`动态规则层：启动时读取 Binance `exchangeInfo`并注入交易精度。
- `order_book`本地订单簿：对齐1000档REST快照与Depth增量，发布前20档可信快照。
- `event_pipeline`事件管线：通过三类有界优先级队列确定性分发行情、账户和控制事件。

## 目录结构

```text
Rus/
├─ docs/                       # 需求、架构、技术栈与领域文档
│  └─ assets/architecture/     # 架构参考图片
├─ src/quant_system/domain/                  # 稳定领域内核
├─ src/quant_system/market_infrastructure/   # Binance公共行情连接层
├─ src/quant_system/market_data/             # bookTicker解析与标准化
├─ src/quant_system/exchange_metadata/       # 动态交易规则加载
├─ src/quant_system/order_book/              # Primary订单簿与快照同步
├─ src/quant_system/event_pipeline/          # 有界优先级事件管线
├─ tests/domain/                             # domain单元与属性测试
├─ tests/market_infrastructure/              # 连接层离线与可选公网测试
├─ tests/market_data/                        # 行情解析测试
├─ tests/order_book/                         # 快照同步与订单簿测试
├─ tests/event_pipeline/                     # 队列、优先级与故障语义测试
├─ pyproject.toml              # Python项目和工具配置
└─ uv.lock                     # 锁定依赖版本
```

未开始开发的模块不会提前创建空目录；实现对应功能时再加入`market_data`、`order_book`、`risk`、`oms`等包。

## 文档

- [需求规格](./docs/requirements.md)
- [系统模块设计](./docs/system-module-design.md)
- [技术栈](./docs/tech-stack.md)
- [系统架构](./docs/architecture.md)
- [Domain稳定内核](./docs/domain.md)
- [公共行情连接层](./docs/market-infrastructure.md)
- [行情解析模块](./docs/market-data.md)
- [Depth深度增量行情](./docs/depth-market-data.md)
- [动态交易规则](./docs/exchange-metadata.md)
- [Primary Order Book](./docs/order-book.md)
- [MD-04有界事件管线](./docs/event-pipeline.md)

## 接收公开行情

接收10条BTCUSDT最优买卖价原始帧后退出：

```powershell
uv run python -m quant_system.market_infrastructure --limit 10
```

可视化检查行情标准化结果：

```powershell
uv run python -m quant_system.market_data --limit 10
```

检查10条Depth增量和序号连续性：

```powershell
uv run python -m quant_system.market_data.depth --limit 10
```

同步订单簿并查看10个READY快照：

```powershell
uv run python -m quant_system.order_book --limit 10
```

将10条可信订单簿快照通过事件管线分发：

```powershell
uv run python -m quant_system.event_pipeline --limit 10
```

## 开发检查

```powershell
uv sync --all-groups
uv run ruff check .
uv run mypy src
uv run pytest
```
