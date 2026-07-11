# BTCUSDT量化交易系统模块设计（图片对齐版）

| 项目 | 内容 |
|---|---|
| 文档版本 | v0.1 |
| 文档状态 | 当前模块设计基线 |
| 编制日期 | 2026-07-11 |
| 架构依据 | `assets/architecture/`中的9张参考图 |
| 首版语言 | Python |
| 演进方向 | 按热路径模块逐步替换为Rust |

技术选型基线：[tech-stack.md](./tech-stack.md)

## 1. 设计决定

本系统以参考图片中的机构级HFT模块划分为顶层架构。图片中的模块名称、数据流和职责边界尽量保留；与当前Binance BTCUSDT永续合约不匹配的部分使用软件适配器实现，并保留未来替换位置。

采用原则：

1. 图片决定顶层模块边界；
2. Binance官方接口决定具体协议实现；
3. Python负责首版验证和完整业务闭环；
4. Rust按性能分析结果替换热路径模块；
5. FPGA、DPDK、组播和共置作为未来插槽，不进入首版；
6. 风控、审计、对账和故障降级不能因追求低延迟而删减。

参考图目录：[architecture](./assets/architecture/)

## 2. 顶层模块图

```mermaid
flowchart LR
    subgraph MI["MARKET INFRASTRUCTURE"]
        EXMD["Binance Market Streams"]
        NET["Network & Connection Manager"]
    end

    subgraph MDP["MARKET DATA PIPELINE"]
        FEED["Market Data Feed Handler"]
        DEC["Decoder & Normalizer"]
    end

    subgraph OBC["ORDER BOOK CLUSTER"]
        BOOKA["Primary Order Book"]
        BOOKB["Shadow / Recovery Book"]
    end

    subgraph EDP["EVENT-DRIVEN PIPELINE"]
        QUEUE["Bounded Event Queue"]
        TS["Timestamping Unit"]
        BUS["Event Dispatcher"]
    end

    subgraph SE["STRATEGY ENGINES"]
        TREND["Trend Engine"]
        ACCEL["Hardware/Rust Acceleration Slot"]
    end

    subgraph OP["ORDER PROCESSING"]
        ROUTER["Smart Order Router"]
        RISK["Pre-Trade Risk Checks"]
        OMS["Order Management System"]
        EXEC["Execution Gateway"]
    end

    subgraph VENUE["EXCHANGES"]
        TEST["Binance Testnet"]
        LIVE["Binance Live"]
    end

    subgraph OBS["MONITORING & POST-TRADE"]
        METRICS["Metrics Collectors"]
        ALERTS["Alerts & Kill Switch"]
        AUDIT["Execution Log"]
        POST["Post-Trade Analysis"]
    end

    EXMD --> NET --> FEED --> DEC
    DEC --> BOOKA
    DEC --> BOOKB
    BOOKA --> QUEUE --> TS --> BUS
    BOOKB -.->|"consistency check"| BOOKA
    BUS --> TREND
    BUS -.-> ACCEL
    TREND --> ROUTER --> RISK --> OMS --> EXEC
    ACCEL -.-> ROUTER
    EXEC --> TEST
    EXEC --> LIVE
    TEST --> OMS
    LIVE --> OMS
    FEED -.-> METRICS
    BUS -.-> METRICS
    OMS -.-> METRICS
    EXEC -.-> METRICS
    METRICS --> ALERTS
    ALERTS --> RISK
    ALERTS --> EXEC
    OMS --> AUDIT --> POST
```

## 3. 核心交易路径

正常开仓路径固定为：

```text
Binance行情
→ Network Manager
→ Feed Handler
→ Decoder
→ Primary Order Book
→ Event Queue
→ Timestamp / Dispatcher
→ Trend Engine
→ Smart Order Router
→ Pre-Trade Risk
→ OMS
→ Execution Gateway
→ Binance
```

账户回报路径：

```text
Binance账户/订单事件
→ Execution Gateway
→ OMS
→ 仓位与订单状态
→ Audit / Metrics / Post-Trade
```

任何订单不得绕过Pre-Trade Risk、OMS和Execution Gateway二次硬限制。

## 4. MD-01 Market Infrastructure

对应参考图中的交易所、共置机房、组播和网络接收层。

首版职责：

- 管理Binance生产/测试网地址；
- 建立和维护WebSocket、REST连接；
- 心跳、超时、重连和指数退避；
- 服务器时间同步；
- TLS和API连接安全；
- 记录连接编号、网络接收时间和连接健康状态。

首版实现：Python `asyncio`。

当前代码中的`exchange_metadata`是MD-01的REST支持适配器，负责启动前加载和验证交易所规则；它不是新的顶层业务模块。

Rust演进：使用Tokio网络层替换连接管理；如果未来获得机构级接口，再评估FIX/SBE、专用网络和共置。

## 5. MD-02 Market Data Feed Handler

对应参考图中的Feed Handler、Ingestion和Decoder。

输入：Binance原始WebSocket帧。

输出：原始行情记录和规范化市场事件。

职责：

- 订阅BTCUSDT成交、深度、最优买卖价、标记价格和资金费率；
- 校验消息类型、symbol和必填字段；
- 将价格、数量转换为定点或Decimal表示；
- 标记交易所时间、本地UTC时间和单调时钟；
- 检测重复、乱序、缺口和行情静默；
- 原始payload异步写入事件存储；
- 不在回调中执行策略、磁盘同步写入或网络下单。

Python首版：一个读取任务和一个规范化任务，通过有界队列连接。

当前`bookTicker`首版使用`BookTickerPipeline`实现读取任务、有界`RawFrame`队列、规范化任务和`BookTickerQualityGate`。队列满载时通过等待形成背压，不静默丢帧；重复、乱序、时间回退、交叉盘口或过期事件会被拒绝并将Feed标记为不可信。

当前`depth@100ms`首版已实现强类型增量事件和连接内`pu → u`连续性检查；REST快照对齐、价格档位合并和缺口后的重同步仍属于MD-03。

Rust替换条件：解析与标准化P99持续超过预算，且profiling确认Python解析为主要瓶颈。

## 6. MD-03 Order Book Cluster

对应参考图中的Order Book Replica A/B和内存复制。

首版不部署真正分布式集群，而实现两个逻辑角色：

- `PrimaryOrderBook`：为策略提供实时盘口；
- `ShadowRecoveryBook`：根据独立快照/事件检查主订单簿一致性，用于测试和恢复。

职责：

- 深度快照初始化；
- 增量更新；
- 更新序号连续性验证；
- 最优买卖价、价差和盘口不平衡；
- 断档后使市场状态失效；
- 重建完成前禁止开仓；
- 定期比较Primary与Shadow摘要。

Python首版可将Shadow只用于回放和测试，避免双倍实时开销。Rust阶段再评估实时双副本。

当前MD-03首版已实现：Depth WebSocket先行缓存、1000档REST快照对齐、Primary原子更新、前20档不可变快照、缺口自动重同步，以及仅用于回放测试的Shadow状态摘要。

## 7. MD-04 Event-Driven Pipeline

对应参考图中的Lock-Free Queue、Event Stream和Nanosecond Timestamp。

组成：

- `MarketEventQueue`：行情事件；
- `AccountEventQueue`：订单、成交、余额和仓位事件，高优先级；
- `ControlEventQueue`：Kill Switch、配置、重连和停机；
- `TimestampingUnit`：统一延迟测量；
- `EventDispatcher`：确定性顺序分发。

规则：

- 所有队列必须有界；
- 不允许静默丢弃账户事件；
- 行情队列满载时立即将行情标记为不可信；
- 账户队列满载时停止开仓并触发对账；
- 同一事件在相同状态下必须产生相同结果；
- 事件带schema version和correlation ID。

Python首版使用`asyncio.Queue`。Rust阶段替换为bounded channel或SPSC ring buffer，但保持事件schema不变。

当前MD-04首版已实现三个有界通道，固定采用`CONTROL → ACCOUNT → MARKET`优先级；通道内部保持FIFO，并分别记录发布序号和分发序号。Market满载会降级并停止开仓，Account满载会进入故障并触发对账，Control满载则视为关键故障。订阅者按注册顺序串行执行并受超时约束。实时调试入口已将MD-03的`OrderBookSnapshot`接入Market通道；具体账户事件schema留到OMS阶段实现。

## 8. MD-05 Strategy Engines

对应参考图中的Trading Logic、Arbitrage Logic、Market-Making Logic和FPGA Engine。

首版只启用：

- `TrendEngine`：BTCUSDT短周期趋势；
- `FeatureEngine`：收益率、波动率、成交量、价差和成本过滤；
- `PositionTarget`：输出目标仓位，不直接输出交易所请求。

保留但不启用：

- `MarketMakingEngine`；
- `ArbitrageEngine`；
- `HardwareAccelerator`；
- 多策略组合器。

策略只能读取不可变市场快照并输出`OrderIntent`或`TargetPosition`，不能直接调用OMS或Binance客户端。

首版使用Python便于研究。除非策略计算成为真实瓶颈，否则策略层可以长期保留Python；数值热点可先使用NumPy/Polars，再考虑Rust扩展。

## 9. MD-06 Smart Order Router

对应参考图中的Smart Router和Routes Taken。

虽然首版只有Binance一个交易所，仍保留路由模块，职责为：

- 在Paper、Testnet和Live执行目的地间选择；
- 市价、限价、IOC等执行方式选择；
- 根据价差、波动和紧急程度选择执行参数；
- 将目标仓位转换为一个或多个订单意图；
- 保存route decision和route reason；
- 未来扩展到OKX/Bybit时支持多场所路由。

Router不拥有最终风控权限，也不直接发送网络请求。

## 10. MD-07 Pre-Trade Risk Checks

对应参考图中的Pre-Trade Compliance和Risk Engines。

检查项：

- symbol白名单；
- 运行模式；
- 行情新鲜度；
- 订单数量和名义价值；
- 价格偏离和预估滑点；
- 当前仓位、杠杆和保证金；
- 单笔风险、日内亏损和最大回撤；
- 连续亏损和冷却期；
- 本地限频；
- 本地与交易所状态一致性；
- Kill Switch与仅平仓模式。

输出只有三种：`Approved`、`Resized`、`Rejected`，且必须记录原因。

## 11. MD-08 Order Management System

对应参考图中的Order Management System、Orders Sent、Status Updates、Execution Timestamps和Routes Taken。

OMS是订单和仓位的唯一业务状态拥有者，职责包括：

- client order ID生成；
- 订单生命周期状态机；
- 部分成交和累计成交；
- 撤单和改单；
- Unknown订单处理；
- 本地仓位投影；
- 重启后的订单与仓位恢复；
- 周期性交易所对账；
- 为每笔订单记录route、risk、send、ack和fill时间。

订单请求超时必须进入`Unknown`，查询确认前不能盲目重发。

## 12. MD-09 Execution Gateway

对应参考图中的Order Router和Exchanges连接层。

职责：

- Binance鉴权与签名；
- 交易规则、精度和最小名义价值校验；
- 请求序列化和发送；
- REST/WebSocket交易接口适配；
- 限频与退避；
- 错误码分类；
- 用户数据流接收；
- 不可绕过的二次硬风控；
- Testnet/Live密钥和地址严格隔离。

Gateway只执行OMS签发的`ExecutionCommand`，不能接收策略直接调用。

## 13. MD-10 Monitoring & Metrics

对应参考图中的Metrics Collectors、Latency Dashboard和Alerts。

监控类别：

- 吞吐：消息、事件、信号、订单和成交速率；
- 错误：解析、网络、鉴权、拒单和对账错误；
- 队列：容量、当前深度、等待时间和溢出；
- 延迟：receive→decode、decode→strategy、strategy→risk、send→ack、ack→fill；
- 交易：仓位、权益、手续费、资金费率和盈亏；
- 系统：CPU、内存、磁盘、连接和进程健康。

关键告警必须触发自动保护，而不仅是发送通知：停止开仓、仅平仓、撤销挂单或Kill Switch。

监控写入不能阻塞交易热路径。

## 14. MD-11 Audit, Post-Trade & Compliance

对应参考图中的Execution Log、Analytics Engine和Post-Trade Analysis & Compliance。

职责：

- 保存原始行情和交易审计事件；
- 关联signal、route、risk、order和fill；
- 滑点与成交质量分析；
- 手续费和资金费率归因；
- 理论成交与实际成交差异；
- 回测、Paper、Testnet和Live结果比较；
- 风控拒绝及异常行为报告；
- 每日交易和风险报告。

个人研究阶段的Compliance表示可追溯、符合平台规则和风险约束，不等同于机构法律合规系统。

## 15. MD-12 Orchestration & Research Support

对应总图中的Orchestration和外部调度模块，同时保留原设计的研究能力。

职责：

- 启停collector、trader和research任务；
- 配置版本与运行模式；
- 历史数据下载和Parquet转换；
- 确定性事件回放；
- 回测、walk-forward和参数验证；
- 部署前Gate检查；
- 交易日报和数据维护任务。

首版使用Python CLI与Linux systemd，不引入Kubernetes。

## 16. 模块接口

模块之间只交换以下稳定对象：

```text
RawFrame
MarketEvent
OrderBookSnapshot
StrategySignal
TargetPosition
OrderIntent
RiskDecision
OrderCommand
ExecutionReport
AccountSnapshot
AuditEvent
MetricEvent
ControlCommand
```

所有对象必须版本化。Python与Rust阶段使用相同字段语义；未来跨进程时再选择MessagePack、Protobuf或共享内存编码，不在首版提前引入。

## 17. Python首版目录

```text
src/quant_system/
├─ market_infrastructure/   # MD-01
├─ market_data/             # MD-02
├─ order_book/              # MD-03
├─ event_pipeline/          # MD-04
├─ strategies/              # MD-05
├─ order_router/            # MD-06
├─ risk/                    # MD-07
├─ oms/                     # MD-08
├─ execution/               # MD-09
├─ monitoring/              # MD-10
├─ audit/                   # MD-11
├─ orchestration/           # MD-12
├─ research/
├─ storage/
└─ domain/                  # 稳定事件与金额类型

apps/
├─ collector.py
├─ trader.py
└─ research.py
```

这些目录是逻辑模块，不表示首版必须部署为12个微服务。

## 18. Python到Rust替换顺序

| 优先级 | 模块 | Python首版 | Rust替换理由 |
|---:|---|---|---|
| 1 | Feed Handler | asyncio + JSON解析 | 高频消息解析、分配和复制开销 |
| 2 | Order Book | Python数据结构 | 深度更新与一致性检查热点 |
| 3 | Event Pipeline | asyncio有界队列 | 降低抖动并获得稳定P99 |
| 4 | Risk + OMS | Python状态机 | 强类型、确定性和更低延迟 |
| 5 | Execution Gateway | Python SDK/协议适配 | 连接复用、签名和发送控制 |
| 6 | Strategy热点 | Python/NumPy | 仅在profiling证明必要时替换 |
| 保留Python | Research/Post-Trade | Polars/NumPy | 迭代速度比微秒性能重要 |

每次替换一个模块，必须使用录制事件做双实现对照，保证输出一致后再切换。

## 19. 分阶段性能目标

### Python阶段

- decode完成到OrderIntent：进程内P99小于5 ms；
- Risk + OMS：P99小于1 ms；
- 所有公网延迟只测量，不承诺上限。

### Rust热路径阶段

- decode完成到OrderIntent：进程内P99小于500 μs；
- Risk + OMS：P99小于100 μs；
- 目标值必须以生产节点真实事件基准验证。

### 硬件/机构阶段

只有获得合适的低延迟行情、执行通道和资金规模后，才评估DPDK、FPGA、共置和亚微秒执行。架构中保留插槽不代表承诺实施。

## 20. 首版实施范围

首版必须实现：MD-01至MD-12的最小闭环，但只启用BTCUSDT趋势策略、单Binance路由和软件执行。

首版不实现：

- FPGA；
- DPDK/Onload；
- 交易所组播；
- 真正的分布式订单簿集群；
- 多交易所Smart Routing；
- 做市和套利策略；
- Kubernetes微服务部署。

这些模块在接口和目录上预留，但不得用空壳复杂度阻塞首版交付。

## 21. 模块验收顺序

1. Market Infrastructure + Feed Handler连续采集72小时；
2. Order Book + Event Pipeline通过缺口、乱序和重建测试；
3. Trend Engine在历史回放中确定性一致；
4. Router + Risk + OMS通过订单状态和故障注入测试；
5. Execution Gateway通过Testnet下单、撤单和对账；
6. Monitoring能触发停止开仓、仅平仓和Kill Switch；
7. Audit/Post-Trade能够重建完整订单生命周期；
8. 全系统Testnet连续运行7天后才允许最小资金实盘。
