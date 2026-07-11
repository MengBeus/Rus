# BTCUSDT 永续合约量化系统：系统架构与技术选型

| 项目 | 内容 |
|---|---|
| 文档版本 | v0.1 |
| 文档状态 | 实现细节参考；顶层模块以图片对齐版设计为准 |
| 编制日期 | 2026-07-10 |
| 对应需求 | [requirements.md](./requirements.md) |
| 目标 | 单机、毫秒级、可回放、可渐进实盘 |

> 当前顶层模块设计基线为[图片对齐版系统模块设计](./system-module-design.md)。本文保留原始Rust实现方案，作为后续热路径迁移参考；Python首版的模块边界、命名和实施顺序以新基线为准。

## 1. 架构结论

首版采用以下方案：

- Linux 单机部署；
- Rust 2024 Edition、stable 工具链；
- 模块化单体，不采用微服务；
- `collector`、`trader`、`research` 三个可执行程序；
- Tokio 负责网络和异步 I/O；
- 单线程交易核心独占策略、仓位、订单和主风控状态；
- 有界消息通道连接 I/O 与交易核心；
- 追加式事件日志作为审计依据；
- Parquet 作为历史研究数据格式；
- SQLite 记录运行、订单、成交和报告索引；
- 回测与实盘共享领域模型、策略、风控和时钟抽象。

该方案的目标是先获得确定性、正确性和可恢复性，再依据基准测试决定是否替换 JSON 解析器、通道或网络栈。

## 2. 系统上下文

```mermaid
flowchart LR
    User["研究者"] --> CLI["CLI / 配置"]
    Binance["Binance USDⓈ-M Futures"] -->|"行情 WebSocket"| System["量化交易系统"]
    Binance -->|"账户事件"| System
    System -->|"REST / WebSocket 交易请求"| Binance
    System --> Store["事件日志 / Parquet / SQLite"]
    System --> Monitor["本地指标与告警"]
    User --> Research["回测与复盘"]
    Store --> Research
```

系统只连接 Binance 官方公开或账户授权接口，不依赖非公开接口。外部故障或接口行为不确定时，默认停止开仓，而不是尝试绕过限制。

## 3. 进程结构

### 3.1 `collector`：行情采集进程

职责：

- 连接生产行情 WebSocket；
- 保存原始消息、本地接收时间和连接编号；
- 校验成交、深度更新和时间序列；
- 维护本地订单簿并检测断档；
- 将标准化事件写入分段事件日志；
- 定期将关闭的事件段转换为 Parquet；
- 提供数据质量统计。

它不持有交易密钥，也不允许发单。即使 `trader` 停止，行情采集仍可独立运行。

### 3.2 `trader`：实时交易进程

职责：

- 支持 `paper`、`testnet`、`live` 三种执行模式；
- 接收实时行情并更新策略状态；
- 管理订单状态、仓位和账户权益；
- 执行事前与事中风控；
- 发送、撤销和查询订单；
- 处理账户事件、超时和状态未知；
- 周期性与交易所对账；
- 输出交易审计日志、指标和当日报告。

`live` 模式必须显式启用，不能由默认配置进入。

### 3.3 `research`：研究与回测程序

职责：

- 检查和转换历史数据；
- 将 Parquet/事件日志按交易所时间回放；
- 运行确定性事件驱动回测；
- 执行样本切分和 walk-forward；
- 产生参数、绩效和交易归因报告；
- 比较 backtest、paper、testnet 和 live 的偏差。

`research` 不读取实盘密钥，不直接连接交易接口。

## 4. `trader` 内部结构

```mermaid
flowchart LR
    MWS["行情 WS 任务"] --> MC["行情有界通道"]
    UWS["账户 WS 任务"] --> AC["高优先级账户通道"]
    REST["REST 查询/交易任务"] --> AC
    MC --> Core["单线程交易核心"]
    AC --> Core
    Core --> Strategy["趋势策略"]
    Strategy --> Risk["主风控"]
    Risk --> OMS["OMS / 仓位状态机"]
    OMS --> EC["执行命令通道"]
    EC --> Gateway["执行网关 + 二次风控"]
    Gateway --> Binance["Binance"]
    Core --> Audit["审计事件通道"]
    Audit --> WAL["追加式事件日志"]
    Audit --> DB["SQLite 投影"]
    Core --> Metrics["指标"]
```

### 4.1 状态所有权

交易核心线程独占并修改：

- 策略滚动窗口和指标；
- 最新有效市场状态；
- 目标仓位与当前仓位；
- OMS 订单状态；
- 账户权益快照；
- 主风控状态；
- 交易会话状态。

其他任务不能直接修改这些对象，只能发送领域事件。该规则避免锁竞争、竞态条件和难以复现的状态变化。

### 4.2 I/O 任务

Tokio runtime 运行：

- 市场行情 WebSocket 读取；
- 用户数据 WebSocket 读取；
- REST 请求、签名和响应处理；
- 重连、心跳和限频；
- 指标 HTTP 端点；
- 非阻塞日志转发。

文件压缩、Parquet 转换和大批量研究计算不得运行在交易核心线程。

### 4.3 通道与优先级

使用两个独立入站通道：

| 通道 | 内容 | 满载处理 |
|---|---|---|
| 账户/执行高优先级通道 | 成交、订单、余额、查询结果 | 立即进入降级状态，停止开仓并告警 |
| 行情通道 | 成交、深度、标记价格 | 标记行情失效，停止开仓，重新同步 |

所有通道必须有界。禁止使用无界通道把短期拥塞转化为内存耗尽。首版使用 Tokio bounded `mpsc`；只有基准测试证明其不满足 P99 指标时，才评估 SPSC ring buffer。

## 5. 核心事件模型

### 5.1 领域事件

```text
MarketEvent
  ├─ Trade
  ├─ BookDelta
  ├─ BookSnapshot
  ├─ BestBidAsk
  ├─ MarkPrice
  └─ FundingRate

AccountEvent
  ├─ OrderUpdate
  ├─ TradeFill
  ├─ BalanceUpdate
  ├─ PositionUpdate
  └─ MarginWarning

ControlEvent
  ├─ Timer
  ├─ ConnectionChanged
  ├─ ReconcileResult
  ├─ ConfigReloaded
  ├─ KillSwitch
  └─ Shutdown
```

每个事件统一包含：

- `event_id`；
- 交易所事件时间；
- 本地接收的 UTC 时间；
- 本地单调时钟时间；
- 数据来源和连接编号；
- 序列或更新编号（若接口提供）；
- schema version。

### 5.2 金额类型

核心域不使用 `f32`/`f64` 表示价格、数量和资金：

- `PriceTicks(i64)`：以交易所 tick size 为单位；
- `QtyLots(i64)`：以 step size 为单位；
- `Money(i128)`：固定精度的资金值；
- `Bps(i32)`：基点；
- `UnixMillis(i64)` 与 `MonoNanos(u64)`：分别表示外部时间与延迟测量。

接口边界把十进制字符串严格转换为固定点类型；无法整除交易规则的值直接拒绝，不做隐式四舍五入。研究报告可在展示层转换为十进制或浮点数。

## 6. 实时数据流

```mermaid
sequenceDiagram
    participant B as Binance Market WS
    participant W as WS Reader
    participant C as Trading Core
    participant S as Strategy
    participant R as Risk
    participant E as Execution Gateway
    participant U as Binance User Stream

    B->>W: trade / depth event
    W->>C: normalized MarketEvent
    C->>S: update features
    S-->>C: target position
    C->>R: order intent
    R-->>C: approve / reject / resize
    C->>E: execution command
    E->>E: limits + signature + secondary guard
    E->>B: place/cancel order
    U->>C: order/fill/account event
    C->>C: update OMS and position
```

处理顺序固定为：校验事件 → 更新市场状态 → 触发计时器/策略 → 产生订单意图 → 风控 → OMS → 执行。事件处理期间不等待网络或磁盘。

## 7. 订单与执行结构

### 7.1 分层

- `Strategy`：只输出目标仓位或交易意图；
- `Portfolio`：计算当前仓位与目标仓位差额；
- `RiskEngine`：决定拒绝、缩量或放行；
- `OMS`：创建订单并推进状态机；
- `ExecutionGateway`：签名、限速、请求和错误映射；
- `Reconciler`：以交易所状态修正本地投影。

### 7.2 下单超时

交易请求超时不等于下单失败。处理流程：

1. 将订单置为 `Unknown`；
2. 阻止同方向的替代订单；
3. 等待账户事件；
4. 若未收到事件，按 client order ID 查询；
5. 只有确认不存在原订单，才允许重新创建新订单；
6. 无法确认时进入仅平仓或停机状态。

### 7.3 双层风控

主风控位于交易核心，掌握完整策略和账户状态。执行网关还必须进行不可绕过的二次检查：

- 是否为允许的 symbol；
- 是否处于允许的运行模式；
- 数量和名义价值硬上限；
- 限价偏离硬上限；
- reduce-only 语义；
- 本地订单频率；
- Kill Switch 状态。

即使策略或核心逻辑发生错误，网关也不能发送明显越界的订单。

## 8. 回测结构

```mermaid
flowchart LR
    Dataset["Parquet / Event Log"] --> Reader["Data Reader"]
    Reader --> Clock["SimClock"]
    Clock --> Core["同一交易核心"]
    Core --> Strategy["同一趋势策略"]
    Strategy --> Risk["同一风控"]
    Risk --> Sim["模拟撮合器"]
    Sim --> Core
    Core --> Report["绩效/归因报告"]
```

关键抽象：

```text
trait Clock
  RealClock   # 实时运行
  SimClock    # 历史回放

trait ExecutionPort
  PaperExecution
  TestnetExecution
  LiveExecution
  SimulatedExchange
```

业务代码不得直接调用系统当前时间或 Binance 客户端。所有时间和执行行为通过上述端口注入，以保证回测确定性。

## 9. 数据架构

### 9.1 原始事件日志

推荐使用自描述头 + 长度前缀消息 + 校验和的追加式文件：

```text
magic | schema_version | payload_length | receive_time | payload | crc32c
```

- 文件按 15 分钟或 256 MiB 轮转；
- 活跃段不压缩，避免进程崩溃损坏整个压缩流；
- 关闭段异步压缩为 Zstandard；
- 启动时扫描最后一段并截断不完整尾记录；
- 保存交易所原始 payload，确保未来可使用新解析器重建标准数据。

### 9.2 Parquet 研究层

按事件类型和 UTC 日期分区：

```text
data/
  raw/YYYY-MM-DD/*.events
  parquet/trades/date=YYYY-MM-DD/*.parquet
  parquet/book/date=YYYY-MM-DD/*.parquet
  parquet/mark_price/date=YYYY-MM-DD/*.parquet
  runs/<run_id>/
```

Parquet 只由批处理转换任务写入，不在下单热路径中写入。

### 9.3 SQLite 控制与账本层

SQLite 使用 WAL 模式，记录：

- `runs`：运行模式、版本和配置哈希；
- `orders`：订单当前投影；
- `order_events`：订单状态事件索引；
- `fills`：成交；
- `positions`：仓位快照；
- `risk_events`：风控动作；
- `reports`：报告位置和摘要；
- `data_segments`：数据段状态和校验值。

SQLite 由独立写入任务串行操作。实盘恢复仍以 Binance 查询和用户数据流为最终事实来源，不能只信任本地数据库。

## 10. 技术选型

### 10.1 基础平台

| 层次 | 选择 | 理由 |
|---|---|---|
| 操作系统 | Ubuntu Server LTS 或兼容 Linux x86_64 | 网络、时钟、systemd 和性能工具成熟 |
| 语言 | Rust stable，Edition 2024 | 内存安全、可预测性能、强类型领域模型 |
| 构建 | Cargo workspace | 原生依赖锁定、测试和多 binary 管理 |
| 服务管理 | systemd | 自动重启、资源限制、日志和开机启动 |
| 时钟同步 | chrony | 控制系统时钟漂移；延迟仍使用单调时钟 |

工具链使用 `rust-toolchain.toml` 固定已验证 stable 版本，`Cargo.lock` 必须提交。升级依赖前运行完整回放和测试，不在实盘节点自动升级。

### 10.2 网络与协议

| 用途 | crate/方案 | 选型说明 |
|---|---|---|
| 异步运行时 | `tokio` | 成熟的网络、定时器、任务和有界通道生态 |
| WebSocket | `tokio-tungstenite` | 与 Tokio 集成，支持 `Stream`/`Sink` 和 rustls |
| REST | `reqwest` | 连接池、超时、JSON 和 TLS 配置完整 |
| TLS | `rustls` | 避免系统 OpenSSL 差异，便于静态部署 |
| 序列化 | `serde` + `serde_json` | 正确性和可维护性优先，性能不足再基准替换 |
| 签名 | `hmac` + `sha2` + `hex` | 实现 Binance HMAC 请求签名 |
| URL 编码 | `url` / `serde_urlencoded` | 避免手工拼接签名参数产生不一致 |

HTTP 客户端在进程生命周期内复用，禁止每次下单新建连接。必须分别配置连接、请求和整体超时，并记录服务器时间偏差。

### 10.3 并发与核心数据结构

| 用途 | 选择 | 说明 |
|---|---|---|
| I/O → 核心 | `tokio::sync::mpsc` bounded | 首版简单、可观测、有背压 |
| 一次性应答 | `tokio::sync::oneshot` | 查询和控制命令应答 |
| 最新状态广播 | `tokio::sync::watch` | 健康状态、Kill Switch 等只关心最新值的数据 |
| 交易状态 | 单线程所有权 | 不使用共享 `Mutex<HashMap<...>>` 作为核心状态 |
| 可选 CPU 绑核 | `core_affinity` | 基准证明需要后再启用 |

不首选 lock-free ring buffer。只有当真实负载的 P99 解析到决策延迟超过 1 ms，且 profiling 证明通道是瓶颈时，才考虑 `rtrb` 或自定义 SPSC 队列。

### 10.4 数据与分析

| 用途 | 选择 | 说明 |
|---|---|---|
| 列式历史数据 | Apache Arrow `parquet` crate | Rust 原生实现，适合批量回放与分析 |
| 压缩 | `zstd` | 原始关闭数据段压缩 |
| 本地元数据/账本 | `rusqlite` + bundled SQLite | 单机可靠、部署简单、由专用线程写入 |
| 批量研究 | `polars` lazy API | 在 Rust 内完成列式特征和报表计算 |
| 临时查询 | DuckDB CLI（可选） | 直接查询 Parquet，不进入运行时依赖 |
| 校验和 | `crc32c` | 检测事件段尾部和磁盘损坏 |

100 USDT、单标的个人系统不需要 PostgreSQL、ClickHouse、Kafka 或对象存储。数据规模或并发研究需求明显增长后再引入。

### 10.5 配置、安全与可观测性

| 用途 | 选择 | 说明 |
|---|---|---|
| 配置 | `serde` + TOML | 可读、强类型、易于生成配置哈希 |
| CLI | `clap` | 明确区分运行模式和危险操作 |
| 密钥包装 | `secrecy` + `zeroize` | 减少意外 Debug 输出和内存残留 |
| 结构化日志 | `tracing` + `tracing-subscriber` | 对异步任务提供 span 和结构化字段 |
| 指标 | `metrics` + Prometheus exporter | 暴露延迟、状态、错误和风险指标 |
| 错误 | 库用 `thiserror`，应用边界用 `anyhow` | 保留可分类错误，同时提供上下文链 |

实盘密钥仅从进程环境或系统凭据注入。TOML 只能保存环境变量名称，不能保存 secret 本身。

### 10.6 测试和质量

| 用途 | 选择 |
|---|---|
| 单元/集成测试 | Rust 内置测试框架 |
| 属性测试 | `proptest` |
| 基准测试 | `criterion` |
| HTTP 模拟 | `wiremock` |
| 模糊测试 | `cargo-fuzz`，重点覆盖 JSON 和事件日志解析 |
| 依赖审计 | `cargo-audit` + `cargo-deny` |
| 静态检查 | `cargo fmt` + `cargo clippy -- -D warnings` |

CI 的最低门槛：format、clippy、unit、integration、property tests、dependency policy 和 release build 全部通过。

## 11. 不采用的技术

| 技术 | 首版不采用的原因 |
|---|---|
| Python 交易热路径 | 用户选择 Rust，且希望毫秒级和强类型状态机 |
| 微服务 | 单人、单标的会增加网络故障和部署成本 |
| Kafka/Redis | 首版吞吐量不需要，且增加状态一致性问题 |
| Kubernetes | 单节点 systemd 更简单、可控 |
| PostgreSQL/ClickHouse | SQLite + Parquet 足以支持首版数据量 |
| GPU | 趋势特征和单标的回测不是 GPU 瓶颈 |
| FPGA/DPDK | 公网 Binance 接口延迟远高于本地节省，投入无收益 |
| `simd-json` 默认启用 | 先保证协议正确，profiling 后再决定 |
| 自研加密/TLS | 安全风险高，使用成熟 crate |

## 12. Workspace 结构

```text
btcusdt-quant/
├─ Cargo.toml
├─ Cargo.lock
├─ rust-toolchain.toml
├─ crates/
│  ├─ domain/          # 固定点类型、事件、订单、成交、仓位
│  ├─ clock/           # RealClock / SimClock
│  ├─ binance/         # REST、WS、签名、DTO、错误和限频
│  ├─ market-data/     # 标准化、订单簿、数据质量
│  ├─ event-store/     # 追加式日志、轮转、恢复、Parquet
│  ├─ strategy/        # 趋势策略与特征
│  ├─ portfolio/       # 目标仓位和数量计算
│  ├─ risk/            # 风控规则与状态
│  ├─ oms/             # 订单状态机和对账
│  ├─ execution/       # Sim/Paper/Testnet/Live 端口
│  ├─ backtest/        # 回放、模拟撮合、绩效
│  └─ telemetry/       # tracing、metrics、报告
├─ apps/
│  ├─ collector/
│  ├─ trader/
│  └─ research/
├─ config/
│  ├─ base.toml
│  ├─ paper.toml
│  ├─ testnet.toml
│  └─ live.toml.example
├─ migrations/         # SQLite schema
├─ tests/
│  ├─ fixtures/
│  ├─ replay/
│  └─ fault-injection/
├─ data/               # gitignored
└─ docs/
```

crate 边界用于约束依赖方向，不代表每个 crate 是独立服务。

## 13. 依赖方向

```mermaid
flowchart TD
    Apps["apps"] --> Execution["execution"]
    Apps --> Backtest["backtest"]
    Execution --> Binance["binance"]
    Execution --> OMS["oms"]
    Backtest --> Strategy["strategy"]
    Backtest --> OMS
    OMS --> Risk["risk"]
    OMS --> Portfolio["portfolio"]
    Risk --> Domain["domain"]
    Portfolio --> Domain
    Strategy --> Domain
    Binance --> Domain
    EventStore["event-store"] --> Domain
    Apps --> EventStore
```

`domain` 不依赖网络、数据库或具体交易所。`strategy` 不依赖 Binance。禁止形成循环 crate 依赖。

## 14. 配置层级

配置优先级：

```text
编译期安全上限 > base.toml > 环境配置 > CLI 非敏感覆盖
```

编译期安全上限不能被普通配置放宽，例如：

- 唯一允许 symbol：BTCUSDT；
- 最高杠杆：2x；
- live 模式必须显式标志；
- 禁止提现权限；
- 最大名义价值硬上限；
- Kill Switch 优先级最高。

策略参数可以热加载，但杠杆、最大仓位、账户模式和执行环境变化必须重启并重新对账。

## 15. 故障与降级矩阵

| 故障 | 系统行为 |
|---|---|
| 行情 WebSocket 断开 | 停止开仓，重连并重建必要状态 |
| 用户数据流断开 | 停止所有新订单；查询和对账后恢复 |
| 订单请求超时 | 标记 Unknown，禁止替代订单，按 ID 查询 |
| REST 限频 | 停止非必要查询，指数退避，保留平仓能力 |
| 本地/交易所仓位不一致 | 进入仅平仓模式并告警 |
| SQLite 写入失败 | 停止开仓；原始审计日志仍尝试落盘 |
| 原始事件日志写入失败 | 停止开仓并告警 |
| 磁盘空间低 | 停止开仓，轮转日志，禁止静默删除审计数据 |
| 时钟偏差超限 | 禁止签名交易请求，重新同步时间 |
| 连续拒单 | 触发熔断和人工确认 |
| 策略 panic | 顶层捕获后撤单、停止开仓并退出；不自动恢复交易 |

## 16. 性能预算

内部目标以本地接收完整消息为起点：

| 阶段 | P99 预算 |
|---|---:|
| WS 帧解析与标准化 | 300 μs |
| 通道传递 | 100 μs |
| 特征与策略更新 | 300 μs |
| 主风控与 OMS | 200 μs |
| 订单序列化与签名前准备 | 100 μs |
| 合计：解析到订单意图 | < 1 ms |

公网传输、TLS、交易所网关和撮合延迟单独测量，不计入内部 1 ms 指标，也不承诺固定值。优化顺序为 profiling → 减少分配/拷贝 → 优化 JSON → 优化通道；不得为追求平均值破坏错误处理和审计。

## 17. 部署结构

首版生产节点：

```text
Linux VPS
  ├─ quant-collector.service
  ├─ quant-trader.service
  ├─ quant-metrics.service（可与 trader 合并）
  ├─ /etc/btcusdt-quant/       # 非敏感配置
  ├─ /var/lib/btcusdt-quant/   # 数据、SQLite、报告
  └─ systemd credentials/env   # API 密钥
```

建议先实测多个合规可用地区到 Binance 接口的延迟和稳定性，再选择部署位置。不要只依据云服务商宣传选择节点。

## 18. 实施顺序

1. `domain`、固定点类型、Clock 和事件 schema；
2. Binance 公共行情、原始事件日志和数据质量；
3. 回放器和确定性测试；
4. 趋势策略与模拟撮合；
5. 风控、OMS 和 PaperExecution；
6. 账户流、签名 REST、TestnetExecution；
7. 对账、故障注入和 7 天测试网运行；
8. LiveExecution 和最小仓位实盘；
9. 根据真实 profiling 决定性能优化。

## 19. 架构决策记录

重要变更使用 ADR 记录，至少包括：背景、决策、替代方案、后果和回滚方式。首批 ADR：

- ADR-001：模块化单体而非微服务；
- ADR-002：单线程交易状态所有权；
- ADR-003：固定点金额类型；
- ADR-004：追加式日志 + Parquet + SQLite；
- ADR-005：回测与实盘共享 Clock/ExecutionPort；
- ADR-006：Tokio bounded channel 作为首版通道。

## 20. 技术依据

- Rust 官方说明新项目默认使用 Edition 2024：[Rust Edition Guide](https://doc.rust-lang.org/edition-guide/editions/creating-a-new-project.html)
- Tokio 官方文档列出了 `mpsc`、`oneshot`、`broadcast` 和 `watch` 等不同通道语义：[Tokio Channels](https://tokio.rs/tokio/tutorial/channels)
- `tokio-tungstenite` 为 WebSocket 提供 Tokio 集成并支持 rustls：[tokio-tungstenite](https://docs.rs/tokio-tungstenite/latest/tokio_tungstenite/)
- `reqwest` 提供异步 HTTP Client、连接复用和可配置 TLS 后端：[reqwest](https://docs.rs/reqwest/latest/reqwest/)
- Apache Arrow 的 `parquet` crate 是官方 Native Rust Parquet 实现：[parquet](https://docs.rs/parquet/latest/parquet/)
- Binance 接口、环境和限频要求以其当前官方文档为准：[Binance Developer Documentation](https://developers.binance.com/en/docs/introduction)
