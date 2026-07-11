# BTCUSDT量化交易系统技术栈

| 项目 | 内容 |
|---|---|
| 文档版本 | v0.1 |
| 文档状态 | 当前技术选型基线 |
| 编制日期 | 2026-07-11 |
| 模块设计 | [system-module-design.md](./system-module-design.md) |
| 首版目标 | Python完成回测、Paper、Testnet和Live闭环 |
| 演进目标 | 按profiling结果将热路径替换为Rust |

## 1. 选型总览

| 层次 | 首版选择 | 后续选择 |
|---|---|---|
| 语言 | CPython 3.13 | Rust stable，Python保留研究层 |
| 项目/依赖 | `uv` + `pyproject.toml` + `uv.lock` | Rust使用Cargo workspace |
| 异步运行时 | `asyncio` | Tokio |
| Binance接口 | 官方USDⓈ期货SDK封装 + 必要的直接WS客户端 | Rust自研适配器 |
| 行情JSON | `orjson` | Serde / `simd-json`按基准选择 |
| 领域模型 | `dataclasses` + `slots` + 类型注解 | Rust struct/enum |
| 金额类型 | 定点整数，边界使用`Decimal` | Rust定点newtype |
| 事件队列 | 有界`asyncio.Queue` | bounded channel / SPSC ring buffer |
| 研究计算 | Polars + NumPy | Python继续使用，热点可迁移Rust |
| 历史格式 | PyArrow/Parquet | Arrow/Parquet Rust实现 |
| 本地账本 | SQLite，专用写入线程 | SQLite继续使用或按规模升级 |
| 配置 | TOML + Pydantic Settings | Serde TOML |
| 日志 | 标准`logging` + Structlog | `tracing` |
| 指标 | Prometheus Client | Rust Prometheus/metrics生态 |
| 测试 | pytest + Hypothesis | cargo test + proptest |
| 部署 | Linux + systemd | Linux + systemd |

## 2. Python版本

首版固定使用标准CPython 3.13，不启用free-threaded实验构建。

理由：

- 兼容性和成熟度优先；
- Binance官方Python连接器要求Python 3.10以上；
- 单交易所、单标的系统不需要依赖多线程绕过GIL；
- I/O并发由asyncio承担；
- CPU热点先使用Polars/NumPy，再根据profiling迁移Rust。

Python补丁版本由`uv.lock`和CI环境固定。升级Python小版本或依赖前必须重新运行行情回放、订单状态机和Testnet测试。

## 3. 项目与依赖管理

选择`uv`：

- 管理Python版本和虚拟环境；
- 使用标准`pyproject.toml`；
- 生成跨平台`uv.lock`；
- 将运行依赖、研究依赖和开发依赖分组；
- Windows开发与Linux部署使用同一依赖声明。

依赖分组：

```text
core       # trader与collector必需
research   # Polars、PyArrow、绘图与Notebook
dev        # pytest、ruff、mypy、coverage
rust       # maturin等后续Rust扩展工具
```

实盘使用`uv sync --locked`，禁止节点启动时自动升级依赖。

## 4. 异步与并发模型

选择Python标准库`asyncio`：

- `TaskGroup`管理连接、心跳、交易和监控任务生命周期；
- `asyncio.Queue(maxsize=N)`实现有界队列；
- `asyncio.timeout()`管理网络和队列超时；
- 单事件循环内的交易核心顺序修改状态；
- 磁盘、SQLite和压缩工作放入专用线程或独立进程；
- 不在热路径使用`multiprocessing.Manager`或共享可变对象。

队列划分：

| 队列 | 类型 | 满载行为 |
|---|---|---|
| Market Event | bounded FIFO | 使行情失效、停止开仓并重同步 |
| Account Event | bounded high priority | 停止新订单并立即对账 |
| Execution Command | bounded FIFO | 熔断，不能丢弃订单命令 |
| Audit Event | bounded FIFO | 写入失败则停止开仓 |
| Metric Event | 可采样 | 允许丢弃非关键调试指标 |

## 5. Binance接入

### 5.1 官方SDK

首版使用`binance-sdk-derivatives-trading-usds-futures`，但只能存在于`execution/binance/`适配层。

使用范围：

- Exchange Info和交易规则；
- 账户、余额和仓位查询；
- 下单、撤单和订单查询；
- Testnet/Live环境接入；
- 官方支持的用户数据与交易接口。

规则：

- 固定SDK版本；
- 禁止领域层引用SDK DTO；
- 将SDK错误映射为内部`ExchangeError`；
- SDK请求必须设置明确超时；
- SDK升级前运行契约测试；
- 如果SDK不满足特定行情流或连接管理要求，只在Feed Handler内使用直接WebSocket客户端。

### 5.2 行情WebSocket

行情层优先直接使用异步WebSocket客户端，以便控制：

- 订阅内容；
- ping/pong；
- 最大消息大小；
- 重连和退避；
- 原始帧接收时间；
- 断档与快照重建；
- 背压行为。

具体选择：首选`websockets`；若官方SDK对目标行情流提供等价控制且基准更合适，可在适配层切换。业务模块不感知底层客户端。

### 5.3 REST与签名

首版优先通过官方SDK完成。需要自定义接口时使用一个长期复用的异步HTTP客户端，不为每个请求创建新连接。自定义签名代码必须使用Binance官方示例做测试向量验证。

## 6. 解析与领域模型

### JSON

选择`orjson`解析高频行情。所有外部消息先进入交易所DTO，再转换为内部领域事件。

不允许策略直接访问原始JSON字典，避免字段拼写、字符串精度和协议变更扩散到系统内部。

### 领域对象

使用：

- `@dataclass(frozen=True, slots=True)`定义不可变事件；
- `Enum`/`StrEnum`定义订单、方向和状态；
- `typing.Protocol`定义模块接口；
- `NewType`或小型值对象区分Price、Quantity、OrderId等语义。

### 金额与数量

- 核心域禁止使用`float`表达价格、数量和资金；
- API边界使用`Decimal`解析交易所十进制字符串；
- 进入核心域后转换为`PriceTicks(int)`、`QtyLots(int)`和固定精度Money；
- 研究展示层可以使用浮点数，但不能把浮点订单值传回执行层。

## 7. 数据与研究

### Polars

用于：

- K线和事件聚合；
- 特征计算；
- 样本切分；
- 绩效统计；
- 大规模Parquet扫描。

默认使用Lazy API处理历史数据，避免不必要的全量加载。

### NumPy

用于滚动数值计算、向量化研究和与科学计算生态兼容。实时策略应维护增量状态，不在每个tick上重复创建大型NumPy数组。

### PyArrow与Parquet

用于标准化历史数据：

- `trades/date=...`；
- `book/date=...`；
- `mark_price/date=...`；
- `funding/date=...`；
- `runs/run_id=...`。

原始WebSocket帧仍使用追加式事件日志保存，Parquet是研究层而不是唯一审计来源。

## 8. 本地持久化

### 原始事件日志

使用自定义长度前缀记录或JSON Lines分段文件，首版优先正确和可恢复：

- 文件轮转；
- 本地接收时间；
- schema version；
- 校验和；
- 关闭段异步Zstandard压缩；
- 崩溃后可截断不完整尾记录。

### SQLite

使用Python标准库`sqlite3`，由专用写入线程串行操作并启用WAL模式。

保存：

- runs；
- orders和order_events；
- fills；
- positions；
- risk_events；
- data_segments；
- reports。

SQLite不进入策略热路径。实盘恢复以Binance账户查询和用户数据流为最终事实来源。

## 9. 配置与密钥

### 配置

选择TOML + `pydantic-settings`：

- TOML保存非敏感配置；
- Pydantic验证范围、枚举和模块配置；
- 启动时生成配置哈希；
- Paper、Testnet和Live使用不同配置文件；
- 危险参数修改必须重启并重新对账。

### 密钥

- API Key和Secret只从环境变量或systemd credentials读取；
- 禁止写入TOML、SQLite、日志和Git；
- 实盘Key禁止提现并配置IP白名单；
- Testnet和Live使用不同变量名称；
- 日志过滤器必须屏蔽签名、Key和请求敏感字段。

## 10. 日志、指标与告警

### 日志

使用Python标准`logging`作为基础，Structlog输出JSON结构化日志。

关键字段：

```text
timestamp, level, run_id, event_id, signal_id,
client_order_id, exchange_order_id, module,
mode, symbol, latency_ns, error_code
```

日志通过队列异步写入，交易热路径不执行同步文件flush。

### 指标

使用`prometheus-client`：

- Counter：事件、订单、错误和重连；
- Gauge：仓位、权益、队列深度和连接状态；
- Histogram：解析、策略、风控、下单确认和成交延迟。

Prometheus抓取指标，Grafana显示仪表盘。首版可先只暴露`/metrics`，不强制部署完整Grafana。

### 告警

系统内告警先执行安全动作，再尝试发送外部通知。首版持久化到审计日志；Telegram或邮件作为可选适配器。

## 11. CLI、调度与部署

### CLI

使用Typer提供：

```text
quant collect
quant backtest
quant paper
quant testnet
quant live --confirm-live
quant reconcile
quant report
```

实盘命令必须显式确认，并显示账户、symbol、模式和风险上限。

### 开发与运行环境

| 环境 | 用途 |
|---|---|
| Windows | 日常开发、单元测试和离线回测 |
| Linux | Testnet长时间运行、性能测试和实盘 |
| systemd | trader/collector守护、自动重启和凭据注入 |
| Docker | 可用于研究工具，不作为首版实盘必需层 |

实盘程序使用原生Linux进程，避免在没有收益的情况下增加容器网络和运维层。

## 12. 测试与代码质量

| 用途 | 选择 |
|---|---|
| 单元/集成测试 | `pytest` |
| 异步测试 | `pytest-asyncio` |
| 属性测试 | `hypothesis` |
| 覆盖率 | `coverage`/`pytest-cov` |
| 格式与Lint | `ruff format` + `ruff check` |
| 静态类型 | `mypy --strict`，按模块渐进开启 |
| HTTP模拟 | `respx`或适配器级fake |
| 性能基准 | `pyperf` |

必须重点测试：

- 深度断档与重建；
- 乱序和重复事件；
- 部分成交；
- 下单超时与Unknown；
- 限频和错误退避；
- 用户流断开；
- 重启恢复和对账；
- Kill Switch；
- 回测确定性。

## 13. 按图片模块映射技术栈

| 模块 | Python首版技术 |
|---|---|
| Market Infrastructure | asyncio、WebSocket/官方SDK、TLS |
| Feed Handler | websockets、orjson、dataclasses |
| Order Book Cluster | Python定点值对象、dict/有序索引、快照校验 |
| Event Pipeline | asyncio.Queue、TaskGroup、monotonic_ns |
| Strategy Engines | Python、Polars、NumPy |
| Smart Order Router | Protocol接口、规则驱动路由 |
| Pre-Trade Risk | 纯Python确定性规则引擎 |
| OMS | Python状态机、SQLite异步投影 |
| Execution Gateway | Binance官方USDⓈ期货SDK适配层 |
| Monitoring | prometheus-client、Structlog |
| Post-Trade | Polars、Parquet、HTML/CSV报告 |
| Orchestration | Typer、uv、systemd |

## 14. Rust演进栈

需要迁移时采用：

- Rust stable + Cargo workspace；
- Tokio；
- tokio-tungstenite/rustls；
- Serde；
- 定点整数newtype；
- bounded channel，必要时SPSC ring buffer；
- tracing；
- Criterion；
- PyO3 + maturin作为Python/Rust过渡接口。

迁移原则：

1. 先profiling，后迁移；
2. 一次只替换一个模块；
3. Python和Rust对同一录制事件输出必须一致；
4. 领域schema不随语言改变；
5. Research和Post-Trade默认继续使用Python。

## 15. 首版依赖清单

运行依赖建议控制为：

```text
binance-sdk-derivatives-trading-usds-futures
websockets
orjson
pydantic
pydantic-settings
polars
numpy
pyarrow
structlog
prometheus-client
typer
```

开发依赖：

```text
pytest
pytest-asyncio
hypothesis
pytest-cov
ruff
mypy
respx
pyperf
```

不在本文写死包的具体版本；项目初始化时由`uv`解析兼容版本并生成`uv.lock`，审核后提交。实盘只使用已测试的锁定版本。

## 16. 暂不采用

- pandas：统一使用Polars，避免两套DataFrame语义；
- Kafka、Redis、RabbitMQ：首版吞吐和部署规模不需要；
- PostgreSQL、ClickHouse：SQLite + Parquet足够；
- FastAPI后台：首版没有Web管理需求；
- Celery：使用CLI和systemd timer；
- Kubernetes：单机个人系统复杂度过高；
- uvloop：Windows不适用，Linux阶段经基准验证后再决定；
- Numba/Cython：先使用NumPy/Polars，再以profiling决定；
- FPGA/DPDK：保留架构插槽，不进入首版。

## 17. 采用门槛

新增依赖必须至少满足一项：

- 解决明确的功能缺口；
- 显著降低安全或正确性风险；
- 基准证明改善关键P99延迟；
- 明显减少维护成本。

不能仅因为“可能以后有用”就加入交易进程依赖。
