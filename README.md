# Rus

面向Binance BTCUSDT U本位永续合约的事件驱动量化交易系统。项目采用Python先行、Rust渐进优化的开发路线。

## 当前状态

已完成`domain`稳定内核：定点金额、强类型ID、时间戳和事件元数据。

## 目录结构

```text
Rus/
├─ docs/                       # 需求、架构、技术栈与领域文档
│  └─ assets/architecture/     # 架构参考图片
├─ src/quant_system/domain/    # 已实现的稳定领域内核
├─ tests/domain/               # domain单元与属性测试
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

## 开发检查

```powershell
uv sync --all-groups
uv run ruff check .
uv run mypy src
uv run pytest
```
