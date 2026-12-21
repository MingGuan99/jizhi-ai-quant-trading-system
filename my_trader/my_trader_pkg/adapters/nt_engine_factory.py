"""NautilusTrader 回测引擎及其实例 provenance 的唯一构造入口。"""

from __future__ import annotations

from typing import Any

from .backtest_reproducibility import execution_provenance


def create_nt_backtest_engine(**config_kwargs: Any) -> tuple[Any, dict[str, Any]]:
    """创建 ``BacktestEngineConfig + BacktestEngine`` 并绑定实际实例身份。

    这里只负责引擎配置和实例创建；venue、数据、策略及业务守卫仍由受控消费者
    按各自语义装配。运行期动态导入保留现有 NT 构造器测试替身接缝。
    """

    from nautilus_trader.backtest import BacktestEngine
    from nautilus_trader.config import BacktestEngineConfig

    engine = BacktestEngine(config=BacktestEngineConfig(**config_kwargs))
    engine_type = type(engine)
    provenance = execution_provenance()
    # 实例身份只在这里补齐：供终态封套证明「本次结果由真实 NT 引擎产出」。
    provenance.update(
        {
            "engine_class": f"{engine_type.__module__}.{engine_type.__qualname__}",
            "nautilus_trader_version": provenance["dependencies"].get("nautilus_trader"),
            "trader_id": (
                str(engine.trader_id) if getattr(engine, "trader_id", None) is not None else None
            ),
        }
    )
    return engine, provenance


__all__ = ["create_nt_backtest_engine"]
