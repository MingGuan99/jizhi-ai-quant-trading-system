"""发行 edition 能力门 —— R11-A-4（2026-09-23）。

背景（第十一波缺口复核 W11-A-4）
================================
``configs/scheduled_tasks.toml`` 把 MC 动能确认五户排成 ``edition = "dev"``（客户版
不注册），但 ``strategies/__init__.py`` 仍无条件注册 ``momentum_confirm`` 策略、
``pool_universe_provider`` 仍无条件接受 ``mc_series_1..5`` 池源。发行形态下这些池
**永远没有生产者** —— 策略按「诚实空仓」永不交易，却仍以「可选项」出现在实盘装配
与池源菜单里。死入口 + 诚实空仓的组合最容易被后续审计波次再报一次，故按 edition
条件收口：发行态不出现该入口，开发/内部态维持现状。

判定权威（**不在代码里另立分类**）
==================================
本模块不自造第二套 edition 概念，只把仓内既有权威链读成运行期信号：

1. ``configs/scheduled_tasks.toml`` 的 ``edition`` 字段是「哪些任务属于客户版」的
   **唯一机器可读权威**（R9-A-1 用户裁决；见该文件头部注释与
   ``tests/test_scheduled_tasks_edition_r9.py``）。
2. 发行包构建期按该字段落地：只服务 dev 任务的注册器整件不入包
   （``scripts/stage_windows_release_tree.py`` 的 ``TASK_RUNTIME_SCRIPTS`` /
   ``TASK_SCRIPTS_EXCLUDED``，清单双向 fail-closed；``register_momentum_confirm_tasks.py``
   的排除理由即「只产出 dev 任务 mc 五户」）。
3. 于是运行期判定「本机是不是发行形态」的正确信号 = **该能力的生产者注册器是否存在于
   当前安装树**。这不是另立一套分类，而是「客户机上没有生产者」这条事实本身 ——
   与仓内既有的「发行包已裁 ⇒ 探测不到就降级」惯例（``node_builder`` 对
   ``adapters.huaxin`` / ``adapters.ctp`` 的处理）同型。

布局对齐：源码布局 ``<my_trader>/my_trader_pkg/common/edition_scope.py`` 与打包布局
``<resources/app>/my_trader_pkg/common/edition_scope.py`` 下，``parents[2]`` 分别是
``my_trader/`` 与 ``resources/app/``，两者都是 ``scripts/`` 的父目录 —— 与
``web_monitor/routers/factor_research.py`` 的 ``_PROJECT_ROOT_ANCHOR`` 同口径。
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger("hx.edition.scope")

#: dev-only 生产者注册器 → 它产出的能力标签。
#: 新增一行前先确认 ``configs/scheduled_tasks.toml`` 里该批任务确为 ``edition = "dev"``，
#: 且 ``scripts/stage_windows_release_tree.py`` 的 ``TASK_SCRIPTS_EXCLUDED`` 已登记
#: 同名排除项（否则发行形态下生产者会随包，「无生产者」前提不成立）。
_DEV_ONLY_PRODUCER_REGISTRARS: dict[str, str] = {
    "momentum_confirm_chain": "register_momentum_confirm_tasks.py",
}

_MC_CHAIN = "momentum_confirm_chain"

_MC_UNAVAILABLE_REASON = (
    "当前为发行形态：MC 动能确认链的生产者注册器 scripts/{registrar} 不随发行包"
    "（configs/scheduled_tasks.toml 中 mc_* 五任务 edition=dev），池永远没有生产者，"
    "故不注册该策略与 mc_series_* 池源入口。开发机（含该注册器）不受影响。"
)


def project_root() -> Path:
    """源码根（``my_trader/``）或打包根（``resources/app/``）。"""
    return Path(__file__).resolve().parents[2]


def producer_registrar_path(capability: str) -> Path | None:
    """能力的 dev-only 生产者注册器路径；未登记的能力返回 ``None``。"""
    name = _DEV_ONLY_PRODUCER_REGISTRARS.get(capability)
    if name is None:
        return None
    return project_root() / "scripts" / name


def capability_available(capability: str) -> tuple[bool, str]:
    """能力是否可用 → ``(available, reason)``；可用时 reason 为空串。

    未登记的能力一律 ``(True, "")``（本模块只收口已裁决为 dev-only 的入口，
    不改变其余能力的既有行为）。
    """
    path = producer_registrar_path(capability)
    if path is None:
        return True, ""
    if path.is_file():
        return True, ""
    return False, _MC_UNAVAILABLE_REASON.format(registrar=path.name)


def momentum_confirm_chain_available() -> tuple[bool, str]:
    """MC 动能确认链（momentum_confirm 策略 + ``mc_series_1..5`` 池源）是否可用。"""
    return capability_available(_MC_CHAIN)


__all__ = [
    "capability_available",
    "momentum_confirm_chain_available",
    "producer_registrar_path",
    "project_root",
]
