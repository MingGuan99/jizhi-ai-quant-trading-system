"""Edition A/B/C 进程入口装载器 (架构 §6, 2026-05-15).

定位
====
三个进程入口 (``run_hft_engine`` / ``run_strategy_worker`` / ``run_ai_service``)
在 ``main()`` 顶部最早处调用 ``bootstrap_edition(...)``, 完成三件事:

1. **License Gate 装载** (fail-closed): 调 ``license.load_from_env()``,
   失败立即 ``sys.exit(2)`` 而不是吞掉错误继续启动. 生产环境必须由部署方
   注入 ``MT_LICENSE_KEY`` / ``MT_LICENSE_FILE``; CI / 开发环境通过
   ``MT_LICENSE_DEV_MODE=1`` 走 dev license.
2. **Edition 校验**: 从 ``$MT_EDITION`` 取 edition (缺省 ``enterprise``,
   兼容历史脚本), 校验与 license.features.edition 一致.
3. **通道适配器懒加载** (可选, 仅 HFT Engine 需要): 读
   ``configs/editions/<edition>.yaml`` → ``venue_router.load_active_channels``,
   返回 ``dict[channel_id, AdapterFactory]`` 供 TradingNode 装配使用.

红线对应
========
- **R1 HFT 延迟不退化**: License 校验只在 ``bootstrap_edition`` 内做一次
  (装配期), 不进入 tick 热路径. 调用方应在 ``main()`` 顶部立即调一次,
  之后所有运行时只查 ``license.current()`` 的 frozen ``EditionFeatures``.
- **R2 三进程隔离**: ``LicenseGate`` 是跨进程**只读**单例, ``bootstrap_edition``
  返回的 factories 是 callable 引用, 不携带 NT 对象状态; 进程间不共享.
- **R3 venue_router 唯一切换点**: License 只决定"通道能不能用",
  ``venue_router.load_active_channels`` 才决定"会加载哪个 adapter".
  本函数不修改 ``MT_LIVE_TRADING_ALLOW`` 等其他闸门, 这些是双重校验.
- ⚠️ Edition A 进程内严禁 import ``adapters.huaxin``: ``assert_edition_module_isolation``
  在 ``bootstrap_edition`` 末尾做 sys.modules 静态守卫。
  2026-08-18 共享层迁移后 ``adapters.huaxin`` 只剩通道专用代码（含华鑫 SDK
  二进制依赖链），此红线的字面与意图合一；跨通道共享模块已迁
  ``adapters.common``，各 edition 进程均可安全加载。
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Any

logger = logging.getLogger("hx.edition.bootstrap")

# 默认 edition: 让历史脚本与单机部署在没设 MT_EDITION 时按 enterprise 行为.
# 生产部署应显式设置 MT_EDITION=standard / pro / enterprise.
_DEFAULT_EDITION = "enterprise"

_VALID_EDITIONS = ("standard", "pro", "enterprise")

# Edition → 禁止 import 的 adapter 模块.
# Edition A 进程不能 import adapters.huaxin (Rust FFI / 华鑫 SDK 闭源);
# Edition B 进程不能 import adapters.xtquant (xtquant SDK Python 包).
# 2026-08-18 共享层迁移后 adapters.huaxin 仅含通道专用代码，本红线在
# standard 进程从「名义正确」变为「实际正确」（此前 xtquant 顶层 import
# fund_query 会连带拉入 adapters.huaxin，守卫靠时序碰巧通过）。
# 装载期检查 sys.modules 中是否已存在这些键, 命中即立即抛错 — 这是
# venue_router 三层防御之外的最后一道兜底.
# 裸名 + 单包根前缀并存：#3999 后真实 import 键是 my_trader_pkg.adapters.*；
# 保留裸名以免旧 sys.path 插入路径漏检。enterprise 仍无限制。
_EDITION_FORBIDDEN_MODULES: dict[str, tuple[str, ...]] = {
    "standard": ("adapters.huaxin", "my_trader_pkg.adapters.huaxin"),
    "pro": ("adapters.xtquant", "my_trader_pkg.adapters.xtquant"),
    "enterprise": (),
}


class EditionBootstrapError(RuntimeError):
    """edition / license 装载失败 (装配期 fail-closed)."""


def resolve_edition(*, env: dict[str, str] | None = None) -> str:
    """从 ``$MT_EDITION`` 读 edition; 缺省 ``enterprise``.

    Parameters
    ----------
    env : dict, optional
        环境变量字典 (测试可注入); 缺省 ``os.environ``.

    Returns
    -------
    str
        ``"standard"`` / ``"pro"`` / ``"enterprise"``.

    Raises
    ------
    EditionBootstrapError
        ``MT_EDITION`` 设置了非法值.
    """
    src = env if env is not None else os.environ
    raw = (src.get("MT_EDITION") or "").strip().lower()
    if not raw:
        return _DEFAULT_EDITION
    if raw not in _VALID_EDITIONS:
        raise EditionBootstrapError(f"MT_EDITION={raw!r} 非法; 必须在 {list(_VALID_EDITIONS)}")
    return raw


def assert_edition_module_isolation(edition: str) -> None:
    """sys.modules 静态守卫: 当前进程严禁已 import 不属于本 edition 的 adapter.

    Edition A 启动到 ``main()`` 顶部时, sys.modules 不应该已经有
    ``adapters.huaxin`` (说明某个顶层 import 误把华鑫 SDK 拉进来了).
    Edition B 同理对 ``adapters.xtquant``. Edition C 不做限制.

    本检查只针对 adapter 模块本身 (包路径 ``adapters.huaxin`` /
    ``adapters.xtquant``), 不涉及上游业务模块。2026-08-18 共享层迁移后
    ``adapters.huaxin`` 仅含通道专用代码，共享模块在 ``adapters.common``
    不受本守卫限制（各 edition 均可加载）。

    ⚠️ 时点局限 (TOCTOU, xtquant 装配审计 #7): 本守卫只在 ``bootstrap_edition``
    调用时点查一次 sys.modules, **不覆盖后续 lazy import**。node_builder /
    factories 采用延迟 import, 若 bootstrap 之后才因 env 触发 import
    ``adapters.xtquant`` (如 pro 进程误设 ``XTQUANT_*`` env), 不会被本守卫发现。
    影响有限: 该模块 import 成功也不会注册工厂 (G1 按 edition 白名单), 仅
    "多拉进一个模块"。真正的硬隔离由 venue_router 的第三层 (license 按
    channel type 白名单) 保证。如需运行时硬隔离, 应在各 `_build_*` 入口加
    edition 断言。

    Raises
    ------
    EditionBootstrapError
        发现违规已 import 模块.
    """
    forbidden = _EDITION_FORBIDDEN_MODULES.get(edition, ())
    if not forbidden:
        return
    leaked = [m for m in forbidden if m in sys.modules]
    if leaked:
        raise EditionBootstrapError(
            f"Edition {edition} 进程意外加载了禁用 adapter 模块: {leaked}; "
            f"请检查 import 树, 移除不必要的顶层 import."
        )


def bootstrap_edition(
    *,
    require_channels: bool = True,
    forbid_editions: tuple[str, ...] = (),
    process_name: str = "process",
) -> dict[str, Any]:
    """进程入口装载器 — 三个 ``main()`` 顶部最早处调用.

    Parameters
    ----------
    require_channels : bool, default True
        True (HFT Engine) → 调 ``load_edition_config`` + ``load_active_channels``
        返回 factories dict; False (Strategy Worker / AI Service) → 只装 license,
        不加载通道 adapter (这两个进程不直接挂 NT data/exec client factories).
    forbid_editions : tuple[str, ...]
        当前进程**不能接受**的 edition 列表. 截至 2026-08-08, 三个进程入口
        (``run_hft_engine`` / ``run_strategy_worker`` / ``run_ai_service``)
        实际都传 ``()`` (不禁止任何 edition) —— 进程类型与 edition 的强绑定
        由部署方 本机进程 unit 注入 ``MT_EDITION`` 保证, 此处为预留的 fail-closed
        钩子: 若某进程确认只该跑某 edition, 可在此处显式列出禁止项, 比
        "启动后死在 adapter import 上" 更清晰.
    process_name : str
        日志前缀, 例如 ``"hft_engine"`` / ``"strategy_worker"`` / ``"ai_service"``.

    Returns
    -------
    dict
        ``{
          "edition": str,
          "edition_config": dict,        # require_channels=True 时
          "factories": dict[str, Any],   # require_channels=True 时
          "license_gate": LicenseGate,
          "license_summary": dict,
        }``

    Raises
    ------
    SystemExit(2)
        license 装载失败 / edition 校验失败 / 通道装载失败 — 进程级 fail-closed.
    """
    # 软引用避免循环依赖: license 不 import venue_router; 反过来 OK.
    import my_trader_pkg.common.license as _license
    from my_trader_pkg.execution.venue_router import (
        ChannelLoadError,
        load_active_channels,
        load_edition_config,
    )

    edition: str
    try:
        edition = resolve_edition()
    except EditionBootstrapError as e:
        logger.error("[%s] FATAL: edition 解析失败: %s", process_name, e)
        sys.exit(2)

    if edition in forbid_editions:
        logger.error(
            "[%s] FATAL: 当前进程不接受 edition=%s; "
            "请检查 MT_EDITION 是否与进程类型匹配 (HFT Engine 仅 pro/enterprise, "
            "Standard 应使用 run_strategy_worker)",
            process_name,
            edition,
        )
        sys.exit(2)

    # ── License 装载 (fail-closed) ───────────────────────────────────────
    try:
        gate = _license.load_from_env()
    except _license.LicenseError as e:
        logger.error("[%s] FATAL: license 装载失败: %s", process_name, e)
        sys.exit(2)

    # ── License.edition 与 MT_EDITION 一致性 ──────────────────────────────
    # license 是签发服务签发的, edition 字段不可篡改 (HMAC); 进程的 MT_EDITION
    # 通常由部署 本机进程 unit 注入. 两者不一致说明部署配置错误.
    if gate.features.edition != edition:
        logger.error(
            "[%s] FATAL: MT_EDITION=%s 与 license.edition=%s 不一致; "
            "请使用与 license 匹配的进程配置",
            process_name,
            edition,
            gate.features.edition,
        )
        sys.exit(2)

    # ── adapter 静态隔离守卫 ─────────────────────────────────────────────
    try:
        assert_edition_module_isolation(edition)
    except EditionBootstrapError as e:
        logger.error("[%s] FATAL: %s", process_name, e)
        sys.exit(2)

    license_summary = gate.features.to_dict()
    # 装配期一次性 log; 运行时不要再访问 LicenseGate (R1 红线).
    logger.info(
        "[%s] License Gate ready: edition=%s customer=%s channels=%s tools=%s expires=%s%s",
        process_name,
        license_summary["edition"],
        license_summary["customer_id"],
        license_summary["allowed_channels"],
        (
            "FULL"
            if license_summary["allowed_ai_tools"] is None
            else f"{len(license_summary['allowed_ai_tools'])}"
        ),
        license_summary["expires_at"],
        " (DEV)" if license_summary["is_dev_mode"] else "",
    )

    result: dict[str, Any] = {
        "edition": edition,
        "license_gate": gate,
        "license_summary": license_summary,
    }

    if require_channels:
        try:
            edition_config = load_edition_config(edition)
            factories = load_active_channels(edition_config)
        except ChannelLoadError as e:
            logger.error("[%s] FATAL: edition=%s 通道装载失败: %s", process_name, edition, e)
            sys.exit(2)
        except Exception:
            logger.exception("[%s] FATAL: edition=%s 通道装载异常", process_name, edition)
            sys.exit(2)

        logger.info(
            "[%s] 已装载 %d 个通道 factories: %s",
            process_name,
            len(factories),
            sorted(factories),
        )
        result["edition_config"] = edition_config
        result["factories"] = factories

    return result


__all__ = [
    "EditionBootstrapError",
    "assert_edition_module_isolation",
    "bootstrap_edition",
    "resolve_edition",
]
