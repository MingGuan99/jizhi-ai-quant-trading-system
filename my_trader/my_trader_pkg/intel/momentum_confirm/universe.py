"""MC 引擎启动宇宙的装配与落盘（launcher 拆分件，行为逐字段不变）。

从 ``launcher.py`` 拆出：该文件已触达 ``python_large_files`` 的 1000 行阈值，
宇宙装配是与「拉起编排」正交的一组纯函数（读池/并持仓/写宇宙文件），拆出后
launcher 只保留编排与进程管理。名字由 launcher 重新导出，既有 import 面不变。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import os
from pathlib import Path

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.momentum_confirm.config import SERIES, McConfig

logger = logging.getLogger("intel.momentum_confirm.universe")


class PrimaryPoolUnavailableError(RuntimeError):
    """初级池产物存在但读取/解析失败 —— 未知 ≠ 空池。

    宇宙装配必须据此**显式失败**，不得降级成空宇宙：空宇宙下引擎照样能拉起，
    但当日全部标的 instrument 不注册 ⇒ 开盘静默空转（fail-open 长尾）。
    """


# Windows CreateProcess 命令行上限 32767 字符: 宇宙按成交额降序截断到
# 2400 只 (2400×10 字符 ≈ 24k, 留足余量), 尾部低流动性标的自然舍弃
# (对 ≥5% 动能确认策略无实质影响, 且每日动态订阅不依赖宇宙全覆盖).
_MAX_CLI_CODES = 2400


def universe_file(mc_cfg: McConfig, k: int, today: _dt.date) -> Path:
    """账户 k 的引擎宇宙文件 (逐行代码; 引擎经 MT_UNIVERSE_FILE 读取)."""
    return mc_cfg.engine_dir_for(k) / f"universe_{today.strftime('%Y%m%d')}.txt"


def _load_primary_top(
    mc_cfg: McConfig, today: _dt.date, limit: int | None = _MAX_CLI_CODES
) -> list[str] | Unknown:
    """初级池代码 (按成交额降序); ``limit=None`` 取全量 (宇宙文件用).

    三态口径（``common/unknown.py`` 权威）：产物**不存在** = 确定当日无初级池 →
    ``[]``；产物**存在但读/解析失败** = ``Unknown`` —— 「读炸了」与「确认无池」的
    排障路径完全不同（前者指池链写出损坏/权限问题，后者是空池日），折叠成空池会
    把池链故障静默降级成空宇宙。
    """
    path = mc_cfg.pool_dir / f"mc_primary_{today.strftime('%Y%m%d')}.json"
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("初级池读取失败: %r", e)
        return Unknown(f"初级池读取失败 {path}: {e!r}")
    if not isinstance(data, dict):
        return Unknown(f"初级池产物不是对象: {path}")
    entries = data.get("entries", [])
    if limit is not None:
        entries = entries[:limit]
    return [str(e.get("code", "")) for e in entries if e.get("code")]


def build_universe(mc_cfg: McConfig, today: _dt.date, k: int) -> list[str]:
    """账户 k 的引擎宇宙 = 当日初级池全量 ∪ 高级池 ∪ **该户账本持仓**（去重保序）.

    命令行只传前 ``_MAX_CLI_CODES`` 只 (Windows CreateProcess 32767 字符上限),
    其余经宇宙文件补齐 —— 高级池标的可能排在初级池成交额尾部 (题材小盘股常见),
    截断会让它当日**无 instrument 可交易**且只有 warning (审计 2026-08-22)。

    **为什么必须并入该户账本持仓（N5, 2026-09-29）**：引擎宇宙决定启动时注册哪些
    instrument（NT Sandbox 只在 ``connect()`` 时把 cache 里的 instrument 灌进撮合
    引擎，运行期补注册进不去）。若某持仓标的当日**不在池内**（题材轮出 / 池链失败
    只拿到初级池 / 停牌复牌 / 退市边缘），它就不会被注册；NT 启动对账遇到未注册标的
    会**静默跳过**（``nautilus_trader/live/execution_engine.py:2472-2477``
    instrument not found）⇒ 该标的恢复不了、整次恢复降级 ``UNAVAILABLE``、策略退回
    「纯账本虚拟卖出」（``strategies/momentum_confirm.py`` 的
    ``_virtual_sell_pending``）⇒ T+1 真单永远卖不掉。**含停牌/退市边缘的持仓也必须
    进** —— 正因为卖不掉才更需要 instrument 注册与对账面可见。

    **逐户隔离**：账本持仓是**该户私有**状态（``McConfig.account_dir(k)``），k=1 的
    持仓不得出现在 k=2 的宇宙里（否则凭空扩大该户可交易面）。故 k 是**必填**参数，
    由 :func:`build_universes` 逐户调用；顺序保持既有语义「成交额降序在前」，新增
    持仓码只在**尾部追加**（去重保序，池里已有的码原位不动）。

    空账本 / 账户目录缺失 ⇒ 逐字段等于改前（``held_codes`` 返回空表），无持仓日零变化。
    初级池产物读不出 ⇒ 抛 :class:`PrimaryPoolUnavailableError`（未知 ≠ 空池）。
    """
    primary = _load_primary_top(mc_cfg, today, limit=None)
    if is_unknown(primary):
        raise PrimaryPoolUnavailableError(str(primary.reason))
    codes = primary
    seen = set(codes)
    from my_trader_pkg.intel.momentum_confirm.pool_chain import _load_advanced

    try:
        for e in _load_advanced(mc_cfg, today):
            c = str(e.get("code") or "")
            if c and c not in seen:
                seen.add(c)
                codes.append(c)
    except (OSError, ValueError) as e:
        logger.warning("高级池并入宇宙失败 (仅用初级池): %r", e)
    # 账本持仓并集：读法唯一权威 = restore.held_codes（N2 账本选源同源，禁第二份
    # 「glob + json + open_qty」解析 —— 两处口径漂移会让「恢复认持仓、宇宙不认」，
    # 正是本批要消灭的 instrument not found 静默跳过）。函数级 import：与上方
    # _load_advanced 同风格，且不改本模块的模块级 import 图。
    from my_trader_pkg.intel.momentum_confirm.restore import held_codes

    for c in held_codes(mc_cfg.account_dir(k)):
        if c not in seen:
            seen.add(c)
            codes.append(c)
    return codes


def build_universes(mc_cfg: McConfig, today: _dt.date) -> dict[int, list[str]]:
    """五户各自宇宙 ``{k: [...]}`` —— **逐户隔离的唯一装配入口**。

    为什么要有这个函数而不是让调用方各自写 for 循环：宇宙是「该户持仓 ∪ 当日池」，
    一旦哪个调用点图省事只算一份给五户共用，k=1 的持仓就会漏进 k=2 —— 隔离保证
    必须只有一处可改（``authority_sources`` 的「禁同语义双实现」）。
    """
    return {k: build_universe(mc_cfg, today, k) for k in SERIES}


def write_universe_file(mc_cfg: McConfig, k: int, today: _dt.date, codes: list[str]) -> Path:
    path = universe_file(mc_cfg, k, today)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    tmp.write_text("\n".join(codes) + "\n", encoding="utf-8")
    tmp.replace(path)
    return path


__all__ = [
    "PrimaryPoolUnavailableError",
    "build_universe",
    "build_universes",
    "universe_file",
    "write_universe_file",
]
