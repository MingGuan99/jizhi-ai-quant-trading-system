"""instrument_provider 的行业映射构建核心（2026-10-01 拆出）.

拆出原因（先例：2026-09-29 流动性冲击模块同因拆分）：MKT-007 有界化把
instrument_provider.py 推过 python_large_files 棘轮阈值（>1000 行）——
本模块承接 `_fetch_industry_map` 的 xtdata 走查核心，provider 侧只保留
TTL 缓存壳（对懒导入，无环）。

语义契约（拆出时与拆出前逐字一致；IND-03 起对「超时」收紧，见下）：
- 返回 dict（含空 dict）= 可缓存的有效结果（xtdata 走到了，行业拿空也算有效）；
- 返回 None = 不可缓存（xtquant 不可用 / 走查异常 / **任一行业成员 RPC 超时**），
  调用方不污染缓存以便重试。
- 单行业 RPC **异常** → 跳过该行业（局部事实，不因单行业丢全集）；
  单行业 RPC **超时哨兵** → 整轮判不可缓存（IND-03：`_bounded_rpc` 超时即置
  **全局**冷却窗，窗内后续调用瞬时返回同一哨兵 ⇒ 「跳过一个行业」的真实形态是
  「首个超时之后的全部行业落空」，缓存它等于把近空行业图钉住整个 TTL）；
  get_sector_list 失败 → 可缓存空 dict（xtdata 路径已走到，防重试风暴）。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def fetch_industry_map_bounded() -> dict[str, str] | None:
    """有界走查申万一级行业 → {stock_id: 行业}；不可缓存时返回 None."""
    # 顶层 import 无环：provider 侧对本模块只在方法内懒导入
    from my_trader_pkg.market.instrument_provider import (
        _DETAIL_RPC_TIMEOUT,
        _DETAIL_RPC_TIMEOUT_S,
        _bounded_rpc,
    )

    out: dict[str, str] = {}
    # IND-03 (独立审计 #6874): 成员反查超时 ⇒ 本次结果**残缺**，按本模块自己的
    # 契约返回 None（不可缓存），不得当「有效空/部分结果」写进 TTL 缓存。
    # 放大效应是关键：`_bounded_rpc` 一旦超时即置**全局**冷却窗
    # （`_BOUNDED_COOLDOWN_S=3.0`），窗内后续调用**瞬时返回同一哨兵** ⇒
    # 「跳过该行业」实际形态是「首个超时之后的全部行业瞬时落空」（31 个行业可能
    # 只剩前几个），却被缓存整个 TTL（1800s）—— 与 MKT-007 注释「超时哨兵 →
    # 结果未知, 不污染缓存」自相矛盾。RPC **异常**（非超时）仍按原语义跳过该行业，
    # 不置 degraded：异常是单行业局部事实，超时是「结果未知 + 全局冷却」的链路事实。
    degraded = False
    try:
        from xtquant import xtdata

        xtdata_available = True
        # MKT-007: 有界化；语义保持（RPC 异常→可缓存空 dict 防重试风暴; 超时哨兵→不污染缓存）
        try:
            sectors_raw = _bounded_rpc(
                xtdata.get_sector_list,
                _DETAIL_RPC_TIMEOUT_S,
                "xtdata-sector-list",
            )
        except Exception:  # xtdata 路径已走到, 缓存空 dict 避免持续重试
            sectors_raw = []
        if sectors_raw is _DETAIL_RPC_TIMEOUT:
            return None
        sectors: Any = sectors_raw or []
        for sec in sectors:
            if not isinstance(sec, str) or not sec.startswith("申万一级行业-"):
                continue
            industry = sec.replace("申万一级行业-", "", 1).strip()
            if not industry:
                continue
            # MKT-007: 有界化；RPC 异常或超时哨兵 → 跳过该行业（语义保持）
            try:
                codes_raw = _bounded_rpc(
                    lambda s=sec: xtdata.get_stock_list_in_sector(s),
                    _DETAIL_RPC_TIMEOUT_S,
                    "xtdata-sector-members",
                )
            except Exception:
                logger.debug("行业反查单行业 RPC 失败, 跳过", exc_info=True)
                continue
            if codes_raw is _DETAIL_RPC_TIMEOUT:
                degraded = True
                continue
            codes: Any = codes_raw or []
            for code in codes:
                out[str(code).upper()] = industry
    except ImportError:
        # xtdata 不可用: 不污染缓存, 让下次仍可重试 (例如 xtquant 进程后启)
        xtdata_available = False
    except Exception as e:
        logger.warning(f"⚠️ 行业映射构建失败: {e}")
        # 异常路径: 同样不污染缓存
        xtdata_available = False

    if not xtdata_available:
        return None
    if degraded:
        logger.warning(
            "⚠️ 行业映射残缺（部分行业成员 RPC 超时/全局冷却），本次结果判为不可缓存，下次重试"
        )
        return None
    return out


__all__ = ["fetch_industry_map_bounded"]
