"""解禁批次查询工具 ``get_restricted_release`` (2026-11-22).

为什么单独成文件
================
``intel_research.py`` 是既有 5 个只读工具的家; 2026-11-22 新增本工具会把它推过
1000 行 (质量棘轮 ``python_large_files`` 对新大文件零豁免), 故「带限售股类型/
解禁类别」的个股解禁批次单独成模块。共享原语在 :mod:`intel_tool_common`,
分类词表在 :mod:`my_trader_pkg.intel.release_type`, 本模块不复制任何一份。

数据源与口径
============
- akshare 东财 ``stock_restricted_release_queue_em``: 逐股全部批次 (含未来),
  字段 解禁时间/解禁数量/实际解禁数量/未解禁数量/解禁市值/占比/限售股类型/股东数;
- 与 ``get_share_unlock`` (新浪总口径、无类型列) 并存: 本工具负责类型维度,
  A2 排雷的既有契约不改;
- 用户裁决 (2026-11-22): 网下配售解禁 = ``首发机构配售股份``; 战略配售单独算。
"""

from __future__ import annotations

import re as _re
from typing import Any

from my_trader_pkg.ai_tools.intel_fetch_offload import _await_intel_fetch
from my_trader_pkg.ai_tools.schema import ToolSchema, p
from my_trader_pkg.ai_tools.tools.intel_tool_common import (
    _jsonable,
    _net_guard,
    _parse_unlock_date,
    _records_jsonable,
    _strip_suffix,
)
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.intel.release_type import RELEASE_CATEGORIES, classify_release_types

#: 解禁批次工具默认/上限条数 (单票未来批次通常个位数; 上限防超长返回).
_RELEASE_ITEM_DEFAULT_LIMIT = 20
_RELEASE_ITEM_MAX_LIMIT = 50


def _restricted_release_queue_em(code: str) -> Any:
    import akshare as ak

    return ak.stock_restricted_release_queue_em(symbol=code)  # 裸 6 位代码


def _release_limit(raw: Any) -> int:
    """入参 limit → [1, 50] 整数; 非数值/缺省回落默认 20."""
    try:
        value = int(raw) if raw is not None else _RELEASE_ITEM_DEFAULT_LIMIT
    except (TypeError, ValueError):
        return _RELEASE_ITEM_DEFAULT_LIMIT
    return max(1, min(_RELEASE_ITEM_MAX_LIMIT, value))


def _release_type_filter(raw: Any) -> tuple[tuple[str, ...], str]:
    """入参 release_types → (过滤类别, 错误信息).

    支持 list/tuple/set 与逗号分隔字符串 (LLM 常把数组退化成串); 类别必须在
    :data:`RELEASE_CATEGORIES` 受控枚举内 —— 未知类别 fail-closed 返回错误, 不得把
    「过滤词打错」静默当成「没有这类解禁」。
    """
    if raw is None:
        return (), ""
    if isinstance(raw, str):
        chunks: list[Any] = _re.split(r"[,，、]", raw)
    elif isinstance(raw, (list, tuple, set)):
        chunks = list(raw)
    else:
        chunks = [raw]
    wanted: list[str] = []
    for chunk in chunks:
        name = str(chunk).strip()
        if name and name not in wanted:
            wanted.append(name)
    unknown = [name for name in wanted if name not in RELEASE_CATEGORIES]
    if unknown:
        return (), (f"未知解禁类别: {','.join(unknown)}; 可选: {','.join(RELEASE_CATEGORIES)}")
    return tuple(wanted), ""


def _release_batch_item(
    row: dict[str, Any], day: str, categories: tuple[str, ...]
) -> dict[str, Any]:
    """东财个股解禁批次行 → 工具条目 (日期归一 YYYYMMDD, 类别为列表)."""
    return {
        "解禁日期": day,
        "限售股类型": str(row.get("限售股类型") or "").strip(),
        "解禁类别": list(categories),
        "解禁数量": _jsonable(row.get("解禁数量")),
        "实际解禁数量": _jsonable(row.get("实际解禁数量")),
        "未解禁数量": _jsonable(row.get("未解禁数量")),
        "解禁市值": _jsonable(row.get("实际解禁数量市值")),
        "占总市值比例": _jsonable(row.get("占总市值比例")),
        "占流通市值比例": _jsonable(row.get("占流通市值比例")),
        "解禁股东数": _jsonable(row.get("解禁股东数")),
    }


def _unavailable_result(
    code: str,
    wanted: tuple[str, ...],
    include_history: bool,
    *,
    success: bool,
    available: bool,
    source_ok: bool,
    status: str,
    note: str = "",
    error: str = "",
) -> dict[str, Any]:
    """降级/失败分支的统一结果形状 (空 items + 明确状态, 不冒充「无解禁」)."""
    result: dict[str, Any] = {
        "success": success,
        "available": available,
        "source_ok": source_ok,
        "code": code,
        "release_types": list(wanted),
        "items": [],
        "count": 0,
        "history_count": 0,
        "matched_count": 0,
        "no_future_batches": False,
        "upcoming_only": not include_history,
        "dates_verified": False,
        "unverified_date_count": 0,
        "unlock_status": status,
    }
    if note:
        result["note"] = note
    if error:
        result["error"] = error
    return result


async def _handle_restricted_release(**kwargs: Any) -> dict[str, Any]:
    code = str(kwargs.get("code") or "")
    wanted, filter_error = _release_type_filter(kwargs.get("release_types"))
    if filter_error:
        return _unavailable_result(
            code,
            (),
            False,
            success=False,
            available=False,
            source_ok=False,
            status="invalid_filter",
            error=filter_error,
        )
    limit = _release_limit(kwargs.get("limit"))
    include_history = kwargs.get("include_history") is True
    _net_guard()
    try:
        df = await _await_intel_fetch(
            _restricted_release_queue_em,
            _strip_suffix(code),
            tool="get_restricted_release",
        )
        if df is None:
            # 源未覆盖 / 无解禁史: 与「源故障」区分靠 source_ok=False,
            # 与「真实空表」区分靠 source_ok=True (下一条分支)。
            return _unavailable_result(
                code,
                wanted,
                include_history,
                success=True,
                available=False,
                source_ok=False,
                status="source_error",
                note="接口返回空 (源未覆盖或无解禁史), 解禁维度无法核验",
            )
        rows_all = _records_jsonable(df)
        if not rows_all:
            return _unavailable_result(
                code,
                wanted,
                include_history,
                success=True,
                available=False,
                source_ok=True,
                status="empty_table",
                note="源返回空表 (可能未被东财覆盖), 解禁维度无法核验",
            )
        today = cn_trading_day().strftime("%Y%m%d")
        matches: list[tuple[str, dict[str, Any], tuple[str, ...]]] = []
        unverified = 0
        for row in rows_all:
            day = _parse_unlock_date(row.get("解禁时间"))
            if day is None:
                unverified += 1
                continue
            categories = classify_release_types(row.get("限售股类型"))
            if wanted and not (set(categories) & set(wanted)):
                continue
            matches.append((day, row, categories))
        matches.sort(key=lambda item: item[0])
        future = [item for item in matches if item[0] >= today]
        chosen = matches if include_history else future
        items = [
            _release_batch_item(row, day, categories) for day, row, categories in chosen[:limit]
        ]
        dates_verified = unverified == 0
        if not dates_verified:
            unlock_status = "dates_unverified"
        elif future:
            unlock_status = "ok"
        else:
            unlock_status = "no_future_batches"
        # 未知不得冒充正向信号: 日期未全部核验时 no_future_batches 恒 False
        # (与 get_share_unlock 的既有口径一致)。
        result: dict[str, Any] = {
            "success": True,
            "available": True,
            "source_ok": True,
            "code": code,
            "release_types": list(wanted),
            "upcoming_only": not include_history,
            "count": len(items),
            "items": items,
            "history_count": len(rows_all),
            "matched_count": len(matches),
            "no_future_batches": dates_verified and not future,
            "dates_verified": dates_verified,
            "unverified_date_count": unverified,
            "unlock_status": unlock_status,
        }
        if not dates_verified:
            result["note"] = (
                f"源返回 {len(rows_all)} 批次, 其中 {unverified} 行解禁日期缺失或"
                "非真实日历日, 未来解禁批次无法完整核验 (仅有效批次已列出), 需A6复核"
            )
        return result
    except Exception as e:
        return _unavailable_result(
            code,
            wanted,
            include_history,
            success=False,
            available=False,
            source_ok=False,
            status="source_error",
            error=str(e)[:200],
        )


def register_release_tools(registry: Any) -> None:
    """把 ``get_restricted_release`` 注册进工具注册表 (由 intel_research 调用)."""
    registry.register(
        ToolSchema(
            name="get_restricted_release",
            description=(
                "查询个股限售解禁批次 (含未来批次), 每条给出厂商原始限售股类型与归一后的"
                "解禁类别: 定增解禁 / 网下配售解禁 / 战略配售解禁 / 首发原股东解禁 / "
                "股权激励解禁 / 股权分置解禁 / 追加承诺解禁 / 其他解禁 / 未分类. "
                "数据源 akshare 东财 stock_restricted_release_queue_em (批次口径, "
                "本机实证含 2027-2028 未来批次). 用户裁决 (2026-11-22): 网下配售解禁 = "
                "首发机构配售股份; 战略配售单独算. 与 get_share_unlock 的分工: 后者走新浪"
                "总口径、无类型列; 本工具带类型且可用 release_types 过滤, 两者并存. "
                "默认只返回未来批次 (include_history=true 才含历史); 三态语义: "
                "available=true 且有 items = 有匹配批次; available=true 且 "
                "no_future_batches=true (dates_verified=true 时) = 该过滤范围内无未来解禁; "
                "available=false = 源未覆盖/调用失败, 解禁维度无法核验. 解禁日期仅在真实"
                "日历日核验通过后才参与未来批次判定; 非空表里日期缺失/非法时 "
                "dates_verified=false 且 no_future_batches 不可作正向信号, 详见 unlock_status."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "code": p("string", "标的代码 XXXXXX 或 XXXXXX.SH/SZ/BJ"),
                    "release_types": p(
                        "array",
                        "只看这些解禁类别 (不传=不限; 多选取并集, 复合批次命中任一即返回)",
                        items=p("string", "解禁类别", enum=list(RELEASE_CATEGORIES)),
                    ),
                    "include_history": p(
                        "boolean",
                        "是否包含已过解禁日的历史批次 (默认 false=仅未来)",
                        default=False,
                    ),
                    "limit": p(
                        "integer",
                        "最多返回批次数 (1-50, 默认 20)",
                        default=20,
                        minimum=1,
                        maximum=50,
                    ),
                },
                "required": ["code"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean", "数据源可用 (与是否有匹配批次解耦)"),
                    "source_ok": p("boolean", "接口调用成功且返回 DataFrame"),
                    "code": p("string"),
                    "release_types": p("array", "本次生效的类别过滤 (空=不限)"),
                    "upcoming_only": p("boolean", "是否只返回未来批次"),
                    "count": p("integer", "items 条数"),
                    "items": p("array", "解禁批次条目 (日期已核验, 按解禁日期升序)"),
                    "history_count": p("integer", "源返回全部批次总数"),
                    "matched_count": p("integer", "命中类别过滤且日期已核验的批次数 (含历史)"),
                    "no_future_batches": p(
                        "boolean",
                        "该过滤范围内无未来批次 (正向信号仅在 dates_verified=true 时成立)",
                    ),
                    "dates_verified": p(
                        "boolean", "全部批次解禁日期均为真实日历日 (缺列/缺值/非法即 false)"
                    ),
                    "unverified_date_count": p("integer", "解禁日期缺失或非法的批次数"),
                    "unlock_status": p(
                        "string",
                        "解禁维度状态: ok / no_future_batches / dates_unverified / "
                        "empty_table / source_error / invalid_filter",
                    ),
                    "note": p("string"),
                    "error": p("string"),
                },
            },
            category="intel_research",
            latency_class="read_snapshot",
            tags=["解禁", "限售股类型", "定增", "网下配售", "排雷", "评审"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 1500},
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_restricted_release,
    )


__all__ = ["register_release_tools"]
