"""bc 历史对标案例库（SPEC 20261130 §6.3；全典 §2.3/§7.3 四步）。

案例 = ``(biz_date, code)`` 且当日收盘涨停（连板数 ≥ 1）；库落
``<bc_dir>/bc_analog_cases.json``，构建走本模块 CLI，消费侧只读。

PIT（SPEC §14）：匹配只用 ``case.biz_date < candidate.biz_date``，同日同码显式
排除；成交额比取**前 20 根**（不含当日）；前向 bar 缺失 → ``outcome`` 对应字段
``None`` 且 ``outcome_missing=True``，不用 0 或当日值替代。

对标四步（全典 §7.3）：板块结构 → 板块 → 位置 → 图形/量能/辨识度；
``match_basis`` 只出现这些维度。``float_mv_yi``/``close_price`` 只留档不进
相似度（避免未校准绝对量跨期硬比）。缺数据写 ``None``，不编造对标。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc.market_loader import _default_market_loader
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.bc.analog")

SCHEMA_VERSION = "bc_analog_cases.v1"
CACHE_NAME = "bc_analog_cases.json"
TOP_K = 3
MIN_SIMILARITY = 0.6
MIN_CASES = 30

#: 成交额比回看根数（当日成交额 ÷ 前 20 根均额，防自参照）
_AMOUNT_LOOKBACK = 20
#: 量能距离的对数跨度：相差 3 倍记为完全不相似（score=0）
_AMOUNT_LOG_SPAN = math.log(3.0)
#: 相似度权重（和 = 1；缺失维按可用权重重新归一化）
_WEIGHTS = {
    "env_stage": 0.25,
    "board_count": 0.20,
    "pattern_hits": 0.20,
    "amount_ratio": 0.15,
    "recog_score": 0.10,
    "industry": 0.10,
}
#: A 股收盘时刻（含当日 bar 的最早时点；早于此时刻视为当日未收盘）
_CLOSE_TIME = _dt.time(15, 0)


class AnalogsError(ValueError):
    """案例库结构/版本不可消费（受控异常，不静默降级成空库）。"""


def case_id(biz_date: _dt.date, code: str) -> str:
    """案例主键：``analog-YYYY-MM-DD-CODE``（``evidence_ref`` 取 ``#`` 后段）。"""
    return f"analog-{biz_date.isoformat()}-{str(code).strip()}"


def _iso_day(value: Any) -> str:
    """任意日期值 → ISO ``YYYY-MM-DD``；非法/缺失 → 空串（不猜）。"""
    text = str(value or "").strip()
    if len(text) >= 10:
        text = text[:10]
    if len(text) == 8 and text.isdigit():
        text = f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    try:
        parsed = _dt.date.fromisoformat(text)
    except ValueError:
        parsed = None
    return parsed.isoformat() if parsed is not None else ""


def _as_float(value: Any) -> float | None:
    """有限浮点；bool/非法/NaN/inf → None（缺失不置 0）。"""
    if isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        out = float("nan")
    return out if math.isfinite(out) else None


def _as_int(value: Any) -> int | None:
    """整数值；bool/非整数/非法 → None。"""
    if isinstance(value, bool):
        return None
    number = _as_float(value)
    if number is None or not number.is_integer():
        return None
    return int(number)


def _as_str_list(value: Any) -> list[str] | None:
    """文本列表；非列表 → None，空列表保留为 ``[]``（可参与 Jaccard）。"""
    if not isinstance(value, (list, tuple, set)):
        return None
    out = [str(item).strip() for item in value if str(item).strip()]
    return out


def _feature(container: Mapping[str, Any], key: str) -> Any:
    """优先读 ``features`` 子对象（兼容扁平/嵌套两种案例存放），再读顶层。"""
    nested = container.get("features")
    if isinstance(nested, Mapping):
        return nested.get(key)
    return container.get(key)


def _text_feature(container: Mapping[str, Any], key: str) -> str | None:
    value = _feature(container, key)
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _number_feature(container: Mapping[str, Any], key: str) -> float | None:
    return _as_float(_feature(container, key))


def _int_feature(container: Mapping[str, Any], key: str) -> int | None:
    return _as_int(_feature(container, key))


def _env_map(env_stages: Any) -> dict[str, str]:
    """环境档输入 → ``{ISO 日期: 档位}``；支持映射/行列表两种来源。"""
    out: dict[str, str] = {}
    if isinstance(env_stages, Mapping):
        for key, value in env_stages.items():
            if isinstance(value, Mapping):
                day = _iso_day(value.get("biz_date") or value.get("date") or key)
                stage = str(value.get("stage") or value.get("env_stage") or "").strip()
            else:
                day = _iso_day(key)
                stage = str(value or "").strip()
            if day and stage:
                out[day] = stage
        return out
    if isinstance(env_stages, str) or not isinstance(env_stages, Iterable):
        return out
    for row in env_stages:
        if not isinstance(row, Mapping):
            continue
        day = _iso_day(row.get("biz_date") or row.get("date"))
        stage = str(row.get("stage") or row.get("env_stage") or "").strip()
        if day and stage:
            out[day] = stage
    return out


def _factor_map(rows: Any) -> dict[tuple[str, str], dict[str, Any]]:
    """因子行输入 → ``{(ISO 日期, code): 行}``；支持元组键映射与行列表。"""
    out: dict[tuple[str, str], dict[str, Any]] = {}
    if isinstance(rows, Mapping):
        for key, value in rows.items():
            if not isinstance(value, Mapping):
                continue
            if isinstance(key, tuple) and len(key) == 2:
                day = _iso_day(key[0])
                code = str(key[1] or "").strip()
            else:
                day = _iso_day(value.get("biz_date") or value.get("date") or key)
                code = str(value.get("code") or value.get("ts_code") or "").strip()
            if day and code:
                out[(day, code)] = dict(value)
        return out
    if isinstance(rows, str) or not isinstance(rows, Iterable):
        return out
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        day = _iso_day(row.get("biz_date") or row.get("date"))
        code = str(row.get("code") or row.get("ts_code") or "").strip()
        if day and code:
            out[(day, code)] = dict(row)
    return out


def _board_lookup(board_counts: Any, day: str, code: str) -> int | None:
    """连板数覆盖表查询：支持 ``(day, code)`` 键、``day→code→n``、``code→day→n`` 与行列表。"""
    if isinstance(board_counts, Mapping):
        for key in ((day, code), (day.replace("-", ""), code)):
            if key in board_counts:
                return _as_int(board_counts[key])
        by_day = board_counts.get(day)
        if isinstance(by_day, Mapping):
            return _as_int(by_day.get(code))
        by_code = board_counts.get(code)
        if isinstance(by_code, Mapping):
            raw = by_code.get(day)
            if raw is None:
                raw = by_code.get(day.replace("-", ""))
            return _as_int(raw)
        return None
    if isinstance(board_counts, str) or not isinstance(board_counts, Iterable):
        return None
    for row in board_counts:
        if not isinstance(row, Mapping):
            continue
        if _iso_day(row.get("biz_date") or row.get("date")) != day:
            continue
        if str(row.get("code") or row.get("ts_code") or "").strip() != code:
            continue
        return _as_int(row.get("board_count"))
    return None


def _case_board_count(
    board_counts: Any,
    day: str,
    code: str,
    bar: bcbars.Bar,
    factors_row: Mapping[str, Any],
) -> int | None:
    """案例当日连板数：覆盖表 > 因子行 > bar 观测值；缺失 → None（不补 1）。"""
    explicit = _board_lookup(board_counts, day, code)
    if explicit is not None:
        return explicit
    from_row = _as_int(factors_row.get("board_count"))
    if from_row is not None:
        return from_row
    if bar.board_count_status == "observed" and bar.board_count >= 1:
        return int(bar.board_count)
    return None


def _amount_ratio(bars: Sequence[bcbars.Bar], index: int, lookback: int) -> float | None:
    """当日成交额 ÷ 前 ``lookback`` 根均额；任一根缺额/非有限/均额为 0 → None。"""
    if lookback <= 0 or index < lookback:
        return None
    amounts: list[float] = []
    for bar in bars[index - lookback : index]:
        amount = bar.amount
        if amount is None or not math.isfinite(amount) or amount < 0:
            return None
        amounts.append(float(amount))
    average = sum(amounts) / len(amounts)
    if average <= 0:
        return None
    today = bars[index].amount
    if today is None or not math.isfinite(today) or today < 0:
        return None
    return float(today) / average


def _float_mv_yi(row: Mapping[str, Any]) -> float | None:
    """流通市值（亿元）：优先 ``float_mv_yi``，其次 ``float_mv``（元）÷1e8。"""
    direct = _as_float(row.get("float_mv_yi"))
    if direct is not None and direct > 0:
        return direct
    payload = row.get("payload")
    if isinstance(payload, Mapping):
        direct = _as_float(payload.get("float_mv_yi"))
        if direct is not None and direct > 0:
            return direct
        value = _as_float(payload.get("float_mv"))
        if value is not None and value > 0:
            return value / 1e8
    value = _as_float(row.get("float_mv"))
    if value is not None and value > 0:
        return value / 1e8
    return None


def _outcome(bars: Sequence[bcbars.Bar], index: int, horizon_days: int) -> dict[str, Any]:
    """案例结果（T+1 开盘溢价 / T+3 最高涨幅 / T+5 收盘收益 / 胜）；缺失置 None。"""
    base = bars[index]
    if not base.valid or base.close <= 0:
        return {
            "t1_open_premium": None,
            "t3_max_gain": None,
            "t5_return": None,
            "win": None,
            "outcome_missing": True,
        }
    t1 = t3 = t5 = None
    nxt = bars[index + 1] if index + 1 < len(bars) else None
    if nxt is not None and nxt.valid and nxt.open > 0:
        t1 = round(nxt.open / base.close - 1.0, 6)
    forward3 = bars[index + 1 : index + 4]
    if len(forward3) == 3 and all(bar.valid for bar in forward3):
        t3 = round(max(bar.high for bar in forward3) / base.close - 1.0, 6)
    if horizon_days >= 5 and index + 5 < len(bars):
        fifth = bars[index + 5]
        if fifth.valid and fifth.close > 0:
            t5 = round(fifth.close / base.close - 1.0, 6)
    win = t1 > 0 if t1 is not None else None
    return {
        "t1_open_premium": t1,
        "t3_max_gain": t3,
        "t5_return": t5,
        "win": win,
        "outcome_missing": t1 is None or t3 is None or t5 is None,
    }


def _outcome_text(outcome: Any) -> str:
    """前向结果 → SPEC §6.3 的「一句话结果」字符串（缺失如实标注，不置 0、不编造）。

    ``analog`` 是对象，其中 ``historical_outcome`` 按 SPEC 为字符串；结构化结果
    只在案例库内部保留，对外提示/报告统一收敛成可读一句话。
    """
    if not isinstance(outcome, Mapping) or not outcome:
        return ""
    parts: list[str] = []
    t1 = _as_float(outcome.get("t1_open_premium"))
    if t1 is not None:
        parts.append(f"T+1开盘溢价 {t1:+.2%}")
    t3 = _as_float(outcome.get("t3_max_gain"))
    if t3 is not None:
        parts.append(f"T+3最高涨幅 {t3:+.2%}")
    t5 = _as_float(outcome.get("t5_return"))
    if t5 is not None:
        parts.append(f"T+5收益 {t5:+.2%}")
    win = outcome.get("win")
    if isinstance(win, bool):
        parts.append("次日溢价为正" if win else "次日溢价非正")
    if not parts:
        return "结果缺失（前向 bar 不足）" if outcome.get("outcome_missing") else ""
    return "；".join(parts)


def _case_features(
    *,
    bar: bcbars.Bar,
    bars: Sequence[bcbars.Bar],
    index: int,
    board_count: int,
    factors_row: Mapping[str, Any],
    env_stage: str | None,
    industry: str | None,
    lookback: int,
) -> dict[str, Any]:
    close = float(bar.close) if math.isfinite(bar.close) and bar.close > 0 else None
    name = industry or str(factors_row.get("industry") or "").strip() or None
    return {
        "board_count": int(board_count),
        "recog_score": _as_float(factors_row.get("recog_score")),
        "pattern_hits": _as_str_list(factors_row.get("pattern_hits")),
        "env_stage": env_stage,
        "industry": name,
        "amount_ratio": _amount_ratio(bars, index, lookback),
        "float_mv_yi": _float_mv_yi(factors_row),
        "close_price": close,
    }


def _last_bar_day(bars_by_code: Mapping[Any, Any]) -> _dt.date | None:
    """全部码序列中的最新业务日；无法解析 → None（不猜）。"""
    latest: _dt.date | None = None
    for raw_bars in bars_by_code.values():
        for bar in bcbars.as_bars(raw_bars or []):
            day = _iso_day(bar.biz_date)
            if not day:
                continue
            parsed = _dt.date.fromisoformat(day)
            if latest is None or parsed > latest:
                latest = parsed
    return latest


def _trim_unfinished_end(
    end: _dt.date,
    last_bar_day: _dt.date | None,
    now: _dt.datetime | None,
) -> tuple[_dt.date, str]:
    """收盘守卫：未完成交易日的 bar 不进案例，``end`` 回退到其前一交易日。

    早于 15:00 且末根 bar 落在今天 → 丢弃当日（回退到 ``previous_trading_day``）；
    15:00 之后允许包含今日。无法判定（时间非法/无可用交易日）→ 保守退一天并
    给出非空原因，不静默放过。返回 ``(有效 end, 裁剪原因)``；原因空串即未裁剪。
    """
    moment = now
    if moment is None:
        try:
            moment = now_cn()
        except Exception:  # 时钟不可读 → 无法判定，按保守路径处理
            moment = None
    if not isinstance(moment, _dt.datetime):
        if last_bar_day is not None and last_bar_day == end:
            return end - _dt.timedelta(days=1), "invalid_now"
        return end, ""
    today = moment.date()
    if end < today or last_bar_day != end or moment.time() >= _CLOSE_TIME:
        return end, ""
    try:
        trimmed = previous_trading_day(today)
    except Exception:  # 交易日历不可用 → 保守退一天并留痕
        return end - _dt.timedelta(days=1), "calendar_unavailable"
    if trimmed >= end:
        return end - _dt.timedelta(days=1), "calendar_unavailable"
    return trimmed, "intraday_before_close"


def build_cases(
    *,
    bars_by_code: Any,
    board_counts: Any,
    env_stages: Any,
    factors_rows: Any,
    industries: Any,
    start: _dt.date,
    end: _dt.date,
    horizon_days: int = 5,
    now: _dt.datetime | None = None,
) -> list[dict[str, Any]]:
    """在 ``[start, end]`` 内把「收盘涨停（连板数 ≥ 1）」的 (日, 码) 收敛成案例。

    ``bars_by_code`` 可含 ``end`` 之后的 bar（用于计算末段案例的前向结果）；
    ``end`` 应为回看窗口末。前向结果按**同码 bar 序列**下标 +1/+3/+5 取，
    序列不足即缺失（不跨缺口拼接、不用当日值替代）。

    ``now`` 为收盘守卫的判定时刻（缺省取系统当前时间，测试可注入）：早于 15:00
    且末根 bar 落在今天时，当日 bar 不进案例，``end`` 回退到前一交易日。
    """
    start_iso = _iso_day(start)
    end_iso = _iso_day(end)
    if not isinstance(bars_by_code, Mapping) or not start_iso or not end_iso or start_iso > end_iso:
        return []
    effective_end, _trim_reason = _trim_unfinished_end(
        _dt.date.fromisoformat(end_iso), _last_bar_day(bars_by_code), now
    )
    end_iso = effective_end.isoformat()
    if start_iso > end_iso:
        return []
    env_by_day = _env_map(env_stages)
    factors_by_key = _factor_map(factors_rows)
    industry_by_code = (
        {str(k).strip(): str(v).strip() for k, v in industries.items() if str(v or "").strip()}
        if isinstance(industries, Mapping)
        else {}
    )
    horizon = max(1, int(horizon_days))
    cases: list[dict[str, Any]] = []
    for raw_code, raw_bars in bars_by_code.items():
        code = str(raw_code or "").strip()
        if not code:
            continue
        bars = bcbars.as_bars(raw_bars or [])
        for index, bar in enumerate(bars):
            day = _iso_day(bar.biz_date)
            if not day or day < start_iso or day > end_iso:
                continue
            row = factors_by_key.get((day, code)) or {}
            count = _case_board_count(board_counts, day, code, bar, row)
            if count is None or count < 1:
                continue
            features = _case_features(
                bar=bar,
                bars=bars,
                index=index,
                board_count=count,
                factors_row=row,
                env_stage=env_by_day.get(day),
                industry=industry_by_code.get(code),
                lookback=_AMOUNT_LOOKBACK,
            )
            cases.append(
                {
                    "case_id": case_id(_dt.date.fromisoformat(day), code),
                    "biz_date": day,
                    "code": code,
                    **features,
                    "outcome": _outcome(bars, index, horizon),
                }
            )
    cases.sort(key=lambda item: (str(item["biz_date"]), str(item["code"])))
    return cases


def _amount_lookback(params: Any) -> int:
    """成交额回看根数：参数表可选覆盖，缺省 20。"""
    value: Any = None
    if isinstance(params, Mapping):
        value = params.get("analog_amount_lookback")
    elif params is not None:
        value = getattr(params, "analog_amount_lookback", None)
    number = _as_int(value)
    return number if number is not None and number > 0 else _AMOUNT_LOOKBACK


def candidate_features(
    *,
    code: str,
    factors_row: Any,
    env_row: Any,
    industry: Any,
    bars: Any,
    params: Any,
) -> dict[str, Any]:
    """候选特征（与案例同构）；取不到写 ``None``，缺口不用 0 补。"""
    row = factors_row if isinstance(factors_row, Mapping) else {}
    as_of = ""
    if isinstance(env_row, Mapping):
        as_of = _iso_day(env_row.get("biz_date") or env_row.get("date"))
    if not as_of:
        as_of = _iso_day(row.get("biz_date") or row.get("date"))
    series = bcbars.as_bars(bars or [])
    if not as_of and series:
        as_of = _iso_day(series[-1].biz_date)
    window = [bar for bar in series if not as_of or _iso_day(bar.biz_date) <= as_of]
    last = window[-1] if window else None
    on_day = last is not None and (not as_of or _iso_day(last.biz_date) == as_of) and last.valid
    stage = None
    if isinstance(env_row, Mapping):
        stage = str(env_row.get("stage") or env_row.get("env_stage") or "").strip() or None
    elif env_row is not None:
        stage = str(env_row).strip() or None
    board_count = _as_int(row.get("board_count"))
    if (
        board_count is None
        and last is not None
        and on_day
        and last.is_limit_up
        and last.board_count_status == "observed"
        and last.board_count >= 1
    ):
        board_count = int(last.board_count)
    close = None
    if last is not None and on_day and math.isfinite(last.close) and last.close > 0:
        close = float(last.close)
    amount_ratio = None
    if window and on_day:
        amount_ratio = _amount_ratio(window, len(window) - 1, _amount_lookback(params))
    name = str(industry or "").strip() or str(row.get("industry") or "").strip() or None
    return {
        "biz_date": as_of,
        "code": str(code or "").strip(),
        "board_count": board_count,
        "recog_score": _as_float(row.get("recog_score")),
        "pattern_hits": _as_str_list(row.get("pattern_hits")),
        "env_stage": stage,
        "industry": name,
        "amount_ratio": amount_ratio,
        "float_mv_yi": _float_mv_yi(row),
        "close_price": close,
    }


def _pattern_feature(container: Mapping[str, Any]) -> list[str] | None:
    value = _feature(container, "pattern_hits")
    if value is None:
        return None
    return _as_str_list(value)


def similarity(candidate: Mapping[str, Any], case: Mapping[str, Any]) -> tuple[float, list[str]]:
    """候选与案例的加权相似度 + 可读 ``match_basis``（仅全典 §7.3 四步内维度）。

    权重和 = 1；只对**两侧都有值**的维度计权并按可用权重重新归一化。缺失维
    不参与，不按 0 分计入分母。
    """
    compared: list[tuple[float, float, str | None]] = []

    def add(key: str, score: float, label: str | None) -> None:
        compared.append((_WEIGHTS[key], score, label))

    env_a, env_b = _text_feature(candidate, "env_stage"), _text_feature(case, "env_stage")
    if env_a and env_b:
        same = env_a == env_b
        add("env_stage", 1.0 if same else 0.0, f"题材阶段:{env_a}" if same else None)

    board_a = _int_feature(candidate, "board_count")
    board_b = _int_feature(case, "board_count")
    if board_a is not None and board_b is not None:
        score = 1.0 - min(abs(board_a - board_b), 3) / 3.0
        add("board_count", score, f"连板高度:{board_a}→{board_b}")

    pat_a, pat_b = _pattern_feature(candidate), _pattern_feature(case)
    if pat_a is not None and pat_b is not None:
        union = set(pat_a) | set(pat_b)
        score = len(set(pat_a) & set(pat_b)) / len(union) if union else 1.0
        add("pattern_hits", score, "图形:" + (",".join(sorted(set(pat_a))) or "无"))

    amount_a = _number_feature(candidate, "amount_ratio")
    amount_b = _number_feature(case, "amount_ratio")
    if amount_a is not None and amount_b is not None and amount_a > 0 and amount_b > 0:
        gap = abs(math.log(amount_a) - math.log(amount_b)) / _AMOUNT_LOG_SPAN
        add("amount_ratio", max(0.0, 1.0 - gap), f"量能:{amount_a:.1f}→{amount_b:.1f}")

    recog_a = _number_feature(candidate, "recog_score")
    recog_b = _number_feature(case, "recog_score")
    if recog_a is not None and recog_b is not None:
        add(
            "recog_score",
            max(0.0, 1.0 - abs(recog_a - recog_b)),
            f"辨识度:{recog_a:.2f}→{recog_b:.2f}",
        )

    ind_a, ind_b = _text_feature(candidate, "industry"), _text_feature(case, "industry")
    if ind_a and ind_b:
        same = ind_a == ind_b
        add("industry", 1.0 if same else 0.0, f"同行业:{ind_a}" if same else None)

    available = sum(weight for weight, _score, _label in compared)
    if available <= 0:
        return 0.0, []
    total = sum(weight * score for weight, score, _label in compared)
    basis = [label for _weight, _score, label in compared if label]
    return round(total / available, 6), basis


def _eligible_cases(
    candidate: Mapping[str, Any], cases: Iterable[Mapping[str, Any]]
) -> list[Mapping[str, Any]]:
    """PIT 过滤：仅 ``case.biz_date < as_of``；同日同码显式排除（防自匹配）。"""
    as_of = _iso_day(candidate.get("biz_date"))
    if not as_of:
        return []
    cand_code = str(candidate.get("code") or "").strip()
    out: list[Mapping[str, Any]] = []
    for case in cases:
        if not isinstance(case, Mapping):
            continue
        day = _iso_day(case.get("biz_date"))
        code = str(case.get("code") or "").strip()
        if cand_code and code == cand_code and day == as_of:
            continue
        if not day or day >= as_of:
            continue
        out.append(case)
    return out


def match(
    candidate: Mapping[str, Any],
    cases: Iterable[Mapping[str, Any]],
    *,
    top_k: int = TOP_K,
    min_similarity: float = MIN_SIMILARITY,
) -> list[dict[str, Any]]:
    """按相似度返回前 ``top_k`` 个 PIT 合法案例（低于阈值不返回）。

    排序键：相似度降序 → ``biz_date`` 降序（越近越优先）→ ``case_id`` 升序
    （仅作最终稳定排序）。特征稀疏导致 ``similarity`` 全等时，取最近案例而非
    因 ``case_id`` 含日期而退化为最老案例。
    """
    scored: list[tuple[float, int, str, dict[str, Any]]] = []
    limit = max(0, int(top_k))
    for case in _eligible_cases(candidate, cases):
        score, basis = similarity(candidate, case)
        if score + 1e-12 < float(min_similarity):
            continue
        day = _iso_day(case.get("biz_date"))
        code = str(case.get("code") or "").strip()
        cid = str(case.get("case_id") or case_id(_dt.date.fromisoformat(day), code))
        outcome = case.get("outcome")
        item = {
            "case_id": cid,
            "biz_date": day,
            "code": code,
            "similarity": round(score, 4),
            "match_basis": basis,
            "historical_outcome": _outcome_text(outcome),
        }
        scored.append((score, _dt.date.fromisoformat(day).toordinal(), cid, item))
    scored.sort(key=lambda row: (-row[0], -row[1], row[2]))
    return [row[3] for row in scored[:limit]]


def _best_similarity(candidate: Mapping[str, Any], cases: Iterable[Mapping[str, Any]]) -> float:
    scores = [similarity(candidate, case)[0] for case in _eligible_cases(candidate, cases)]
    return max(scores) if scores else 0.0


def analog_payload(
    *,
    candidate: Mapping[str, Any],
    cases: Iterable[Mapping[str, Any]],
    min_cases: int = MIN_CASES,
) -> dict[str, Any]:
    """把匹配结果收敛成 SPEC §6.3 的 ``analog`` 对象（五分支，不编造）。"""
    usable = [case for case in (cases or []) if isinstance(case, Mapping)]
    if not usable:
        return {"status": "unavailable", "unavailable_reason": "no_cases"}
    threshold = max(0, int(min_cases))
    if len(usable) < threshold:
        return {"status": "unavailable", "unavailable_reason": f"insufficient_cases:{len(usable)}"}
    board = _int_feature(candidate, "board_count")
    recog = _number_feature(candidate, "recog_score")
    amount = _number_feature(candidate, "amount_ratio")
    if board is None and recog is None and amount is None:
        return {"status": "unavailable", "unavailable_reason": "insufficient_features"}
    best = _best_similarity(candidate, usable)
    matches = match(candidate, usable, top_k=TOP_K, min_similarity=MIN_SIMILARITY)
    if best + 1e-12 < MIN_SIMILARITY or not matches:
        return {"status": "unavailable", "unavailable_reason": f"no_match:{best:.2f}"}
    top = matches[0]
    return {
        "status": "available",
        "unavailable_reason": "",
        "case_id": top["case_id"],
        "match_basis": list(top["match_basis"]),
        "similarity": top["similarity"],
        "historical_outcome": top["historical_outcome"],
        "evidence_ref": f"{CACHE_NAME}#{top['case_id']}",
    }


def cases_path(cfg: Any) -> Path:
    """案例库路径：``<bc_dir>/bc_analog_cases.json``。"""
    return Path(cfg.bc_dir) / CACHE_NAME


def _window_payload(window: Mapping[str, Any], n_cases: int) -> dict[str, Any]:
    start = _iso_day(window.get("start")) if isinstance(window, Mapping) else ""
    end = _iso_day(window.get("end")) if isinstance(window, Mapping) else ""
    horizon = _as_int(window.get("horizon_days")) if isinstance(window, Mapping) else None
    payload: dict[str, Any] = {
        "start": start,
        "end": end,
        "horizon_days": horizon if horizon is not None else 5,
        "n_cases": int(n_cases),
    }
    reason = ""
    if isinstance(window, Mapping):
        reason = str(window.get("end_trimmed_reason") or "").strip()
    if reason:
        payload["end_trimmed_reason"] = reason
    return payload


def save_cases(
    cfg: Any,
    cases: Sequence[Mapping[str, Any]],
    *,
    window: Mapping[str, Any],
    built_at: str | None = None,
) -> Path:
    """原子落盘案例库（``schema_version`` 固定，``window.n_cases`` 由内容派生）。"""
    payload = {
        "schema_version": SCHEMA_VERSION,
        "built_at": built_at if built_at is not None else now_cn().isoformat(timespec="seconds"),
        "window": _window_payload(window, len(cases)),
        "cases": list(cases),
    }
    path = cases_path(cfg)
    atomic_write_json(path, payload)
    return path


def load_cases(cfg: Any) -> dict[str, Any]:
    """读案例库；文件缺失返回空结构（上游按 ``no_cases`` 降级），版本不符抛错。"""
    path = cases_path(cfg)
    if not path.is_file():
        return {"schema_version": SCHEMA_VERSION, "built_at": "", "window": {}, "cases": []}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise AnalogsError(f"案例库不可读: {exc}") from exc
    if not isinstance(payload, dict):
        raise AnalogsError("案例库根对象不是字典")
    if payload.get("schema_version") != SCHEMA_VERSION:
        raise AnalogsError(f"案例库 schema_version 不匹配: {payload.get('schema_version')!r}")
    cases = payload.get("cases")
    window = payload.get("window")
    built_at = payload.get("built_at")
    if not isinstance(cases, list):
        raise AnalogsError("案例库 cases 不是列表")
    if not isinstance(window, dict):
        raise AnalogsError("案例库 window 不是字典")
    if not isinstance(built_at, str):
        raise AnalogsError("案例库 built_at 不是字符串")
    return {
        "schema_version": SCHEMA_VERSION,
        "built_at": built_at,
        "window": window,
        "cases": cases,
    }


# ---------------------------------------------------------------------------
# CLI：真实 loader 构建 / 现库摘要
# ---------------------------------------------------------------------------


def _market_codes(cfg: Any, end: _dt.date) -> list[str]:
    """从可投域快照取码集；库缺失/无快照 → 空列表（loader 会诚实返回空）。"""
    db_path = Path(str(getattr(cfg, "db_path", "") or ""))
    if not db_path.is_file():
        return []
    codes: list[str] = []
    try:
        from my_trader_pkg.intel.store import IntelStore

        store = IntelStore(db_path)
        for day in (end, previous_trading_day(end)):
            rows = store.universe_rows(day)
            codes = [
                str(row.get("code") or "").strip()
                for row in rows
                if isinstance(row, Mapping) and str(row.get("code") or "").strip()
            ]
            if codes:
                break
    except Exception as exc:  # 可投域不可读不阻断行情构建（码集为空即由 loader 诚实返回）
        logger.warning("案例库可投域读取失败: %r", exc)
        codes = []
    return codes


def _load_market(cfg: Any, codes: list[str], end: _dt.date) -> dict[str, Any]:
    """真实行情 loader 薄包装；依赖缺失/装载异常 → 受控 ``market_unavailable``。"""
    try:
        market = _default_market_loader(cfg, codes, end)
    except Exception as exc:
        logger.warning("案例库行情装载失败: %r", exc)
        raise AnalogsError("market_unavailable") from exc
    if not isinstance(market, dict):
        raise AnalogsError("market_unavailable")
    return market


def _store_features(
    cfg: Any, days: Sequence[str]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, str]]:
    """从 intel 库补案例特征（因子/环境/行业/市值）；库缺失 → 全空（不伪造）。"""
    factors: list[dict[str, Any]] = []
    env_rows: list[dict[str, Any]] = []
    industries: dict[str, str] = {}
    db_path = Path(str(getattr(cfg, "db_path", "") or ""))
    if not db_path.is_file():
        return factors, env_rows, industries
    try:
        from my_trader_pkg.intel.store import IntelStore

        store = IntelStore(db_path)
        env_rows = [dict(row) for row in store.bc_env_recent(limit=400) if isinstance(row, Mapping)]
        for day in sorted(set(days)):
            parsed = _dt.date.fromisoformat(day)
            zt_by_code = {
                str(row.get("code") or "").strip(): row for row in store.zt_pool_rows(parsed)
            }
            factor_by_code = {
                str(row.get("ts_code") or row.get("code") or "").strip(): row
                for row in store.bc_factors_rows(parsed)
                if isinstance(row, Mapping)
            }
            for code in sorted(set(zt_by_code) | set(factor_by_code)):
                zt_row = zt_by_code.get(code) or {}
                merged = {"biz_date": day, "code": code, **dict(factor_by_code.get(code) or {})}
                for key in ("industry", "board_count", "float_mv"):
                    if merged.get(key) is None and zt_row.get(key) is not None:
                        merged[key] = zt_row[key]
                if merged.get("industry"):
                    industries[code] = str(merged["industry"])
                factors.append(merged)
    except Exception as exc:  # 库不可读只降级特征，不冒充行情成功
        logger.warning("案例库特征读取失败（仅用行情构建）: %r", exc)
        factors, env_rows, industries = [], [], {}
    return factors, env_rows, industries


def _build_library(cfg: Any, days: int, horizon_days: int) -> dict[str, Any]:
    now = now_cn()
    end = now.date()
    market = _load_market(cfg, _market_codes(cfg, end), end)
    bars_by_code = market.get("bars_by_code")
    if not isinstance(bars_by_code, Mapping) or not bars_by_code:
        raise AnalogsError("market_unavailable")
    last_day = _iso_day(market.get("last_bar_day")) or end.isoformat()
    last_bar_day = _dt.date.fromisoformat(last_day)
    effective_end, trim_reason = _trim_unfinished_end(last_bar_day, last_bar_day, now)
    end_iso = effective_end.isoformat()
    start = effective_end
    for _ in range(max(1, int(days)) - 1):
        start = previous_trading_day(start)
    start_iso = start.isoformat()
    day_pool = sorted(
        {
            _iso_day(bar.biz_date)
            for bars in bars_by_code.values()
            for bar in bcbars.as_bars(bars or [])
        }
    )
    factors, env_rows, industries = _store_features(
        cfg, [day for day in day_pool if start_iso <= day <= end_iso]
    )
    cases = build_cases(
        bars_by_code=bars_by_code,
        board_counts={},
        env_stages=env_rows,
        factors_rows=factors,
        industries=industries,
        start=start,
        end=effective_end,
        horizon_days=horizon_days,
        now=now,
    )
    window = {
        "start": start_iso,
        "end": end_iso,
        "horizon_days": int(horizon_days),
        "n_cases": len(cases),
    }
    if trim_reason:
        window["end_trimmed_reason"] = trim_reason
    path = save_cases(cfg, cases, window=window)
    return {"ok": True, "path": str(path), "n_cases": len(cases), "window": window}


def _emit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, allow_nan=False))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="bc 历史对标案例库")
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--build", action="store_true", help="用真实 loader 构建并落盘")
    parser.add_argument("--days", type=int, default=250, help="回看交易日数")
    parser.add_argument("--horizon-days", type=int, default=5, help="前向结果最长根数")
    args = parser.parse_args(argv)

    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig(data_dir=args.data_dir)
    if not args.build:
        try:
            library = load_cases(cfg)
        except AnalogsError as exc:
            _emit({"ok": False, "reason": "schema_error", "error": str(exc)})
            return 2
        _emit(
            {
                "ok": True,
                "path": str(cases_path(cfg)),
                "n_cases": len(library["cases"]),
                "built_at": library["built_at"],
                "window": library["window"],
            }
        )
        return 0

    try:
        result = _build_library(cfg, args.days, args.horizon_days)
    except AnalogsError as exc:
        _emit({"ok": False, "reason": str(exc) or "market_unavailable"})
        return 1
    except Exception as exc:  # 构建期故障如实报 build_failed，不写空库冒充成功
        logger.warning("案例库构建失败: %r", exc)
        _emit({"ok": False, "reason": "build_failed", "error": str(exc)})
        return 1
    _emit(result)
    return 0


__all__ = [
    "CACHE_NAME",
    "MIN_CASES",
    "MIN_SIMILARITY",
    "SCHEMA_VERSION",
    "TOP_K",
    "AnalogsError",
    "analog_payload",
    "build_cases",
    "candidate_features",
    "case_id",
    "cases_path",
    "load_cases",
    "main",
    "match",
    "save_cases",
    "similarity",
]


if __name__ == "__main__":
    raise SystemExit(main())
