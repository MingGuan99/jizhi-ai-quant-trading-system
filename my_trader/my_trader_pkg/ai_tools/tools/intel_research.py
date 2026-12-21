"""intel 研究工具 (P3 中级池评审专用) — 涨停池/昨日涨停/主营构成/解禁日历 (akshare 只读).

v5 §1.3 缺口清单落地 (get_zt_pool / get_zt_pool_previous /
get_main_business); 人气榜接口走东财域名被 WAF 掐 (2026-08-19 实证),
辨识度位次由涨停池连板数替代 (施工文档 P3 数据源重裁口径).
2026-08-19 补第四工具 get_share_unlock (解禁日历, A2 排雷用) —
akshare 新浪解禁队列接口 (本机实证可用, 全历史含未来批次),
施工文档 3.1 裁决「akshare 缩为 2 个不可避免」的第二件落齐.
2026-08-21 补第五工具 get_risk_flags (质押比例+临近解禁聚合, A2 排雷
缺口修复) — stock_gpzy_pledge_ratio_em 全市场快照 (2026-08-21 本机实证
秒级); 减持/立案信号由公告批处理流 (documents 表) 承担, 非本工具职责.
2026-11-22 补第六工具 get_restricted_release (带限售股类型/解禁类别的个股
解禁批次) — 东财 stock_restricted_release_queue_em; 分类词表唯一权威 =
intel.release_type (用户裁决: 网下配售 = 首发机构配售股份, 战略配售单独算).
旧 get_share_unlock 走新浪、无类型列, 保持不变以免破坏 A2 排雷既有契约.
实现拆到 intel_release_tools (本文件触及 1000 行上限, 新大文件零豁免).

工程纪律: akshare 懒加载 + 清代理由调用进程保证; 接口失败按
success=True/available=False 优雅降级 (与 get_orderbook_l2 同款).

阻塞取数卸载 (2026-10-15)
=========================
akshare 取数是**同步阻塞**调用 (requests 无 timeout 注入点 + 懒 import 冷成本), 直接在
async handler 里调用会按住整个事件循环 (离线实测: 200ms 阻塞 ⇒ 同循环 10ms 计时器延迟
229ms、20ms 外层等待 202.7ms 才生效)。现统一经 :func:`_await_intel_fetch` 卸载到本模块
专用有界线程池; **契约正文 (边界/计数口径/全部残余限制) 见**
``docs/intel_research阻塞取数卸载_执行生命周期_20261015.md``。
"""

from __future__ import annotations

import calendar as _calendar
import datetime as _dt
import math as _math
import re as _re
from typing import Any

from my_trader_pkg.ai_tools.intel_fetch_offload import _await_intel_fetch
from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p
from my_trader_pkg.ai_tools.tools.intel_release_tools import register_release_tools
from my_trader_pkg.ai_tools.tools.intel_tool_common import (
    _is_missing_pledge_cell,
    _jsonable,
    _net_guard,
    _parse_unlock_date,
    _records_jsonable,
    _strip_suffix,
)
from my_trader_pkg.common.num_utils import to_finite_float as _to_finite_float
from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day


#: ``float()`` 可解析的十进制/科学计数法形态（含符号、小数、指数）。
#: 供 :func:`_parse_pledge_ratio` 的**解析前**形态判据使用 —— 把不可解析文本
#: 判在解析前, 避免 ``except ValueError: return None`` 这一 fail-open 返回形态
#: （棘轮 ``code_debt_fail_open_returns`` 靶面）。
_NUMERIC_TEXT_RE = _re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")


def _zt_pool_em(d: _dt.date) -> Any:
    import akshare as ak

    return ak.stock_zt_pool_em(date=d.strftime("%Y%m%d"))


def _zt_pool_previous_em(d: _dt.date) -> Any:
    import akshare as ak

    return ak.stock_zt_pool_previous_em(date=d.strftime("%Y%m%d"))


def _zygc(code: str) -> Any:
    import akshare as ak

    return ak.stock_zygc_em(symbol=code)  # 必须带 .SH/.SZ 后缀 (实证坑)


def _share_unlock_sina(code: str) -> Any:
    import akshare as ak

    return ak.stock_restricted_release_queue_sina(symbol=code)  # 裸 6 位代码


#: akshare zygc 的分类类型取值之一 —— get_main_business **只覆盖**产品口径.
#: 地区/行业分类回答的不是「受益纯度」这一问题, 不得混入产品 items 冒充产品覆盖.
_PRODUCT_CLASS = "按产品分类"


def _report_period_key(value: Any) -> str | None:
    """报告日期 → ``YYYYMMDD`` 归一; 不可用返回 ``None``.

    akshare 返回可能是 ``date`` / ``datetime`` (经 :func:`_jsonable` 已转 isoformat
    字符串), 也可能是 ``YYYY-MM-DD`` / ``YYYYMMDD`` 字符串。长度、数字形态与日期
    合法性三者全过才算**有效报告期** —— 无效记录既不参与「最新报告期」选择, 也
    不允许用任意字符串的最大值制造「最新」结论 (缺失即 `no_valid_report_period`)。
    """
    raw = str(_jsonable(value) or "").strip()
    if not raw:
        return None
    head = raw.split("T", 1)[0].split(" ", 1)[0].replace("-", "").replace("/", "")
    if len(head) != 8 or not head.isdigit():
        return None
    year, month, day = int(head[:4]), int(head[4:6]), int(head[6:8])
    # 用 calendar.monthrange 显式校验日 (含闰年二月), 不走异常路径 ——
    # 避免新增 `except: return None` 形态的 fail-open 返回债务 (棘轮 code_debt_fail_open_returns)。
    if year < 1 or not 1 <= month <= 12 or not 1 <= day <= _calendar.monthrange(year, month)[1]:
        return None
    return head


async def _handle_zt_pool(**kwargs: Any) -> dict[str, Any]:
    d = kwargs.get("date") or cn_trading_day().strftime("%Y%m%d")
    _net_guard()
    try:
        parsed = _dt.datetime.strptime(str(d), "%Y%m%d").replace(tzinfo=CN_TZ).date()
        df = await _await_intel_fetch(_zt_pool_em, parsed, tool="get_zt_pool")
        if df is None or df.empty:
            return {"success": True, "available": False, "date": str(d), "items": [], "count": 0}
        items = _records_jsonable(df)[:100]
        return {
            "success": True,
            "available": True,
            "date": str(d),
            "count": len(items),
            "items": items,
        }
    except Exception as e:
        return {"success": False, "available": False, "error": str(e)[:200]}


async def _handle_zt_previous(**kwargs: Any) -> dict[str, Any]:
    d = kwargs.get("date") or cn_trading_day().strftime("%Y%m%d")
    _net_guard()
    try:
        parsed = _dt.datetime.strptime(str(d), "%Y%m%d").replace(tzinfo=CN_TZ).date()
        df = await _await_intel_fetch(_zt_pool_previous_em, parsed, tool="get_zt_pool_previous")
        if df is None or df.empty:
            return {"success": True, "available": False, "date": str(d), "items": []}
        items = _records_jsonable(df)[:100]
        return {
            "success": True,
            "available": True,
            "date": str(d),
            "count": len(items),
            "items": items,
        }
    except Exception as e:
        return {"success": False, "available": False, "error": str(e)[:200]}


async def _handle_main_business(**kwargs: Any) -> dict[str, Any]:
    code = str(kwargs.get("code") or "")
    _net_guard()
    try:
        df = await _await_intel_fetch(_zygc, code, tool="get_main_business")
        if df is None or df.empty:
            return {
                "success": True,
                "available": False,
                "code": code,
                "count": 0,
                "items": [],
                "reason": "empty_source",
                "note": "源返回空表 (可能未被覆盖), 产品分类维度无法核验",
            }
        rows = _records_jsonable(df)
        # 口径修复 (2026-10-15): 只认产品分类。原实现先挑「最新产品记录」, 随后
        # items 仅按报告日期过滤 —— 同报告期的地区/行业条目会被一并返回, 且在
        # 产品分类缺席时回退到地区/行业, 冒充「产品覆盖已核验」。
        product_rows = [r for r in rows if str(r.get("分类类型") or "").strip() == _PRODUCT_CLASS]
        if not product_rows:
            return {
                "success": True,
                "available": False,
                "code": code,
                "count": 0,
                "items": [],
                "reason": "no_product_classification",
                "note": (
                    f"源未返回产品分类 ({_PRODUCT_CLASS}) 记录: 仅有地区/行业分类, "
                    "产品维度无法核验; 地区/行业条目不并入产品 items"
                ),
            }
        # 最新**有效产品报告期**: 报告日期缺失/不可解析的产品记录不参与选取, 也不
        # 回落「任意字符串最大值」——后者会把「没有报告期」伪装成「有最新报告期」。
        # 只看产品分类, 故最新地区报告期比产品报告期新也不影响选择 (不同分类不要求同日披露)。
        periods = [
            (period, r)
            for r in product_rows
            if (period := _report_period_key(r.get("报告日期"))) is not None
        ]
        if not periods:
            return {
                "success": True,
                "available": False,
                "code": code,
                "count": 0,
                "items": [],
                "reason": "no_valid_report_period",
                "note": (
                    f"产品分类记录共 {len(product_rows)} 条, 但均无有效报告日期, "
                    "无法确定最新报告期, 产品维度无法核验"
                ),
            }
        latest = max(period for period, _ in periods)
        items = [r for period, r in periods if period == latest]
        return {
            "success": True,
            "available": True,
            "code": code,
            "report_date": latest,
            "count": len(items),
            "items": items,
            "note": (
                f"口径: 仅产品分类 ({_PRODUCT_CLASS}) 的最新有效报告期 (report_date, "
                "YYYYMMDD)；同报告期的地区/行业分类条目不在 items 内"
            ),
        }
    except Exception as e:
        return {"success": False, "available": False, "code": code, "error": str(e)[:200]}


async def _handle_share_unlock(**kwargs: Any) -> dict[str, Any]:
    code = str(kwargs.get("code") or "")
    _net_guard()
    try:
        df = await _await_intel_fetch(
            _share_unlock_sina, _strip_suffix(code), tool="get_share_unlock"
        )
        if df is None:
            # 源未覆盖 / 无解禁史: 与「源故障」区分靠 source_ok=False,
            # 与「真实空表」区分靠 source_ok=True (下一条分支)。
            return {
                "success": True,
                "available": False,
                "source_ok": False,
                "code": code,
                "items": [],
                "count": 0,
                "history_count": 0,
                "dates_verified": False,
                "unverified_date_count": 0,
                "unlock_status": "source_error",
                "note": "接口返回空 (源未覆盖或无解禁史), 解禁维度无法核验",
            }
        today = cn_trading_day().strftime("%Y%m%d")
        rows_all = _records_jsonable(df)
        # 真实空表 (源返回 0 行, 可能未被新浪覆盖): 解禁维度无法核验;
        # 靠 source_ok=True 与「源故障」区分, 靠 history_count=0 与「日期无效」区分。
        if not rows_all:
            return {
                "success": True,
                "available": False,
                "source_ok": True,
                "code": code,
                "items": [],
                "count": 0,
                "history_count": 0,
                "dates_verified": False,
                "unverified_date_count": 0,
                "unlock_status": "empty_table",
                "note": "源返回空表 (可能未被新浪覆盖), 解禁维度无法核验",
            }
        # 逐行核验解禁日期: 缺列 / 缺值 / 非法日历日一律剔除并计数 —— 未知不得
        # 冒充未来批次, 也不得靠「过滤掉坏行后得到空表」来证明无未来解禁。
        parsed = [(r, _parse_unlock_date(r.get("解禁日期"))) for r in rows_all]
        unverified = [r for r, d in parsed if d is None]
        # 只保留**日期已核验**的未来批次 (临近解禁 = A2 排雷负向事件), 按日期升序
        future = sorted(
            ((r, d) for r, d in parsed if d is not None and d >= today),
            key=lambda pair: pair[1],
        )
        items = [r for r, _d in future][:20]
        # 三态语义拆分 (2026-08-20 虚假数据缺口修复): available=数据源可用,
        # 与「是否有未来批次」解耦 —— 有历史无未来批次是正向信号
        # (无解禁雷, no_future_batches=true), 不再误报为源不可用
        if not unverified:
            return {
                "success": True,
                "available": True,
                "source_ok": True,
                "code": code,
                "count": len(items),
                "items": items,
                "history_count": len(rows_all),
                "no_future_batches": not items,
                "upcoming_only": True,
                "dates_verified": True,
                "unverified_date_count": 0,
                "unlock_status": "ok" if items else "no_future_batches",
            }
        # 非空表但解禁日期无法全部核验 (缺列 / 缺值 / 非法日历日, 2026-10-15 修复):
        # 不得声称「已核验无未来批次」—— no_future_batches 只在 dates_verified=true
        # 时才是正向信号 (未知不得冒充合法值); 悬空的有效未来批次照常列出
        # (有效信息不丢), 质量事实由 dates_verified=false + unverified_date_count
        # + unlock_status=dates_unverified 显形, 供聚合侧出 A6 复核旗标。
        return {
            "success": True,
            "available": True,
            "source_ok": True,
            "code": code,
            "count": len(items),
            "items": items,
            "history_count": len(rows_all),
            "no_future_batches": False,
            "upcoming_only": True,
            "dates_verified": False,
            "unverified_date_count": len(unverified),
            "unlock_status": "dates_unverified",
            "note": (
                f"源返回 {len(rows_all)} 批次, 其中 {len(unverified)} 行解禁日期缺失或"
                "非真实日历日, 未来解禁批次无法完整核验 (仅有效批次已列出), 需A6复核"
            ),
        }
    except Exception as e:
        return {
            "success": False,
            "available": False,
            "source_ok": False,
            "code": code,
            "dates_verified": False,
            "unverified_date_count": 0,
            "unlock_status": "source_error",
            "error": str(e)[:200],
        }


def _pledge_ratio_table() -> Any:
    import akshare as ak

    return ak.stock_gpzy_pledge_ratio_em()  # 全市场质押比例快照 (东财, 本机实证秒级)


def _json_safe(value: Any) -> Any:
    """值 → JSON 原生类型: ``date``/``datetime`` → iso 串, 缺值/非有限 → None。

    工具回包经 MCP JSON-RPC 序列化。三类值必须在入包前归一, 否则
    ``json.dumps(..., allow_nan=False)`` 直接抛错 (严格 JSON 无 ``NaN``
    字面量)、或产出误导性文本:
    ① 缺值 (NaN/``NaT``/``pd.NA``) —— 先判缺值, 否则 ``NaT`` 会经
    ``isoformat()`` 变成字符串 ``"NaT"`` 冒充真实日期;
    ② 非有限 float (±Inf);
    ③ ``Decimal`` / ``bytes`` / 任意自定义对象这类 ``json`` 不认识的类型。
    归一方向按「未知不冒充合法值」取 **None**, 不改成 ``str(value)`` ——
    伪造文本会掩盖「该单元格没有可用值」。合法零 (``0``/``0.0``) 原样保留。
    """
    if _is_missing_pledge_cell(value):  # NaN / NaT / pd.NA / None
        return None
    out = _jsonable(value)  # date / datetime → isoformat 字符串
    if out is None or isinstance(out, (str, bool, int)):  # 注意: float 单独判
        return out
    if isinstance(out, float):
        return out if _math.isfinite(out) else None
    return None  # 非 JSON 原生类型 (Decimal / bytes / 自定义对象) fail-closed


def _parse_pledge_ratio(value: Any) -> float | None:
    """质押比例单元格 → 有限 float; 缺值 / 非有限 / 不可解析 → None (不编造 0)。

    权威数值归一复用 ``common.num_utils.to_finite_float`` (int/float 且有限),
    在其上补「数字字符串」(akshare 混型列) 与缺失值判定。
    ``0`` / ``0.00`` / ``"0"`` 是**合法零**, 必须原样返回 0.0 —— 与
    ``upstream_parse_zero_guard.md`` 的「未知不冒充合法零」原则同向:
    本函数把未知判成 ``None``, 把真实零判成 ``0.0``, 二者在下游可区分。

    解析形态: 数字字符串先过**显式数值形态判据**(``_NUMERIC_TEXT_RE``, 与
    ``intel/ths_fetch._parse_cell`` 同款), 不走 ``except ValueError: return None``
    这一 fail-open 返回路径 —— 该路径是棘轮 ``code_debt_fail_open_returns``
    的靶面, 且把「不可解析」判在解析前可读性更好、语义逐字不变。
    """
    if _is_missing_pledge_cell(value):  # None / NaN / NaT / pd.NA
        return None
    numeric = _to_finite_float(value)
    if numeric is not None:
        return numeric
    if isinstance(value, str):
        text = value.strip()
        if not _NUMERIC_TEXT_RE.fullmatch(text):
            return None  # 不可解析文本 / "nan" / "inf" / 超范围字面量 一律判无效
        return _to_finite_float(float(text))
    return None  # 非数值对象 (含 bool / Decimal: 见 to_finite_float 精确判型)


async def _handle_risk_flags(**kwargs: Any) -> dict[str, Any]:
    """A2 排雷聚合: 质押比例 (>30% 高风险/>10% 关注) + 未来 30 日解禁批次。

    #3765 带入的 mypy 红清偿(2026-08-21 L3 覆盖面补缺): ToolHandler 契约为
    Callable[..., Awaitable[dict]] —— 原同步单参签名与兄弟 handler 不一致,
    dispatcher await 同步返回值会运行期崩; 同步调用 async 的
    _handle_share_unlock 也拿到 coroutine 而非结果。统一改 async **kwargs。

    三事实分离 (2026-10-15 修复): ``success`` 只表达接口调用, ``available``
    只表达源是否正常覆盖 (XP-030), ``clean``/``flags`` 表达风险结论。目标股票
    记录**命中**但质押比例缺失 / 非有限 / 不可解析时, 旧实现把该单元格当 0.0,
    于是输出 ``available=true + clean=true + flags=[]`` —— 把「维度从未核验」
    冒充「已核验且无风险」。现值按 ``unknown`` 出旗标 (clean=false), 并以
    ``pledge_status`` / ``pledge.ratio_valid`` / ``pledge.error`` 显形原因;
    质押源整体失败同样出「需A6复核」旗标 (与解禁维度对称), 使
    ``available=false`` 的未核验维度不会在 flags 面静默 clean=true。

    解禁维度同族修复 (2026-10-15): 旧消费只看 ``res.available`` (XP-030 只表达
    源覆盖), 而非空解禁表里解禁日期缺列/缺值/非法时 ``get_share_unlock`` 仍回
    ``available=true`` + 过滤后空 items + ``no_future_batches=true`` —— 聚合便
    静默输出 ``clean=true + flags=[]``, 把「解禁日期未知」冒充「已核验无未来
    解禁」。现按 ``unlock_status`` 传播结论: 日期未核验 (dates_unverified) /
    真实空表 (empty_table) / 源故障 (source_error) 分别出 A6 复核旗标, 有效
    近期批次仍照常出「临近解禁」旗标 (有效信息不丢); ``unlock_status`` 一并
    显形, 与 ``pledge_status`` 对称。
    """
    code = str(kwargs.get("code", "")).strip()
    raw = _strip_suffix(code)
    # 资源边界 (独立审计补): 本 handler 此前没有 _net_guard(), 质押快照挂死时既无
    # socket 兜底、又永久占用在飞位 ⇒ 该工具会永久 fail-fast。只补资源边界。
    _net_guard()
    flags: list[str] = []
    pledge: dict[str, Any] | None = None
    pledge_status = "source_error"  # source_error / no_record / ok / ratio_invalid
    # XP-030 (24h 审计 2026-08-21): 三态语义拆分 —— available 只表达「源是否
    # 正常覆盖」, 不得与「该股有质押记录」混同。东财质押表只列有质押的
    # 公司: 干净股票 hit.empty → pledge 恒 None, 旧实现 available=False
    # 误报为源失败 (与 #3744 修 get_share_unlock 的虚假数据缺口同构)。
    pledge_source_ok = False
    try:
        df = await _await_intel_fetch(_pledge_ratio_table, tool="get_risk_flags")
        col_code = next((c for c in df.columns if "代码" in c), None)
        if col_code:
            pledge_source_ok = True  # 表可达且列在: 无行 = 无质押记录 (干净)
            pledge_status = "no_record"
            hit = df[df[col_code].astype(str).str.zfill(6) == raw]
            if not hit.empty:
                rec = hit.iloc[0].to_dict()
                ratio_col = next((c for c in df.columns if "质押比例" in c), None)
                # 不可解析单元格可能是任意对象 (如自定义 __float__): 归一到
                # _json_safe 后再入 pledge, 保证回包可 JSON 序列化。
                pledge = {k: _json_safe(v) for k, v in rec.items()}
                pledge["ratio_column"] = ratio_col
                ratio = _parse_pledge_ratio(rec.get(ratio_col)) if ratio_col else None
                if ratio is None:
                    # 记录命中 = 该股本应在表内, 比例却拿不到 ⇒ 未知维度,
                    # 禁止出 clean=true (未知不冒充合法零)。
                    pledge_status = "ratio_invalid"
                    reason = "缺少质押比例列" if ratio_col is None else "质押比例缺失或不可解析"
                    pledge["ratio_valid"] = False
                    pledge["error"] = reason
                    flags.append(f"质押比例未知({reason}, 需A6复核)")
                else:
                    pledge_status = "ok"
                    pledge["ratio_valid"] = True
                    # 归一后的比例 (旗标与阈值判定同源同尺度; 原始列值另行保留)
                    pledge["ratio"] = ratio
                    if ratio >= 30:
                        flags.append(f"高质押(质押比例{ratio:.1f}%≥30%)")
                    elif ratio >= 10:
                        flags.append(f"质押关注(质押比例{ratio:.1f}%≥10%)")
    except Exception as e:
        # 子表级失败 (call 抛错 / 缺代码列 / 表结构异常): 记录命中前就失败时
        # pledge 可能仍是 None, 与「无质押记录」同形 —— 必须与解禁维度对称地
        # 出旗标, 否则 available=false 的未核验维度在 flags 面静默 clean=true。
        pledge = {"error": str(e)[:150]}
        pledge_status = "source_error"  # 可能已在命中分支内被置成 no_record
        flags.append("质押数据源不可用(需A6复核)")
    unlock_soon: list[Any] = []
    unlock_status = "source_error"
    try:
        cutoff = (cn_trading_day() + _dt.timedelta(days=30)).strftime("%Y%m%d")
        res = await _handle_share_unlock(code=raw)
        # 解禁结论按「日期是否已核验」传播, 不得只看 available (XP-030 只表达源
        # 覆盖): 非空表但日期未知时 available 仍 True, 只看 available 会静默
        # clean=true —— 未知维度不得冒充「已核验且无风险」。
        unlock_status = str(
            res.get("unlock_status") or ("ok" if res.get("available") else "source_error")
        )
        # 仅对**日期可核验**的批次做 30 日窗口判定 (未知日期不参与, 其不确定性
        # 由下面的 A6 复核旗标表达, 而非被误算成「无近期批次」)。
        for row in res.get("items", []) or []:
            d = _parse_unlock_date(row.get("解禁日期"))
            if d is not None and d <= cutoff:
                unlock_soon.append(row)
        if unlock_soon:
            flags.append(f"临近解禁(未来30日{len(unlock_soon)}批次)")
        if unlock_status == "dates_unverified":
            flags.append("解禁日期无法核验(需A6复核)")
        elif unlock_status == "empty_table":
            flags.append("解禁源未覆盖(需A6复核)")
        elif unlock_status == "source_error":
            # XP-030: 解禁源不可用必须 surface (A6 复核), 不得静默压成正信号
            # —— 质押<10% 时 available=True+clean=True 会被 A2 读作「无雷」,
            # 但解禁维度从未核验。
            flags.append("解禁数据源不可用(需A6复核)")
    except Exception as e:
        unlock_soon = [{"error": str(e)[:150]}]
        unlock_status = "source_error"
        flags.append("解禁数据源不可用(需A6复核)")
    clean = not flags
    return {
        "success": True,
        "available": pledge_source_ok,
        "code": code,
        "flags": flags,
        "clean": clean,
        "pledge": pledge,
        "pledge_status": pledge_status,
        "unlock_status": unlock_status,
        "unlock_within_30d": unlock_soon[:5],
        "note": "减持/立案信号由公告批处理流(documents表)承担,非本工具职责",
    }


def register_all(dispatcher: Any | None = None) -> None:
    del dispatcher
    registry = get_tool_registry()

    registry.register(
        ToolSchema(
            name="get_zt_pool",
            description=(
                "查询指定日期涨停池 (含所属行业/连板数/炸板次数/封板资金/首次最后封板时间). "
                "akshare 东财 zt_pool 接口 (本机实证可用); 用于中级池评审的辨识度/"
                "发酵度核验. 数据缺失返回 available=false."
            ),
            parameters={
                "type": "object",
                "properties": {"date": p("string", "YYYYMMDD, 默认今日")},
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean"),
                    "date": p("string"),
                    "count": p("integer"),
                    "items": p("array", "涨停池条目"),
                    "error": p("string"),
                },
            },
            category="intel_research",
            latency_class="read_snapshot",
            tags=["涨停池", "题材", "评审"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 1500},
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_zt_pool,
    )
    registry.register(
        ToolSchema(
            name="get_zt_pool_previous",
            description=(
                "查询指定日期昨日涨停池 (涨停溢价/晋级率核验用). "
                "akshare 东财接口; 数据缺失返回 available=false."
            ),
            parameters={
                "type": "object",
                "properties": {"date": p("string", "YYYYMMDD, 默认今日")},
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean"),
                    "date": p("string"),
                    "count": p("integer"),
                    "items": p("array", "昨日涨停条目"),
                    "error": p("string"),
                },
            },
            category="intel_research",
            latency_class="read_snapshot",
            tags=["涨停池", "晋级率", "评审"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 1500},
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_zt_previous,
    )
    registry.register(
        ToolSchema(
            name="get_main_business",
            description=(
                "查询个股主营构成 (仅产品分类 + 收入比例), 用于事件↔标的关联核验的"
                "受益纯度判定. akshare 东财 zygc 接口; code 必须带交易所后缀 "
                "(如 600519.SH, 裸 6 位会返回缺字段数据). "
                "口径: 只在产品分类 ('按产品分类') 内取最新有效报告期, items 不含"
                "同报告期的地区/行业分类条目; 产品分类缺席或报告期不可用时 "
                "available=false 并给 reason/note, 不回落地区/行业冒充产品覆盖."
            ),
            parameters={
                "type": "object",
                "properties": {"code": p("string", "标的代码 XXXXXX.SH/SZ/BJ")},
                "required": ["code"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean", "产品分类维度是否可核验"),
                    "code": p("string"),
                    "report_date": p("string", "最新有效产品报告期 YYYYMMDD"),
                    "count": p("integer", "与 items 长度一致"),
                    "items": p("array", "仅产品分类条目 (主营构成/收入比例/报告日期)"),
                    "reason": p(
                        "string",
                        "available=false 的原因: empty_source / "
                        "no_product_classification / no_valid_report_period",
                    ),
                    "note": p("string", "口径与不可核验原因的说明"),
                    "error": p("string"),
                },
            },
            category="intel_research",
            latency_class="read_snapshot",
            tags=["主营构成", "受益纯度", "评审"],
            rate_limit="20/min",
            cost_estimate={"latency_ms": 800},
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_main_business,
    )
    registry.register(
        ToolSchema(
            name="get_share_unlock",
            description=(
                "查询个股解禁日历 (仅未来解禁批次: 解禁日期/解禁数量/解禁股流通市值/"
                "上市批次/公告日期, 按日期升序). akshare 新浪解禁队列接口 (本机实证可用); "
                "用于中级池评审 A2 排雷 (临近解禁 = 负向事件). code 可带交易所后缀, 自动剥离. "
                "三态语义: available=true 且有 items = 有未来解禁批次 (排雷核验); "
                "available=true 且 no_future_batches=true = 源有历史但无未来批次 "
                "(正向: 无解禁雷); available=false = 源未覆盖/调用失败, 解禁维度无法核验. "
                "解禁日期仅在真实日历日核验通过后才参与未来批次判定; 非空表里日期"
                "缺列/缺值/非法时 dates_verified=false 且 no_future_batches=false "
                "(不得冒充已核验无未来解禁), 详见 unlock_status."
            ),
            parameters={
                "type": "object",
                "properties": {"code": p("string", "标的代码 XXXXXX 或 XXXXXX.SH/SZ/BJ")},
                "required": ["code"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean", "数据源可用 (与是否有未来批次解耦)"),
                    "source_ok": p("boolean", "接口调用成功且返回 DataFrame"),
                    "code": p("string"),
                    "count": p("integer"),
                    "items": p("array", "未来解禁批次条目 (仅日期已核验的批次)"),
                    "history_count": p("integer", "源返回全部批次总数"),
                    "no_future_batches": p(
                        "boolean",
                        "有历史但无未来批次 (正向: 无解禁雷); 仅 dates_verified=true 时可作正向信号",
                    ),
                    "dates_verified": p(
                        "boolean", "全部批次解禁日期均为真实日历日 (缺列/缺值/非法即 false)"
                    ),
                    "unverified_date_count": p("integer", "解禁日期缺失或非法的批次数"),
                    "unlock_status": p(
                        "string",
                        "解禁维度状态: ok / no_future_batches / dates_unverified / "
                        "empty_table / source_error",
                    ),
                    "upcoming_only": p("boolean"),
                    "note": p("string"),
                    "error": p("string"),
                },
            },
            category="intel_research",
            latency_class="read_snapshot",
            tags=["解禁", "排雷", "评审"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 1500},
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_share_unlock,
    )
    register_release_tools(registry)
    registry.register(
        ToolSchema(
            name="get_risk_flags",
            description=(
                "A2 排雷聚合: 股权质押比例 (东财全市场快照, >30% 高风险/>10% 关注) + "
                "未来 30 日临近解禁批次. 返回 flags 清单与 clean 判定. "
                "减持/立案信号由公告批处理流 (documents 表) 承担, 非本工具职责. "
                "code 可带交易所后缀, 自动剥离. 数据源失败优雅降级 available=false. "
                "目标股票有质押记录但比例缺失/非有限/不可解析时, clean=false 并出"
                "'质押比例未知(需A6复核)' 旗标 (未知不得当作 0), 详见 pledge_status. "
                "解禁日期缺列/缺值/非法或源未覆盖时, clean=false 并出对应 A6 复核旗标"
                "(未知不得当作无未来解禁), 详见 unlock_status."
            ),
            parameters={
                "type": "object",
                "properties": {"code": p("string", "标的代码 XXXXXX 或 XXXXXX.SH/SZ/BJ")},
                "required": ["code"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean"),
                    "code": p("string"),
                    "flags": p("array", "风险旗标清单 (高质押/质押关注/临近解禁/未核验复核旗标)"),
                    "clean": p("boolean", "无任何旗标 (含未核验维度旗标)"),
                    "pledge": p(
                        "object", "质押比例快照行 (比例无效时含 ratio_valid=false 与 error)"
                    ),
                    "pledge_status": p(
                        "string",
                        "质押维度状态: ok / no_record / ratio_invalid / source_error",
                    ),
                    "unlock_status": p(
                        "string",
                        "解禁维度状态: ok / no_future_batches / dates_unverified / "
                        "empty_table / source_error",
                    ),
                    "unlock_within_30d": p("array", "未来30日解禁批次 (仅日期已核验的批次)"),
                    "error": p("string"),
                },
            },
            category="intel_research",
            latency_class="read_snapshot",
            tags=["排雷", "质押", "解禁", "评审"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 2500},
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_risk_flags,
    )


__all__ = ["register_all"]
