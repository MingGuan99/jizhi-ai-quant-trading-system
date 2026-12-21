"""intel 只读研究工具共享原语 (2026-11-22 从 ``intel_research`` 拆出).

为什么拆
========
``intel_research.py`` 2026-11-22 新增 ``get_restricted_release`` 后越过 1000 行
(质量棘轮 ``python_large_files`` 对新大文件零豁免)。把「日期归一 / JSON 化 /
网络守卫 / 后缀剥离 / 缺值判定」这些**多工具共用**原语拆到本模块,
``intel_research`` 与 ``intel_release_tools`` 只 import, 不复制实现。

导入兼容
========
``intel_research`` 仍 re-export 同名符号 —— 既有测试直接引用
``ir._parse_unlock_date`` / ``ir._net_guard`` 等不受影响; 新增工具从本模块取。
"""

from __future__ import annotations

import calendar as _calendar
import datetime as _dt
import math as _math
from typing import Any


def _strip_suffix(code: str) -> str:
    return code.replace(".SH", "").replace(".SZ", "").replace(".BJ", "").strip()


def _is_missing_pledge_cell(value: Any) -> bool:
    """单元格是否缺值 (None / NaN / NaT / ``pd.NA`` 类)。

    刻意**不 import pandas**: 该包此前不依赖 pandas, 只为一次标量缺失判定扩大
    导入面不值得; 且 ``pd.isna`` 对 list/ndarray 返回**逐元素数组** (非 bool),
    在布尔位置抛 ``ValueError``。故先判 None, 再用 NaN/NaT 的
    ``v != v`` 特征 (二者皆真), 最后兜住 ``pd.NA`` 一类布尔运算抛错的对象。
    """
    if value is None:
        return True
    try:
        return bool(value != value)  # NaN / NaT
    except (TypeError, ValueError):
        # pd.NA 等: 布尔位置不可判定 —— 无确定数值语义, 按缺值处置
        return True


def _parse_unlock_date(value: Any) -> str | None:
    """解禁日期单元格 → 归一 YYYYMMDD 串; 缺值 / 非真实日历日 → None。

    旧 ``_norm_date`` 只做「去横线」字符串归一 (``str(value or "").replace("-", "")``),
    于是 ``"2026-13-40"`` 变 ``"20261340"`` 仍按字典序被当成未来批次, 而缺值
    单元格 (None/NaN/NaT) 变 ``""`` 被 ``>= today`` 静默判否 —— 两者都让
    「解禁日期未知」冒充「已核验」。本函数先落**真实日历日** (整型构造校验,
    非法即 None), 供调用侧「剔除 + 计数」(`upstream_parse_zero_guard.md`
    解析侧口径: 未知不得冒充合法值, 也不得靠过滤坏行得到空表来证明无风险)。
    缺值判定与质押维度共用 ``_is_missing_pledge_cell`` (None/NaN/NaT/``pd.NA``)。
    """
    if _is_missing_pledge_cell(value):  # None / NaN / NaT / pd.NA
        return None
    if isinstance(value, (_dt.date, _dt.datetime)):  # date / datetime / Timestamp
        return value.strftime("%Y%m%d")
    if isinstance(value, bool):  # bool 是 int 子类, 日期语义下无意义
        return None
    if isinstance(value, (int, float)):  # 混型列里的数值日期 (20220505.0)
        if not _math.isfinite(value):
            return None
        text = str(int(value))
    else:
        text = str(value).strip().replace("-", "").replace("/", "")
    if len(text) != 8 or not text.isdigit():
        return None
    # 真日历日校验走**显式数值判据**(含闰年二月), 不经异常路径 ——
    # ``calendar.monthrange`` 同时校验月份合法与当月天数:
    # (2026-13-40 / 2026-02-30) 判未知, 与逐行剔除 + 计数口径一致。
    # 与 ``_report_period_key`` 同款实现(棘轮 code_debt_fail_open_returns
    # 的既有清偿形态), 不引入新的 ``except ...: return None``。
    month = int(text[4:6])
    if not 1 <= month <= 12:
        return None
    if not 1 <= int(text[6:8]) <= _calendar.monthrange(int(text[:4]), month)[1]:
        return None
    return text


def _jsonable(value: Any) -> Any:
    """date/datetime → isoformat 字符串 (MCP JSON-RPC 序列化要求)."""
    if isinstance(value, (_dt.date, _dt.datetime)):
        return value.isoformat()
    return value


def _records_jsonable(df: Any) -> list[dict[str, Any]]:
    """DataFrame → records, 值全部可 JSON 序列化 (akshare 返回含 date 对象)."""
    return [{k: _jsonable(v) for k, v in row.items()} for row in df.to_dict("records")]


def _net_guard(timeout: float = 30.0) -> None:
    """socket 默认超时兜底 (与 run_batch._prepare_network_env 同款口径).

    akshare 内部 requests 不带 timeout 且无法注入, 死接口可无限阻塞
    挂死 MCP 会话 (2026-08-19 DSH 头less 跑批实证). 惰性幂等,
    MCP 服务进程专用; 仅设超时, 不动代理 env (避免 env 绕行债务).
    """
    import socket

    if socket.getdefaulttimeout() != timeout:
        socket.setdefaulttimeout(timeout)


__all__ = [
    "_is_missing_pledge_cell",
    "_jsonable",
    "_net_guard",
    "_parse_unlock_date",
    "_records_jsonable",
    "_strip_suffix",
]
