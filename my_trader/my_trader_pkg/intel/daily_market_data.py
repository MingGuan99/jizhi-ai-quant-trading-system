"""股票池日线共同读取入口：权威目录链合并，真实 bar，不下载、不补齐。"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def read_daily_frames(
    xtdata: Any,
    field_list: list[str],
    stock_list: list[str],
    period: str = "1d",
    start_time: str = "",
    end_time: str = "",
    count: int = -1,
    dividend_type: str = "none",
    fill_data: bool = False,
    *,
    raise_on_error: bool = False,
) -> dict[str, Any]:
    """合并各目录的互补日期；同码同日按候选链优先级取完整行。

    不用「首个非空目录」遮蔽另一目录的新日线，也不把新目录的短史当全史。
    服务端仅补本地完全未返回的代码，仍禁用日期填充；无有效本地目录时兼容
    原连接态读取。所有字段随同一行选取，不混拼不同目录的 OHLC/成交额。
    严格调用可要求服务端补缺码失败时抛错；成功空响应仍是合法无历史结论。

    交易日一律由 UTC 毫秒 ``time`` 按 ``Asia/Shanghai`` 归一（唯一实现见
    :func:`my_trader_pkg.market.xtdata_bar_dates.normalize_daily_trade_dates`）；
    SDK 索引标签按宿主时区格式化，美东主机上会慢一天，故缺 ``time`` 列直接抛
    ``DailyBarDateError``（fail-closed），不回退索引、不猜日期。
    """
    if period != "1d" or fill_data:
        raise ValueError("股票池日线读取只允许 period=1d、fill_data=False")
    if not stock_list:
        return {}
    import pandas as pd

    from my_trader_pkg.market.xtdata_bar_dates import normalize_daily_trade_dates

    # SDK 本地日线索引标签按宿主时区格式化（美东主机上比北京慢一天）；毫秒 time
    # 才是归属中国交易日的唯一依据。归一化只留一处实现，缺 time 即 fail-closed。
    query_fields = [*field_list, "time"] if field_list and "time" not in field_list else field_list

    def normalize(frame: Any, symbol: str) -> Any:
        if not isinstance(frame, pd.DataFrame) or frame.empty:
            return None
        days = normalize_daily_trade_dates(frame, context=f"read_daily_frames[{symbol}]")
        result = frame.copy()
        result.index = [day.strftime("%Y%m%d") for day in days]
        if field_list and "time" not in field_list:
            result = result.drop(columns="time", errors="ignore")
        return result.sort_index()

    if dividend_type != "none":
        # 官方未承诺跨目录复权基准一致；研究复权帧保持原单路查询，禁止拼接。
        raw = xtdata.get_market_data_ex(
            query_fields,
            stock_list,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            fill_data=False,
        )
        return {
            symbol: normalized
            for symbol, frame in (raw or {}).items()
            if (normalized := normalize(frame, symbol)) is not None
        }

    frames: dict[str, Any] = {}
    allowed = set(stock_list)
    local: Any = getattr(xtdata, "get_local_data", None)
    dirs: list[str] = []
    if callable(local):
        from my_trader_pkg.adapters.xtquant.xtdata_history import resolve_datadir_candidates

        dirs = resolve_datadir_candidates()
    for directory in dirs:
        try:
            raw = local(
                query_fields,
                stock_list,
                period="1d",
                start_time=start_time,
                end_time=end_time,
                count=count,
                dividend_type=dividend_type,
                fill_data=False,
                data_dir=directory,
            )
        except Exception as exc:
            logger.warning("本地日线读取失败 directory=%s: %s", directory, exc)
            continue
        for symbol, frame in (raw or {}).items():
            if symbol not in allowed:
                continue
            frame = normalize(frame, symbol)
            if frame is None:
                continue
            previous = frames.get(symbol)
            if previous is None:
                frames[symbol] = frame
            else:
                # 只消跨目录重叠；单个源内的重复日期仍交消费方校验，不能静默掩盖。
                extra = frame.loc[~frame.index.isin(previous.index)]
                if not extra.empty:
                    frames[symbol] = pd.concat([previous, extra]).sort_index()
    missing = [symbol for symbol in stock_list if symbol not in frames]
    if missing:
        options: dict[str, Any] = dict(
            period="1d",
            start_time=start_time,
            end_time=end_time,
        )
        if count != -1:
            options["count"] = count
        # 本函数顶部硬闸已保证 fill_data=False (period=1d 且未请求填充); 回退调用点
        # 显式声明口径 —— 填充柱会把停牌缺码补成平价假 bar 冒充「服务端有码」。
        # 原 `_accepts_fill_data` 签名内省守卫已删（2026-10-01）：它靠**省略**该关键字
        # 兼容「只声明 5 个位置参数」的历史窄签名测试桩，而本批已把全仓 xtdata 替身
        # （25 处 def + 6 处 lambda 形态，AST 扫描确认）对齐到真 SDK 签名，前提消失；
        # 且「调用点必须显式」已被门禁 `fill-data-explicit` 强制，二者互斥。
        # 若将来接入窄签名包装，异常由下方 except 收敛（保留本地帧 + WARNING），不静默失真。
        try:
            raw = xtdata.get_market_data_ex(query_fields, missing, **options, fill_data=False)
        except Exception:
            if raise_on_error or not frames:
                raise
            logger.warning("服务端缺码回退失败，保留已读本地日线", exc_info=True)
        else:
            for symbol, frame in (raw or {}).items():
                if symbol in allowed and symbol not in frames:
                    frame = normalize(frame, symbol)
                    if frame is not None:
                        frames[symbol] = frame
    # 各目录独立 count 不能使合并结果突破调用方窗口。
    if count >= 0:
        frames = {
            symbol: frame.iloc[-count:] if count else frame.iloc[:0]
            for symbol, frame in frames.items()
            if isinstance(frame, pd.DataFrame)
        }
    return frames
