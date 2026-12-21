"""代码段 → 交易所后缀路由（XTQUANT 形 instrument_id 解析）.

将 ``"600000.XTQUANT"`` 形 id 按 symbol 前缀路由为 ``"600000.SH"`` / ``".SZ"`` /
``".BJ"``（fail-close：无歧义段不路由，原样返回）。

- **迁移来源（2026-08-21 #3822 后续）**：本函数自 ``adapters.xtquant`` 迁入共享层。
  研究域（intel）经本模块引用代码段→交易所知识，满足 import-linter
  「研究域禁通道下单链路」契约（intel 禁依赖 adapters.xtquant/huaxin/ctp）。
  ``adapters.xtquant`` 顶部 re-export 本函数，既有消费方（xtdata_client 等）不变。
- **与 ExchangeResolver 的关系（C-05 权威源，勿重叠）**：``exchange_resolver.ExchangeResolver``
  是 market_id ↔ suffix ↔ full 标识映射的唯一权威；本模块是**代码段前缀 → 交易所后缀**
  的路由（对齐 ``constants._classify_builtin`` 的代码段知识），二者语义互补、互不替代。
  差异要点：920 段（2025+ 北交所新段）必须先于 9XX→SH 匹配；15x/16x 段为深 ETF/LOF。
  新增「标识映射」类解析一律走 ``ExchangeResolver``；新增「代码段路由」类逻辑
  收敛到本模块。
"""

from __future__ import annotations

from typing import Any

__all__ = ["resolve_xt_code", "route_plain_to_xt_symbol"]


_BJ_PREFIXES_3 = (
    "430",
    "920",
)


def _is_bj_symbol(symbol: str) -> bool:
    """北交所代码段判定（AC-11，本审计 2026-09-15）.

    与 ``a_share_market_rules.classify_board`` / ``constants._resolve_suffix_internal``
    的 ``("8","4","92")→BJ`` 口径对齐：``8`` 开头整段判北交所——旧白名单列举式
    只含 830/831/836/837/870-874/880，漏掉 832-835/838-839（德源药业 832735、
    流金岁月 834021、同享科技 839167、苏轴股份 833533、贝特瑞 835185 等）与
    875-879 段 → 研究链 ``route_plain_to_xt_symbol("835185")`` 返回 None，
    北交所 83x 段标的零命中（fail-close 方向，但功能覆盖缺失）。A 股编码空间
    8 开头无歧义（沪深不用 8 段），整段判定安全。
    """
    # A 股证券代码固定为六位；长度校验必须在宽泛的 ``8`` 前缀判定前完成，
    # 否则 malformed 输入（如 ``"8"`` / ``"800"`` / 8 位字符串）会被
    # 当成可交易的北交所代码输出，破坏 ``route_plain_to_xt_symbol`` 的
    # fail-close 契约。
    return len(symbol) == 6 and (symbol.startswith("8") or symbol[:3] in _BJ_PREFIXES_3)


def resolve_xt_code(instrument_id: Any) -> str:
    """将 NT InstrumentId 解析为 xtquant 股代码格式。

    若 venue 为 ``XTQUANT``，根据 symbol 前缀推断上海/深圳/北交所后缀：
    - 北交所（AC-11）：``8`` 开头整段（830-839/870-879/880 等）或 430/920 → .BJ
      ``920`` 是 2025+ 北交所新代码段，与上交所 9XX 重叠，必须先于 SH 匹配
    - 600/601/603/605/688/500/900 → .SH
    - 000/001/002/003/200/300/301 → .SZ
    - 11x 沪可转债 → .SH;12x 深可转债 / 15x·16x 深 ETF·LOF → .SZ
      (其余 1xx 债 / 回购沪深凭代码难无歧义区分,保守 fail-close 不路由)

    既存 SH/SZ/BJ/XSHG/XSHE 等 venue 直接透传 ``instrument_id.value``.
    """
    raw = str(instrument_id.value if hasattr(instrument_id, "value") else instrument_id)
    if not raw.endswith(".XTQUANT"):
        return raw

    symbol = raw.rsplit(".", 1)[0]  # pragma: no mutate
    first = symbol[0] if symbol else ""

    if _is_bj_symbol(symbol):
        return f"{symbol}.BJ"
    if first in ("6", "5", "9"):
        return f"{symbol}.SH"
    if first in ("0", "2", "3"):
        return f"{symbol}.SZ"
    # R4-1 修复 (round4 audit): "1" 开头段 — 深 ETF / 沪深可转债.
    # 对齐权威分类器 adapters/common/constants.py:_classify_builtin 的代码段→交易所知识,
    # 仅路由单交易所专用、无歧义的段(沪 ETF 是 5 开头、沪可转债只 11x、深可转债只 12x、
    # 深 ETF/LOF 是 15x/16x),避免凭代码歧义把沪债误路由到深(下错交易所比 fail-close 更糟).
    if first == "1":
        if symbol.startswith("11"):  # 沪可转债 (SSE_CB) — 深市不用 11x 段
            return f"{symbol}.SH"
        if symbol.startswith(("12", "15", "16")):  # 深可转债 12x + 深 ETF/LOF 15x/16x
            return f"{symbol}.SZ"
        # 其余 1xx(10x/13x/14x/17x/18x/19x: 多为债 / 回购, 沪深凭代码难无歧义区分)
        # 保守保留 return raw(fail-close, 不冒下错交易所风险; 非 ETF/可转债主用品种).

    return raw


def route_plain_to_xt_symbol(code: str) -> str | None:
    """裸码或带后缀码 → ``600000.SH`` / ``920001.BJ``；无法无歧义路由则 None。

    剥掉已有后缀后委托 ``resolve_xt_code``（920 先于 9XX→SH）。发行面研究链 /
    策略工厂 / 监控研究 API 一律走这里，禁止再抄「6→SH 否则 SZ」。

    AC-13（本审计 2026-09-15）：裸码段须为纯数字——后缀无点形态（如
    ``300750SZ``）旧实现会产出畸形双后缀代码（``300750SZ.SZ``）穿透本函数
    「无法无歧义路由则 None」的自述；畸形输出比 None 更难排查。前缀型
    （``SZ300750``）同判 None（fail-close）。
    """
    bare = str(code or "").strip().split(".")[0]
    if not bare or not bare.isdigit():
        return None
    routed = resolve_xt_code(f"{bare}.XTQUANT")
    if not routed or str(routed).endswith(".XTQUANT"):
        return None
    return str(routed)
