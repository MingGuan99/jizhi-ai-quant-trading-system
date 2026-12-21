"""同花顺概念板块数据提供器 — 通过 akshare 中转获取 (离线补充).

数据源
======
akshare 封装了同花顺 iFinD 公开数据:
- ``ak.stock_board_concept_name_ths()`` → 所有同花顺概念名称+代码
- ``ak.stock_board_concept_cons_ths(symbol="概念代码")`` → 成分股 DataFrame

同花顺概念体系是 A 股短线共识分类标准, 更新最快、粒度最细 (400+ 概念).
但获取链长 (http → akshare → 10jqka), 适合离线定时拉取, 不推荐热路径频繁调用.

设计原则
--------
- 懒加载: 首次调用时才 import akshare 并拉数据
- 内存缓存: TTL 24h (概念体系变动低频)
- 优雅降级: akshare 不可用/超时 → 返回 None, 不阻塞主流程
- 代码格式: akshare 原始码 (600519) → NT 格式 (600519.SH)
- 离线优先: 设想中的 ``sync_concept_ths`` 定时落盘脚本**未落地**（R8 G5 裁决 2026-09-08:
  幽灵引用降级注释, 不落地脚本）;当前为懒加载+内存缓存, 无本地全量存档

与 EastMoneyConceptProvider 的关系
------------------------------------
- 东财: 日常实时获取 (便宜、快、无依赖)
- 同花顺 (本模块): 离线补充 (覆盖热点概念 + 更精细分类)
- 二者组合使用: 热路径走东财, 定时同步走同花顺兜底
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)

_CACHE_TTL_SEC = 86400.0  # 24 小时, 概念体系低频变更


def _raw_to_nt(code: str) -> str:
    """akshare 原始代码 → NT 格式. 600519 → 600519.SH, 830799 → 830799.BJ.

    宽松原始代码转换权威，``concept_provider_em`` 复用；保留源侧兼容口径：
    北交所含 920xxx 新码段（对齐 research/industry_map N-048）；11 开头为
    沪市转债（110/113）归 .SH，12 开头深市转债归 .SZ。
    """
    code = code.strip()
    if code.startswith(("60", "68", "11")):
        return f"{code}.SH"
    elif code.startswith(("00", "30", "12")):
        return f"{code}.SZ"
    elif code.startswith(("4", "8", "92")):
        return f"{code}.BJ"
    if code and code[0] == "6":
        return f"{code}.SH"
    return f"{code}.SZ"


class THSConceptProvider:
    """同花顺概念板块数据提供器 (通过 akshare).

    单例语义 (通过模块级 ``get_provider()`` 工厂获取).
    """

    def __init__(self) -> None:
        self._ak: Any = None
        self._lock = threading.RLock()
        # 缓存 (仅概念列表 — 成分股接口暂不可用, 见 get_concept_constituents)
        self._concept_map: dict[str, str] | None = None  # name → code
        self._concept_map_ts: float = 0.0

    def _get_ak(self) -> Any:
        """惰性 import akshare."""
        if self._ak is not None:
            return self._ak
        try:
            import akshare as ak

            self._ak = ak
            return ak
        except ImportError as e:
            logger.warning(f"[concept_ths] akshare import 失败: {e}")
            return None

    # ── 概念列表 ───────────────────────────────────────────────────────────

    def list_concepts(self) -> dict[str, str] | None:
        """获取全部同花顺概念板块 (名称→代码). 失败返回 None.

        Returns
        -------
        dict or None
            {"半导体": "885543", "人工智能": "885728", ...} 或 None
        """
        with self._lock:
            if (
                self._concept_map is not None
                and (time.time() - self._concept_map_ts) < _CACHE_TTL_SEC
            ):
                return dict(self._concept_map)

        ak = self._get_ak()
        if ak is None:
            return None

        try:
            df = ak.stock_board_concept_name_ths()
            if df is None or df.empty:
                logger.warning("[concept_ths] stock_board_concept_name_ths 返回空")
                return None

            all_boards: dict[str, str] = {}
            for _, row in df.iterrows():
                name = str(row.get("name", row.get("板块名称", "")))
                code = str(row.get("code", row.get("板块代码", "")))
                if name and code:
                    all_boards[name] = code
            # 也试列名 "概念名称" 和 "概念代码"
            if not all_boards:
                for _, row in df.iterrows():
                    name = str(row.get("概念名称", ""))
                    code = str(row.get("概念代码", ""))
                    if name and code:
                        all_boards[name] = code

            if not all_boards:
                logger.warning("[concept_ths] 概念板块列表解析为空")
                return None

            with self._lock:
                self._concept_map = all_boards
                self._concept_map_ts = time.time()
            logger.info(f"[concept_ths] 获取 {len(all_boards)} 个同花顺概念板块")
            return dict(all_boards)
        except Exception as e:
            logger.warning(f"[concept_ths] list_concepts 失败: {e}")
            return None

    # ── 成分股 ─────────────────────────────────────────────────────────────

    def get_concept_constituents(self, name: str) -> list[str] | None:
        """获取概念板块成分股 (NT 格式). 失败返回 None.

        .. note::
           当前 akshare 版本 (>=1.12.0) 的 ``stock_board_concept_cons_ths``
           不存在; 名称/代码可通过 ``list_concepts()`` 获取, 但成分股需要
           其他渠道 (xtquant ``get_stock_list_in_sector`` / 东方财富
           ``concept_provider_em``). 本方法暂返回 None, 待 akshare 补上
           该接口后启用.

        Parameters
        ----------
        name : str
            概念名称, 如 "第三代半导体" / "AI手机".

        Returns
        -------
        list[str] or None
            当前始终返回 None (成分股接口不可用)
        """
        # 当前 akshare 没有 stock_board_concept_cons_ths 接口.
        # 成分股可通过其他渠道获取 (xtquant / 东方财富).
        logger.debug(
            "[concept_ths] get_concept_constituents(%s):"
            " akshare 暂无同花顺概念成分股接口，返回 None",
            name,
        )
        return None


_provider_singleton: THSConceptProvider | None = None
_singleton_lock = threading.Lock()


def get_provider() -> THSConceptProvider:
    """获取 THSConceptProvider 单例."""
    global _provider_singleton
    if _provider_singleton is not None:
        return _provider_singleton
    with _singleton_lock:
        if _provider_singleton is None:
            _provider_singleton = THSConceptProvider()
    return _provider_singleton


__all__ = [
    "THSConceptProvider",
    "_raw_to_nt",
    "get_provider",
]
