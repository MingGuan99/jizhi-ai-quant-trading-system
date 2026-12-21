"""东方财富概念板块数据提供器 — 实时获取概念列表与成分股.

数据源
======
东方财富公开 JSON 接口 ``push2.eastmoney.com``:
- 概念板块列表: ``/api/qt/clist/get?fs=m:90+t:3&...``
- 板块成分股:   ``/api/qt/clist/get?fs=b:BK0637&...``

GET, 无需 token / 签名. 直接复用 ``_http.PoliteHttpClient`` 礼貌抓取策略.

设计原则
--------
- 懒加载: 首次调用时才发起 HTTP 请求
- 内存缓存: TTL 1h, 减少对外请求
- 优雅降级: 接口报错/超时 → 返回 None, 让上层走 fallback
- 代码格式: 东财原始码 (600519) → NT 格式 (600519.SH)
"""

from __future__ import annotations

import logging
import threading
import time

from my_trader_pkg.knowledge.ingestion.fetchers._http import PoliteHttpClient
from my_trader_pkg.market.concept_provider_ths import _raw_to_nt

logger = logging.getLogger(__name__)

# ── 东财接口常量 ──────────────────────────────────────────────────────────
_EM_BASE_URL = "http://push2.eastmoney.com/api/qt/clist/get"
_EM_CONCEPT_FILTER = "m:90+t:3"  # 概念板块
_EM_FIELDS_CONCEPT = "f12,f14"  # f12=板块代码(BK0637), f14=板块名(半导体)
_EM_FIELDS_STOCK = "f12,f14"  # f12=股票代码(600519), f14=股票名(贵州茅台)

_CACHE_TTL_SEC = 3600.0  # 1 小时
_PAGE_SIZE = 500  # 东财单页上限


class EastMoneyConceptProvider:
    """东方财富概念板块实时数据提供器.

    单例语义 (通过模块级 ``get_provider()`` 工厂获取).
    """

    def __init__(self) -> None:
        self._http: PoliteHttpClient | None = None
        self._lock = threading.RLock()
        # 缓存
        self._concept_map: dict[str, str] | None = None  # name → code
        self._concept_map_ts: float = 0.0
        self._constituents_cache: dict[str, tuple[float, list[str]]] = {}

    def _get_http(self) -> PoliteHttpClient:
        if self._http is None:
            self._http = PoliteHttpClient()
        return self._http

    # ── 概念列表 ───────────────────────────────────────────────────────────

    def list_concepts(self) -> dict[str, str] | None:
        """获取全部东财概念板块 (名称→代码). 失败返回 None.

        Returns
        -------
        dict or None
            {"半导体": "BK0637", "人工智能": "BK0800", ...} 或 None
        """
        with self._lock:
            if (
                self._concept_map is not None
                and (time.time() - self._concept_map_ts) < _CACHE_TTL_SEC
            ):
                return dict(self._concept_map)

        try:
            http = self._get_http()
            all_boards: dict[str, str] = {}
            page = 1
            while True:
                data = http.get_json(
                    _EM_BASE_URL,
                    params={
                        "pn": page,
                        "pz": _PAGE_SIZE,
                        "po": 1,
                        "np": 1,
                        "fltt": 2,
                        "invt": 2,
                        "fid": "f3",
                        "fs": _EM_CONCEPT_FILTER,
                        "fields": _EM_FIELDS_CONCEPT,
                    },
                )
                diffs = data.get("data", {}).get("diff", [])
                if not diffs:
                    break
                for item in diffs:
                    code = str(item.get("f12", ""))
                    name = str(item.get("f14", ""))
                    if code and name:
                        all_boards[name] = code
                # 判断是否还有下一页
                total = data.get("data", {}).get("total", 0)
                if page * _PAGE_SIZE >= total:
                    break
                page += 1

            if not all_boards:
                logger.warning("[concept_em] 概念板块列表为空")
                return None

            with self._lock:
                self._concept_map = all_boards
                self._concept_map_ts = time.time()
            logger.info(f"[concept_em] 获取 {len(all_boards)} 个概念板块")
            return dict(all_boards)
        except Exception as e:
            logger.warning(f"[concept_em] list_concepts 失败: {e}")
            return None

    # ── 成分股 ─────────────────────────────────────────────────────────────

    def get_concept_constituents(self, name: str) -> list[str] | None:
        """获取概念板块成分股 (NT 格式). 失败返回 None.

        Parameters
        ----------
        name : str
            概念名称, 如 "半导体" / "人工智能".

        Returns
        -------
        list[str] or None
            ["600519.SH", "000858.SZ", ...] 或 None
        """
        # 先查缓存
        with self._lock:
            cached = self._constituents_cache.get(name)
            if cached and (time.time() - cached[0]) < _CACHE_TTL_SEC:
                return list(cached[1])

        # 解析 name → code
        concept_map = self._concept_map
        if concept_map is None:
            concept_map = self.list_concepts()
        if concept_map is None:
            return None
        board_code = concept_map.get(name)
        if board_code is None:
            # 模糊匹配 (同名异写)
            for k, v in concept_map.items():
                if k.replace(" ", "") == name.replace(" ", ""):
                    board_code = v
                    break
        if board_code is None:
            logger.debug(f"[concept_em] 概念 '{name}' 不在东财板块列表中")
            return None

        # 拉取成分股 (翻页)
        try:
            http = self._get_http()
            stocks: list[str] = []
            page = 1
            while True:
                data = http.get_json(
                    _EM_BASE_URL,
                    params={
                        "pn": page,
                        "pz": _PAGE_SIZE,
                        "po": 0,
                        "np": 1,
                        "fltt": 2,
                        "invt": 2,
                        "fid": "f12",
                        "fs": f"b:{board_code}+f:!50",  # 不含退市/ST
                        "fields": _EM_FIELDS_STOCK,
                    },
                )
                diffs = data.get("data", {}).get("diff", [])
                if not diffs:
                    break
                for item in diffs:
                    raw = str(item.get("f12", ""))
                    if raw:
                        stocks.append(_raw_to_nt(raw))
                total = data.get("data", {}).get("total", 0)
                if page * _PAGE_SIZE >= total:
                    break
                page += 1

            if not stocks:
                logger.warning(f"[concept_em] {name}({board_code}) 成分股为空")
                return None

            with self._lock:
                self._constituents_cache[name] = (time.time(), stocks)
            logger.info(f"[concept_em] {name} → {len(stocks)} 只成分股")
            return list(stocks)
        except Exception as e:
            logger.warning(f"[concept_em] get_concept_constituents({name}) 失败: {e}")
            return None


_provider_singleton: EastMoneyConceptProvider | None = None
_singleton_lock = threading.Lock()


def get_provider() -> EastMoneyConceptProvider:
    """获取 EastMoneyConceptProvider 单例."""
    global _provider_singleton
    if _provider_singleton is not None:
        return _provider_singleton
    with _singleton_lock:
        if _provider_singleton is None:
            _provider_singleton = EastMoneyConceptProvider()
    return _provider_singleton


__all__ = [
    "EastMoneyConceptProvider",
    "_raw_to_nt",
    "get_provider",
]
