"""V2.13 xtquant 数据源接入 — 替换 universes.py 的 stub 数据.

xtquant 提供 (本项目通过 ../xtquant_250807/xtquant 引入):
- ``xtdata.get_index_weight(index_code)`` → dict {symbol: weight} (HS300/ZZ500/CYB50/KCB50)
- ``xtdata.get_stock_list_in_sector(sector_name)`` → list[symbol] (申万行业 + 概念股 + 自定义板块)
- ``xtdata.get_sector_list()`` → list[str] (所有板块名)
- ``xtdata.download_sector_data()`` / ``xtdata.download_index_weight()`` → 同步元数据 (需先调一次)
- ``xtdata.get_instrument_detail(code)`` → 标的详情 (可用于过滤可转债/ETF)

设计原则
--------
- **lazy connect**: 单例 provider, 首次调用时 connect (端口 58610), 不阻塞 import
- **graceful fallback**: xtquant import 失败 / 未连接 / API 报错 → 返回 None, 让上层走 stub
- **缓存**: 板块列表 + 指数权重缓存在内存 (TTL 1h, 减少 IPC 往返)
- **不写交易状态**: 只读 API, 不影响生产 miniqmt 客户端

线程安全
--------
xtdata 客户端是 C++ 实现, 内部带锁; 我们外层加一个 _LOCK 保护初始化以及缓存写入.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)

# 预定义 universe id → xtquant 指数代码映射
_INDEX_CODE_MAP: dict[str, str] = {
    "HS300": "000300.SH",  # 沪深 300
    "ZZ500": "000905.SH",  # 中证 500
    "ZZ1000": "000852.SH",  # 中证 1000
    "CYB50": "399673.SZ",  # 创业板 50
    "KCB50": "000688.SH",  # 科创 50
    "SZ50": "000016.SH",  # 上证 50
}

# MED-4 M-18 收敛: TTL 运行时通过 ``XTQuantUniverseProvider._get_cache_ttl()``
# 走 ConfigManager (xtquant.universe_cache_ttl_sec), 让运维可通过 env 或 hot yaml 调;
# 端口走 D-8 唯一权威源 ``adapters.xtquant.port.resolve_xtdata_port()`` (R3-D9 单源).
# 常量仅作 ConfigManager 不可用时的 fallback 默认值.
_CACHE_TTL_SEC = 3600.0  # 1 小时, 板块/指数成分变动低频; ConfigManager fallback
# AUD-E2-505: E2-410 后 is_available_blocking 缺省改 None 走端口单源, 本常量
# 生产代码零引用, 仅历史测试替身引用保留
_CONNECT_PORT_DEFAULT = 58610  # mini_xt 默认端口; 仅测试引用

#: warmup 请求等待下载的上限（超时不取消后台执行） (秒). ``xtdata.download_*`` 自带调用无 timeout ——
# 终端未就绪/数据服务不可达时可永久阻塞: 2026-09-14 实测 ``download_index_weight``
# 挂死, 经 ``POST /api/backtest/universes/warmup`` 60s+ 未返回, api-contract 批被
# ``pytest --timeout=60`` 杀掉 (门禁红). 取值 20s: warmup 自述「阻塞几秒」, 而该
# 端点存在性契约测试实测含 ≈12s 夹具开销 —— 高负载下须在 60s 单测预算内留足余量
# (30s 档实测总耗时 41.6s, 余量偏薄), 故收 20s.
_WARMUP_HARD_TIMEOUT_S = 20.0
#: 失败/请求超时后的冷却窗；后台下载未结束时，执行槽仍保持占用。
_WARMUP_FAIL_COOLDOWN_S = 20.0

# 审计 2026-09-15: 超时后的挂死下载线程无法强杀 (Python 线程语义), 重复触发
# warmup 会逐次叠加挂死线程并各自持有 xtdata 会话 —— 全局串行化, 进行中一律
# 拒绝, 由进行中的一轮收敛。
_WARMUP_LOCK = threading.Lock()


def _run_with_hard_timeout(
    fn: Callable[[], None],
    seconds: float,
    *,
    what: str,
    on_finished: Callable[[], None] | None = None,
) -> None:
    """等待 ``fn`` 至多 ``seconds``；超时抛 ``TimeoutError``，后台仍执行。

    ``on_finished`` 仅在实际执行结束或线程启动失败时调用；不受请求超时影响。
    ``fn`` 在等待预算内的异常原样上抛。

    Python 线程无法强杀 ⇒ 挂起调用由 **daemon** 线程承载: 不阻止进程退出, 随进程
    回收 (与 intel 域 ``fetchers_c4._fetch_hard_timeout`` 同取向; 本模块自带一份
    以免跨泳道引用私有符号 —— 见 ``.trae/rules/authority_sources.md`` G6).
    """
    box: dict[str, Exception] = {}
    done = threading.Event()

    def _run() -> None:
        try:
            fn()
        except Exception as e:
            box["e"] = e
        finally:
            if on_finished is not None:
                on_finished()
            done.set()

    try:
        threading.Thread(target=_run, daemon=True, name="universes_xt:warmup").start()
    except Exception:
        if on_finished is not None:
            on_finished()
        raise
    if not done.wait(seconds):
        raise TimeoutError(
            f"{what} 超过 {seconds}s 等待上限，后台调用仍可能执行 (xtquant 终端未就绪?)"
        )
    err = box.get("e")
    if err is not None:
        raise err


class XTQuantUniverseProvider:
    """V2.13: xtquant 数据源 — 板块/指数 universe.

    单例语义 (通过模块级 get_provider() 工厂获取). 首次访问时尝试 import xtquant
    + connect; import 失败设 _disabled=True 后续调用直接返回 None; connect 失败
    不熔断 (R3-D7), 下次调用可重试.
    """

    def __init__(self) -> None:
        self._xtdata: Any = (
            None  # xtdata 模块句柄(未导入时 None); 模块 untyped, 标 Any 免逐处 union-attr
        )
        self._connected = False
        self._disabled = False
        self._warmed_up = False
        # MKT-002: 失败/超时冷却截止时刻（monotonic 秒）
        self._warmup_cooldown_until = 0.0
        self._lock = threading.RLock()
        # 缓存 (key → (timestamp, value))
        self._cache_index: dict[str, tuple[float, list[str]]] = {}
        self._cache_sector: dict[str, tuple[float, list[str]]] = {}
        self._cache_sector_list: tuple[float, list[str]] | None = None
        # BUG-XTD-310: _filter_tradable 超时 fail-open 轮标记（调用方跳过缓存）

    # MED-4 M-18 收敛: 通过 ConfigManager 读 TTL / port, 让监管/合规可热更新.
    # ConfigManager 不可用时 fallback 到模块级常量, 保证 worker 进程零 NT 依赖
    # 场景或者 import 顺序意外时仍可启动.
    def _get_cache_ttl(self) -> float:
        try:
            from my_trader_pkg.configs import get_config

            return get_config().get_float("xtquant.universe_cache_ttl_sec", _CACHE_TTL_SEC)
        except Exception:
            return _CACHE_TTL_SEC

    def _get_connect_port(self) -> int:
        # D-8/R3-D9: 端口唯一权威源 resolve_xtdata_port（单源, 不读任何 universe 专用键）
        from my_trader_pkg.adapters.xtquant.port import resolve_xtdata_port

        return resolve_xtdata_port()

    def _try_import(self) -> bool:
        """惰性 import xtquant.xtdata. 失败时标记 disabled."""
        if self._xtdata is not None:
            return True
        if self._disabled:
            return False
        try:
            from xtquant import xtdata

            self._xtdata = xtdata
            return True
        except Exception as e:
            logger.warning(f"[universes_xt] xtquant import 失败, 走 stub fallback: {e}")
            self._disabled = True
            return False

    def _try_connect(self, port: int | None = None) -> bool:
        """尝试经 connection_hub 连接 miniqmt. 已连接则跳过.

        Parameters
        ----------
        port : int | None
            端口; None 时走 ``resolve_xtdata_port()``（D-8 权威源）.
        """
        if not self._try_import():
            return False
        from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

        hub = get_hub()
        # 快路径：本地已标已连且 hub 仍连（经 hub.is_connected 复核）
        if self._connected and hub.is_connected():
            return True
        # MED-4 M-18: 默认参数不能用 _CONNECT_PORT_DEFAULT, 因为 default value 在
        # 函数定义时绑定. 这里 port=None 时再读权威源.
        if port is None:
            port = self._get_connect_port()
        with self._lock:
            if self._connected and hub.is_connected():
                return True
            try:
                ok = hub.ensure_connected("universe", port=port or None)
                if ok:
                    self._connected = True
                    logger.info("[universes_xt] 已经 hub 连接 xtquant (owner=universe)")
                    return True
                logger.warning(
                    "[universes_xt] hub.ensure_connected(universe) 失败 — "
                    "请确认 mini_xt.exe 已启动并登录"
                )
                # R3-D7: connect 失败不置 _disabled —— 「Web/Worker 先于 MiniQMT
                # 启动」是常态运维时序，永久熔断会让 MiniQMT 上线后仍走 stub 直到
                # 进程重启。与 xtdata_history._ensure_connected 失败可重试语义对齐。
                # _disabled 仅保留给 xtquant import 失败（模块缺失不可自愈）。
                return False
            except Exception as e:
                logger.warning(f"[universes_xt] hub.ensure_connected 失败, 走 stub: {e}")
                # R3-D7: 同上 —— 异常不永久熔断，下次调用可重试
                return False

    def warmup(self) -> dict[str, Any]:
        """V2.13: 触发 download_sector_data + download_index_weight (阻塞几秒)
        让后续 get_* 调用立即可用. 已 warmup 过则跳过.

        返回: {"warmed_up": bool, ...}; 未连接分支 {"not_connected": True, "reason"}
        (not_connected=可重试, disabled 保留给 import 级不可用语义).
        """
        if not self._try_connect():
            # not_connected=可重试 (MiniQMT 晚于 Web 启动是常态时序, R3-D7
            # 失败不熔断); disabled 保留给 import 级不可用, 勿误导运维排查
            return {"warmed_up": False, "not_connected": True, "reason": "xtquant 暂未连接, 可重试"}
        if self._warmed_up:
            return {"warmed_up": True, "cached": True}
        now_mono = time.monotonic()
        if now_mono < self._warmup_cooldown_until:
            remaining = self._warmup_cooldown_until - now_mono
            logger.warning("[universes_xt] warmup 冷却中（%.0fs），拒绝重复触发", remaining)
            return {
                "warmed_up": False,
                "cooldown": True,
                "reason": f"上一轮 warmup 失败/超时，冷却 {remaining:.0f}s（挂死线程叠加防护）",
            }
        if not _WARMUP_LOCK.acquire(blocking=False):
            logger.warning("[universes_xt] warmup 进行中, 拒绝并发触发")
            return {
                "warmed_up": False,
                "in_progress": True,
                "reason": "已有 warmup 在进行, 稍后重试",
            }
        execution_owns_slot = False
        try:
            # 拿到锁时进行中的一轮可能已完成（跨锁状态重读，bool() 防 mypy 属性窄化误判）
            if bool(self._warmed_up):
                return {"warmed_up": True, "cached": True}
            start = clock.perf_sec()
            try:
                xtdata = self._xtdata

                def _download_all() -> None:
                    # 两个下载共用一份请求等待预算 (逐个计预算会让总耗时翻倍,
                    # 顶破调用方的单测/请求预算).
                    if hasattr(xtdata, "download_sector_data"):
                        logger.info("[universes_xt] download_sector_data 中...")
                        xtdata.download_sector_data()
                    if hasattr(xtdata, "download_index_weight"):
                        logger.info("[universes_xt] download_index_weight 中...")
                        xtdata.download_index_weight()
                    # 请求超时不取消执行；实际成功后仍可复用结果。
                    self._warmed_up = True

                execution_owns_slot = True
                _run_with_hard_timeout(
                    _download_all,
                    _WARMUP_HARD_TIMEOUT_S,
                    what="xtdata warmup 下载",
                    on_finished=_WARMUP_LOCK.release,
                )
                dur = clock.perf_sec() - start
                logger.info(f"[universes_xt] warmup 完成 in {dur:.2f}s")
                return {"warmed_up": True, "duration_sec": round(dur, 3)}
            except Exception as e:
                logger.exception("[universes_xt] warmup 异常")
                # MKT-002: 失败/请求超时置冷却窗 —— daemon 线程可能仍在跑
                self._warmup_cooldown_until = time.monotonic() + _WARMUP_FAIL_COOLDOWN_S
                return {"warmed_up": False, "error": str(e)}
        finally:
            if not execution_owns_slot:
                _WARMUP_LOCK.release()

    # B-C (audit-miniqmt-blind-spots 2026-05-29): 回测 universe 数据质量 —
    # 指数/板块成分原样返回会含 ST / 风险警示股 / 退市滞后期标的, 下游 backtest
    # 拿到失真池, live 下单被柜台拒 / 全天封板. 这里对成分列表做 *保守* 过滤:
    # 只剔除能 *明确* 判定为 ST / 退市的标的; 取不到 detail (老 SDK 无该 API /
    # RPC 失败 / detail 空) 一律 fail-open 保留, 绝不误删正常股.
    def _filter_tradable(self, codes: list[str]) -> tuple[list[str], bool]:
        """剔除明确的 ST/*ST/退市标的; 取不到 detail 时静默保留 (fail-open).

        判定依据 (任一命中即剔除):
        - ``InstrumentName`` (中文名, 对齐 xtdata_snapshot._convert_detail) 含
          "ST" (大小写不敏感, 覆盖 ST/*ST) 或 "退" (退市/退市整理).
        - ``ExpireDate`` 为有效退市日 (> 0 的整数, xtdata 在市标的为 0).

        取不到 detail (xtdata 无 ``get_instrument_detail`` / 单条抛异常 / 返回非
        dict) → 视为未知, 保留该标的, 不因数据缺口误删正常股.
        """
        # BUG-XTD-310（XTD 一轮）: 超时 fail-open「剩余全保留」轮返回 timed_out
        # 标记（调用局部量, 非实例状态 —— 2026-08-28 审计修复: 实例级标志读写
        # 均在锁外, 并发下 T1 超时置位被 T2 重置后 T1 会把脏全集写入 TTL 缓存）。
        # 调用方据此跳过缓存（否则 ST 混在成分里最长 TTL 1h，SDK 恢复后仍脏）。
        timed_out = False
        xtdata = self._xtdata
        getter = getattr(xtdata, "get_instrument_detail", None)
        if getter is None or not callable(getter):
            return list(codes), False  # 老版本 SDK 无该 API → 全保留
        out: list[str] = []
        for i, code in enumerate(codes):
            try:
                # BUG-E2-402 (E 组二轮审计 2026-08-17): 换有界调用 —— 裸调同步
                # RPC 在 SDK 半死/断连半开连接下无限期阻塞请求线程 (#3391 的 F4
                # 有界修复只覆盖 instrument_provider, 未覆盖本文件; HS300 300 标/
                # 板块数千标逐标 RPC, 首个挂死调用即永久挂起 universe 解析)。
                from my_trader_pkg.market.instrument_provider import (
                    _DETAIL_RPC_TIMEOUT,
                    _get_instrument_detail_bounded,
                )

                detail = _get_instrument_detail_bounded(xtdata, code)
                if detail is _DETAIL_RPC_TIMEOUT:
                    # E2-402R (PR #3543 追审 2026-08-17): 首超时放弃本轮剩余 ——
                    # 只「保留+continue」仍逐标等 3s×N (HS300 15min / 千标级
                    # 小时级), 且每次超时泄漏一个卡死在 RPC 的 daemon 线程。
                    # 对齐同库 instrument_provider.enrich_names 的 F4 先例
                    # (首超时即放弃本轮, 下次解析重试); 剩余标的 (含当前)
                    # fail-open 全保留 —— ST 过滤是收紧项, 缺席不删正常股。
                    logger.warning(
                        f"[universes_xt] get_instrument_detail({code}) 超时, "
                        f"SDK 疑半死, 本轮剩余 {len(codes) - i} 标放弃 ST 过滤"
                        "(全保留), 下次解析重试"
                    )
                    timed_out = True
                    out.extend(codes[i:])
                    return out, timed_out
            except Exception as e:
                logger.debug(f"[universes_xt] get_instrument_detail({code}) 失败, 保留: {e}")
                out.append(code)
                continue
            if not isinstance(detail, dict) or not detail:
                out.append(code)  # detail 缺失 → fail-open 保留
                continue
            # 中文名: 对齐 xtdata_snapshot._convert_detail 的 key 候选.
            # .upper() 只影响 ASCII, 中文 "退" 不受影响, 故一个变量同时判 ST 与 退.
            name = str(detail.get("InstrumentName") or detail.get("name") or "").upper()
            if "ST" in name or "退" in name:
                continue  # ST / *ST / 退市整理
            expire = detail.get("ExpireDate")
            if isinstance(expire, (int, float)) and expire and int(expire) > 0:
                continue  # 已过退市日
            out.append(code)
        return out, timed_out

    def get_index_constituents(self, index_code: str) -> list[str] | None:
        """V2.13: 拿指数成分股 (HS300/ZZ500 等). 失败返回 None 让调用方回退 stub."""
        if not self._try_connect():
            return None
        # 缓存; MED-4 M-18: TTL 走 ConfigManager
        cached = self._cache_index.get(index_code)
        if cached and (time.time() - cached[0]) < self._get_cache_ttl():
            return list(cached[1])
        try:
            weight_dict = self._xtdata.get_index_weight(index_code)
            if not isinstance(weight_dict, dict) or not weight_dict:
                logger.warning(
                    f"[universes_xt] get_index_weight({index_code}) 返回空 — "
                    "请确认已 download_index_weight() warmup"
                )
                return None
            # B-C: 过滤 ST / 退市 (fail-open), 再缓存过滤后的结果
            syms, timed_out = self._filter_tradable(list(weight_dict.keys()))
            if timed_out:
                # BUG-XTD-310: 超时 fail-open 轮结果不入缓存（下次解析重试过滤）
                return list(syms)
            with self._lock:
                self._cache_index[index_code] = (time.time(), syms)
            return list(syms)
        except Exception as e:
            logger.warning(f"[universes_xt] get_index_weight({index_code}) 失败: {e}")
            return None

    def get_sector_constituents(self, sector_name: str) -> list[str] | None:
        """V2.13: 拿板块成分股 — 包括申万行业、概念、自定义板块.

        xtquant 的 sector 涵盖所有 miniqmt 客户端左侧板块面板. 概念股名称需要与
        客户端一致 (如 "新能源汽车" vs "新能源车").
        """
        if not self._try_connect():
            return None
        cached = self._cache_sector.get(sector_name)
        if cached and (time.time() - cached[0]) < self._get_cache_ttl():
            return list(cached[1])
        try:
            syms = self._xtdata.get_stock_list_in_sector(sector_name)
            if not isinstance(syms, list) or not syms:
                # 板块名可能不在 miniqmt 中
                return None
            # B-C: 过滤 ST / 退市 (fail-open), 再缓存过滤后的结果
            filtered, timed_out = self._filter_tradable([str(s) for s in syms])
            if timed_out:
                # BUG-XTD-310: 超时 fail-open 轮结果不入缓存（下次解析重试过滤）
                return list(filtered)
            with self._lock:
                self._cache_sector[sector_name] = (time.time(), filtered)
            return list(filtered)
        except Exception as e:
            logger.warning(f"[universes_xt] get_stock_list_in_sector({sector_name}) 失败: {e}")
            return None

    def list_sectors(self) -> list[str] | None:
        """V2.13: 列出 xtquant 客户端的全部板块名 (用于前端动态发现)."""
        if not self._try_connect():
            return None
        if (
            self._cache_sector_list
            and (time.time() - self._cache_sector_list[0]) < self._get_cache_ttl()
        ):
            return list(self._cache_sector_list[1])
        try:
            lst = self._xtdata.get_sector_list()
            if not isinstance(lst, list):
                return None
            with self._lock:
                self._cache_sector_list = (time.time(), list(lst))
            return list(lst)
        except Exception as e:
            logger.warning(f"[universes_xt] get_sector_list 失败: {e}")
            return None

    def resolve_predefined(self, uid: str) -> list[str] | None:
        """V2.13: predefined universe id → 调用 get_index_weight (若映射存在)."""
        index_code = _INDEX_CODE_MAP.get(uid.upper())
        if index_code is None:
            return None  # 无映射 (e.g. CB_ALL / ETF_ALL / A_STOCK_ALL) 让 stub 兜底
        return self.get_index_constituents(index_code)

    @property
    def is_available(self) -> bool:
        """L-12 (audit_miniqmt_findings.md): 非阻塞只读当前状态.

        旧实现调 ``_try_connect()`` —— 首次访问会阻塞数秒(connect 超时), Web
        Monitor 每次刷新页面 polling 该属性都被卡住. 现在仅读已知状态字段,
        不触发 import / connect. 真正按需 connect 走 ``get_index_constituents``
        / ``get_sector_constituents`` / ``warmup`` 等显式接口.
        """
        return self._connected and not self._disabled

    def is_available_blocking(self, port: int | None = None) -> bool:
        """L-12: 显式阻塞版本(老 API 行为). 调用方在确认可以阻塞时使用.

        BUG-E2-410 (E 组二轮审计 2026-08-17): 默认参数从 ``_CONNECT_PORT_DEFAULT``
        改为 ``None`` —— 函数定义期绑定 58610 会绕过 ``resolve_xtdata_port()``
        端口单源 (env 配置非默认端口时经此入口用错端口); None 由 ``_try_connect``
        内部走 ``_get_connect_port()`` 权威源。

        与 ``is_available`` 区别: 本方法会触发 ``_try_connect``(可能阻塞数秒
        到 connect 超时), 适合启动期 warmup / 离线脚本.
        """
        return self._try_connect(port=port) and not self._disabled


_provider_singleton: XTQuantUniverseProvider | None = None
_singleton_lock = threading.Lock()


def get_provider() -> XTQuantUniverseProvider:
    """V2.13: 获取 XTQuantUniverseProvider 单例."""
    global _provider_singleton
    if _provider_singleton is not None:
        return _provider_singleton
    with _singleton_lock:
        if _provider_singleton is None:
            _provider_singleton = XTQuantUniverseProvider()
    return _provider_singleton


__all__ = [
    "_INDEX_CODE_MAP",
    "XTQuantUniverseProvider",
    "get_provider",
]
