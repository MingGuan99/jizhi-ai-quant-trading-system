"""PortfolioAccess 的多账户资金槽缓存原语 (R3-4 / D-26).

2026-09-19 拆分 (python_large_files 棘轮清偿): ``portfolio_access.py`` 超 1000
行, 本自洽方法簇独立成模块, ``PortfolioAccess`` 经 ``FundSlotMixin`` 继承保持
原 API 与行为不变 —— 既有 ``pa.get_fund_balance()`` / ``pa.set_fund_balance()``
/ ``pa.register_default_account()`` 等调用路径全部保持; ``_FundSlot`` /
``_DEFAULT_ACCOUNT_KEY`` 由 ``portfolio_access`` re-export, 既有
``from my_trader_pkg.position.portfolio_access import _FundSlot`` 不变。

**按此缝切的理由**: 本簇只操作 ``self._fund_slots`` 这**一份账户槽状态**
(写入路由 / 状态机读取 / 就绪判据), 是「槽状态机」; 而留在主模块的
``get_cash_balance`` / ``get_total_equity`` 是「风控口径的数值语义」
(available+frozen 换算 / 持仓市值合成), 两者关注点不同且调用方向单一
(口径层 → 槽层), 缝是现成的。

**日志器名沿用** ``my_trader_pkg.position.portfolio_access`` —— 本簇迁出前即由
该 logger 发声, 审计回归 (``test_audit_fund_invariants_*``) 与消费方按名过滤,
logger 名是观测契约面而非文件位置, 故**不改名**。
"""

from __future__ import annotations

import logging
import time
from typing import Any

logger = logging.getLogger("my_trader_pkg.position.portfolio_access")


# R3-4 (2026-06-23) 多账户隔离: 全局兜底槽键.
_DEFAULT_ACCOUNT_KEY = "default"


class _FundSlot:
    """R3-4 (2026-06-23): 多账户资金槽位.

    每账户一个 _FundSlot: 缓存该账户最新 HuaxinFundBalance 快照 + 本进程单调写入时间 + 同槽串台计数.
    """

    __slots__ = ("balance", "clobber_count", "ts")

    def __init__(self, balance: Any = None, ts: float = 0.0) -> None:
        self.balance = balance
        self.ts = ts
        self.clobber_count = 0


class FundSlotMixin:
    """多账户资金槽簇 —— ``PortfolioAccess`` 的 Mixin (R3-4 / D-26).

    依赖 ``PortfolioAccess.__init__`` 提供的实例属性 (此处仅声明类型供 mypy
    收窄, 无运行期副作用, 与 ``PositionSnapshotMixin`` 同款)。
    """

    _fund_lock: Any
    _default_account_lock: Any
    _fund_slots: dict[str, _FundSlot]
    _fund_balance: Any
    _fund_balance_ts: float
    _last_fund_account: str
    _default_account_id: str
    _fund_cache_ttl: float
    _fund_stale_warn_ts: dict[str, float]
    _fund_rejected_stale_count: int
    _fund_account_clobber_count: int
    _nav_cash_degraded_count: int
    _blind_read_warned: set[str]

    # ─── R3-4 (2026-06-23): 多账户资金槽 ────────────────────────────

    def register_default_account(self, account_id: str) -> None:
        """注册主账户, 空 account_id 的读/写自动解析到该账户槽."""
        _acct = str(account_id or "").strip()
        if not _acct:
            return
        with self._default_account_lock:
            if self._default_account_id == _acct:
                return
            old = self._default_account_id
            self._default_account_id = _acct
            logger.info("PortfolioAccess: 主账户已注册 (%s → %s)", old, _acct)

    def _resolve_account_id(self, account_id: str) -> str:
        """R3-4: 解析账户 ID 到槽键. 显式 > 主账户 > _DEFAULT_ACCOUNT_KEY."""
        _explicit = str(account_id or "").strip()
        if _explicit:
            return _explicit
        with self._default_account_lock:
            if self._default_account_id:
                return self._default_account_id
        return _DEFAULT_ACCOUNT_KEY

    def _warn_if_ambiguous_blind_read(self, requested_account_id: str, resolved_key: str) -> None:
        """R3-4F (2026-08-08 通道切换审计): 多真实账户槽并存时 account-盲读歧义告警.

        G1 三通道平级多 active 场景下, huaxin / xtquant 资金并发写各自账户槽;
        此时 ``account_id=""`` 的盲读经「主账户回落」取到的可能只是默认账户,
        而非调用方本意账户 → NAV / 可用资金静默串台. 本检测在该误配首次发生时
        打 WARNING (每 resolved 槽 once-only), 让其第一时间可见.

        设计要点:
        - 单账户 (当前生产形态) 回落无歧义, 不告警; 行为零变化.
        - **不 fail-close**: 盲读回落是现行合法契约, fail-close 强隔离属 G1
          实施项 (见 docs/audit-archive/batch-20260930/channel_switch_audit_fix_20260808.md §3), 不在本轮.
        - 热路径快退: ``len(_fund_slots) <= 1`` 时无歧义直接返回 (CPython GIL
          下 dict.len() 读安全; 0/1 槽必无歧义, 无需进锁精确判定).
        """
        if str(requested_account_id or "").strip():
            return  # 显式 account_id, 非盲读
        if len(self._fund_slots) <= 1:
            return  # 快路径: 0/1 槽 (含 default 槽) 不可能歧义
        with self._fund_lock:
            real_keys = sorted(k for k in self._fund_slots if k != _DEFAULT_ACCOUNT_KEY)
        if len(real_keys) <= 1:
            return  # default 槽 + 单真实账户槽, 语义仍唯一
        if resolved_key in self._blind_read_warned:
            return
        self._blind_read_warned.add(resolved_key)
        logger.warning(
            "[R3-4F] PortfolioAccess 检测到 %d 个真实账户资金槽并存 (%s), 但发生 "
            "account-盲读 (account_id 缺省 → 回落到槽 %r): 读到的可能非本意账户资金, "
            "存在 NAV 串台风险. G1 多通道平级/多账户场景下资金读路径必须显式传 account_id",
            len(real_keys),
            real_keys,
            resolved_key,
        )

    def set_fund_balance(self, balance: Any, account_id: str = "") -> bool:
        """由 NAVActor / xtquant _on_asset_safe 推送最新 HuaxinFundBalance, 写入对应账户槽.
        R3-4 迁移: 按 account_id 路由到独立 _FundSlot, 物理隔离多账户.
        返回 True 表示槽已接受该快照，False 表示拒收（空值/旧时间戳）。
        """
        if balance is None:
            return False
        _balance_account = str(getattr(balance, "account_id", "") or "").strip()
        with self._fund_lock:
            if account_id and str(account_id).strip():
                slot_key = str(account_id).strip()
            elif _balance_account:
                slot_key = _balance_account
            else:
                with self._default_account_lock:
                    slot_key = self._default_account_id or _DEFAULT_ACCOUNT_KEY
            existing = self._fund_slots.get(slot_key)
            now = time.monotonic()
            # DQ-XTA-1 (2026-08-19 资金口径权威化): 旧快照时序防护 ——
            # 历史 last-write-wins 无 timestamp 比对 (XTAS-009, 旧 10000 覆盖
            # 新 60000 实验实证)。秒/纳秒双态经 funds_caliber 归一后比较,
            # 仅同账户旧值拒收 (账户串台覆写是 R3-4 设计行为, 不在此拦)。
            if (
                existing is not None
                and existing.balance is not None
                and _balance_account
                and str(getattr(existing.balance, "account_id", "") or "").strip()
                == _balance_account
            ):
                from my_trader_pkg.adapters.common.funds_caliber import normalize_timestamp_ns

                new_ts_ns = normalize_timestamp_ns(getattr(balance, "timestamp", 0))
                prev_ts_ns = normalize_timestamp_ns(getattr(existing.balance, "timestamp", 0))
                if new_ts_ns > 0 and prev_ts_ns > 0 and new_ts_ns < prev_ts_ns:
                    self._fund_rejected_stale_count += 1
                    logger.warning(
                        "[DQ-XTA-1] 拒收旧资金快照: slot=%s new_ts_ns=%d < prev_ts_ns=%d "
                        "(乱序回调/跨进程重放, 拒绝覆盖新值; rejected=%d)",
                        slot_key,
                        new_ts_ns,
                        prev_ts_ns,
                        self._fund_rejected_stale_count,
                    )
                    return False
            if existing is not None and _balance_account and existing.balance is not None:
                prev = str(getattr(existing.balance, "account_id", "") or "").strip()
                if prev and prev != _balance_account:
                    existing.clobber_count += 1
                    self._fund_account_clobber_count += 1
                    logger.warning(
                        "[R3-4] PortfolioAccess 槽位 %s 被不同账户覆写 (%s→%s, clobber=%d)",
                        slot_key,
                        prev,
                        _balance_account,
                        existing.clobber_count,
                    )
                    existing.balance = balance
                    existing.ts = now
                    self._fund_balance = balance
                    self._fund_balance_ts = now
                    self._last_fund_account = slot_key
                    with self._default_account_lock:
                        if (
                            slot_key == self._default_account_id
                            and _DEFAULT_ACCOUNT_KEY in self._fund_slots
                        ):
                            del self._fund_slots[_DEFAULT_ACCOUNT_KEY]
                    return True
            self._fund_slots[slot_key] = _FundSlot(balance=balance, ts=now)
            self._fund_balance = balance
            self._fund_balance_ts = now
            self._last_fund_account = slot_key
            with self._default_account_lock:
                if (
                    slot_key == self._default_account_id
                    and _DEFAULT_ACCOUNT_KEY in self._fund_slots
                ):
                    del self._fund_slots[_DEFAULT_ACCOUNT_KEY]
            return True

    def get_cached_fund_balance(self, account_id: str = "") -> Any | None:
        """只读资金槽缓存，不触发 provider 惰性穿透（DQ-XTA-2，2026-08-19）.

        ``get_fund_balance`` 在 TTL 过期时会同步穿透柜台查询（xtquant 最坏
        3s 有界线程 join），引擎事件循环内（AccountState → Worker payload 桥
        接）调用会把循环冻住（XTAS-008b 同族）。本方法只读槽缓存，槽未写入
        时返回 None，由调用方回退 NT 显式字段。
        """
        slot_key = self._resolve_account_id(account_id)
        # J3-B4 F-9（2026-09-28）：DQ-XTA-2 只读口补 R3-4F 盲读歧义告警——
        # 与 _read_fund_slot / get_fund_balance 同口径（此前本方法独缺，
        # 多账户盲读串台时此路径静默）。
        self._warn_if_ambiguous_blind_read(account_id, slot_key)
        with self._fund_lock:
            slot = self._fund_slots.get(slot_key)
            if slot is not None and slot.balance is not None:
                return slot.balance
        return None

    def get_fund_balance(self, account_id: str = "") -> Any | None:
        """返回最新 HuaxinFundBalance 快照 (含 cache + 柜台 fallback).
        R3-4 迁移: 按 _resolve_account_id 解析到具体槽键.
        """
        now = time.monotonic()
        slot_key = self._resolve_account_id(account_id)
        # R3-4F: 多账户并存下的盲读歧义检测 (单账户快退零开销)
        self._warn_if_ambiguous_blind_read(account_id, slot_key)
        with self._fund_lock:
            slot = self._fund_slots.get(slot_key)
            if slot is not None and slot.balance is not None:
                if (now - slot.ts) < self._fund_cache_ttl:
                    return slot.balance
                cached = slot.balance
                cached_ts = slot.ts
            else:
                cached = None
                cached_ts = 0.0
        try:
            from my_trader_pkg.adapters.common.fund_query import get_fund_query_provider

            provider = get_fund_query_provider()
            if provider is not None and getattr(provider, "is_available", False):
                fresh = provider.query_fund_balance(account_id)
                # audit 2026-08-14（B 组预审 B-1 盲审二轮）：尊重 provider 契约
                # （"底层不可用返回 timestamp=0 默认对象，调用方按华鑫约定检查"）——
                # timestamp==0 的空快照不写槽、不返回，回退 cached，防止查询超时/
                # 失败把资金槽毒化为全零（FFG nav_ratio 检查对 0 值直接跳过的 fail-open）。
                if fresh is not None and getattr(fresh, "timestamp", 0) > 0:
                    # 穿透回写必须用读侧已解析的 slot_key，避免未注册主账户时
                    # 盲读走 default、写入却走 balance.account_id（TTL 永不命中）。
                    accepted = self.set_fund_balance(fresh, account_id=slot_key)
                    if accepted:
                        return fresh
                    with self._fund_lock:
                        slot = self._fund_slots.get(slot_key)
                        if slot is not None and slot.balance is not None:
                            return slot.balance
                    return fresh
        except Exception as e:
            logger.debug("PortfolioAccess.get_fund_balance: provider 调用失败: %s", e)
        if cached is not None:
            # BUG-XTA-102 (XTA round1 审计 2026-08-19): 回退 cached 无年龄上限 ——
            # 柜台长时间不可用时风控/EOD 持续用任意旧资金值且零告警。补年龄观测
            # （>10s 告警，60s/槽 节流），不改变回退语义本身（改语义须 DQ）。
            _age = now - cached_ts
            if _age > 10.0:
                _last_warn = self._fund_stale_warn_ts.get(slot_key, 0.0)
                if now - _last_warn >= 60.0:
                    self._fund_stale_warn_ts[slot_key] = now
                    logger.warning(
                        "[BUG-XTA-102] PortfolioAccess 资金槽回退陈旧缓存: slot=%s "
                        "age=%.0fs（provider 不可用/超时）— 消费方拿到的是旧资金值",
                        slot_key,
                        _age,
                    )
            return cached
        return None

    @property
    def is_fund_ready(self) -> bool:
        """资金缓存是否已被填充. R3-4: 任一槽有数据即就绪."""
        with self._fund_lock:
            if self._fund_balance is not None:
                return True
            return any(s.balance is not None for s in self._fund_slots.values())

    def _read_fund_slot(self, account_id: str = "") -> Any | None:
        """直读资金槽 (无 TTL 判断、无 provider 穿透、无回退) —— 热路径专用.

        DQ-XTA-4 (2026-08-19 用户裁决实施): 下单热路径 (FFG/NEG) 在事件循环
        协程内调用本读取, 半死 provider 下 get_fund_balance 的穿透同步 RPC
        (join 3s) 会冻住整个事件循环; 热路径只允许读槽内最后已知值 (陈旧容忍,
        新鲜度由心跳 5s 与成交后主动刷新 DQ-XTA-11 保证)。
        """
        slot_key = self._resolve_account_id(account_id)
        self._warn_if_ambiguous_blind_read(account_id, slot_key)
        with self._fund_lock:
            slot = self._fund_slots.get(slot_key)
            return slot.balance if slot is not None else None

    def note_nav_cash_degraded(self, source: str) -> None:
        """风险 guard 报告「NAV 口径现金读取降级」—— 统一留痕 + 计数（第三批 2026-09-18）。

        调用方（本仓 4 处消费点）在 ``is_fund_ready`` 为 False（资金缓存未填充）
        时调用本方法（进本计数），然后**保持**既有「不加 cash」的降级行为；
        ``get_cash_balance`` 抛异常的分支**不进本计数**（PA 整体不可用时拿不到
        本实例，消费方就地 warning 留痕 —— G2 EXEC-B 审计 2026-09-28 核实）。

        **为什么要显式留痕**：该降级此前是**两重静默**（未就绪静默跳过 + 异常
        ``pass`` / ``debug``），生产上无法知道某个 guard 的 NAV 口径是否已降级 ——
        与 G5b（today_buy 交叉校验吞异常）同族：**观测失效静默无声**。

        降级方向说明（**为什么这不是缺口而是有意设计**）：降级时 NAV 分母/分子
        **不含现金** ⇒ 分母偏小 ⇒ 敞口比偏大 ⇒ **更易拒单**（偏严方向），
        故不改变「宁停勿漏」的安全取向；本条只补观测面，**不动决策语义**。

        Parameters
        ----------
        source : str
            消费点标识（如 ``"sector_exposure_guard"``），用于区分是哪个 guard
            降级 —— 单看计数无法定位，必须带来源。
        """
        self._nav_cash_degraded_count += 1
        logger.warning(
            "NAV 口径现金读取降级(第 %d 次, 来源=%s): PA 未就绪或取值异常 ⇒ "
            "该 guard 的 NAV 分母/分子**不含现金**（既有降级语义, 偏严方向）; "
            "请核查资金缓存是否已填充 / PA 是否可用",
            self._nav_cash_degraded_count,
            source,
        )
