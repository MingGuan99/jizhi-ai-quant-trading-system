"""桌面引擎可交易范围：按股票池自动生成（2026-12-19 用户裁决）。

背景：桌面引擎原来只认手填的「启动标的」。但交易标的是股票池选出来的，事先不知道
具体买哪只；而 NT Sandbox 只在连接时把已登记合约装进撮合引擎、NT 单笔金额上限只在
启动时按标的建键（11-24 裁决：运行期补登记合约只供行情），所以「启动时未登记」＝
「当日不可交易」。解法不是提前猜标的，而是启动时登记一个足够宽的**可交易范围**。

范围 = 各泳道初筛 + 观察 + 核心池成员 ∪ 账户持仓提示 ∪ 手填补充标的（手填部分仍走
``--symbols`` 命令行，本模块只产出池与持仓部分）。产物经引擎既有 ``MT_UNIVERSE_FILE``
（``engine_config._merge_universe_file``，动能确认仿真引擎同款机制）并入启动标的。

口径：
- 进入范围只表示「可交易」，不是买入信号；池的质量闸、签署、部署审批与实盘门控
  仍由各自消费侧判定，本模块不读也不放宽。
- 读取三态：某个池读不到记 ``Unknown`` 并写进收据，不冒充空池；其余来源照常并入。
  全部来源都读不到时不产出范围文件，引擎只带手填标的启动（少放开方向）。
- 池成员读取只走 ``intel.pools_ui.load_members``（界面同一读面），不另建读面。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text
from my_trader_pkg.common.holdings_hint import (
    HOLDINGS_HINT_ENV,
    HOLDINGS_HINT_FILE,
    read_holdings_hint,
)
from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger("launcher.universe")

UNIVERSE_FILE = "tradable_universe.txt"
RECEIPT_FILE = "tradable_universe.json"

#: 纳入范围的池层（用户裁决：初筛 + 观察 + 核心）。池 id 取自 ``pools_ui_registry``。
DEFAULT_POOL_IDS: tuple[str, ...] = (
    "lt.primary",
    "lt.watch",
    "lt.core",
    "mt.scan",
    "mt.watch",
    "mt.core",
    "ms.scan",
    "ms.watch",
    "ms.core",
    "st.scan",
    "st.watch",
    "st.core",
    "bc.scan",
    "bc.watch",
    "bc.review",
)

#: 桌面引擎带范围启动时下发的逐标的单股订阅上限（xtdata_client 读取；官方建议 ≤50）。
PER_SYMBOL_SUB_MAX_ENV = "XTQUANT_PER_SYMBOL_SUB_MAX"
PER_SYMBOL_SUB_MAX = 50
#: 引擎 load_env_file 的第一个根（my_trader_pkg/）；与 engine_config._CUR 同值（有测试钉死）。
ENGINE_ENV_ROOT = Path(__file__).resolve().parent

#: 界面读面对「只支持当前快照的池」问历史日期时的预期标记（非读取失败）。
HISTORICAL_SNAPSHOT_UNAVAILABLE = "historical_snapshot_unavailable"

#: 读面 meta.read_status 中表示「读不到 / 内容非法」的取值（MISSING 可带沿用成员，不算）。
_UNREADABLE_STATUSES = frozenset({"INVALID", "UNREADABLE"})

#: 开盘前刷新窗口（北京时间）：范围变化只在此窗口内触发引擎重启，交易时段内绝不重启。
REFRESH_WINDOW = (_dt.time(8, 30), _dt.time(9, 5))

type PoolReader = Callable[[str, _dt.date], "list[str] | Unknown"]


@dataclass(frozen=True)
class UniverseResult:
    """一次范围生成的结果（纯数据）。"""

    symbols: tuple[str, ...]
    #: 各来源并入的标的数（来源名 → 只数；读不到的来源不在此表）。
    counts: Mapping[str, int] = field(default_factory=dict)
    #: 读不到的来源（来源名 → 原因）。
    unknown: Mapping[str, str] = field(default_factory=dict)
    #: 无法解析交易所而跳过的代码。
    skipped: tuple[str, ...] = ()

    @property
    def digest(self) -> str:
        return universe_digest(self.symbols)

    @property
    def all_unknown(self) -> bool:
        """没有任何来源读成功（区别于「读成功但都是空池」）。"""
        return not self.counts and bool(self.unknown)


def universe_digest(symbols: Sequence[str]) -> str:
    """范围内容摘要：与顺序无关，用于判断范围是否变化。"""
    joined = "\n".join(sorted(set(symbols)))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def build_universe(
    sources: Mapping[str, Sequence[str] | Unknown],
    *,
    to_instrument: Callable[[str], str | None],
) -> UniverseResult:
    """把各来源的代码并成去重保序的范围（纯函数）。

    ``sources`` 的迭代顺序即并入顺序；值为 ``Unknown`` 的来源记入 ``unknown``。
    ``to_instrument`` 把 6 位代码或带后缀代码归一成 ``代码.交易所``，解析不了返回 None。
    """
    symbols: list[str] = []
    seen: set[str] = set()
    counts: dict[str, int] = {}
    unknown: dict[str, str] = {}
    skipped: list[str] = []
    for name, codes in sources.items():
        if is_unknown(codes):
            unknown[name] = codes.reason or "读取失败"
            continue
        added = 0
        for code in codes:
            instrument = to_instrument(str(code))
            if instrument is None:
                skipped.append(str(code))
                continue
            if instrument in seen:
                continue
            seen.add(instrument)
            symbols.append(instrument)
            added += 1
        counts[name] = added
    return UniverseResult(tuple(symbols), counts, unknown, tuple(dict.fromkeys(skipped)))


def read_pool_codes(pool_id: str, day: _dt.date) -> list[str] | Unknown:
    """读一个池在 ``day`` 的成员代码；读取失败返回 ``Unknown``。

    走界面同一读面 ``pools_ui.load_members``。池的质量状态（降级、沿用上一份等）不在
    这里筛：范围只决定可交易，不代表信号。
    """
    try:
        from my_trader_pkg.intel import pools_ui
        from my_trader_pkg.intel.config import IntelConfig

        result = pools_ui.load_members(pool_id, day, cfg=IntelConfig.from_env())
    except Exception as exc:
        return Unknown(f"{pool_id}@{day:%Y%m%d} 读取失败: {exc!r}")
    rows = result.get("members") if isinstance(result, dict) else None
    if not isinstance(rows, list):
        return Unknown(f"{pool_id}@{day:%Y%m%d} 返回结构非法")
    # 界面读面把读取失败收进 meta.load_error、仍返回空 members；这里必须还原成 Unknown，
    # 否则坏文件会被当成空池（独立审计 I-3）。观察/核心池只有当前快照，问历史日期时的
    # historical_snapshot_unavailable 是预期形态：该日不适用，不算读失败。
    meta = result.get("meta")
    load_error = meta.get("load_error") if isinstance(meta, dict) else None
    if load_error == HISTORICAL_SNAPSHOT_UNAVAILABLE:
        return []
    if load_error:
        return Unknown(f"{pool_id}@{day:%Y%m%d} 读取失败: {load_error}")
    # 部分读面不写 load_error、只给 read_status（如周趋势全部不可读、投影不匹配）。
    read_status = meta.get("read_status") if isinstance(meta, dict) else None
    if read_status in _UNREADABLE_STATUSES:
        return Unknown(f"{pool_id}@{day:%Y%m%d} 读取状态 {read_status}")
    return [str(row["code"]) for row in rows if isinstance(row, dict) and row.get("code")]


def collect_pool_sources(
    days: Sequence[_dt.date],
    *,
    pool_ids: Sequence[str] = DEFAULT_POOL_IDS,
    reader: PoolReader = read_pool_codes,
) -> dict[str, list[str] | Unknown]:
    """逐池、逐日读取成员并按池合并。

    初筛池按业务日落盘：开盘前的「今天」还没有扫描产物，要并上一交易日的。观察池与
    核心池是当前视图，按今天读即可；多读一天无害（范围是并集）。某池只要有一天读
    成功就算读到；全部读不到才记 ``Unknown``（原因取最后一次）。
    """
    sources: dict[str, list[str] | Unknown] = {}
    for pool_id in pool_ids:
        merged: list[str] = []
        ok = False
        last_unknown: Unknown | None = None
        for day in days:
            codes = reader(pool_id, day)
            if is_unknown(codes):
                last_unknown = codes
                continue
            ok = True
            merged.extend(codes)
        if ok:
            sources[pool_id] = list(dict.fromkeys(merged))
        elif last_unknown is not None:
            sources[pool_id] = last_unknown
        else:
            sources[pool_id] = Unknown(f"{pool_id} 无可读日期")
    return sources


def write_universe(directory: Path, result: UniverseResult, *, generated_at: _dt.datetime) -> Path:
    """落盘范围文件（每行一个标的，引擎 ``MT_UNIVERSE_FILE`` 读）与收据；返回范围文件路径。"""
    universe_path = directory / UNIVERSE_FILE
    header = (
        f"# 可交易范围（自动生成，勿手改）generated_at={generated_at.isoformat()}"
        f" digest={result.digest}\n"
    )
    atomic_write_text(universe_path, header + "".join(f"{symbol}\n" for symbol in result.symbols))
    atomic_write_json(
        directory / RECEIPT_FILE,
        {
            "generated_at": generated_at.isoformat(),
            "digest": result.digest,
            "total": len(result.symbols),
            "counts": dict(result.counts),
            "unknown": dict(result.unknown),
            "skipped": list(result.skipped),
        },
    )
    return universe_path


def in_refresh_window(now_cn: _dt.datetime, *, is_trading_day: Callable[[_dt.date], bool]) -> bool:
    """当前是否处于开盘前刷新窗口（交易日 08:30–09:05，北京时间）。"""
    start, end = REFRESH_WINDOW
    return start <= now_cn.time() < end and is_trading_day(now_cn.date())


def state_directory() -> Path:
    """范围文件、收据与持仓提示的落点（STATE 根下，安装目录只读不可写）。"""
    from my_trader_pkg.common.runtime_paths import terminal_state_root

    return terminal_state_root() / "configs"


def compute_universe(
    *,
    now_cn: _dt.datetime,
    directory: Path | None = None,
    pool_sources: Callable[[Sequence[_dt.date]], dict[str, list[str] | Unknown]] | None = None,
    to_instrument: Callable[[str], str | None] | None = None,
    previous_trading_day: Callable[[_dt.date], _dt.date] | None = None,
) -> UniverseResult:
    """读各池与持仓提示，算出当前的可交易范围（只读，不落盘）。"""
    target = directory or state_directory()
    if to_instrument is None:
        from my_trader_pkg.intel.pool_universe_provider import code_to_instrument

        to_instrument = code_to_instrument
    if previous_trading_day is None:
        from my_trader_pkg.market.trading_session import previous_trading_day as _prev

        previous_trading_day = _prev
    today = now_cn.date()
    days = (today, previous_trading_day(today))
    sources: dict[str, Sequence[str] | Unknown] = dict((pool_sources or collect_pool_sources)(days))
    sources["holdings"] = read_holdings_hint(target / HOLDINGS_HINT_FILE)
    return build_universe(sources, to_instrument=to_instrument)


def prepare_universe(
    *,
    now_cn: _dt.datetime,
    directory: Path | None = None,
    pool_sources: Callable[[Sequence[_dt.date]], dict[str, list[str] | Unknown]] | None = None,
    to_instrument: Callable[[str], str | None] | None = None,
    previous_trading_day: Callable[[_dt.date], _dt.date] | None = None,
) -> tuple[Path | None, UniverseResult]:
    """生成并落盘可交易范围；返回（范围文件路径或 None，结果）。

    没有任何股票池读得到、也没有持仓提示时不落盘、返回 None：引擎只带手填标的启动
    （少放开方向），不拿上一份范围顶替，避免把陈旧范围当成今天的。
    """
    target = directory or state_directory()
    result = compute_universe(
        now_cn=now_cn,
        directory=target,
        pool_sources=pool_sources,
        to_instrument=to_instrument,
        previous_trading_day=previous_trading_day,
    )
    for name, reason in result.unknown.items():
        logger.warning("可交易范围：来源 %s 读不到（%s）", name, reason)
    pools_readable = any(name != "holdings" for name in result.counts)
    if not pools_readable and not result.symbols:
        logger.warning("可交易范围：没有可读的股票池且无持仓提示，本次不生成范围文件")
        return None, result
    path = write_universe(target, result, generated_at=now_cn)
    logger.info(
        "可交易范围已生成：%d 只（%s）",
        len(result.symbols),
        ", ".join(f"{name}={count}" for name, count in result.counts.items() if count),
    )
    return path, result


def _now_cn() -> _dt.datetime:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn()


def _is_trading_day(day: _dt.date) -> bool:
    """交易日判定（判不了按非交易日：宁可不刷新，也不因判定故障重启引擎）。"""
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    return bool(is_trading_day_strict(day))


def channel_env_value(key: str, *roots: Path, channel: str) -> tuple[str, Path] | None:
    """只读查 ``key`` 在引擎将加载的 .env 文件里的值（不写 os.environ）。

    选文件与解析复用 env_utils 的 ``channel_env_path_groups`` / ``parse_dotenv_file``
    （与 ``load_channel_env`` 同源）：先通道 overlay 后基础 .env，每组取第一个存在的文件，
    同键多行先写者胜。返回 ``(值, 来源文件)``；读取失败原样抛出，由调用方降级。
    """
    from my_trader_pkg.env_utils import channel_env_path_groups, parse_dotenv_file

    for group in channel_env_path_groups(roots, channel):
        found = next((p for p in group if p.exists()), None)
        if found is not None:
            for k, v in parse_dotenv_file(found):
                if k == key:
                    return v, found
    return None


def _per_symbol_cap_configured() -> bool:
    """单股订阅上限是否已被用户配置（宿主环境，或引擎将加载的 .env.xtquant / .env）。

    读文件失败按「未配置」处理并记 warning，绝不拦启动（回落到默认封顶更安全）。
    """
    from my_trader_pkg.env_utils import env_str_raw

    if env_str_raw(PER_SYMBOL_SUB_MAX_ENV).strip():
        return True
    if PER_SYMBOL_SUB_MAX_ENV in os.environ:
        # 宿主把键置成空串（pwsh 清变量的常见结果）：引擎 setdefault 不会再用文件值覆盖，
        # 这里必须下发默认值，否则子进程继承空串 → 读成 0 → 不封顶。
        return False
    hit = None
    try:
        # 与引擎 engine_config.load_env_file 同根（_CUR=my_trader_pkg/ 与其父目录 my_trader/）、同通道。
        hit = channel_env_value(
            PER_SYMBOL_SUB_MAX_ENV, ENGINE_ENV_ROOT, ENGINE_ENV_ROOT.parent, channel="xtquant"
        )
    except Exception:  # 增强面：配置文件读不了不得拦住引擎启动，hit 保持 None 即按未配置
        logger.warning("读取 .env.xtquant 判定单股订阅上限失败，按未配置处理", exc_info=True)
    return hit is not None and bool(hit[0].strip())


class UniverseManager:
    """启动器侧的范围管理：引擎每次启动前生成范围；开盘前发现新标的则请求重启。

    - :meth:`engine_env`：引擎每次启动（含自愈重启）前调用，生成范围并写进引擎环境的
      ``MT_UNIVERSE_FILE``。生成失败只告警，引擎照常启动（只带手填标的）。
    - :meth:`tick`：启动器主循环每拍调用。只在交易日开盘前窗口内、按间隔重算范围；
      **多出新标的**才请求一次计划内重启（范围只缩小不重启：已登记的合约多留一天
      无害，重启却要付出停机与重新对账的代价）。交易时段内永不触发。
    """

    def __init__(
        self,
        *,
        check_interval: _dt.timedelta = _dt.timedelta(minutes=5),
        max_restarts_per_day: int = 2,
        now_cn: Callable[[], _dt.datetime] = _now_cn,
        is_trading_day: Callable[[_dt.date], bool] = _is_trading_day,
        prepare: Callable[..., tuple[Path | None, UniverseResult]] = prepare_universe,
        compute: Callable[..., UniverseResult] = compute_universe,
        directory: Callable[[], Path] = state_directory,
    ) -> None:
        self._check_interval = check_interval
        self._max_restarts_per_day = max_restarts_per_day
        self._now_cn = now_cn
        self._is_trading_day = is_trading_day
        self._prepare = prepare
        self._compute = compute
        self._directory = directory
        #: 引擎本次启动带上的范围；None = 本次未启用自动范围（安全模式等），不做刷新。
        self._active: frozenset[str] | None = None
        self._last_check: _dt.datetime | None = None
        self._restart_day: _dt.date | None = None
        self._restarts_today = 0

    @property
    def active(self) -> frozenset[str] | None:
        return self._active

    def engine_env(self, qmt_env: Mapping[str, str], *, enabled: bool) -> dict[str, str]:
        """返回带 ``MT_UNIVERSE_FILE`` 的引擎环境（不改入参）。

        未启用或生成失败时显式置空串：宿主环境里残留的同名变量不得让引擎并入别的文件。
        """
        env = dict(qmt_env)
        path: Path | None = None
        active: frozenset[str] | None = None
        if enabled:
            active = frozenset()
            try:
                path, result = self._prepare(now_cn=self._now_cn())
                if path is not None:
                    active = frozenset(result.symbols)
            except Exception:  # 范围生成是增强面：任何异常都不得拦住引擎启动
                logger.warning("可交易范围生成失败，引擎本次只带手填标的启动", exc_info=True)
                path = None
        self._active = active
        env["MT_UNIVERSE_FILE"] = "" if path is None else str(path)
        # 范围有数百只：全推未开或失效回落逐标的通道时，单股订阅数须封顶（官方建议
        # ≤50），否则会对整个范围逐只 subscribe_quote 压垮 MiniQMT（独立审计 I-4）。
        # 宿主环境显式设了就尊重它（子进程环境由宿主环境与本字典合成，本字典优先）。
        # 引擎入口 load_env_file 对通道 overlay（.env.xtquant）与基础 .env 是 setdefault：
        # 这里若先下发默认值，用户写在文件里的值就永远不生效，所以文件里已配也不下发。
        if path is not None and not _per_symbol_cap_configured():
            env.setdefault(PER_SYMBOL_SUB_MAX_ENV, str(PER_SYMBOL_SUB_MAX))
        # 持仓提示只由桌面引擎写（仿真引擎不下发此变量即不写），安全模式也照常记录持仓。
        try:
            env[HOLDINGS_HINT_ENV] = str(self._directory() / HOLDINGS_HINT_FILE)
        except Exception:  # 增强面：STATE 根异常不得拦住引擎启动，只是本次不记持仓提示
            logger.warning("持仓提示路径解析失败，本次引擎不记录持仓提示", exc_info=True)
            env[HOLDINGS_HINT_ENV] = ""  # 置空串而非删键：宿主残留值不得借环境合成漏进引擎
        return env

    def still_in_window(self) -> bool:
        """执行前复核：重启到点时是否仍在开盘前窗口内（过窗即作废）。"""
        return in_refresh_window(self._now_cn(), is_trading_day=self._is_trading_day)

    def tick(self, request_restart: Callable[..., bool]) -> bool:
        """推进一拍；本拍请求了重启且被受理返回 True。

        ``request_restart(reason, still_valid=...)``：自愈监督器的计划内重启口；
        ``still_valid`` 让执行口在到点时复核仍在窗口内。
        """
        if self._active is None:
            return False
        now = self._now_cn()
        if not in_refresh_window(now, is_trading_day=self._is_trading_day):
            return False
        if self._last_check is not None and now - self._last_check < self._check_interval:
            return False
        self._last_check = now
        if self._restart_day != now.date():
            self._restart_day = now.date()
            self._restarts_today = 0
        if self._restarts_today >= self._max_restarts_per_day:
            return False
        added = frozenset(self._compute(now_cn=now).symbols) - self._active
        if not added:
            return False
        logger.warning(
            "可交易范围：开盘前发现 %d 只新标的（如 %s），请求重启引擎以登记",
            len(added),
            ", ".join(sorted(added)[:5]),
        )
        if not request_restart("tradable_universe_changed", still_valid=self.still_in_window):
            logger.warning("可交易范围：重启请求未被受理（引擎不在线或已有重启在途），下次检查再试")
            return False
        self._restarts_today += 1
        return True


#: 启动器进程内唯一实例（启动口与主循环共用同一份「本次启动带的范围」）。
UNIVERSE = UniverseManager()


def tick_universe_quietly(selfheal: object) -> None:
    """主循环每拍调用：范围检查的任何异常都不得掀翻启动器主循环。"""
    request = getattr(selfheal, "request_planned_restart", None)
    if not callable(request):
        return
    try:
        UNIVERSE.tick(request)
    except Exception:  # 范围刷新是增强面，异常只告警
        logger.warning("可交易范围开盘前检查异常（已吞，不影响主循环）", exc_info=True)
