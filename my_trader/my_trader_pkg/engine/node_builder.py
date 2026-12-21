"""TradingNode 构建器.

从 run_engine_with_node.py 拆出的模块，负责：
- Data/Exec 客户端配置构建
- 多账户配置解析
- 策略配置加载
- 风控配置构建（集中化 RiskEngine 配置）
- TradingNode 构建
"""

from __future__ import annotations

import importlib.util
import logging
import sys
from decimal import Decimal
from collections.abc import Mapping
from typing import Any

from my_trader_pkg.env_utils import (
    DEFAULT_XTQUANT_ACCOUNT_ID,
    env_bool,
    env_float,
    env_int,
    env_str,
    xtquant_trader_enabled,
)
from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
from my_trader_pkg.common.quote_utils import is_non_negative_finite
from my_trader_pkg.risk.hx_risk_engine_config import (
    build_risk_engine_config,
)

logger = logging.getLogger(__name__)


def _xtquant_backend(cfg: Any | None = None) -> str:
    """读取 canonical backend；BigQMT 路径不通过环境变量隐式回落。"""
    if cfg is None:
        from my_trader_pkg.configs import get_config

        cfg = get_config()
    backend = cfg.get_str("xtquant.backend", "direct").strip().lower()
    if backend not in {"direct", "bigqmt_rpc"}:
        raise RuntimeError(f"不支持的 xtquant.backend={backend!r}；必须为 direct 或 bigqmt_rpc")
    return backend


def _bigqmt_backend_selected(cfg: Any | None = None) -> bool:
    """判断 canonical backend 是否为 BigQMT RPC。

    BigQMT-only 是完整单通道发行模式；不能要求操作者再设置旧的
    ``XTQUANT_ONLY`` 开关，否则配置选择与装配选择会形成两个真相源。
    该 helper 只读 ConfigManager 快照，配置异常时返回 False，由正式构造路径
    再抛出具体配置错误。
    """
    selected = False
    try:
        selected = _xtquant_backend(cfg) == "bigqmt_rpc"
    except Exception:
        selected = False
    return selected


def _bigqmt_config_kwargs(cfg: Any) -> dict[str, Any]:
    """把 canonical BigQMT 执行字段转换为正式 XTQUANT 执行配置的 kwargs。"""
    violations = cfg.validate_backend_config(require_fields=True)
    if violations:
        raise RuntimeError("BigQMT 配置不完整或与 direct 冲突: " + "; ".join(violations))

    def _csv(value: str) -> tuple[str, ...]:
        return tuple(item.strip() for item in str(value).split(",") if item.strip())

    def _float_csv(value: str) -> tuple[float, ...]:
        result: list[float] = []
        for item in _csv(value):
            try:
                parsed = float(item)
            except (TypeError, ValueError) as exc:
                raise RuntimeError(
                    f"xtquant.bigqmt.reconnect_backoff_sec 含非法值 {item!r}"
                ) from exc
            if not is_non_negative_finite(parsed) or parsed <= 0:
                raise RuntimeError("xtquant.bigqmt.reconnect_backoff_sec 只允许有限正数")
            result.append(parsed)
        if not result:
            raise RuntimeError("xtquant.bigqmt.reconnect_backoff_sec 不能为空")
        return tuple(result)

    return {
        "backend": "bigqmt_rpc",
        "data_profile": cfg.get_str("xtquant.data_profile", ""),
        "execution_profile": cfg.get_str("xtquant.execution_profile", "bigqmt_rpc"),
        "bridge_id": cfg.get_str("xtquant.bigqmt.bridge_id"),
        "account_id": cfg.get_str("xtquant.bigqmt.account_id"),
        "client_id": cfg.get_str("xtquant.bigqmt.client_id"),
        "redis_host": cfg.get_str("xtquant.bigqmt.redis_host", "127.0.0.1"),
        "redis_port": cfg.get_int("xtquant.bigqmt.redis_port", 6379),
        "redis_db": cfg.get_int("xtquant.bigqmt.redis_db", 0),
        "redis_namespace": cfg.get_str("xtquant.bigqmt.redis_namespace", "bigqmt"),
        "cursor_dir": cfg.get_str("xtquant.bigqmt.cursor_dir", "state/bigqmt-only/cursors"),
        "redis_password_ref": cfg.get_str("xtquant.bigqmt.redis_password_ref", ""),
        "history_mode": cfg.get_str("xtquant.bigqmt.history_mode", "disabled"),
        "execution_heartbeat_sec": cfg.get_float("xtquant.bigqmt.execution_heartbeat_sec", 1.0),
        "execution_rpc_timeout_sec": cfg.get_float("xtquant.bigqmt.execution_rpc_timeout_sec", 3.0),
        "recovery_timeout_sec": cfg.get_float("xtquant.bigqmt.recovery_timeout_sec", 15.0),
        "reconnect_backoff_sec": _float_csv(
            cfg.get_str("xtquant.bigqmt.reconnect_backoff_sec", "0.5,1,2,5,10,30")
        ),
        "required_capabilities": _csv(cfg.get_str("xtquant.bigqmt.required_capabilities", "")),
    }


def _build_xtquant_data_config(*, routing: Any = None) -> Any:
    """构建 MiniQMT/xtdata 主行情客户端配置。

    普通 profile 由 ``XTQUANT_DATA_ENABLED=1`` 显式启用；BigQMT 实盘执行
    profile 自动装配同一条 MiniQMT 行情链，避免全局执行 backend 把行情
    错接到 BigQMT DataPort。

    level1 全推（``XTQUANT_WHOLE_MARKET=1``，默认关闭）会在 connect 后立即
    ``xtdata.subscribe_whole_quote(markets)``，覆盖 SH+SZ 全市场标的，免除
    用户手动加自选. 下游按需订阅，开启全推可改善首次订阅延迟.

    M-22 (2026-05-28): ``whole_markets`` 读 ConfigManager 单源 (schema 默认
    ``SH,SZ,BJ``), 消除 start_web.py setdefault 与本函数 env_str 默认 ``SH,SZ``
    的双入口分裂.

    M-23 (2026-05-28): ``connect_timeout_sec`` / ``snapshot_interval_s`` 走
    ConfigManager 读 (XTQUANT_CONNECT_TIMEOUT_SEC / XTQUANT_SNAPSHOT_INTERVAL_S),
    替代 XtQuantDataClientConfig dataclass 硬编码默认.
    """
    from my_trader_pkg.configs import get_config

    cfg = get_config()
    backend = _xtquant_backend(cfg)
    execution_profile = cfg.get_str("xtquant.execution_profile", "").strip().lower()
    if execution_profile in {"bigqmt", "bigqmt_rpc"}:
        effective_execution_profile = "bigqmt_rpc"
    else:
        effective_execution_profile = backend
    data_profile = cfg.get_str("xtquant.data_profile", "").strip().lower()
    canonical_data_profile = {
        "miniquote_xtdata": "miniquote_xtdata",
        "miniquote_xtdata_realtime": "miniquote_xtdata",
        "miniqmt_xtdata": "miniquote_xtdata",
    }.get(data_profile)
    if effective_execution_profile == "bigqmt_rpc" and canonical_data_profile is None:
        raise RuntimeError(
            "BigQMT execution profile 必须显式配置 MiniQMT data_profile；"
            "禁止将 bigqmt_rpc 隐式用作行情源"
        )
    if canonical_data_profile is None and data_profile in {"bigqmt_rpc", "bigqmt"}:
        raise RuntimeError("xtquant.data_profile 禁止使用 bigqmt_rpc；请显式选择 miniquote_xtdata")
    if effective_execution_profile == "bigqmt_rpc" and canonical_data_profile == "miniquote_xtdata":
        logger.info("BigQMT 执行 + MiniQMT xtdata 行情双域配置已启用")

    if (
        not env_bool("XTQUANT_DATA_ENABLED")
        and canonical_data_profile != "miniquote_xtdata"
        and effective_execution_profile != "bigqmt_rpc"
    ):
        return None
    from my_trader_pkg.adapters.xtquant.factories import XtQuantDataClientConfig

    conn_mode = env_str("XTQUANT_CONN_MODE", "local")
    token = env_str("XTQUANT_TOKEN")
    # R3-D9 (audit round4): 端口唯一权威源 resolve_xtdata_port (D-8 宣言:
    # port.py 是唯一合法读取点), 不再直读 env; hub 内重解析兜底, 行为等价.
    from my_trader_pkg.adapters.xtquant.port import resolve_xtdata_port

    port = resolve_xtdata_port()
    subscribe_mode = env_str("XTQUANT_SUBSCRIBE_MODE", "callback")
    # 默认 0：全推默认关闭，下游按需订阅；显式 ``XTQUANT_WHOLE_MARKET=1`` 可开.
    whole_market_enabled = env_bool("XTQUANT_WHOLE_MARKET", default=False)
    # 全市场单源守卫（QMT行情面根治 SPEC §3.4）：subscribe_whole_quote(markets)（全市场，
    # 非池码表）仅主引擎进程允许。MC 五户订池码表也走 XTQUANT_WHOLE_MARKET=1（+ POOL_ONLY=1），
    # 故按「全市场 vs 池码表」区分，不能按 whole_market 开关一刀切（否则误杀五户）。
    if (
        whole_market_enabled
        and not env_bool("XTQUANT_WHOLE_POOL_ONLY", default=False)
        and env_str("MT_STRATEGY_MC_SERIES")
    ):
        raise RuntimeError(
            "MC 户禁止全市场订阅：XTQUANT_WHOLE_MARKET=1 仅主引擎进程允许；"
            "MC 户须 XTQUANT_WHOLE_POOL_ONLY=1（池码表）"
        )
    # 2026-08-31 全推超载治理: 全推白名单过滤 (订阅 ∪ 注册标的), 默认开;
    # XTQUANT_WHOLE_FILTER=0 关闭过滤回旧行为 (全市场 tick 全量转换).
    whole_filter_enabled = env_bool("XTQUANT_WHOLE_FILTER", default=True)
    # D-2′ (2026-09-05) 深度模式接口预留: L2/AUTO 告警回落 L1 (权限未开)
    depth_mode = env_str("XTQUANT_DEPTH_MODE", "L1")
    # M-22 单源: ConfigManager 优先读 env XTQUANT_WHOLE_MARKETS, 没设落到
    # schema 默认 "SH,SZ,BJ". start_web.py 不再 setdefault, 双入口已收敛.
    whole_markets_raw = cfg.get_str("xtquant.whole_markets", "SH,SZ,BJ")
    whole_markets = tuple(m.strip().upper() for m in whole_markets_raw.split(",") if m.strip()) or (
        "SH",
        "SZ",
        "BJ",
    )
    # M-23: 显式传 dataclass, env 通过 schema 生效.
    connect_timeout_sec = cfg.get_float("xtquant.connect_timeout_sec", 30.0)
    snapshot_interval_s = cfg.get_float("xtquant.snapshot_interval_s", 3.0)

    logger.info(
        "xtquant 行情适配器已启用 (mode=%s, whole_market=%s, markets=%s, "
        "connect_timeout=%.1fs, snapshot_interval=%.1fs)",
        conn_mode,
        whole_market_enabled,
        list(whole_markets),
        connect_timeout_sec,
        snapshot_interval_s,
    )
    return XtQuantDataClientConfig(
        # 行情域固定走 MiniQMT/xtdata；执行 backend 不得透传为行情 backend。
        routing=routing,
        backend="direct",
        data_profile=canonical_data_profile or data_profile,
        conn_mode=conn_mode,
        token=token,
        port=port,
        subscribe_mode=subscribe_mode,
        whole_market_enabled=whole_market_enabled,
        whole_markets=whole_markets,
        whole_filter_enabled=whole_filter_enabled,
        depth_mode=depth_mode,
        connect_timeout_sec=connect_timeout_sec,
        snapshot_interval_s=snapshot_interval_s,
    )


def _build_xtquant_exec_config() -> Any:
    """构建 xtquant 交易客户端配置 (feature flag: XTQUANT_TRADER_ENABLED=1).

    MED-3 code-review round 2 (2026-05-28): XTQUANT_EXEC_ENABLED 作为
    XTQUANT_TRADER_ENABLED 的别名也接通 — 任一为真都启用 exec adapter.
    避免 schema 注册"别名"但代码不读的死 env, 跟 M-14 删 oms_type/account_type
    死字段精神一致.

    L-14 接通方式: 走 ``env_bool_with_alias`` helper, 旧名 ``XTQUANT_EXEC_ENABLED``
    生效时打一次 deprecation warning, 提示用户迁移到规范名.
    """
    from my_trader_pkg.configs import get_config

    cfg = get_config()
    backend = _xtquant_backend(cfg)
    execution_profile = cfg.get_str("xtquant.execution_profile", "").strip().lower()
    if not execution_profile:
        execution_profile = backend
    if execution_profile in {"bigqmt", "bigqmt_rpc"}:
        execution_profile = "bigqmt_rpc"
    if execution_profile == "bigqmt_rpc":
        from my_trader_pkg.adapters.xtquant.factories import XtQuantExecClientConfig

        kwargs = _bigqmt_config_kwargs(cfg)
        logger.info(
            "BigQMT RPC 交易适配器已启用 (bridge=%s, account=%s, client=%s)",
            kwargs["bridge_id"],
            kwargs["account_id"],
            kwargs["client_id"],
        )
        return XtQuantExecClientConfig(**kwargs)

    if not xtquant_trader_enabled():
        return None
    from my_trader_pkg.adapters.xtquant.factories import XtQuantExecClientConfig

    userdata_dir = env_str("XTQUANT_USERDATA_DIR")
    # B-01/B-03 修复 (xtquant 通道审计 2026-06-18): 默认值与 run_hft_engine 对齐为
    # DEFAULT_XTQUANT_ACCOUNT_ID (单源, env_utils, 装配审计 #5)。旧实现默认空串 →
    # xttrader_client._connect 检查 `if self._account_id:` 为 False → 不注入 NT
    # AccountId → dry-run 模式 → 用户以为启用但所有单被 Gate 1 拒; 且 guard
    # 注入键="XTQUANT-DEFAULT" 与 exec client 的 _account_id="" 不匹配 →
    # R3-4 串台检测失效.
    account_id = env_str("XTQUANT_ACCOUNT_ID", DEFAULT_XTQUANT_ACCOUNT_ID)

    logger.info(
        "xtquant 交易适配器已启用 (account=%s)",
        account_id,
    )
    connect_timeout_sec = cfg.get_float("xtquant.connect_timeout_sec", 30.0)
    return XtQuantExecClientConfig(
        execution_profile=execution_profile,
        data_profile=cfg.get_str("xtquant.data_profile", ""),
        userdata_dir=userdata_dir,
        account_id=account_id,
        venue="XTQUANT",
        connect_timeout_sec=connect_timeout_sec,
    )


def _build_ctp_data_config() -> Any:
    """构建 CTP 行情客户端配置 (feature flag: CTP_DATA_ENABLED=1).

    与 xtquant/huaxin 平行的可选附加通道:未设 CTP_DATA_ENABLED 即返回 None,
    对纯 A 股节点零影响。延迟 import 保持 node_builder 顶层无 openctp/nautilus 依赖。
    """
    if not env_bool("CTP_DATA_ENABLED"):
        return None
    if not _ctp_factories_importable():
        logger.warning(
            "CTP_DATA_ENABLED=1 但 adapters.ctp 不可导入（发行包已裁），跳过 CTP 行情装配"
        )
        return None
    from my_trader_pkg.adapters.ctp.factories import CtpDataClientConfig

    md_front = env_str("CTP_MD_FRONT")
    if not md_front:
        raise RuntimeError("CTP_DATA_ENABLED=1 但缺 CTP_MD_FRONT(行情前置地址)")
    logger.info(
        "CTP 行情适配器已启用 (md_front=%s, broker=%s, user=%s)",
        md_front,
        env_str("CTP_BROKER_ID"),
        env_str("CTP_USER_ID"),
    )
    return CtpDataClientConfig(
        md_front=md_front,
        broker_id=env_str("CTP_BROKER_ID"),
        user_id=env_str("CTP_USER_ID"),
        password=env_str("CTP_PASSWORD"),
        flow_path=env_str("CTP_FLOW_PATH"),
    )


def _build_ctp_exec_config() -> Any:
    """构建 CTP 交易客户端配置 (feature flag: CTP_TRADER_ENABLED=1).

    凭证全走 env(不走华鑫 accounts_with_creds 多账户机制);通道启用门控
    (CTP_TRADER_ENABLED)与资金门控(CTP_ALLOW_LIVE_TRADING 严格==1)正交。
    """
    if not env_bool("CTP_TRADER_ENABLED"):
        return None
    if not _ctp_factories_importable():
        logger.warning(
            "CTP_TRADER_ENABLED=1 但 adapters.ctp 不可导入（发行包已裁），跳过 CTP 交易装配"
        )
        return None
    from my_trader_pkg.adapters.ctp.factories import CtpExecClientConfig

    trader_front = env_str("CTP_TRADER_FRONT")
    if not trader_front:
        raise RuntimeError("CTP_TRADER_ENABLED=1 但缺 CTP_TRADER_FRONT(交易前置地址)")
    logger.info(
        "CTP 交易适配器已启用 (trader_front=%s, broker=%s, user=%s)",
        trader_front,
        env_str("CTP_BROKER_ID"),
        env_str("CTP_USER_ID"),
    )
    return CtpExecClientConfig(
        trader_front=trader_front,
        broker_id=env_str("CTP_BROKER_ID"),
        user_id=env_str("CTP_USER_ID"),
        password=env_str("CTP_PASSWORD"),
        investor_id=env_str("CTP_INVESTOR_ID"),
        app_id=env_str("CTP_APP_ID"),
        auth_code=env_str("CTP_AUTH_CODE"),
        flow_path=env_str("CTP_FLOW_PATH"),
        # 补-1:私有/公有流续传模式(env CTP_SUBSCRIBE_RESUME_MODE,默认 1=CTP_TERT_RESUME)。
        # 私有流是交易通道概念,故从 exec config 透传到 CtpTraderConnection(去死配置:
        # 原挂在 data config 但 CtpLiveDataClientFactory.create 从不读 → 永不生效)。
        subscribe_resume_mode=env_int("CTP_SUBSCRIBE_RESUME_MODE", 1),
        # 审计 G1:下单频率限流(默认 0=关闭,零行为变更)。按经纪商报单频率限制配速,
        # 防 ReqOrderInsert 高频/并发连发触发流控被拒/断线。burst 默认 0→令牌桶按
        # max(ceil(rate),4) 给容量(容纳多腿单)。
        order_throttle_per_sec=env_float("CTP_ORDER_THROTTLE_PER_SEC", 0.0),
        order_throttle_burst=env_int("CTP_ORDER_THROTTLE_BURST", 0),
        # 审计 G2:连接降级拒新单阈值(秒,默认 0=关闭)。前置断开超此秒数未恢复 → 拒新单
        # 兜底(SDK 持续重连失败时,结算闸门仍按 trading_day 放行,据此 fail-closed)。
        degraded_after_sec=env_float("CTP_RECONNECT_DEGRADED_AFTER_SEC", 0.0),
    )


def _xtquant_only_mode() -> bool:
    """XTQUANT_ONLY=1 时跳过整支华鑫栈（含 Rust .pyd / HuaxinExecClientConfig /
    HuaxinDataClientConfig），仅留 xtquant 纯 Python 通道.

    用途：迅投 QMT 独立部署场景下，省掉 huaxin_adapter Rust 编译（~300MB）
    且不导入 adapters.huaxin.factories（含 nautilus_trader live config 重模块）.
    """
    return env_bool("XTQUANT_ONLY") or _bigqmt_backend_selected()


def _ctp_factories_importable() -> bool:
    """发行包整删 ``adapters/ctp`` 后 factories 不可解析。

    #3999 后真实模块键是 ``my_trader_pkg.adapters.ctp.factories``；
    裸名仅作旧 ``sys.path`` 插入路径的纵深防御，禁止只认裸名（会 fail-open）。
    """
    name = "my_trader_pkg.adapters.ctp.factories"
    cached = sys.modules.get(name)
    if cached is not None:
        return True
    if name in sys.modules:
        return False
    spec: Any = None
    probe_failed = False
    try:
        spec = importlib.util.find_spec(name)
    except (ModuleNotFoundError, ValueError):
        logger.debug("CTP factories 可导入性探测失败（%s），按不可用降级", name, exc_info=True)
        probe_failed = True
    if probe_failed:
        return False
    return spec is not None


def _huaxin_factories_importable() -> bool:
    """发行包整删 ``adapters/huaxin`` 后 factories 不可解析。

    测试常把假模块注入 ``sys.modules``（``__spec__ is None``），
    ``find_spec`` 会 ``ValueError`` —— 已注入且非 None 视为可导入。
    """
    cached = sys.modules.get("my_trader_pkg.adapters.huaxin.factories")
    if cached is not None:
        return True
    if "my_trader_pkg.adapters.huaxin.factories" in sys.modules:
        return False
    spec: Any = None
    probe_failed = False
    try:
        spec = importlib.util.find_spec("my_trader_pkg.adapters.huaxin.factories")
    except (ModuleNotFoundError, ValueError):
        logger.debug("华鑫 factories 可导入性探测失败，按不可用降级", exc_info=True)
        probe_failed = True
    if probe_failed:
        return False
    return spec is not None


def build_data_clients_config() -> dict:
    if _xtquant_only_mode():
        return _build_data_clients_config_xtquant_only()
    if not _huaxin_factories_importable():
        logger.info("adapters.huaxin 不可用：按无华鑫栈装配行情客户端（单通道发行包）")
        return _build_data_clients_config_without_huaxin_package()

    from my_trader_pkg.adapters.huaxin.factories import HuaxinDataClientConfig

    lev2_candidates = (
        "HUAXIN_MD_FRONT",
        "HUAXIN_SHANGHAI_L2_FRONT",
        "HUAXIN_SHENZHEN_L2_FRONT",
    )
    front = ""
    front_source = ""
    for k in lev2_candidates:
        v = env_str(k)
        if v:
            front = v
            front_source = k
            break

    xt_fallback = env_bool("XTQUANT_DATA_ENABLED")
    ctp_fallback = env_bool("CTP_DATA_ENABLED")

    if not front:
        l1_set = [
            k
            for k in ("HUAXIN_24A_MD_FRONT", "HUAXIN_24B_MD_FRONT", "HUAXIN_SIM_MD_FRONT")
            if env_str(k)
        ]
        if l1_set and env_bool("HUAXIN_ALLOW_L1_FRONT"):
            front = env_str(l1_set[0])
            front_source = l1_set[0]
            logger.warning(
                "\u26a0\ufe0f HUAXIN_ALLOW_L1_FRONT=1：使用 Level1 前置 %s=%s."
                "lev2 SDK 在 L1 端口订阅会失败（-3）+ 登录可能卡死."
                "策略只应通过合成行情或 fake-quotes 驱动.",
                front_source,
                front,
            )
        elif l1_set:
            # XTQUANT 通道已启用 → L1 前置存在但不会被使用，仅降级警告.
            if xt_fallback:
                logger.warning(
                    "\u26a0\ufe0f 检测到 Level1 前置变量 %s，但已启用 XTQUANT "
                    "行情通道，跳过这些变量.若需华鑫行情，请设置 "
                    "HUAXIN_SHANGHAI_L2_FRONT / HUAXIN_SHENZHEN_L2_FRONT.",
                    l1_set,
                )
            else:
                raise RuntimeError(
                    f"检测到 Level1 前置变量 {l1_set} 已设，但 lev2 SDK 接 Level1 "
                    "前置会让 OnRspUserLogin 永不返回 + subscribe 全 -3。"
                    # O-NB-05 裁决（2026-09-17）：**不放宽**该 fail-closed 检查 ——
                    # CTP 与华鑫是并存通道（见本函数下方同时构造两支），
                    # CTP_DATA_ENABLED=1 不蕴含「本意不是华鑫行情」，以其作豁免证据
                    # 会把误配置变成「静默缺行情」（背离全仓对「声明启用却缺席」
                    # 一律 fail-closed 的口径）。故仅重排文案，把最常用出路提前。
                    "首选出路：删除这些 Level1 变量（纯 XTQUANT / 纯 CTP / 期货-only "
                    "部署均应清理；单通道发行版可用 XTQUANT_ONLY=1 完全跳过华鑫栈）。"
                    "若确实要用华鑫行情，请设置 HUAXIN_SHANGHAI_L2_FRONT 或 "
                    "HUAXIN_SHENZHEN_L2_FRONT（端口 16900/6900），或显式 "
                    "HUAXIN_MD_FRONT=<lev2 地址>。"
                    "若仅使用 CTP 期货行情通道（CTP_DATA_ENABLED=1），删除这些 "
                    "Level1 变量即可。"
                    "HUAXIN_ALLOW_L1_FRONT=1 仅测试/应急可用：它会把 L1 地址直接喂给 "
                    "lev2 客户端，登录可能卡死、订阅全 -3。"
                )
        elif not xt_fallback and not ctp_fallback:
            raise RuntimeError(
                "缺少华鑫行情前置机地址：HUAXIN_MD_FRONT 或 HUAXIN_*_L2_FRONT 必须设置."
                "若仅使用 XTQUANT 行情通道，请设置 XTQUANT_DATA_ENABLED=1"
                "（或 XTQUANT_ONLY=1 完全跳过华鑫栈）;"
                "若仅使用 CTP 期货行情通道，请设置 CTP_DATA_ENABLED=1."
            )

    result: dict[str, Any] = {}
    if front:
        logger.info(f"行情前置 ← {front_source}")
        result["HUAXIN"] = HuaxinDataClientConfig(front_address=front, venue="HUAXIN")
    else:
        logger.info("XTQUANT-only 行情模式：跳过华鑫行情前置配置")

    xt_cfg = _build_xtquant_data_config()
    if xt_cfg is not None:
        result["XTQUANT"] = xt_cfg

    ctp_cfg = _build_ctp_data_config()
    if ctp_cfg is not None:
        result["CTP"] = ctp_cfg

    if not result:
        raise RuntimeError(
            "未配置任何行情通道：请至少设置 HUAXIN_MD_FRONT 或 XTQUANT_DATA_ENABLED=1 或 CTP_DATA_ENABLED=1"
        )

    return result


def _build_data_clients_config_xtquant_only() -> dict:
    """XTQUANT_ONLY=1 专用：跳过 HuaxinDataClientConfig import 与所有华鑫前置校验.

    xtquant 行情照常装配；CTP 行情与正常路径一致并行保留 —— 否则
    XTQUANT_ONLY + CTP_DATA_ENABLED 组合会出现「有 CTP 交易无 CTP 行情」的
    单腿装配（ENG-207, 引擎入口第二轮盲核）。两通道都未启用时 RuntimeError.
    """
    from nautilus_trader.live import RoutingConfig

    from my_trader_pkg.execution.venue_router import A_SHARE_VENUES

    logger.info("XTQUANT_ONLY=1：跳过华鑫行情前置校验与 HuaxinDataClientConfig 构造")
    result: dict[str, Any] = {}
    # 合成合约投递客户端也挂在 DataEngine 上。显式声明交易所路由，避免无 client_id 的
    # 前端报价订阅落到只负责登记合约的客户端。
    xt_cfg = _build_xtquant_data_config(
        routing=RoutingConfig(default=False, venues=(*A_SHARE_VENUES, "XTQUANT")),
    )
    if xt_cfg is not None:
        result["XTQUANT"] = xt_cfg
    ctp_cfg = _build_ctp_data_config()
    if ctp_cfg is not None:
        result["CTP"] = ctp_cfg

    if not result:
        raise RuntimeError(
            "XTQUANT_ONLY=1 但未启用任何行情通道：请设置 XTQUANT_DATA_ENABLED=1"
            " 或 CTP_DATA_ENABLED=1（或取消 XTQUANT_ONLY 切换回华鑫栈）."
        )
    return result


def _build_data_clients_config_without_huaxin_package() -> dict:
    """``adapters.huaxin`` 已从发行包剔除：只装配 xtquant / CTP 行情。"""
    result: dict[str, Any] = {}
    xt_cfg = _build_xtquant_data_config()
    if xt_cfg is not None:
        result["XTQUANT"] = xt_cfg
    ctp_cfg = _build_ctp_data_config()
    if ctp_cfg is not None:
        result["CTP"] = ctp_cfg
    if not result:
        raise RuntimeError(
            "adapters.huaxin 已剔除且未启用任何行情通道：请设置 XTQUANT_DATA_ENABLED=1"
            " 或 CTP_DATA_ENABLED=1。"
        )
    return result


def build_exec_clients_config(
    accounts_with_creds: list[dict[str, Any]],
) -> dict:
    out: dict[str, Any] = {}

    if _xtquant_only_mode():
        if accounts_with_creds:
            logger.warning(
                "XTQUANT_ONLY=1：忽略 %d 个华鑫账户凭证（不构造 HuaxinExecClientConfig）",
                len(accounts_with_creds),
            )
    elif not _huaxin_factories_importable():
        if accounts_with_creds:
            logger.warning(
                "adapters.huaxin 不可用：忽略 %d 个华鑫账户凭证（单通道发行包）",
                len(accounts_with_creds),
            )
    else:
        # 条件 import：只有需要华鑫交易客户端时才拉 HuaxinExecClientConfig；
        # 避开 adapters.huaxin.factories 顶层 nautilus_trader live config 重模块.
        from my_trader_pkg.adapters.huaxin.factories import HuaxinExecClientConfig

        for entry in accounts_with_creds:
            cid = entry["client_id"]
            out[cid] = HuaxinExecClientConfig(
                front_address=entry["front"],
                account=entry["account"],
                password=entry["password"],
                venue=entry.get("venue", "HUAXIN"),
            )

    xt_cfg = _build_xtquant_exec_config()
    if xt_cfg is not None:
        out["XTQUANT"] = xt_cfg

    ctp_cfg = _build_ctp_exec_config()
    if ctp_cfg is not None:
        out["CTP"] = ctp_cfg

    return out


def build_paper_trading_data_clients_config(instruments: list[str]) -> dict:
    """fake-quotes paper 模式行情客户端配置 —— 按交易所 venue 注册.

    2026-08-21 Sandbox 化接线补齐: 合成行情客户端 venue 与标的真实 venue
    (SH/SZ/BJ) 对齐, ``SubscribeQuotes(venue=SH)`` 才能路由到本客户端
    (旧单 venue=HUAXIN 实现与标的 venue 不匹配 → DataEngine 报
    "no data client configured for SH" → 行情不进 cache → Sandbox 撮合
    引擎无标的 → 下单崩 "no matching engine")。
    """
    from my_trader_pkg.sim.factories import PaperTradingDataClientConfig

    venues = _a_share_venues_of(instruments)
    return {
        v: PaperTradingDataClientConfig(
            venue=v,
            instruments=tuple(i for i in instruments if _a_share_venue_of(i) == v),
        )
        for v in venues
    }


def _a_share_venue_of(inst_str: str) -> str | None:
    """解析单个标的的 A 股交易所 venue；无法识别则 None。"""
    from nautilus_trader.model import InstrumentId

    iid: Any = None
    parse_failed = False
    try:
        iid = InstrumentId.from_str(inst_str)
    except Exception as _e:
        logger.debug("instrument 解析跳过 %r: %s", inst_str, _e)
        parse_failed = True
    if parse_failed:
        return None
    venue = iid.venue.value
    return venue if venue in ("SH", "SZ", "BJ") else None


def _a_share_venues_of(instruments: list[str]) -> set[str]:
    """提取标的列表的 A 股交易所 venue 集合 (SH/SZ/BJ 子集)."""
    out = {v for inst in instruments if (v := _a_share_venue_of(inst))}
    if out:
        return out
    # NB-02 (audit 2026-09-16): 回落 SH-only 仅限真空表（NT build 需非空 venue
    # 集）。此前「非空但全垃圾」的 instruments 同样静默回落 SH, 掩盖脏宇宙
    # （SZ/BJ 标的被静默丢弃, 订单路由缺失且无启动期告警）。
    if instruments:
        logger.warning(
            '标的列表无任何可解析的 A 股 venue（SH/SZ/BJ）, 回落 {"SH"}: %r',
            instruments,
        )
    return {"SH"}


# 纸交易 sidecar 固定三所 —— 与 venue_router.A_SHARE_VENUES 对齐。
# 运行时切 paper 必须覆盖 SH/SZ/BJ，否则未覆盖所的 exec 路由会残留实盘通道。
PAPER_SIDECAR_VENUES: tuple[str, ...] = ("SH", "SZ", "BJ")


def build_sandbox_exec_clients_config(
    instruments: list[str],
    *,
    venues: tuple[str, ...] | None = None,
    initial_cash: float | None = None,
    venue_starting_balances: Mapping[str, Decimal | float] | None = None,
    extra_venues: tuple[str, ...] | None = None,
    fee_bps: float | None = None,
) -> dict:
    """NT 原生 Sandbox 撮合执行客户端配置 (2026-08-21 复用优先裁决).

    用官方 ``nautilus-sandbox`` (随主包 wheel 发布, NT≥1.231 内核原生支持
    ``SandboxLiveExecClientFactory`` 特判) 替代自研 sim 撮合: 真实行情经
    NT DataEngine 流入, ``L1_MBP`` 按 L1 盘口本地撮合 (账户/仓位/手续费/
    多订单类型齐备); 策略代码与实盘 100% 兼容, 只换 execution client.

    - **venue 按标的交易所注册 (2026-08-21 接线补齐)**: 每个 A 股交易所
      (SH/SZ/BJ) 一个 Sandbox client —— Sandbox ``connect()`` 从 cache
      按 ``self.venue`` 精确加载 instruments (``cache.instruments(venue=...)``),
      单 venue=HUAXIN 实现找不到 SH/SZ/BJ 标的 → 撮合引擎空 → 下单崩
      "no matching engine for 600000.SH" (22:48 轮实测);
    - 账户: CASH + NETTING, 起始资金 env ``MT_PAPER_INITIAL_CASH``
      (默认 1000 万), 账户 id = <venue>-001;
    - 撮合: L1_MBP 盘口撮合, bar/trade 执行均开启, 停损单原生支持.
    - ``venues`` 显式传入时按该集合注册（sidecar 固定三所）；缺省仍按标的
      推导，兼容 ``--paper`` 独占模式。
    - ``venue_starting_balances`` (R2-02 T01, 2026-09-19): 逐 venue 覆写期初
      现金（跨日恢复用，D1 拍板「每 venue 独立恢复、不收敛单池」）。**缺省
      ``None`` = 现状行为**（全部 venue 都取 ``initial_cash``），向后兼容；
      只覆盖传入了的 venue，其余走原默认值。
    - ``account_id``（SPEC §8.4，2026-10-27 审计 P1）：恢复态逐 venue 覆写账户 id，
      **必须与报告客户端 account_id 相同**（Sandbox 与 ``RESTORE_<V>`` 同账户）。
      缺省 ``None`` = 现状行为（各 venue ``<venue>-001``），1.231 分支同样支持。
    """
    if initial_cash is None:
        initial_cash = env_float("MT_PAPER_INITIAL_CASH", PAPER_SIM_INITIAL_CASH)
    target_venues = tuple(venues) if venues else tuple(_a_share_venues_of(instruments))
    if extra_venues:
        target_venues = tuple(dict.fromkeys([*target_venues, *(str(v) for v in extra_venues if v)]))
    overrides = {str(k): Decimal(str(v)) for k, v in (venue_starting_balances or {}).items()}

    return _build_rc7_sandbox_exec_clients_config(
        target_venues=target_venues,
        initial_cash=initial_cash,
        overrides=overrides,
        fee_bps=fee_bps,
    )


def _build_rc7_sandbox_exec_clients_config(
    *,
    target_venues: tuple[str, ...],
    initial_cash: float,
    overrides: dict[str, Decimal],
    fee_bps: float | None = None,
) -> dict[str, Any]:
    """rc7 原生 Sandbox 执行客户端配置（只构造，不注册/不连接/不启动）。

    rc7 把沙箱运行时 Rust 化：1.231 的 ``routing=RoutingConfig(...)`` 参数、
    字符串形式的 ``venue``/``base_currency``/枚举全部不再接受，``venue`` 要
    ``Venue``、``starting_balances`` 要 ``Money`` 序列、账户/订单簿类型要
    rc7 model 枚举。注册也不再走普通 ``exec_factories``，而由
    ``LiveNodeBuilder.add_simulated_exec_client(name, factory, config)`` 完成
    （见 ``run_paper_portfolio._build_rc7_paper_builder`` /
    ``engine_assembly.build_rc7_live_node_builder``）。本函数与原 1.231 分支
    保持同名输出口径（venue → config 映射），资金与账户语义逐项对齐。
    """
    from importlib import import_module

    from nautilus_trader.adapters.sandbox import SandboxExecutionClientConfig
    from nautilus_trader.model import (
        AccountId,
        AccountType,
        BookType,
        Currency,
        Money,
        OmsType,
        Venue,
    )

    from my_trader_pkg.common.paper_sandbox import sandbox_fee_bps

    MakerTakerFeeModel = import_module("nautilus_trader.execution").MakerTakerFeeModel

    comm_bps = float(sandbox_fee_bps()[0]) if fee_bps is None else float(fee_bps)
    comm_rate = Decimal(str(comm_bps / 10000.0))
    fee_model = MakerTakerFeeModel(comm_rate, comm_rate)
    currency = Currency.from_str("CNY")

    configs: dict[str, Any] = {}
    for venue in target_venues:
        cash = overrides.get(venue, initial_cash)
        configs[venue] = SandboxExecutionClientConfig(
            venue=Venue(venue),
            starting_balances=[Money.from_decimal_exact(Decimal(str(cash)), currency)],
            account_id=AccountId(f"{venue}-001"),
            base_currency=currency,
            oms_type=OmsType.from_str("NETTING"),
            account_type=AccountType.from_str("CASH"),
            default_leverage=Decimal("1"),
            book_type=BookType.from_str("L1_MBP"),
            frozen_account=False,
            bar_execution=True,
            trade_execution=True,
            reject_stop_orders=True,
            support_gtd_orders=False,
            support_contingent_orders=False,
            use_position_ids=True,
            use_random_ids=False,
            use_reduce_only=False,
            fee_model=fee_model,
        )
    return configs


def merge_paper_sidecar_exec_clients(
    exec_clients: dict[str, Any],
    instruments: list[str],
    *,
    venues: tuple[str, ...] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """把 A 股 Sandbox exec 并入已有 exec 配置，供运行时切「纸交易」。

    不覆盖已有键（防止与真实通道 client_id 撞名）。返回
    ``(merged_exec_clients, added_keys)``。调用方须再为 ``added_keys``
    注册 ``SandboxLiveExecClientFactory``，否则 NT build 报
    "No LiveExecClientFactory registered for SH"。
    """
    target = tuple(venues or PAPER_SIDECAR_VENUES)
    sidecar = build_sandbox_exec_clients_config(instruments, venues=target)
    merged = dict(exec_clients)
    added: list[str] = []
    for key, cfg in sidecar.items():
        if key in merged:
            logger.warning("纸交易 sidecar 跳过已占用 exec 键 %s", key)
            continue
        merged[key] = cfg
        added.append(str(key))
    return merged, added


def resolve_accounts_for_node(env_name: str) -> list[dict[str, Any]]:
    from my_trader_pkg.execution.accounts import client_id_for, parse_accounts
    from my_trader_pkg.engine.engine_config import resolve_trader_credentials

    parsed = parse_accounts()
    out: list[dict[str, Any]] = []
    for acct in parsed:
        env = acct.get("env") or ""
        front, account_no, password = resolve_trader_credentials(env or env_name)
        out.append(
            {
                "id": acct["id"],
                "name": acct["name"],
                "env": env,
                "client_id": client_id_for(acct["id"]),
                "front": front or "tcp://127.0.0.1:0",
                "account": account_no or "DRYRUN",
                "password": password or "dryrun",
                "venue": "HUAXIN",
                "has_credentials": bool(front and account_no and password),
            }
        )
    return out


def build_strategy_configs(instruments: list[str]) -> list:
    raw = env_str("MT_ENGINE_STRATEGIES")
    if raw.lower() == "none":
        return []

    import strategies as _strategies_mod

    _strategies_mod  # noqa: B018  # 有意 bare 表达式保活 import(策略模块注册副作用)

    from nautilus_trader.model import InstrumentId

    from strategies import STRATEGY_REGISTRY
    from strategies.registry import ensure_strategy_assemblable

    names = ["spread_monitor"] if not raw else [n.strip() for n in raw.split(",") if n.strip()]

    if not instruments:
        raise RuntimeError("MT_ENGINE_STRATEGIES 已设置但未提供 instrument；请在命令行追加标的")
    inst = InstrumentId.from_str(instruments[0])

    configs: list[Any] = []
    for name in names:
        # R8-T8 (2026-09-21): 与 run_hft_engine._build_hft_strategy_configs 同口径 ——
        # 退役/迁移中策略禁止装配 (装配入口此前完全不查 status)。逃生口 MT_STRATEGY_ALLOW_RETIRED=1。
        ensure_strategy_assemblable(name)
        factory = STRATEGY_REGISTRY.get(name)
        if factory is None:
            available = ", ".join(sorted(STRATEGY_REGISTRY.keys()))
            raise RuntimeError(f"未知策略名 {name!r}；已注册的策略：{available}")
        produced = factory(inst, instruments, env_str)
        if produced is None:
            continue
        # 与 run_hft_engine._build_hft_strategy_configs 保持一致:工厂可返回单个
        # Strategy 实例,或实例 list/tuple(多标的 fan-out,如 intraday_scalp +
        # MT_STRATEGY_SCALP_MULTI=1)。两种返回形态都展平,避免把 list 当单元素 append。
        if isinstance(produced, (list, tuple)):
            configs.extend(p for p in produced if p is not None)
        else:
            configs.append(produced)
    return configs
