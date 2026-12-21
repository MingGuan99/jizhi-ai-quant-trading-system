"""环境变量解析工具.

⚠️ **Arch-01 P0-02 收敛 (2026-05-10): 本模块现为 ConfigManager 薄适配层**
================================================================
所有 ``env_*`` 函数内部**优先委托 ConfigManager**，ConfigManager 不可用（启动期/
测试环境）时回退到直读 ``os.environ``。保留原有 API 签名不变，向后兼容。

与直接 ``os.environ`` 的区别：
  - 自动 ``strip()``；
  - 取不到（None 或空白）→ 返回 default；
  - 解析失败（ValueError 等）→ 返回 default，不抛异常（``strict=True`` 除外）；
  - bool 接受 ``1/true/yes/on`` 与 ``0/false/no/off``，大小写无关.

非法值不抛异常是有意为之：交易守卫宁可吞掉错误环境变量后退到默认硬限制，
也不能让 Engine 启动时炸掉、把整个进程拉下水.
"""

from __future__ import annotations

import importlib.util
import json
import logging
import contextlib
from contextlib import AbstractContextManager
import locale
import math
import os
import re
import sys
import sysconfig
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, overload

# env 环境名 → ConfigManager 配置节 显式解析表（ENVNS-ALL-20261003 生成件）。
# 旧三字符平台前缀启发式已随命名空间迁移退役：旧键不再解析（SPEC「旧键失效、
# 无运行时别名」）。生成表（JSON 数据，与包同目录）逐键登记，且每一条都满足
# config_key ∈ ConfigSchema.FIELDS 且 FIELDS[config_key][2] == env 环境名（schema
# 单源，修旧启发式错查；eng012 strict 语义契约钉住，5 个 test_kernel_g0_*_config
# 用例逐条核验）；非表内键返回 None，仅走进程环境直读 + 调用方默认值。
# （数据文件置包根：避开 my_trader_pkg.configs.__init__ → schema → env_utils 导入环。）
with (Path(__file__).resolve().parent / "_env_resolve_table.json").open(
    encoding="utf-8"
) as _resolve_table_fh:
    RESOLVE_KEY_OVERRIDES: dict[str, str] = {
        k: v for k, v in json.load(_resolve_table_fh).items() if k != "_meta"
    }

_RESOLVE_KEY_OVERRIDES = RESOLVE_KEY_OVERRIDES

logger = logging.getLogger(__name__)

# P1-4 修复 (2026-06-12): 敏感环境变量 key 模式，WARNING 日志中脱敏打印。
# 对齐 ConfigManager.is_sensitive_key 的覆盖范围（2026-09-21 补齐 webhook/dsn/
# auth_code/private_key —— 此前两侧漂移：ConfigManager.refresh_env_only 曾把
# MT_ALERT_FEISHU_WEBHOOK / GLITCHTIP_DSN 明文写进 watchdog 日志）。两份清单须同步维护。
_SENSITIVE_KEY_PATTERNS = (
    "password",
    "secret",
    "token",
    "api_key",
    "passwd",
    "credential",
    "webhook",
    "dsn",
    "auth_code",
    "private_key",
)

# xtquant 通道默认账户 id (单源, 2026-08-08 xtquant 装配审计 #5).
# 历史上 node_builder.py 与 run_hft_engine.py 各硬编码一份同值字面量，
# 任一侧改动即静默漂移 —— DLG 成交路由 + R3-4 串台检测 + PortfolioAccess
# 资金槽全部错位（历史事故重演路径）。统一收敛到此处，禁止再散落写法。
DEFAULT_XTQUANT_ACCOUNT_ID = "XTQUANT-DEFAULT"


def _is_sensitive_env_name(name: str) -> bool:
    """判断环境变量名是否含敏感信息（密码/密钥/token等）。"""
    return any(p in name.lower() for p in _SENSITIVE_KEY_PATTERNS)


def _safe_env_value(name: str, raw_value: str) -> str:
    """对敏感变量的值脱敏：前2字符 + ***."""
    if _is_sensitive_env_name(name):
        return raw_value[:2] + "***" if len(raw_value) > 2 else "***"
    return repr(raw_value)


_TRUE_SET = frozenset({"1", "true", "yes", "on"})
_FALSE_SET = frozenset({"0", "false", "no", "off"})

# ── ConfigManager lazy import ──────────────────────────────────
# 延迟导入避免循环依赖：ConfigManager 自身导入 env_utils 的 _TRUE_SET/_FALSE_SET。
_config_mgr = None


def _get_config_manager() -> Any | None:
    global _config_mgr
    if _config_mgr is None:
        try:
            from my_trader_pkg.configs import get_config as _get_cfg

            _config_mgr = _get_cfg()
        except Exception:
            # 配置包导入期间可能暂时尚未暴露 get_config；不要把这次
            # 启动期竞态永久缓存为不可用，否则后续永远不会接通配置回退。
            _config_mgr = None
    return _config_mgr if _config_mgr is not False else None


# 哨兵：区分「ConfigManager 对 key 无任何值（get_int/get_float 回落传入
# default）」与「有值且恰等于调用方 default」。供 env_int/env_float 的
# strict 显式配置判定用（ENG-012 审计补修, PR #3491）。
_CFG_VALUE_MISSING = object()


def _resolve_key(env_name: str) -> str | None:
    """将环境变量名映射到 ConfigManager 的 config key（显式表，无前缀启发式）.

    表见 ``my_trader_pkg/_env_resolve_table.json``（ENVNS-ALL-20261003 生成件，
    每条映射均满足 config_key ∈ ConfigSchema.FIELDS 且 FIELDS[config_key][2] ==
    env 环境名）；非表内键返回 None，只走进程环境直读 + 调用方默认值。
    """
    return _RESOLVE_KEY_OVERRIDES.get(env_name)


def _os_env_raw(name: str) -> str | None:
    """直接从 os.environ 读取原始值，避免 ConfigManager 短路."""
    raw = os.environ.get(name)
    if raw is None:
        return None
    val = raw.strip()
    return val if val else None


def scoped_env(name: str, value: str) -> AbstractContextManager[None]:
    """进程内临时覆盖 env 并自动还原 —— 只对本次调用栈生效.

    --data-dir 等进程级 CLI 覆盖经此处改 env (IntelConfig.from_env 的权威来源),
    退出即还原, 防直跑/测试宿主进程被 MT_INTEL_DATA_DIR 污染 (2026-08-21 审计).
    实现刻意用 pop/update (语义等价的原子映射操作), 不引入新的 env_bypass 债.
    """

    @contextlib.contextmanager
    def _cm() -> Iterator[None]:
        # os.environ 值必为 str, pop 返 None 即缺失 (不引入 env_bypass 债)
        _prev: str | None = os.environ.pop(name, None)
        os.environ.update({name: value})
        try:
            yield
        finally:
            if _prev is not None:
                os.environ.update({name: _prev})
            else:
                os.environ.pop(name, None)

    return _cm()


def scoped_env_pop(*names: str) -> AbstractContextManager[None]:
    """进程内临时摘除 env 并自动还原 —— scoped_env 的摘除形态.

    回测等子上下文不得继承生产资金开关 (``MT_LIVE_TRADING_ALLOW`` 等),
    进入时 pop、退出时还原原值/原缺失 —— 收编 backtest_runner 自建
    保存/pop/还原三段式 (I-P2-06 同型, R8 P3 收敛; HIGH-02/C-L01 语义不变:
    副作用限定在 with 窗口内, 不污染宿主进程/并发线程的 env 视图).
    实现刻意用 pop/update (语义等价的原子映射操作), 不引入新的 env_bypass 债.
    """

    @contextlib.contextmanager
    def _cm() -> Iterator[None]:
        # os.environ 值必为 str, pop 返 None 即缺失 (不引入 env_bypass 债)
        _prev: dict[str, str | None] = {n: os.environ.pop(n, None) for n in names}
        try:
            yield
        finally:
            for n, v in _prev.items():
                if v is not None:
                    os.environ.update({n: v})
                else:
                    os.environ.pop(n, None)

    return _cm()


def env_str(name: str, default: str = "") -> str:
    """读取字符串环境变量；缺失或空白时回退 default.

    Arch-01 P0-02 收敛后 os.environ 为第一优先级（保证 monkeypatch.setenv 等
    运行时覆盖生效），ConfigManager 为第二优先级，default 为最后回退。
    """
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        return raw_env
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            return cfg.get_str(key, default)
    return default


def assert_production_bind_safe(host: str) -> None:
    """生产环境绑定 ``0.0.0.0``/``::`` 且未配 ``MT_WEB_TRUSTED_PROXIES`` ⇒ **fail-fast**。

    SEC-W03 收紧（2026-09-24）。原实现仅在 ``web_monitor.auth`` 记 WARNING，而**真正的
    绑定点**在 ``web_monitor.app.start_backend`` 与 ``my_trader_pkg.web_launcher.main``
    —— 告警与绑定点不同域，故客户可在生产把服务暴露到全网而**无人拦截**。
    本函数把「已知风险」升级为「启动即拒」。

    生产判定锚定 ``ipc.constants.PRODUCTION_ENV_NAMES``（与 ``web_monitor.config`` 单源）；
    仅拦「生产 + 绑定全网 + 未配可信反代」三者同时成立的情形，故
    """
    if host not in ("0.0.0.0", "::"):  # nosec B104 —— 本行是**拒绝**全网绑定的守卫, 非绑定调用
        return
    env_name = env_str("MT_ENV", "").strip().lower()
    if not env_name:
        # MT_ENV 未设 ⇒ 无法判定是否生产 ⇒ 不 fail-fast（与 config/auth 既有口径一致），
        # 但补一条 CRITICAL 留痕：默认配置下若把服务绑到全网而 MT_ENV 忘记设置，
        # 仍会在日志里明确可见（原先完全无提示）。
        logging.getLogger(__name__).critical(
            "启动告警：监听 %s 但 MT_ENV 未设置 —— 无法判定是否生产环境，已放行；"
            "若这是生产实例，请显式设置 MT_ENV 并配置 MT_WEB_TRUSTED_PROXIES。",
            host,
        )
        return
    # 延迟 import：避免 env_utils（基础设施层）在模块加载期拉入 ipc 子包
    from my_trader_pkg.ipc.constants import PRODUCTION_ENV_NAMES

    if env_name not in PRODUCTION_ENV_NAMES:
        return
    trusted = [x.strip() for x in env_str("MT_WEB_TRUSTED_PROXIES", "").split(",") if x.strip()]
    if trusted:
        return
    raise RuntimeError(
        f"拒绝启动：生产环境（MT_ENV={env_name}）监听 {host} 且未配置 MT_WEB_TRUSTED_PROXIES。"
        f"这会把 Web Monitor 暴露到全网，且所有用户共享同一个反代 IP 限速桶。"
        f"如确需全网监听，请同时设置 MT_WEB_TRUSTED_PROXIES（可信反代 IP 列表）；"
        f"否则请将 MT_WEB_HOST 设回 127.0.0.1。"
    )


def env_str_raw(name: str, default: str = "") -> str:
    """**只读进程环境**的字符串读取（不经 ConfigManager 第二优先级）。

    用于「显式 env 覆盖」语义的键（如 ``MT_STATE_DB`` 的测试/运维覆盖判定）：
    ``env_str`` 的 ConfigManager 第二优先级会在 load_all 时把 ``HX_*`` 环境
    扫描进 ``env.*`` 键，形成陈旧镜像 —— 进程环境已 delenv 后仍回声旧值
    （2026-08-26 实证: conftest autouse 每测试设 MT_STATE_DB=tmp 库，单例
    快照后，isolate_paper_state_db 的「未显式设置」语义被击穿）。此类键的
    「是否显式设置」只能以进程环境为唯一事实源。与
    ``env_truthy_strict_one``/``env_str_set`` 同族（直读语义白名单）。
    """
    val = _os_env_raw(name)
    return val if val is not None else default


def env_int(name: str, default: int, *, strict: bool = False) -> int:
    """解析 int 环境变量；不可解析则回退 default.

    P2-1 修复 (2026-06-12): 解析失败时不再直接返回 default，
    而是回退到 ConfigManager（runtime_override 可能仍有效）。
    """
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        try:
            return int(raw_env)
        except (ValueError, TypeError) as e:
            if strict:
                raise RuntimeError(
                    f"风控参数 {name} 值 {_safe_env_value(name, raw_env)} 非法，拒绝启动以保护资金安全: {e}"
                ) from e
            # P2-1: 解析失败不回退 default，继续查 ConfigManager
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            # ENG-012 (2026-08-16): 原实现 ``val == default and raw_env is None``
            # 误判"ConfigManager 显式配置了恰等于 default 的值"为"未设置"拒启。
            # 审计补修 (2026-08-17, PR #3491): ``_resolve_key`` 是纯名称映射，
            # 不检查 key 存在性 —— "解析到 key 即已配置"会把 schema 未知且无
            # yaml/override 的 key 也放行，strict 拒启分支在 ConfigManager
            # 常驻的生产进程里 100% 不可达（fail-open）。改用哨兵探测：cfg 对
            # 该 key 真有值（env/yaml/runtime_override/schema 默认）才返回；
            # get_int 回落哨兵（key 无任何值）时 strict 语义照常生效。
            val = cfg.get_int(key, _CFG_VALUE_MISSING)
            if val is not _CFG_VALUE_MISSING:
                return val
    if strict and raw_env is None:
        raise RuntimeError(f"风控参数 {name} 未设置，拒绝启动以保护资金安全")
    return default


def env_float(name: str, default: float, *, strict: bool = False) -> float:
    """解析 float 环境变量；不可解析则回退 default.

    P2-1 修复 (2026-06-12): 同 env_int，解析失败回退 ConfigManager。
    """
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        try:
            return float(raw_env)
        except (ValueError, TypeError) as e:
            if strict:
                raise RuntimeError(
                    f"风控参数 {name} 值 {_safe_env_value(name, raw_env)} 非法，拒绝启动以保护资金安全: {e}"
                ) from e
            # P2-1: 解析失败不回退 default，继续查 ConfigManager
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            # ENG-012 + 审计补修 (2026-08-17, PR #3491): 同 env_int —— cfg 对
            # key 真有值（哨兵探测）才返回，值恰等于 default 不误判"未设置"；
            # key 无任何值时 strict 拒启语义照常生效（防 fail-open）。
            val = cfg.get_float(key, _CFG_VALUE_MISSING)
            if val is not _CFG_VALUE_MISSING:
                return val
    if strict and raw_env is None:
        raise RuntimeError(f"风控参数 {name} 未设置，拒绝启动以保护资金安全")
    return default


@overload
def env_decimal(name: str, default: Decimal) -> Decimal: ...
@overload
def env_decimal(name: str, default: str) -> Decimal: ...


def env_decimal(name: str, default: Decimal | str) -> Decimal:
    """解析 Decimal 环境变量；接受 Decimal 或字符串形式的默认值."""
    default_val = default if isinstance(default, Decimal) else Decimal(default)
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        try:
            return Decimal(raw_env)
        except (InvalidOperation, ValueError, TypeError):
            logger.debug(
                "环境变量 %s 的 Decimal 非法，回退默认值: %r", name, raw_env, exc_info=True
            )
            pass
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            return cfg.get_decimal(key, str(default_val))
    return default_val


def env_bool(name: str, default: bool = False) -> bool:
    """解析 bool 环境变量；接受 1/true/yes/on 与 0/false/no/off."""
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        val = raw_env.strip().lower()
        if val in _TRUE_SET:
            return True
        if val in _FALSE_SET:
            return False
        # P0-06 修复：非法字符串值不再静默回退到 default，
        # 输出 WARNING 确保运维能发现配置错误。
        logger.warning(
            "env_bool(%s): 环境变量值 '%s' 无法解析为布尔值（不在 TRUE/FALSE 集合中），回退到默认值 %s",
            name,
            _safe_env_value(name, raw_env.strip()),
            default,
        )
        return default
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            return cfg.get_bool(key, default)
    return default


def env_bool_tristate(name: str) -> bool | None:
    """三态 bool 环境变量：未显式 / 显式 True / 显式 False.

    只读进程环境（经 :func:`_os_env_raw` 归一），**不回落 ConfigManager** ——
    三态语义要区分「未设置」与「设为默认」，配置层只能给出默认值、无法表达
    「未设」，故不参与回退。

    Returns
    -------
    bool | None
        - 未设置 / 空串 / 纯空白 → ``None``（未显式设置）；
        - 命中 ``_TRUE_SET``（1/true/yes/on，strip + 小写归一）→ ``True``；
        - 命中 ``_FALSE_SET``（0/false/no/off）→ ``False``；
        - 其它非空值 → 按 ``env_bool`` 的 P0-06 口径输出 WARNING 后返回 ``None``
          （调用方据此落自己的默认值），不抛异常。
    """
    raw_env = _os_env_raw(name)
    if raw_env is None:
        return None
    val = raw_env.strip().lower()
    if val in _TRUE_SET:
        return True
    if val in _FALSE_SET:
        return False
    # P0-06 口径：非法值不静默，WARNING 让运维看得见配置错误；三态语义下
    # 既不能判 True 也不能判 False，只能回「未显式」交调用方落默认。
    logger.warning(
        "env_bool_tristate(%s): 环境变量值 '%s' 无法解析为布尔值（不在 TRUE/FALSE 集合中），按未显式设置处理",
        name,
        _safe_env_value(name, raw_env.strip()),
    )
    return None


def env_enabled(name: str, default: str = "1") -> bool:
    """历史兼容包装（原 ``risk_manager._env_enabled``, 模块已删, R8 G2 沉积岩清理）：默认值用字符串表示."""
    return env_bool(name, default=default.strip().lower() in _TRUE_SET)


def env_str_set(name: str) -> frozenset[str]:
    """CSV 环境变量解析为「精确成员判定」集合（audit I-1, 2026-08-15）.

    逗号分隔、条目 strip、空条目剔除；结果空集即「未配置」。
    供 ``XTQUANT_SIM_ACCOUNT_IDS`` 等账号白名单用 —— 资金账号只做
    strip 后全等匹配，禁止模糊/子串匹配，故解析侧不引入其它归一化。
    与 ``env_truthy_strict_one`` 同样直接读 ``os.environ``（不经
    ConfigManager，避免 BOOL/大小写归一化改变语义）。
    """
    raw = os.environ.get(name, "")
    return frozenset(tok.strip() for tok in raw.split(",") if tok.strip())


def env_truthy_strict_one(name: str) -> bool:
    """严格 ``"1"`` 语义的资金风险开关.

    audit/#275 M-03/M-4: ``MT_LIVE_TRADING_ALLOW`` 与 ``XTQUANT_ALLOW_LIVE_TRADING``
    都是不可逆资金风险门控, 必须用最不易误触的"数字 1"硬语义 —— 用户写
    ``true`` / ``yes`` / ``on`` 一律视为 False (与 ``env_bool`` 的宽松语义区分),
    防止字符串误读. 与 ``huaxin_md_config.HuaxinMdConfig.allow_live_trading``
    口径一致.

    直接读 ``os.environ`` 保留原始字符串, 不走 ConfigManager (后者把 BOOL
    类型 ``"1"/"true"/"yes"`` 都返回 ``True`` 再 ``str()`` 为 ``"True"``, 严格
    比较永远 False).
    """
    return os.environ.get(name, "").strip() == "1"


#: 实盘闸相关 env 名（公开口径，集中一处防漂移）。
#: ``MT_LIVE_TRADING_ALLOW`` 属华鑫通道的全局真单门控 —— 华鑫代码为冻结面，
#: 本模块只**读其 env 值**用于一致性审计，不引用其实现、不做任何修改。
_HX_ALLOW_LIVE_ENV = "MT_LIVE_TRADING_ALLOW"
_XTQUANT_ALLOW_LIVE_ENV = "XTQUANT_ALLOW_LIVE_TRADING"
_XTQUANT_SIM_ACCOUNTS_ENV = "XTQUANT_SIM_ACCOUNT_IDS"
_HX_LIVE_STRICT_ENV = "MT_LIVE_TRADING_STRICT"
_HX_PAPER_TRADING_ENV = "MT_ENGINE_PAPER_TRADING"


def paper_mode_from_env() -> bool:
    """paper（纸面 / 仿真）模式的 **env 面单源判据**：``MT_ENGINE_PAPER_TRADING``。

    ``--paper`` 属命令行面，只在 ``engine_config.parse_args`` 可得，不在本函数
    覆盖范围 —— 调用方按 ``"--paper" in argv or paper_mode_from_env()`` 组合。
    本函数存在的意义是把 env 读取收敛到一处：此前 ``engine_config`` 与 xtquant
    真单闸各自 ``env_bool("MT_ENGINE_PAPER_TRADING")``，属同语义多读点。

    语义沿用 :func:`env_bool`（模式开关，非资金闸，宽松真值即可）—— 与
    :func:`env_truthy_strict_one` 的严格 ``"1"`` 刻意区分。
    """
    return env_bool(_HX_PAPER_TRADING_ENV)


@dataclass(frozen=True)
class LiveGateSnapshot:
    """**一次读取、不可变**的实盘闸一致视图（G-L2 单源入口）。

    为什么需要「快照」而不是各调用点各读各的：实盘闸散落在多条通道
    （xtquant / CTP / 华鑫），每处各自 ``env_truthy_strict_one``。进程运行期
    若 env 被改动（运维误操作 / 测试 patch / 子进程环境串味），启动期判定与
    调用期判定可能取到**不同值**，事后审计也无法复现「当时闸是什么状态」。
    快照把一次判定所依赖的全部闸值绑定在同一时刻，并自带冲突自检。

    冻结面说明：``hx_allow_live`` 只读取 ``MT_LIVE_TRADING_ALLOW`` 的 env 值
    用于一致性审计，不触碰华鑫通道代码（该通道处于冻结状态）。
    """

    paper_mode: bool
    xtquant_allow_live: bool
    xtquant_sim_accounts: frozenset[str]
    hx_allow_live: bool
    strict_mode: bool
    taken_at_epoch_sec: float

    def to_dict(self) -> dict[str, Any]:
        """审计 / 日志友好的扁平字典（集合转排序列表，便于比对与留痕）。"""
        return {
            "paper_mode": self.paper_mode,
            "xtquant_allow_live": self.xtquant_allow_live,
            "xtquant_sim_accounts": sorted(self.xtquant_sim_accounts),
            "hx_allow_live": self.hx_allow_live,
            "strict_mode": self.strict_mode,
            "taken_at_epoch_sec": self.taken_at_epoch_sec,
        }

    def conflicts(self) -> tuple[str, ...]:
        """一致性自检：返回**互斥违规**描述元组，空元组即一致。

        当前唯一的互斥律（G-L1）：**paper 模式与任何实盘真单闸不得同时打开**。
        维度上它是「模式 × 资金风险」的交叉校验 —— 跑仿真时误开实盘开关，
        会把模拟单打成真单。
        """
        out: list[str] = []
        if self.paper_mode:
            if self.xtquant_allow_live:
                out.append(
                    f"paper 模式与 {_XTQUANT_ALLOW_LIVE_ENV}=1 同时成立（仿真链路可能打到真单）"
                )
            if self.hx_allow_live:
                out.append(f"paper 模式与 {_HX_ALLOW_LIVE_ENV}=1 同时成立（仿真链路可能打到真单）")
        return tuple(out)


def live_gate_snapshot() -> LiveGateSnapshot:
    """采集当前时刻的实盘闸一致视图（G-L2）。

    单次调用内所有闸值在同一时刻读取，返回不可变对象；调用方应**采一次、
    全流程复用**，不要再分散读 env。判定与消费的一致性由 :meth:`LiveGateSnapshot.conflicts`
    自检，不依赖调用方自觉。
    """
    return LiveGateSnapshot(
        paper_mode=paper_mode_from_env(),
        xtquant_allow_live=env_truthy_strict_one(_XTQUANT_ALLOW_LIVE_ENV),
        xtquant_sim_accounts=env_str_set(_XTQUANT_SIM_ACCOUNTS_ENV),
        hx_allow_live=env_truthy_strict_one(_HX_ALLOW_LIVE_ENV),
        strict_mode=env_truthy_strict_one(_HX_LIVE_STRICT_ENV),
        taken_at_epoch_sec=time.time(),
    )


def live_worm_required() -> bool:
    """是否在实盘模式强制远端不可变 WORM。

    MiniQMT 单通道的成交、资金和委托流水以券商服务器为权威记录；
    Nautilus 本地日志仍保留，但不因缺少远端 WORM 阻断启动。显式设置
    ``XTQUANT_WORM_REQUIRED`` 时优先采用该值，其他通道默认强制远端 WORM。

    显式性判定复用本模块 ``_os_env_raw``（唯一原始读取口, 已 strip 且空值即
    None）—— 与旧``os.environ.get(...) + strip()`` 判据逐位等价, 同时把本文件
    的 env 直读点收敛到单一实现（棘轮 code_debt_env_bypass 口径; 本模块是 env
    权威家, 其原始读取口是权威实现, 不是「绕过 ConfigManager」的债务形态）。
    """
    explicit = _os_env_raw("XTQUANT_WORM_REQUIRED")
    if explicit is not None:
        return env_bool("XTQUANT_WORM_REQUIRED", default=True)
    if _os_env_raw("MT_DEPLOYMENT_PROFILE") == "windows_miniqmt_single":
        return False
    return not env_bool("XTQUANT_ONLY", default=False)


# 已警告过的 legacy alias env 集合, 防止启动时刷屏 (warn-once per 进程).
_LEGACY_ALIAS_WARNED: set[str] = set()


def env_bool_with_alias(
    name: str,
    *legacy_aliases: str,
    default: bool = False,
) -> bool:
    """读取 bool 环境变量, 支持已废弃旧名兜底.

    Parameters
    ----------
    name : str
        当前规范名 (e.g. ``XTQUANT_TRADER_ENABLED``).
    *legacy_aliases : str
        历史旧名 (e.g. ``XTQUANT_EXEC_ENABLED``); 仅当规范名缺失或非 truthy
        且旧名 truthy 时生效, 并打一次 ``deprecation warning``.
    default : bool, default False
        两个 env 都缺失 / 非法时的回退默认值.

    用途: 当 audit / 历史 deploy 文档把 env 名写岔, 用户 ``.env`` 仍写旧名时,
    优先尊重规范名, 旧名兜底兼容但提示迁移. 不依赖 ``warnings`` 模块以避免
    与 pytest filterwarnings 互相干扰 (HFT 启动期日志即够用).
    """
    # 规范名 truthy → 直接生效, 不查 alias 也不发 warn.
    if env_bool(name, default=False):
        return True
    # 规范名 missing/falsy → 检查 legacy alias.
    for alias in legacy_aliases:
        if env_bool(alias, default=False):
            if alias not in _LEGACY_ALIAS_WARNED:
                _LEGACY_ALIAS_WARNED.add(alias)
                logger.warning(
                    "%s 已废弃 (deprecated alias), 请改用 %s; 当前继续兼容生效",
                    alias,
                    name,
                )
            return True
    # 都 missing → 走规范名的 default 路径 (保留 ConfigManager 优先级).
    return env_bool(name, default=default)


# ── J3C-02: 启动期扫描已迁移的 HX_* 旧键（只列键名、不读值、零行为变化）────
# 2026-10-03/04 ENVNS-ALL-20261003 迁移把 risk/position 面 15 个文件的 HX_*
# 键并入 MT_<域>_，旧键不再被读取且无运行时别名 ⇒ 客户机若仍设旧键，限制名单/
# 合规限额/基金合同/风控规则等配置会**静默失效**。本函数只把「旧键仍存在」变成
# 可见告警：不改变任何读取行为、不注入别名、不读键值。
#
# 登记范围 = 迁移实测（61c2fff548 的 15 文件 diff + ENVNS 映射表），只列**已迁移
# 键**；仍合法的 HX_ 键（冻结域保留键、报备冻结直读键）见下方白名单，避免噪声。
# 全局迁移其余域的旧键不在本函数范围（S2 实机核查后再评估是否扩面）。
# HX_ALLOW_LIVE_TRADING 属冻结侧直读旧键的登记例外（SPEC §8.6），但 4 个主进程
# 入口均不再读它 ⇒ 仍应告警（冻结直连脚本自身不调用本函数，不产生噪声）。
_LEGACY_HX_ENV_KEYS_MIGRATED: frozenset[str] = frozenset(
    {
        "HX_ALLOW_LIVE_TRADING",
        "HX_AUDIT_LOG",
        "HX_AUTO_SUBSCRIBE_POSITIONS",
        "HX_CIRCUIT_BREAKER_ENABLED",
        "HX_COMPLIANCE_LIMITS_PATH",
        "HX_DAILY_LOSS_ALERT_PCT",
        "HX_DAILY_LOSS_AUTO_STOP",
        "HX_DAILY_LOSS_ENABLED",
        "HX_DAILY_LOSS_STRICT_RESTORE",
        "HX_ENGINE_MAX_POSITION",
        "HX_FUND_BALANCE_CACHE_TTL",
        "HX_FUND_CONTRACT_PATH",
        "HX_GUARD_RESET_ALLOWED",
        "HX_HFT_STRATEGIES",
        "HX_MAX_DAILY_LOSS",
        "HX_MAX_DAILY_LOSS_BY_ACCOUNT",
        "HX_MAX_DAILY_LOSS_PCT",
        "HX_MAX_NET_EXPOSURE",
        "HX_MAX_NOTIONAL_PER_ORDER",
        "HX_MAX_ORDER_MODIFY_RATE",
        "HX_MAX_ORDER_SUBMIT_RATE",
        "HX_ORDER_RATE_LIMITS_ENABLED",
        "HX_REPORT_DIR",
        "HX_RESTRICTED_LIST_PATH",
        "HX_RISK_BYPASS",
        "HX_RISK_RULES_PATH",
        "HX_SECTOR_DEFAULT_MAX",
        "HX_STRICT_RISK_MODE",
    }
)

#: 动态前缀族（按标的/行业/配置项展开的旧键）；与 ENVNS 映射表 dynamic_prefix 同源。
_LEGACY_HX_ENV_PREFIXES_MIGRATED: tuple[str, ...] = (
    "HX_ENGINE_MAX_POSITION_",
    "HX_FAT_FINGER_",
    "HX_RISK_ENGINE_",
    "HX_SECTOR_LIMIT_",
    "HX_SECTOR_MAP_",
    "HX_SELF_TRADE_",
    "HX_WASH_TRADE_",
)

#: 仍合法的 HX_ 键白名单（不得告警）：ENVNS 冻结域保留键（frozen_blocked_kept）
#: + 报备冻结面 compliance_filing.py 直读键（该文件冻结、不随迁移改名）。
_LEGACY_HX_ENV_KEYS_STILL_LEGAL: frozenset[str] = frozenset(
    {
        "HX_24A_EXCHANGE",
        "HX_24A_NODE_ID",
        "HX_24A_SH_KEY",
        "HX_24A_SYMBOL",
        "HX_ABLIVE_ORDER_ROUTING",
        "HX_COMPLIANCE_DATA_DIR",
        "HX_COMPLIANCE_FILING_ENFORCE",
        "HX_DRAIN_ADAPTIVE_MAX_BATCH",
        "HX_DRAIN_ADAPTIVE_MIN_BATCH",
        "HX_DRAIN_BURST_MAX_PASSES",
        "HX_DUAL_MD_MODE",
        "HX_FENS_ADDR",
        "HX_FLOOR_PRICE",
        "HX_FSM_INITIAL_STRICT",
        "HX_MAX_HOLD_SEC",
        "HX_MAX_ORDERS",
        "HX_MID_PRICE",
        "HX_PRICE_OFFSET",
        "HX_RUN_SECONDS",
        "HX_SEED",
        "HX_SIM_EXCHANGE",
        "HX_SIM_SH_KEY",
        "HX_SIM_SYMBOL",
        "HX_TARGET_DIR_OVERRIDE",
        "HX_TICK_INTERVAL_MS",
        "HX_TRADER_CREDENTIAL_KEYWORDS_EXT",
    }
)

#: 进程内已告警键（每键一次，防启动期刷屏）；测试可经 warned 参数注入独立集合。
_LEGACY_HX_ENV_WARNED_KEYS: set[str] = set()


def _is_legacy_hx_env_key(name: str) -> bool:
    """键名是否属于「已迁移且不再被读取」的 HX_* 旧键族（白名单优先）。"""
    if name in _LEGACY_HX_ENV_KEYS_STILL_LEGAL:
        return False
    if name in _LEGACY_HX_ENV_KEYS_MIGRATED:
        return True
    return name.startswith(_LEGACY_HX_ENV_PREFIXES_MIGRATED)


def warn_legacy_hx_env_keys(
    environ: Mapping[str, str] | None = None,
    *,
    warned: set[str] | None = None,
) -> tuple[str, ...]:
    """启动期扫描进程环境中的已迁移 HX_* 旧键并打 WARNING（J3C-02）.

    零行为变化：只读**键名**、不读键值、不设置/删除环境变量、不注入旧键别名，
    因此不改变任何配置解析结果；唯一效果是把「旧键静默失效」变成可见告警。
    白名单见模块常量 _LEGACY_HX_ENV_KEYS_STILL_LEGAL，仍合法的 HX_ 键不告警。

    参数
    ----
    environ : Mapping[str, str] | None
        待扫描环境，缺省 os.environ；测试可注入映射以隔离宿主环境。
    warned : set[str] | None
        进程内已告警键集合，缺省模块级集合；同一键只告警一次，测试可注入
        独立集合以免跨用例共享状态。

    Returns
    -------
    tuple[str, ...]
        本次**新告警**的键名（排序）；无新增时返回空元组（重复调用幂等）。
    """
    env = os.environ if environ is None else environ
    ledger = _LEGACY_HX_ENV_WARNED_KEYS if warned is None else warned
    newly = tuple(sorted(k for k in env if _is_legacy_hx_env_key(k) and k not in ledger))
    if not newly:
        return ()
    ledger.update(newly)
    logger.warning(
        "检测到已迁移的 HX_* 旧环境变量: %s —— 平台前缀已并入 MT_<域>_ 且无运行时别名，"
        "这些旧键已不再被本进程读取，继续设置不会生效，可能造成限制名单/合规限额/"
        "基金合同/风控规则等配置静默失效。请改用对应的 MT_* 新键（见 .env.example）；"
        "本告警只列键名，不读取键值。",
        ", ".join(newly),
    )
    return newly


def xtquant_trader_enabled() -> bool:
    """XTQUANT 交易通道是否启用 (单源, 2026-08-08 装配审计 #4).

    统一替代散落在 node_builder / run_hft_engine 里的
    ``env_bool_with_alias("XTQUANT_TRADER_ENABLED", "XTQUANT_EXEC_ENABLED")``
    重复推导 —— 任一侧改名/加别名即静默漂移。

    注意：这是「装配/注入」开关（决定是否创建 & 注入 guard 的 exec client），
    与资金放行闸 ``XTQUANT_ALLOW_LIVE_TRADING``（xttrader_client.py 用
    ``env_truthy_strict_one`` 严格 == "1"）**有意分离**，不要合并。
    """
    return env_bool_with_alias("XTQUANT_TRADER_ENABLED", "XTQUANT_EXEC_ENABLED")


# ── xtquant 包自愈（2026-08-15 真机事故预防）────────────────────────────────
# 事故背景：项目 .venv 的 xtquant 曾被裸 ``uv sync``（按 lock 清理 dist 包）卸掉，
# 实盘启动日才暴露 ImportError。机制：引擎启动（Windows + xtquant 通道启用）时
# 调 :func:`ensure_xtquant_package` —— 包在则零开销通过；被卸则自动写回
# ``.pth``（对后续进程）+ 补 ``sys.path``（对当前进程）；本地源也丢则 fail-closed
# 返回补救指引由调用方拒启。与门禁侧 ``scripts/bootstrap_gate_env.py`` 的
# ``XTQUANT_SRC``/``.pth`` 机制同源（本函数是生产 venv 的等价物）。
#
# 2026-09-16 补：``.pth`` 只解决 ``import`` 一侧，**metadata 一侧是空的** ——
# ``pip list`` / ``importlib.metadata`` 查不到本包，工具与 AI 据此误判「未安装」
# （本仓已有 2026-08 误报"xtquant 未安装"事故）。故自愈同时补一份 marker
# ``xtquant-250807.dist-info``，让两个判读面同时为真。发行链
# ``scripts/embed_python.ps1`` 早就是「裸包拷入 site-packages + 写同款 dist-info」
# 两件套，本函数是开发 venv 侧的同源等价物。
#
# 刻意**不拷包**：``.pth`` 已承担 import 通路且无陈旧风险，拷包会引入第二份权威
# 副本并与 ``xtquant_250807`` 源分叉（换包后 venv 里那份不会跟）。

_XTQUANT_LOCAL_SRC_DIRNAME = "xtquant_250807"
_XTQUANT_PTH_FILENAME = "xtquant_local_src.pth"
# 版本号唯一权威：发行链 scripts/embed_python.ps1 写 xtquant-250807.dist-info 同值；
# tests/test_stage_windows_release_tree_20260822.py 拒收 PyPI 250516.1.1。
# 不要改成官方包内 doc 标的 250807.1.2 —— 本 marker 与既有钉子必须同口径。
_XTQUANT_VERSION = "250807"
_XTQUANT_DIST_INFO_DIRNAME = f"xtquant-{_XTQUANT_VERSION}.dist-info"
_XTQUANT_MARKER_METADATA = f"Metadata-Version: 2.1\nName: xtquant\nVersion: {_XTQUANT_VERSION}\n"
_XTQUANT_MARKER_INSTALLER = "my_trader-xtquant-pth-marker\n"


def _git_common_root_xtquant_source() -> Path | None:
    """worktree 场景兜底：从 git 主检出根定位 xtquant 真包源。

    引擎可能从 ``.worktrees/`` 等链接工作树启动，而 ``xtquant_250807/`` 是
    gitignored 本地资产只存在于主检出 → 用 ``--git-common-dir`` 解析主仓根。
    """
    import shutil
    import subprocess

    here = Path(__file__).resolve().parent
    git_bin = shutil.which("git")
    if git_bin is None:
        return None  # git 不在 PATH，无法解析主仓根
    try:
        proc = subprocess.run(
            [git_bin, "-C", str(here), "rev-parse", "--path-format=absolute", "--git-common-dir"],
            capture_output=True,
            text=True,
            # 显式编码 + replace: 缺省严格 utf-8 下, git 的非 UTF-8 输出会
            # 在 reader 线程抛 UnicodeDecodeError, 异常被线程吞掉 → proc.stdout
            # 静默变 None → 下方 .strip() 直接 AttributeError 炸主流程。
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
            # pythonw（无控制台）宿主下不带 CREATE_NO_WINDOW 会弹可见终端窗
            # (2026-09-15 弹窗风暴实证: task_health_sentinel 每轮经本函数拉
            # git.exe 闪窗); 非 Windows 平台该常量为 0，等价不传。
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    out = proc.stdout.strip()
    if proc.returncode != 0 or not out:
        return None
    root = Path(out)
    if root.name == ".git":
        root = root.parent
    return root / _XTQUANT_LOCAL_SRC_DIRNAME


def _xtquant_local_source() -> Path | None:
    """本地真包源定位：XTQUANT_SRC 覆盖 > 规范根默认位 > git 主检出根。

    只有含 ``xtquant/__init__.py`` 的目录才算有效源（不返回悬空路径）。
    """
    candidates: list[Path | None] = []
    env_src = os.environ.get("XTQUANT_SRC")
    if env_src:
        candidates.append(Path(env_src))
    candidates.append(Path(__file__).resolve().parents[2] / _XTQUANT_LOCAL_SRC_DIRNAME)
    candidates.append(_git_common_root_xtquant_source())
    for cand in candidates:
        if cand is not None and (cand / "xtquant" / "__init__.py").is_file():
            return cand
    return None


def _ensure_xtquant_marker(site_dir: Path) -> str | None:
    """补写/刷新 xtquant marker metadata，让 ``pip list`` 等工具看得见本包。

    为什么需要：本包经 ``xtquant_local_src.pth`` 路径注入生效（``import`` 可解析），
    但没有 dist-info → ``pip list`` / ``importlib.metadata`` 里查无此包，工具与
    AI 据此误判「未安装」。marker 让两个判读面同时为真。

    写的是什么：``<site-packages>/xtquant-250807.dist-info/{METADATA,INSTALLER}``，
    与发行链 ``scripts/embed_python.ps1`` 同款（未写 RECORD —— 该链同样不写，
    ``pip list``/``version()`` 只读 METADATA）。不拷包：import 通路由 ``.pth``
    承担（见模块级注释）。

    何时不写：

    - 已就位且版本正确 → 零开销返回 ``None``；
    - 站点目录里已存在**其它**版本的 xtquant metadata（典型：
      ``uv sync --extra xtquant`` 装了 PyPI 250516.1.1）→ 跳过，否则同名双
      dist-info 会让 ``version("xtquant")`` 取值二义、把禁用版本写成 250807 是假话。

    Returns ``None`` = 已就位或无需处理；``str`` = 跳过/失败原因（**非致命**：
    调用方只记 warning，绝不因此推翻主结论 —— import 通路已独立验证）。
    """
    ours = site_dir / _XTQUANT_DIST_INFO_DIRNAME
    if ours.is_dir():
        try:
            body = (ours / "METADATA").read_text(encoding="utf-8")
        except OSError as e:
            return f"读取 {ours} / METADATA 失败: {e}"
        if f"Version: {_XTQUANT_VERSION}" in body:
            return None

    try:
        others = sorted(
            p.name
            for p in site_dir.glob("xtquant-*.dist-info")
            if p.name != _XTQUANT_DIST_INFO_DIRNAME
        )
    except OSError as e:
        return f"扫描 {site_dir} 下 xtquant metadata 失败: {e}"
    if others:
        return f"站点目录已存在其它 xtquant metadata {others}, 跳过 marker 写入（防版本二义）"

    import shutil

    # 临时名带 pid：防双进程并发自愈时同写确定性 .tmp 名互相顶掉 replace
    # （与 .pth 同款防护）。
    tmp = ours.with_name(f"{ours.name}.{os.getpid()}.tmp")
    try:
        if tmp.exists():
            shutil.rmtree(tmp)
        tmp.mkdir(parents=True)
        (tmp / "METADATA").write_text(_XTQUANT_MARKER_METADATA, encoding="utf-8", newline="\n")
        (tmp / "INSTALLER").write_text(_XTQUANT_MARKER_INSTALLER, encoding="utf-8", newline="\n")
        # os.replace 在 Windows 不能覆盖非空目录 → 先清旧再替换
        if ours.exists():
            shutil.rmtree(ours)
        tmp.replace(ours)
    except OSError as e:
        return f"写入 {ours} 失败: {e}"
    logger.info("xtquant marker metadata 已就位: %s (version=%s)", ours, _XTQUANT_VERSION)
    return None


def _ensure_xtquant_package_core(
    *,
    spec_origin: Path | None,
    source: Path | None,
    site_dir: Path,
    path_list: list[str],
    recheck_spec_origin: Callable[[], Path | None],
) -> tuple[bool, str]:
    """:func:`ensure_xtquant_package` 的可测内核（全部依赖注入）。

    ``recheck_spec_origin``：自愈补路径后的二次解析（生产实现 = find_spec；
    测试注入替身）。Returns ``(ok, message)`` — ok=False 时 message 含补救
    指引，调用方须 fail-closed。
    """
    if spec_origin is not None:
        if source is not None and not spec_origin.is_relative_to(source):
            logger.warning(
                "xtquant 解析到 %s（非本地真包源 %s）：若为 PyPI 版本，注意与"
                " xtquant_250807 的行为差异（pyproject 注明的当前生产版本）",
                spec_origin,
                source,
            )
        elif source is not None:
            # 本地源生效：顺手补 metadata marker（缺失才写）。此处不能按
            # 「未安装」早退的理由见模块级注释 —— import 可见 ≠ pip 可见。
            reason = _ensure_xtquant_marker(site_dir)
            if reason is not None:
                logger.warning("xtquant metadata marker 未就位（不影响 import）: %s", reason)
        return True, f"available:{spec_origin}"

    if source is None:
        return False, (
            "xtquant 包不可用且找不到本地真包源（XTQUANT_SRC 环境变量或"
            " <规范根>/xtquant_250807）。补救：从备份恢复 xtquant_250807 目录，"
            " 或 `uv sync --extra xtquant-real` 安装 PyPI 兜底版"
        )

    pth = site_dir / _XTQUANT_PTH_FILENAME
    try:
        if not pth.exists() or pth.read_text(encoding="utf-8").strip() != str(source):
            # 临时名带 pid：防双进程并发自愈时同写确定性 .tmp 名互相顶掉
            # replace（os.replace 源缺失即 FileNotFoundError → 误报拒启）。
            tmp = pth.with_name(f"{pth.name}.{os.getpid()}.tmp")
            tmp.write_text(str(source), encoding="utf-8", newline="\n")
            tmp.replace(pth)  # 原子替换，防半写 .pth
    except OSError as e:
        return False, f"写入 {pth} 失败: {e}"

    # .pth 只对**新**进程生效（site 模块启动期解析），当前进程手动补路径
    if str(source) not in path_list:
        path_list.append(str(source))

    if recheck_spec_origin() is None:
        return False, f"自愈后仍无法定位 xtquant (src={source})"

    # import 通路已验证 → marker 失败只降级告警，不得推翻自愈结论
    reason = _ensure_xtquant_marker(site_dir)
    if reason is not None:
        logger.warning("xtquant metadata marker 未就位（不影响 import）: %s", reason)
    logger.info("xtquant 包自愈完成: .pth=%s (源=%s) —— 后续进程经 .pth 自动生效", pth, source)
    return True, f"healed:{source}"


def ensure_xtquant_package() -> tuple[bool, str]:
    """确保当前解释器可 import xtquant（Windows 实盘自愈）。

    - 包可用且 marker 就位 → 零开销通过（附带检测 pip 版与本地源双存时告警）；
    - 包可用但缺 marker → 补 ``<site-packages>/xtquant-250807.dist-info``，
      使 ``pip list`` 与 ``import`` 两个判读面一致（2026-09-16）；
    - 包被卸（uv sync / venv 重建）→ 自动写 ``<site-packages>/xtquant_local_src.pth``
      + 补当前进程 ``sys.path`` + 补 marker，本进程与后续进程均可恢复；
    - 本地源也不可用 → 返回 ``(False, 补救指引)``，调用方 fail-closed。

    marker 写入失败/跳过**不**影响返回值（import 通路是主结论，meta 是附属
    产物；见 :func:`_ensure_xtquant_marker`）。

    与 ``scripts/bootstrap_gate_env.py`` 同源约定：``XTQUANT_SRC`` 覆盖默认
    ``<规范根>/xtquant_250807``。门禁 venv 是**有意**不装真 xtquant 的例外
    （测试一律 mock，装真包会让 ``importorskip`` 去连真 MiniQMT），本函数不
    改变该策略。
    """

    def _resolve_spec_origin() -> Path | None:
        # find_spec 对「已注入 sys.modules 且 __spec__ is None 的裸包」抛 ValueError
        # （门禁满载下同批其它测试先 import xtquant 裸包时实测；与
        # qmt_runtime_probe_v1_2 / node_builder 同款防线）：解析异常按不可解析降级。
        try:
            spec = importlib.util.find_spec("xtquant")
        except (ValueError, ModuleNotFoundError):
            # 已注入 sys.modules 且 __spec__ is None 的**毒缓存条目**会让 find_spec
            # 恒抛 ValueError —— 自愈语义下清掉毒条目重试一次（.pth 路径本可解析时
            # 即恢复；真不可解析则重试仍抛/返 None，按原语义降级）。
            spec = None
            if sys.modules.get("xtquant") is not None and sys.modules["xtquant"].__spec__ is None:
                sys.modules.pop("xtquant", None)
                try:
                    spec = importlib.util.find_spec("xtquant")
                except (ValueError, ModuleNotFoundError):
                    spec = None
        if spec is not None and spec.origin:
            return Path(spec.origin).resolve()
        return None

    return _ensure_xtquant_package_core(
        spec_origin=_resolve_spec_origin(),
        source=_xtquant_local_source(),
        site_dir=Path(sysconfig.get_paths()["purelib"]),
        path_list=sys.path,
        recheck_spec_origin=_resolve_spec_origin,
    )


# ── nautilus_trader 健康校验（2026-08-15 核心库保护第二部分）────────────────
# 与 xtquant 自愈不同：NT 是 uv.lock 管理的主依赖（当前 ==1.231.0，以 uv.lock
# 为准，公共 PyPI），
# ``uv sync`` 不会卸掉它（反而会按 lock 重装）—— 失败模式是**版本漂移 / Rust
# 核心 .pyd 缺失或 ABI 不匹配**，这类问题不会抛裸 ImportError，会以错误行为
# 静默运行。故 NT 的保护 = 启动健康校验 fail-closed（版本钉 vs uv.lock 单源 +
# nautilus_pyo3 加载探针），不做 .pth 自愈（避免与 uv 的 dist 管理互踩）。

_NAUTILUS_TRADER_LOCK_NAME = "nautilus-trader"


def _expected_nautilus_version(lock_path: Path | None = None) -> str | None:
    """从 uv.lock 解析 nautilus-trader 锁定版本（单一权威源 = lock）.

    lock 缺失/损坏 → 返回 None（调用方跳过版本钉、仅做导入/核心探针），
    不因 lock 故障制造新的引擎拒启模式。
    """
    try:
        import tomllib

        # env_utils.py 位于 <my_trader>/my_trader_pkg/ → parents[1] = my_trader（uv.lock 所在）
        path = lock_path or Path(__file__).resolve().parents[1] / "uv.lock"
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("uv.lock 读取失败, 跳过 nautilus_trader 版本钉校验: %s", e)
        return None
    for pkg in data.get("package", []):
        if pkg.get("name") == _NAUTILUS_TRADER_LOCK_NAME:
            version = pkg.get("version")
            return str(version) if version is not None else None
    return None


def _ensure_nautilus_health_core(
    *,
    expected_version: str | None,
    resolve_spec: Callable[[], Path | None],
    import_version: Callable[[], str],
    import_core: Callable[[], None],
) -> tuple[bool, str]:
    """:func:`ensure_nautilus_trader_health` 的可测内核（全依赖注入）."""
    if resolve_spec() is None:
        return False, "nautilus_trader 未安装 —— 运行 `uv sync --extra dev` 恢复"
    try:
        actual = import_version()
    except Exception as e:
        return False, f"nautilus_trader 导入失败 ({e!r}) —— 运行 `uv sync --extra dev` 恢复"
    if expected_version is not None and actual != expected_version:
        return False, (
            f"nautilus_trader 版本 {actual} != uv.lock 锁定 {expected_version} —— "
            "运行 `uv sync --extra dev` 对齐 lock（版本漂移会让 Rust 核心与 Python "
            "侧语义失配, 静默出怪行为）"
        )
    try:
        import_core()
    except Exception as e:
        return False, (
            f"nautilus_trader Rust 核心加载失败 ({e!r}, .pyd 缺失或 ABI 不匹配) —— "
            "运行 `uv sync --extra dev` 恢复"
        )
    note = f"nautilus_trader {actual}" + (
        "" if expected_version else " (uv.lock 不可读, 未做版本钉校验)"
    )
    return True, note


def ensure_nautilus_trader_health() -> tuple[bool, str]:
    """引擎启动健康校验：NT 版本钉 vs uv.lock + Rust 核心加载探针, fail-closed."""

    def _resolve_spec() -> Path | None:
        spec = importlib.util.find_spec("nautilus_trader")
        if spec is not None and spec.origin:
            return Path(spec.origin).resolve()
        return None

    def _import_version() -> str:
        import nautilus_trader

        return str(nautilus_trader.__version__)

    def _import_core() -> None:
        pass

    return _ensure_nautilus_health_core(
        expected_version=_expected_nautilus_version(),
        resolve_spec=_resolve_spec,
        import_version=_import_version,
        import_core=_import_core,
    )


def env_positive_decimal(name: str, default: str) -> Decimal:
    """解析必须为正的 Decimal 风控阈值（统一替代多处本地 _env_decimal）."""
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        try:
            val = Decimal(raw_env)
            if val.is_nan() or val.is_infinite() or val <= 0:
                logger.warning(
                    "环境变量 %s='%s' 非法(<=0/NaN/Infinity)，使用默认值 %s",
                    name,
                    _safe_env_value(name, raw_env),
                    default,
                )
                return Decimal(default)
            return val
        except (InvalidOperation, ValueError, TypeError):
            logger.debug(
                "环境变量 %s 正 Decimal 非法，回退默认 %s: %r",
                name,
                default,
                raw_env,
                exc_info=True,
            )
            pass
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            val = cfg.get_decimal(key, default)
            if val.is_nan() or val.is_infinite() or val <= 0:
                logger.warning(
                    "环境变量 %s='%s' 非法(<=0/NaN/Infinity)，使用默认值 %s",
                    name,
                    str(val),
                    default,
                )
                return Decimal(default)
            return val
    return Decimal(default)


def env_positive_float(name: str, default: float) -> float:
    """解析必须为正的 float 风控/配置阈值."""
    raw_env = _os_env_raw(name)
    if raw_env is not None:
        try:
            val = float(raw_env)
            if math.isnan(val) or math.isinf(val) or val <= 0:
                logger.warning(
                    "环境变量 %s='%s' 非法(<=0/NaN/Infinity)，使用默认值 %s",
                    name,
                    _safe_env_value(name, raw_env),
                    default,
                )
                return default
            return val
        except (ValueError, TypeError):
            logger.debug(
                "环境变量 %s 的正 float 非法，回退默认值 %s: %r",
                name,
                default,
                raw_env,
                exc_info=True,
            )
            pass
    cfg = _get_config_manager()
    if cfg is not None:
        key = _resolve_key(name)
        if key is not None:
            val = cfg.get_float(key, default)
            if math.isnan(val) or math.isinf(val) or val <= 0:
                logger.warning(
                    "环境变量 %s='%s' 非法(<=0/NaN/Infinity)，使用默认值 %s",
                    name,
                    str(val),
                    default,
                )
                return default
            return val
    return default


def load_dotenv(*env_paths: Path, override: bool = False) -> list[Path]:
    """从 ``.env`` 文件加载环境变量到 ``os.environ``（启动早期使用）。

    审计 B-05 收敛:原 engine_config / web_launcher / web_monitor/run_server 各持一份实现。
    """
    loaded: list[Path] = []
    for env_path in env_paths:
        if not env_path.exists():
            continue
        logger.info("加载环境变量: %s", env_path)
        # Windows 用户常用系统代码页编辑发行目录下的 .env。UTF-8 是发行
        # 默认，兼容当前用户代码页则避免启动入口在读取配置前直接崩溃。
        # 回退禁用 locale.getpreferredencoding（os_tool_output_codec.md 同款纪律，
        # 2026-10-01 G10 审计 F-3）：生产 bat 公共头给全部计划任务子进程设
        # PYTHONUTF8=1，此时它返回 utf-8，回退退化为「utf-8 再试一遍」，GBK .env
        # 仍崩 —— Windows 显式 GBK；非 Windows 保留 locale（无此漂移面）。
        if sys.platform == "win32":
            fallback_encoding = "gbk"
        else:
            fallback_encoding = locale.getpreferredencoding(False)
        encodings = tuple(dict.fromkeys(("utf-8-sig", fallback_encoding)))
        lines: list[str] | None = None
        decode_error: UnicodeDecodeError | None = None
        for encoding in encodings:
            try:
                lines = env_path.read_text(encoding=encoding).splitlines()
                if encoding != "utf-8-sig":
                    logger.warning(".env 非 UTF-8，已按回退编码 %s 读取: %s", encoding, env_path)
                break
            except UnicodeDecodeError as exc:
                decode_error = exc
        if lines is None:
            assert decode_error is not None
            raise decode_error
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            # P2-5 修复 (2026-06-12): 用 removeprefix + strip 处理
            # export/VAR=value、export\tVAR=value、export  VAR=value 等变体。
            # ENG-005 (2026-08-16): 原 ``line.lower().startswith("export")``
            # 会误伤以 export 开头的合法变量名(如 EXPORT_DATA=1 → 切成
            # _DATA=1 静默丢失)。dotenv 规范要求 export 后跟空白, 按
            # "export + 空白" 精确判定。
            if line[:6].lower() == "export" and line[6:7].isspace():
                line = line[6:].strip()  # "export" = 6 chars
            key, value = line.split("=", 1)
            key, value = key.strip(), value.strip()
            # P2-5 (GLM5.2 审计 / NT_REUSE L7): 行内注释仅当 '#' 前有空白时才生效
            # (dotenv 规范); 否则未加引号但含 '#' 的 value(如密码 KEY=pass#word)
            # 会被误截断成 'pass' → 柜台登录失败.
            # 引号包裹: KEY="foo" # comment → foo；KEY="pass#word" → pass#word
            # (闭合引号之后的空白+# 视为行尾注释；引号内 # 原样保留)。
            if value.startswith(('"', "'")):
                _q = value[0]
                _end = value.find(_q, 1)
                if _end > 0:
                    _rest = value[_end + 1 :].lstrip()
                    if not _rest or _rest.startswith("#"):
                        value = value[1:_end]
                    elif len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                        value = value[1:-1]
                elif len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                    value = value[1:-1]
            else:
                if value.startswith("#"):
                    value = ""
                else:
                    _comment_at = -1
                    for _i in range(1, len(value)):
                        if value[_i] == "#" and value[_i - 1] in (" ", "\t"):
                            _comment_at = _i
                            break
                    if _comment_at >= 0:
                        value = value[:_comment_at].strip()
            # ENG-006 (2026-08-21): 改为键存在性 setdefault 语义 (key not in
            # os.environ) —— 原真值判断 (not os.environ.get(key)) 会把调用方
            # 显式清空的 "" 视为未设置而被 .env 覆盖; 实盘门控严格 "==1"
            # 口径下, 清空开关必须保持清空 (launcher 第三道保险依赖此语义),
            # 与函数 docstring 宣称的 setdefault 一致。
            if key and (override or key not in os.environ):
                os.environ[key] = value
        loaded.append(env_path)
        if not override:
            break
    return loaded


# 通道名只允许这些字符——MT_CHANNEL 是用户可控输入，``.env.{channel}`` 直接拼路径，
# 必须挡住 ``../`` / 绝对路径 / NUL 等路径穿越。非法即忽略 overlay（退回仅基础 .env）。
_CHANNEL_RE = re.compile(r"[A-Za-z0-9_-]+")


def _refresh_env_only_after_env_load() -> None:
    """env 加载后刷新 env-only 键（修复「配置单例快照冻结」，best-effort 不抛）.

    ``get_config()`` 单例在**首次**构建时把 ``os.environ`` 快照进 ``_values`` 且
    此后不再重算；长驻进程的 **import 期**就会触发它，早于 ``main()`` 里的
    ``load_env_file()`` ⇒ **全部 env-only 键被永久冻结**（2026-09-18 实证：
    ``MT_RISK_ENGINE_MAX_POSITION=1000`` 引擎侧实读 0；告警七键全冻为空、673 条
    critical 告警静默落 fallback）。本函数在 env 就位后一次性纠正。

    **本处是唯一接线点**：各进程入口都经 ``load_env_file`` → ``load_channel_env``，
    故一处接线即覆盖全部入口，不依赖每个入口各自记得补调用。

    局部 import 规避 ``env_utils`` ↔ ``configs`` 的模块级循环依赖；
    任何失败仅 WARNING —— 配置刷新不得阻断启动（fail-safe）。
    """
    try:
        from my_trader_pkg.configs import get_config

        changed = get_config().refresh_env_only()
        if changed:
            logger.warning(
                "load_channel_env: 刷新 %d 个 env-only 键（此前被配置单例快照冻结）",
                len(changed),
            )
    except Exception as e:
        logger.warning("load_channel_env: env-only 键刷新失败（配置可能仍被冻结）: %s", e)


def load_channel_env(*roots: Path, channel: str | None = None) -> list[Path]:
    """加载 ``.env``（基础）+ ``.env.<channel>``（券商通道 overlay），支持多 root。

    通道选择优先级：显式 ``channel`` 参数 > ``MT_CHANNEL`` 环境变量 > 无（仅基础 ``.env``）。

    语义（与各 run 脚本旧 ``setdefault`` 一致，向后兼容）：
      - **通道 overlay 先加载、基础 .env 后加载**，两者都是 setdefault（不覆盖已存在的
        ``os.environ``）。
      - 因此优先级为：**已设的 OS 环境变量 > 通道 overlay（``.env.<channel>``）> 基础
        ``.env``**。
      - 多个 root 时，overlay 与基础各沿用 ``load_dotenv`` 的「第一个存在的文件」语义
        （与旧引擎入口 ``load_dotenv(python/.env, my_trader/.env)`` 双路径一致）。
      - 未指定通道时，行为等价于 ``load_dotenv(*[r / ".env" for r in roots])``（零回归）。

    设计动机：华鑫 / 迅投(xtquant) / CTP 等多券商通道的凭证分文件存放
    （``.env.huaxin`` / ``.env.xtquant`` / ``.env.simnow``），一次只激活一个通道，
    避免把多通道挤在一个 ``.env`` 里、靠注释/反注释切换的易错做法。

    audit 2026-08-14（A 组预审 FIX-1）：此前本函数只在 ``run_strategy_live_*``
    两个脚本被调用，``run_hft_engine`` / ``run_xtquant_launcher`` 主入口从未接线 ——
    用户按本 docstring 把 xtquant 凭证放 ``.env.xtquant`` 会静默不生效。
    引擎入口（``engine_config.load_env_file``）现以双 root 调用本函数接线。
    """
    channel = (channel if channel is not None else os.environ.get("MT_CHANNEL", "")).strip()
    loaded: list[Path] = []
    if channel:
        if _CHANNEL_RE.fullmatch(channel):
            loaded += load_dotenv(*[r / f".env.{channel}" for r in roots])
        else:
            logger.warning(
                "MT_CHANNEL=%r 含非法字符（仅允许 [A-Za-z0-9_-]）→ 忽略通道 overlay，仅加载 .env",
                channel,
            )
    loaded += load_dotenv(*[r / ".env" for r in roots])
    # 2026-09-18: env 加载完成后刷新 env-only 键。
    # 单例若已在 import 期建成，其 env-only 键全部冻结在「env 未就位」的快照上
    # （ConfigManager.refresh_env_only docstring 有完整实证）。
    _refresh_env_only_after_env_load()
    return loaded


__all__ = [
    "DEFAULT_XTQUANT_ACCOUNT_ID",
    "ensure_nautilus_trader_health",
    "ensure_xtquant_package",
    "scoped_env",
    "scoped_env_pop",
    "env_bool",
    "env_bool_tristate",
    "env_bool_with_alias",
    "env_decimal",
    "env_enabled",
    "env_float",
    "env_int",
    "env_positive_decimal",
    "env_positive_float",
    "env_str",
    "env_str_raw",
    "env_str_set",
    "env_truthy_strict_one",
    "LiveGateSnapshot",
    "live_gate_snapshot",
    "paper_mode_from_env",
    "load_channel_env",
    "load_dotenv",
    "xtquant_trader_enabled",
]
