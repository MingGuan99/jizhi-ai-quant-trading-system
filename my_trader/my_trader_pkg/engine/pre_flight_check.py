"""实盘前一键环境自检工具

启动实盘 Engine 之前，运行本脚本自动检查所有关键依赖，
全部通过打印绿色 ✅，任何一个红色 ❌ 阻止启动.

检查项:
  1. 华鑫连接可达性 - TCP 连通测试到前置机
  2. IPC UDS 存活 - 检查 UDS socket 文件/TCP 端口可访问性
  3. SQLite 完整性 - PRAGMA integrity_check
  4. Prometheus 指标正常 - GET /metrics 端点可达
  5. 通知渠道配置检查（已配置≠可通）- 检查 6 个渠道环境变量配置
  6. 磁盘剩余 >20% - shutil.disk_usage
  7. 内存可用 >500MB - psutil 或 /proc/meminfo
  8. 券池状态 - 当前持仓概览
  9. 隔夜单状态 - PENDING 隔夜单统计
 10. 实盘门控严格模式 - 生产环境 ``MT_LIVE_TRADING_STRICT=1`` fail-closed 校验
 11. 生产安全 posture - 生产环境 ``MT_AUDIT_HMAC_REQUIRED=1`` + ``MT_RISK_PIPELINE_STRICT`` 不被关闭 + ``MT_RISK_BYPASS`` 不启用

用法:
    python pre_flight_check.py [--env <env_name>] [--no-color] [--skip <check_names>]

退出码:
    0 - 全部通过
    1 - 存在失败项
"""

from __future__ import annotations

import contextlib
import logging
import os
import shutil
import socket
import sqlite3
import sys
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.env_utils import (
    DEFAULT_XTQUANT_ACCOUNT_ID,
    env_int,
    env_str,
    env_str_raw,
    env_str_set,
    env_truthy_strict_one,
    xtquant_trader_enabled,
)

from .persistence import get_pool

logger = logging.getLogger("pre_flight_check")


def _cfg() -> Any:
    try:
        from my_trader_pkg.configs import get_config

        return get_config()
    except ImportError:
        return None


# =============================================================================
# CheckResult
# =============================================================================


class CheckStatus:
    PASS = "PASS"
    FAIL = "FAIL"
    WARN = "WARN"
    SKIP = "SKIP"


@dataclass
class CheckResult:
    name: str
    status: str  # PASS | FAIL | WARN | SKIP
    message: str = ""
    detail: str = ""
    duration_ms: float = 0.0
    critical: bool = True


# =============================================================================
# Color helpers
# =============================================================================

_GREEN = "\033[0;32m"
_RED = "\033[0;31m"
_YELLOW = "\033[1;33m"
_CYAN = "\033[0;36m"
_BOLD = "\033[1m"
_NC = "\033[0m"

_ICONS = {
    CheckStatus.PASS: "✅",
    CheckStatus.FAIL: "❌",
    CheckStatus.WARN: "⚠️",
    CheckStatus.SKIP: "⏭️",
}


def _color(status: str, text: str) -> str:
    if status == CheckStatus.PASS:
        return f"{_GREEN}{text}{_NC}"
    if status == CheckStatus.FAIL:
        return f"{_RED}{text}{_NC}"
    if status == CheckStatus.WARN:
        return f"{_YELLOW}{text}{_NC}"
    return text


# =============================================================================
# Project paths
# =============================================================================


def _project_root() -> Path:
    return Path(__file__).resolve().parent.parent.parent


def _python_dir() -> Path:
    return Path(__file__).resolve().parent.parent


def _is_windows() -> bool:
    return sys.platform.startswith("win")


# =============================================================================
# Base check
#
# G-03 收敛 (2026-05-08 v5): 本类是 preflight 检查框架的**单一基类**.
# （本机进程 ExecStartPre）都应通过 import + 复用 BaseCheck 子类
# 避免重复实现磁盘 / 内存 / Prometheus 等通用检查.
#
# 已实现的子类（开箱即用）:
#   - HuaxinConnectivityCheck    华鑫前置机 TCP 连通
#   - IpcUdsAliveCheck           IPC UDS / TCP 端口可用
#   - SqliteIntegrityCheck       SQLite PRAGMA integrity_check
#   - PrometheusMetricsCheck     /metrics 端点可达
#   - AlertNotifierChannelsCheck 6 个告警通道环境变量
#   - DiskSpaceCheck             磁盘可用空间 > 阈值
#   - MemoryAvailableCheck       可用内存 > 500MB
#   - PositionPoolStatusCheck    持仓快照
#   - OvernightOrdersStatusCheck 隔夜单统计
#   - LiveTradingGuardEnvCheck     生产 MT_LIVE_TRADING_STRICT=1 fail-closed
#   - ProductionSecurityPostureCheck 生产 MT_AUDIT_HMAC_REQUIRED + MT_RISK_PIPELINE_STRICT
# =============================================================================

# 宽松真值集 —— 仅用于「生产安全 posture」的 MT_RISK_BYPASS 判定：运行时
# hx_risk_engine_config 经 ConfigManager 布尔（env_utils._TRUE_SET 含 "on"）解析，
# bypass 判定宽松方向 = fail-loud（宁可误报也不漏报旁路）。
# 放行类资金门控（MT_LIVE_TRADING_ALLOW / XTQUANT_ALLOW_LIVE_TRADING）一律严格
# "1"（audit/#275，env_utils.env_truthy_strict_one），pre_flight 判定必须与运行时
# 门控同口径，否则自检结论与下单行为分叉（2026-08-14 审计修复 #3313 遗留）。
_LOOSE_TRUE_TOKENS: frozenset[str] = frozenset({"1", "true", "yes", "on"})

# HMAC 判定专用真值集 —— 与运行时唯一消费方 common/audit.py 的
# ("1","true","yes") 严格同口径。PF-01（audit 2026-09-16）：此前 HMAC 共用
# _LOOSE_TRUE_TOKENS，多出的 "on" 令 pre_flight 报「安全 posture 达标」而运行时
# 并不强制 HMAC 签名（分叉方向 fail-open）；拆出本集后 "on" 在生产必判 FAIL。
_HMAC_TRUE_TOKENS: frozenset[str] = frozenset({"1", "true", "yes"})

# 生产环境别名。运行时 hx_risk_engine_config 视 MT_ENV in ("prod", "production") 均为
# 生产（强制 bypass=False）；pre_flight 各生产门控判定必须与之一致，否则运维用
# "prod" 别名时生产安全检查被静默降级。专项整治 2026-08-08。
_PRODUCTION_ENV_NAMES: frozenset[str] = frozenset({"prod", "production"})


def _is_production_env(env_name: str) -> bool:
    """判断 env_name 是否为生产环境（识别 "prod" / "production" 别名）。"""
    return env_name in _PRODUCTION_ENV_NAMES


class BaseCheck(ABC):
    name: str = ""
    critical: bool = True

    def run(self) -> CheckResult:
        t0 = time.perf_counter()
        try:
            result = self._do_check()
            result.name = self.name
            result.critical = self.critical
        except Exception as e:
            elapsed = (time.perf_counter() - t0) * 1000
            result = CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=f"检查执行异常: {e}",
                duration_ms=elapsed,
                critical=self.critical,
            )
        else:
            result.duration_ms = (time.perf_counter() - t0) * 1000
        return result

    @abstractmethod
    def _do_check(self) -> CheckResult: ...


# =============================================================================
# 1. 华鑫连接可达性
# =============================================================================


class HuaxinConnectivityCheck(BaseCheck):
    name = "华鑫连接可达性"
    critical = True

    def _do_check(self) -> CheckResult:
        addresses = self._collect_front_addresses()
        if not addresses:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message="未找到华鑫前置地址配置（MT_ACCOUNTS / HUAXIN_FRONT_ADDRESS 均为空），跳过连通检查",
                critical=True,
            )

        results: list[dict[str, Any]] = []
        all_ok = True
        for label, addr in addresses:
            host, port = self._parse_tcp_address(addr)
            if not host:
                results.append(
                    {"label": label, "address": addr, "reachable": False, "error": "无法解析地址"}
                )
                all_ok = False
                continue
            ok, err = self._tcp_ping(host, port, timeout=5.0)
            results.append(
                {
                    "label": label,
                    "address": addr,
                    "host": host,
                    "port": port,
                    "reachable": ok,
                    "error": err,
                }
            )
            if not ok:
                all_ok = False

        detail_lines = []
        for r in results:
            icon = _ICONS[CheckStatus.PASS] if r["reachable"] else _ICONS[CheckStatus.FAIL]
            addr_display = f"{r.get('host', '?')}:{r.get('port', '?')}"
            detail_lines.append(f"  {icon} {r['label']}: {addr_display}")

        if all_ok:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"所有 {len(results)} 个前置地址均可连通",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=f"{sum(1 for r in results if not r['reachable'])}/{len(results)} 个前置地址不可达",
                detail="\n".join(detail_lines),
            )

    def _collect_front_addresses(self) -> list[tuple[str, str]]:
        addresses: list[tuple[str, str]] = []

        _c = _cfg()
        raw_accounts = (_c.get_str("env.accounts", "") if _c else "") or env_str("MT_ACCOUNTS", "")
        raw_accounts = raw_accounts.strip()
        if raw_accounts:
            for entry in raw_accounts.split(","):
                entry = entry.strip()
                if not entry:
                    continue
                parts = entry.split(":")
                aid = parts[0].strip()
                env_name = parts[2].strip() if len(parts) > 2 else ""
                front = _resolve_front_for_env(env_name, aid)
                if front:
                    addresses.append((f"账户:{aid}({env_name or '默认'})", front))

        _c = _cfg()
        md_front = (_c.get_str("huaxin.front_address", "") if _c else "") or env_str(
            "HUAXIN_FRONT_ADDRESS", ""
        )
        md_front = md_front.strip()
        if md_front:
            addresses.append(("行情前置(HUAXIN_FRONT_ADDRESS)", md_front))

        return addresses

    @staticmethod
    def _parse_tcp_address(addr: str) -> tuple[str, int]:
        raw = addr.strip()
        for prefix in ("tcp://", "ssl://"):
            if raw.startswith(prefix):
                raw = raw[len(prefix) :]
                break
        if ":" in raw:
            host, port_str = raw.rsplit(":", 1)
            try:
                port = int(port_str)
                return host, port
            except ValueError:
                return "", 0
        return "", 0

    @staticmethod
    def _tcp_ping(host: str, port: int, timeout: float = 5.0) -> tuple[bool, str]:
        try:
            sock = socket.create_connection((host, port), timeout=timeout)
            sock.close()
            return True, ""
        except TimeoutError:
            return False, "连接超时"
        except ConnectionRefusedError:
            return False, "连接被拒绝"
        except OSError as e:
            return False, str(e)


def _resolve_front_for_env(env_name: str, account_id: str) -> str:
    env = env_name or account_id
    var_map = {
        "sim": "MT_SIM_FRONT",
        "24a": "MT_24A_FRONT",
        "24b": "MT_24B_FRONT",
        "sh": "MT_SH_FRONT",
        "sz": "MT_SZ_FRONT",
        "l2_sh": "MT_L2_SH_FRONT",
        "l2_sz": "MT_L2_SZ_FRONT",
    }
    var_name = var_map.get(env, "")
    if var_name:
        return env_str(var_name, "")
    return ""


# =============================================================================
# 2. IPC UDS 存活
# =============================================================================


class IpcUdsAliveCheck(BaseCheck):
    name = "IPC UDS 存活"
    critical = True

    def _do_check(self) -> CheckResult:
        if _is_windows():
            return self._check_tcp()
        else:
            return self._check_uds()

    def _check_uds(self) -> CheckResult:
        runtime_dir = self._resolve_runtime_dir()
        # ENG-015（2026-08-16）：读 MT_IPC_EVENTS_SOCK / MT_IPC_CMDS_SOCK 覆盖 —— 引擎侧
        # 路径可经 .env 定制（ENG-001 惰性解析），自检硬编码默认名会与自定义
        # 路径脱节、把健康引擎误报为 WARN。
        events_path = env_str("MT_IPC_EVENTS_SOCK") or str(Path(runtime_dir) / "hx_events.sock")
        cmds_path = env_str("MT_IPC_CMDS_SOCK") or str(Path(runtime_dir) / "hx_cmds.sock")

        detail_lines = []
        all_ok = True

        for label, path in [("events.sock", events_path), ("cmds.sock", cmds_path)]:
            if os.path.exists(path):
                detail_lines.append(f"  {_ICONS[CheckStatus.PASS]} {label}: {path} (存在)")
            else:
                detail_lines.append(
                    f"  {_ICONS[CheckStatus.WARN]} {label}: {path} (不存在 —— Engine 可能未启动)"
                )
                all_ok = False

        if all_ok:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message="UDS socket 文件均已就绪",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message="部分 UDS socket 文件不存在（若 Engine 已启动则为异常）",
                detail="\n".join(detail_lines),
            )

    def _check_tcp(self) -> CheckResult:
        _c = _cfg()
        # PF-03 (audit 2026-09-16): 端口解析与引擎侧 engine_server 的
        # _safe_env_int 同口径 —— env 优先、越出 [1024,65535] 回默认。
        # 此前裸取 env_int 无夹取, MT_IPC_EVENTS_PORT=70000 时自检探测错端口,
        # 与引擎真实绑定错位、混淆真实故障。
        events_port = self._resolve_tcp_port(
            _c.get_int("ipc.events_port", 19876) if _c else None, "MT_IPC_EVENTS_PORT", 19876
        )
        cmds_port = self._resolve_tcp_port(
            _c.get_int("ipc.cmds_port", 19877) if _c else None, "MT_IPC_CMDS_PORT", 19877
        )

        detail_lines = []
        all_ok = True

        for label, port in [("events TCP", events_port), ("cmds TCP", cmds_port)]:
            ok, err = self._tcp_ping("127.0.0.1", port, timeout=2.0)
            if ok:
                detail_lines.append(
                    f"  {_ICONS[CheckStatus.PASS]} {label}: 127.0.0.1:{port} (可达)"
                )
            else:
                detail_lines.append(
                    f"  {_ICONS[CheckStatus.WARN]} {label}: 127.0.0.1:{port} ({err})"
                )
                all_ok = False

        if all_ok:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message="IPC TCP 端口均已就绪",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message="部分 IPC TCP 端口不可达（若 Engine 已启动则为异常）",
                detail="\n".join(detail_lines),
            )

    @staticmethod
    def _resolve_tcp_port(cfg_port: int | None, env_key: str, default: int) -> int:
        """与引擎侧 engine_server._safe_env_int 同口径的端口解析.

        cfg 值越界同样夹取；env 覆盖越界回默认（引擎侧行为）。"""
        base = cfg_port if cfg_port else default
        base = max(1024, min(base, 65535))
        env_port = env_int(env_key, base)
        if not (1024 <= env_port <= 65535):
            logger.warning(
                "IPC 端口 env %s=%s 越界 [1024,65535], 回默认 %s（与引擎同口径）",
                env_key,
                env_port,
                base,
            )
            return base
        return env_port

    @staticmethod
    def _resolve_runtime_dir() -> str:
        # ENG-209（引擎入口第二轮盲核）：委托 ipc.socket_utils._runtime_dir
        # （D-09 声明的唯一权威源, engine_config 已委托）, 消除本地重实现与
        # 权威源的分叉（探测目录与引擎实际落点不一致会放大 ENG-015 的误判面）。
        from my_trader_pkg.ipc.socket_utils import _runtime_dir

        return _runtime_dir()

    @staticmethod
    def _tcp_ping(host: str, port: int, timeout: float = 2.0) -> tuple[bool, str]:
        try:
            sock = socket.create_connection((host, port), timeout=timeout)
            sock.close()
            return True, ""
        except TimeoutError:
            return False, "连接超时"
        except ConnectionRefusedError:
            return False, "连接被拒绝"
        except OSError as e:
            return False, str(e)


# =============================================================================
# 3. SQLite 完整性
# =============================================================================


class SqliteIntegrityCheck(BaseCheck):
    name = "SQLite 完整性"
    critical = True

    def _do_check(self) -> CheckResult:
        db_path = self._resolve_db_path()
        if not db_path.exists():
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=f"数据库文件不存在: {db_path}（首次运行？无妨）",
                detail="",
            )

        _pool = None
        conn = None
        try:
            # C-10 收敛：优先使用 persistence 连接池，避免绕过 WAL 模式。
            # pre_flight_check 可能作为独立脚本运行（persistence 未初始化），
            # 此时回退到直接 sqlite3.connect。
            # 注：使用 pool.get() 时必须通过 pool.close() 释放线程连接（而非直接
            # conn.close()）——直接关闭 sqlite3.Connection 会使 pool._local.conn
            # 残留已关闭引用，下次 pool.get() 返回已关闭连接，报 ProgrammingError。
            try:
                from my_trader_pkg.engine.persistence import get_pool

                _pool = get_pool()
                conn = _pool.get()
            except (ImportError, RuntimeError):
                conn = sqlite3.connect(str(db_path))
                # 存储层横切审计 (§7.5 连接面补齐): 本条是池不可用时的降级路径
                # (persistence 未初始化 / 独立脚本跑), 主路径经 _ConnectionPool._open
                # 已有 30s 扛锁, 降级路径原来只剩 connect 隐式 5s。显式对齐同一口径,
                # 防 pre-flight 巡检与运行中引擎读写抢 hx_state.db 时误报 FAIL。
                conn.execute("PRAGMA busy_timeout=30000")
            rows = conn.execute("PRAGMA integrity_check").fetchall()
        except sqlite3.DatabaseError as e:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=f"无法打开数据库: {e}",
                detail="",
            )
        finally:
            # ENG-010b：DatabaseError 路径也必须释放池连接。
            if _pool is not None:
                with contextlib.suppress(Exception):
                    _pool.close()
            elif conn is not None:
                conn.close()

        errors = [r[0] for r in rows if r[0] != "ok"]
        if not errors:
            size_mb = db_path.stat().st_size / (1024 * 1024)
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"数据库完整 ({size_mb:.1f} MB)",
                detail="",
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=f"数据库损坏: {len(errors)} 项异常",
                detail="\n".join(f"  - {e}" for e in errors[:10]),
            )

    @staticmethod
    def _resolve_db_path() -> Path:
        _c = _cfg()
        # S-07 (audit 2026-09-16): 回退分支走 env_str_raw —— env_str 经
        # ConfigManager 会回声 load_all 快照的陈旧 env.* 镜像（delenv 后仍返旧值,
        # env_utils #4361 同族前科），令 test_resolve_db_path_default 单跑必红。
        # 显式 cfg 已在上半段读取, 此处只需真实 os.environ。
        explicit = (_c.get_str("env.state_db", "") if _c else "") or env_str_raw("MT_STATE_DB", "")
        if explicit:
            return Path(explicit).expanduser()
        return _project_root() / "data" / "hx_state.db"


# =============================================================================
# 4. Prometheus 指标正常
# =============================================================================


class PrometheusMetricsCheck(BaseCheck):
    name = "Prometheus 指标正常"
    critical = False

    def _do_check(self) -> CheckResult:
        _c = _cfg()
        bind = (_c.get_str("metrics.bind", "127.0.0.1") if _c else "") or env_str(
            "MT_METRICS_BIND", "127.0.0.1"
        )
        port = (_c.get_int("metrics.port", 9100) if _c else None) or env_int(
            "MT_METRICS_PORT", 9100
        )

        try:
            import urllib.request

            url = f"http://{bind}:{port}/metrics"
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                body = resp.read().decode("utf-8", errors="replace")
        except Exception as e:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=f"无法抓取 Prometheus 指标 ({bind}:{port}): {e}",
                detail="Engine 可能未启动或 metrics server 未绑定",
            )

        indicators = [
            "hx_engine_uptime_seconds",
            "hx_huaxin_connected",
            "hx_ipc_event_clients",
            "hx_engine_ready",
        ]

        found = [ind for ind in indicators if ind in body]
        missing = [ind for ind in indicators if ind not in body]

        detail_lines = []
        for ind in indicators:
            icon = _ICONS[CheckStatus.PASS] if ind in found else _ICONS[CheckStatus.WARN]
            detail_lines.append(f"  {icon} {ind}")

        if len(found) == len(indicators):
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"Prometheus 指标端点正常，关键指标齐全 ({bind}:{port})",
                detail="\n".join(detail_lines),
            )
        elif len(found) > 0:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=f"部分指标缺失: {', '.join(missing)}",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message="指标端点可达但缺少关键指标",
                detail="\n".join(detail_lines),
            )


# =============================================================================
# 5. 通知渠道配置检查（已配置≠可通）
# =============================================================================


class AlertNotifierChannelsCheck(BaseCheck):
    """通知渠道**配置存在性**检查（R4 诚实化，批三 2026-09-28）.

    只验证 6 个渠道的环境变量是否配置（configured ≠ 可通），**不做**真实
    连通性探测 —— 旧名「六通道可通」名实不符（审计 O-07：env 存在性 ≠
    webhook 可达 / 凭证有效，真实可达性要到发送时才被 ``_post`` 判定）。
    需要真实探测时另行走渠道诊断（``AlertNotifier.check_all_channels`` /
    手工发测试告警），不在预检范围（预检保持零出站网络调用）。
    """

    name = "通知渠道配置检查（已配置≠可通）"
    critical = False

    _CHANNELS = {
        "dingtalk": {"env_var": "MT_ALERT_DINGTALK_WEBHOOK", "label": "钉钉"},
        "wechat": {"env_var": "MT_ALERT_WECHAT_WEBHOOK", "label": "企业微信"},
        "feishu": {"env_var": "MT_ALERT_FEISHU_WEBHOOK", "label": "飞书"},
        "telegram": {"env_var": "MT_ALERT_TELEGRAM_TOKEN", "label": "Telegram"},
        "slack": {"env_var": "MT_ALERT_SLACK_WEBHOOK", "label": "Slack"},
        "email": {"env_var": "MT_ALERT_EMAIL_SMTP", "label": "邮件"},
    }

    def _do_check(self) -> CheckResult:
        detail_lines = ["本检查仅验证渠道环境变量是否配置（已配置≠可通），不探测真实连通性"]
        configured = 0

        for ch_id, ch_info in self._CHANNELS.items():
            label = ch_info["label"]
            env_var = ch_info["env_var"]
            # ``alert.*`` 七个键在 ConfigSchema 里是 env-only（yaml_path=None），
            # 但 ConfigManager 单例在首次构建时把 os.environ 快照进 _values 且
            # 此后不再重算 —— 经 env_str 读会吃到冻结快照回声（进程环境已 delenv
            # 后仍报「已配置」；2026-09-18 引擎侧告警静默盲区同因）。本检查问的是
            # 「渠道环境变量是否配置」，故与 DiskSpaceCheck 同口径用 env_str_raw
            # 直读进程环境（唯一事实源）。
            value = env_str_raw(env_var, "")

            if value:
                configured += 1
                masked = value[:20] + "..." if len(value) > 20 else value
                extra = ""
                if ch_id == "telegram":
                    chat_id = env_str_raw("MT_ALERT_TELEGRAM_CHAT_ID", "")
                    if not chat_id:
                        extra = " (缺少 CHAT_ID)"
                        detail_lines.append(
                            f"  {_ICONS[CheckStatus.WARN]} {label}: {masked} [已配置 token]{extra}"
                        )
                        continue
                detail_lines.append(f"  {_ICONS[CheckStatus.PASS]} {label}: {masked} [已配置]")
            else:
                detail_lines.append(
                    f"  {_ICONS[CheckStatus.SKIP]} {label}: [未配置] (export {env_var}=...)"
                )

        if configured == 0:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message="所有 6 个告警渠道均未配置（华鑫托管机房可能不需要互联网告警）",
                detail="\n".join(detail_lines),
            )
        elif configured >= 2:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"{configured}/6 个告警渠道已配置",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=f"仅 {configured}/6 个告警渠道已配置，建议至少配置 2 个",
                detail="\n".join(detail_lines),
            )


# =============================================================================
# 6. 磁盘剩余 >20%
# =============================================================================


class DiskSpaceCheck(BaseCheck):
    name = "磁盘剩余 >20%"
    critical = True

    def _do_check(self) -> CheckResult:
        paths_to_check = self._get_paths_to_check()
        detail_lines = []
        all_ok = True

        for label, path in paths_to_check:
            if not os.path.exists(path):
                with contextlib.suppress(OSError):
                    os.makedirs(path, exist_ok=True)
            try:
                usage = shutil.disk_usage(path)
                total_gb = usage.total / (1024**3)
                free_gb = usage.free / (1024**3)
                pct_free = (usage.free / usage.total) * 100 if usage.total > 0 else 0
            except OSError:
                # PF-02 (audit 2026-09-16): 探测失败计入 all_ok=False —— 此前全部
                # 路径 OSError 时仍返回 PASS（fail-open），关键路径磁盘状态不可知
                # 却报「达标」，与 critical 检查的语义相悖。
                all_ok = False
                detail_lines.append(f"  {_ICONS[CheckStatus.WARN]} {label}: 无法获取磁盘信息")
                continue

            if pct_free > 20:
                detail_lines.append(
                    f"  {_ICONS[CheckStatus.PASS]} {label}: {free_gb:.1f} GB 可用 "
                    f"({pct_free:.1f}% / 共 {total_gb:.1f} GB)"
                )
            else:
                all_ok = False
                detail_lines.append(
                    f"  {_ICONS[CheckStatus.FAIL]} {label}: {free_gb:.1f} GB 可用 "
                    f"({pct_free:.1f}% < 20% —— 磁盘空间不足!)"
                )

        if all_ok:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message="关键路径磁盘剩余 >20%",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message="磁盘检查未通过（剩余不足 20% 或无法探测）",
                detail="\n".join(detail_lines),
            )

    @staticmethod
    def _get_paths_to_check() -> list[tuple[str, str]]:
        # R10-B-1（2026-09-22 第十轮复核）：发行形态 state_db/logs 由 launcher
        # 注入用户目录（MT_STATE_DB/MT_WEB_LOG_DIR）—— 磁盘检查必须覆盖真实落点
        # 而非只读安装目录；env 缺失时回落既有项目根路径（开发形态零变化）。
        # 用 env_str_raw（进程环境唯一事实源），防 ConfigManager 冻结快照回声
        # 旧值（env_utils.py:221-230 登记的 2026-08-26 实证教训）。
        state_db = env_str_raw("MT_STATE_DB", "").strip()
        log_dir = env_str_raw("MT_WEB_LOG_DIR", "").strip()
        data_path = str(Path(state_db).parent) if state_db else str(_project_root() / "data")
        logs_path = log_dir or str(_project_root() / "logs")
        paths = [
            ("项目根目录", str(_project_root())),
            ("data 目录", data_path),
            ("logs 目录", logs_path),
        ]
        if not _is_windows():
            paths.append(("/tmp", "/tmp"))
            paths.append(("$HOME", str(Path.home())))
        return paths


# =============================================================================
# 7. 内存可用 >500MB
# =============================================================================


def _get_windows_memory_info() -> dict[str, float] | None:
    import ctypes
    import ctypes.wintypes

    class MEMORYSTATUSEX(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.wintypes.DWORD),
            ("dwMemoryLoad", ctypes.wintypes.DWORD),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    try:
        mem = MEMORYSTATUSEX()
        mem.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(  # type: ignore[attr-defined]
            ctypes.byref(mem)
        ):  # ctypes.windll 仅 Windows 存在;Linux mypy stub 无此属性(运行期由外层 try/except 兜底)
            return None
        return {
            "total_mb": mem.ullTotalPhys / (1024 * 1024),
            "available_mb": mem.ullAvailPhys / (1024 * 1024),
            "used_pct": float(mem.dwMemoryLoad),
        }
    except Exception:
        return None


class MemoryAvailableCheck(BaseCheck):
    name = "内存可用 >500MB"
    critical = True

    def _do_check(self) -> CheckResult:
        mem_info = self._get_memory_info()
        if mem_info is None:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message="无法获取内存信息",
                detail="",
            )

        total_mb = mem_info.get("total_mb", 0)
        available_mb = mem_info.get("available_mb", 0)
        used_pct = mem_info.get("used_pct", 0)

        detail_lines = [
            f"  总内存: {total_mb:.0f} MB",
            f"  可用:   {available_mb:.0f} MB",
            f"  已用:   {used_pct:.1f}%",
        ]

        if available_mb > 500:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"可用内存 {available_mb:.0f} MB > 500 MB",
                detail="\n".join(detail_lines),
            )
        else:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=f"可用内存 {available_mb:.0f} MB < 500 MB（内存不足!）",
                detail="\n".join(detail_lines),
            )

    @staticmethod
    def _get_memory_info() -> dict[str, float] | None:
        try:
            import psutil

            mem = psutil.virtual_memory()
            return {
                "total_mb": mem.total / (1024 * 1024),
                "available_mb": mem.available / (1024 * 1024),
                "used_pct": mem.percent,
            }
        except ImportError:
            logger.debug("psutil 不可用，回退 /proc/meminfo: %r", sys.platform, exc_info=True)
            pass

        if _is_windows():
            return _get_windows_memory_info()

        try:
            with open("/proc/meminfo") as f:
                raw = f.read()
            info: dict[str, int] = {}
            for line in raw.splitlines():
                if ":" in line:
                    key, val = line.split(":", 1)
                    val = val.strip().split()[0]
                    with contextlib.suppress(ValueError):
                        info[key.strip()] = int(val)

            total_kb = info.get("MemTotal", 0)
            available_kb = info.get("MemAvailable", 0) or (
                info.get("MemFree", 0) + info.get("Buffers", 0) + info.get("Cached", 0)
            )
            used_pct = ((total_kb - available_kb) / total_kb * 100) if total_kb > 0 else 0
            return {
                "total_mb": total_kb / 1024,
                "available_mb": available_kb / 1024,
                "used_pct": used_pct,
            }
        except (OSError, ValueError):
            logger.debug("内存信息读取失败，按不可用返回: %r", "/proc/meminfo", exc_info=True)
            pass

        return None


# =============================================================================
# 8. 券池状态
# =============================================================================


class PositionPoolStatusCheck(BaseCheck):
    name = "券池状态"
    critical = False

    def _do_check(self) -> CheckResult:
        _pool = None
        conn = None
        try:
            _pool = get_pool()
            conn = _pool.get()
            # ENG-010（2026-08-16）：只展示最新交易日的记录 —— 旧实现全表无
            # 日期过滤，历史交易日的买入混入「今日买入」展示（误导运维）。
            rows = conn.execute(
                "SELECT instrument_id, today_buy_qty, trade_date FROM engine_today_buy"
                " WHERE trade_date = (SELECT MAX(trade_date) FROM engine_today_buy)"
            ).fetchall()

            if not rows:
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.PASS,
                    message="今日无买入追踪记录",
                    detail="",
                )

            detail_lines = []
            total_instruments = 0
            for r in rows:
                inst = r["instrument_id"]
                qty = r["today_buy_qty"]
                td = r["trade_date"]
                if qty != 0:
                    total_instruments += 1
                    detail_lines.append(f"  {inst}: 今日买入 {qty} 股 (交易日: {td})")

            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"{total_instruments} 个标的有今日买入记录",
                detail="\n".join(detail_lines) if detail_lines else "",
            )
        except Exception as e:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=f"读取持仓失败: {e}",
                detail="",
            )
        finally:
            # ENG-010b：异常路径也必须释放连接池线程连接，防 pool._local.conn
            # 残留已关闭/占用的引用。
            if _pool is not None:
                with contextlib.suppress(Exception):
                    _pool.close()


# =============================================================================
# 9. 隔夜单状态
# =============================================================================


class OvernightOrdersStatusCheck(BaseCheck):
    name = "隔夜单状态"
    critical = False

    def _do_check(self) -> CheckResult:
        _pool = None
        try:
            db_path = self._resolve_db_path()
            if not db_path.exists():
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.PASS,
                    message="数据库不存在，无隔夜单",
                    detail="",
                )

            # C-10 收敛：优先使用 persistence 连接池，避免绕过 WAL 模式。
            # pre_flight_check 可能作为独立脚本运行（persistence 未初始化），
            # 此时回退到直接 sqlite3.connect。
            # 同上：用 pool.close() 而非 conn.close() 释放线程连接，防止
            # pool._local.conn 残留已关闭引用。
            try:
                from my_trader_pkg.engine.persistence import get_pool

                _pool = get_pool()
                conn = _pool.get()
            except (ImportError, RuntimeError):
                conn = sqlite3.connect(str(db_path))
                conn.row_factory = sqlite3.Row

            # ENG-206（引擎入口第二轮盲核）：用 sqlite_master 探表, 不再用
            # ``SELECT 1 FROM overnight_orders`` 盲探 —— 后者抛 OperationalError
            # 还可能是 database is locked / 磁盘 I/O 错, 被外层 except 误报成
            # 「表不存在」PASS, 掩盖真实异常。探表确认不存在才 PASS。
            _table_probe = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='overnight_orders'"
            ).fetchone()
            if _table_probe is None:
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.PASS,
                    message="overnight_orders 表不存在，无隔夜单",
                    detail="",
                )
            rows = conn.execute(
                "SELECT order_id, instrument_id, side, quantity, price, order_type, "
                "status, trade_date, created_at, error_message "
                "FROM overnight_orders WHERE status='PENDING' ORDER BY created_at"
            ).fetchall()

            if not rows:
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.PASS,
                    message="无待提交隔夜单",
                    detail="",
                )

            detail_lines = []
            for r in rows:
                price_str = f"@{r['price']}" if r["price"] else "@市价"
                detail_lines.append(
                    f"  {r['instrument_id']} {r['side']} {r['quantity']}股"
                    f"{price_str} [{r['order_type']}] "
                    f"交易日={r['trade_date']} id={r['order_id'][:8]}..."
                )

            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"{len(rows)} 条隔夜单待提交（09:25:00 自动提交）",
                detail="\n".join(detail_lines),
            )
        except Exception as e:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=f"读取隔夜单失败: {e}",
                detail="",
            )
        finally:
            # ENG-010b：查询异常（表缺失等）路径也必须释放池连接，防
            # pool._local.conn 残留占用。
            if _pool is not None:
                with contextlib.suppress(Exception):
                    _pool.close()

    @staticmethod
    def _resolve_db_path() -> Path:
        _c = _cfg()
        # S-07 (audit 2026-09-16): 回退分支走 env_str_raw —— env_str 经
        # ConfigManager 会回声 load_all 快照的陈旧 env.* 镜像（delenv 后仍返旧值,
        # env_utils #4361 同族前科），令 test_resolve_db_path_default 单跑必红。
        # 显式 cfg 已在上半段读取, 此处只需真实 os.environ。
        explicit = (_c.get_str("env.state_db", "") if _c else "") or env_str_raw("MT_STATE_DB", "")
        if explicit:
            return Path(explicit).expanduser()
        return _project_root() / "data" / "hx_state.db"


# =============================================================================
# 10. 实盘门控严格模式 (MT_LIVE_TRADING_STRICT)
# =============================================================================


class LiveTradingGuardEnvCheck(BaseCheck):
    """生产环境 fail-closed：必须 ``MT_LIVE_TRADING_STRICT=1``.

    与 ``adapters.huaxin.live_trading_guard`` Rule 3 联动：严格模式下须显式
    ``MT_LIVE_TRADING_ALLOW=1`` 才放行真实下单/撤单/改单。本检查只验证 env
    配置 posture，不探测 front_address。
    """

    name = "实盘门控严格模式"
    critical = True

    @staticmethod
    def _resolve_env_name() -> str:
        _c = _cfg()
        raw = (_c.get_str("env.name", "") if _c else "") or env_str("MT_ENV", "")
        return raw.strip().lower()

    @staticmethod
    def _env_token(name: str) -> str:
        return env_str(name, "").strip().lower()

    def _do_check(self) -> CheckResult:
        env_name = self._resolve_env_name()
        is_production = _is_production_env(env_name)
        strict_token = self._env_token("MT_LIVE_TRADING_STRICT")
        allow_token = self._env_token("MT_LIVE_TRADING_ALLOW")
        # 与运行时门控 env_truthy_strict_one 同口径：严格 == "1"
        # （audit/#275 M-03/M-04）。旧宽松集会把 true/yes/on 判成「允许真实交易」，
        # 而运行时 live_trading_guard 已 fail-closed 拒绝 —— 自检与下单行为分叉。
        strict_on = strict_token == "1"
        allow_on = allow_token == "1"

        env_display = env_name or "(unset)"
        detail = "\n".join(
            [
                f"  MT_ENV={env_display}",
                f"  MT_LIVE_TRADING_STRICT={strict_token or '(unset)'}",
                f"  MT_LIVE_TRADING_ALLOW={allow_token or '(unset)'}",
            ]
        )

        if is_production and not strict_on:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=(
                    "生产环境 (MT_ENV=production) 必须设置 MT_LIVE_TRADING_STRICT=1"
                    "（严格模式是显式 opt-in 姿态；华鑫门控 Rule 4 本身默认 fail-closed"
                    " 拒绝，本项为纵深防御与审计可读性要求）"
                ),
                detail=detail,
            )

        if strict_on and allow_on:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message="严格模式已启用，MT_LIVE_TRADING_ALLOW 已显式 opt-in，允许真实交易",
                detail=detail,
            )

        if strict_on:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=(
                    "严格模式已启用，实盘下单仍禁用"
                    "（需 MT_LIVE_TRADING_ALLOW=1 才放行，推荐生产默认 posture）"
                ),
                detail=detail,
            )

        return CheckResult(
            name=self.name,
            status=CheckStatus.WARN,
            message=(
                "未启用 MT_LIVE_TRADING_STRICT=1，华鑫门控 Rule 4 默认 fail-closed"
                " 拒绝真实交易（dev/staging 可接受，生产须设 strict=1）"
            ),
            detail=detail,
        )


# =============================================================================
# 10b. XTQUANT 实盘门控 posture (严格 == "1" 语义 + 通道装配一致性)
# =============================================================================


class XtQuantLiveTradingGateCheck(BaseCheck):
    """XTQUANT 通道实盘门控 posture（audit 2026-08-14，A 组预审 FIX-2）。

    :class:`LiveTradingGuardEnvCheck` 只覆盖华鑫（MT_LIVE_TRADING_STRICT），
    xtquant 通道此前在 pre_flight 无任何门控检查。本检查覆盖两点：

    - **严格门控语义**：放行判定与 ``xttrader_submit`` Gate0 同源
      （``env_utils.env_truthy_strict_one``，仅认 ``"1"``）。已设置但非 "1" 时：
      * 显式 dry-run 词（``0/false/no/off``，launcher 默认置零同款姿势）→ PASS；
      * 其余歧义值（``true/yes/on/...``）→ FAIL：用户以为开了实盘、实际不下真单。
    - **装配一致性**：真单闸 "1" 但交易通道未启用时 FAIL —— guard 注入列表
      将无 XTQUANT exec client，"以为在跑、实际没有"。装配启用判定与
      ``run_hft_engine`` 注入列表同源（``env_utils.xtquant_trader_enabled``）。
    """

    name = "XTQUANT 实盘门控严格模式"
    critical = True

    # 显式 dry-run 词集合（env_utils._FALSE_SET 同口径；与 launcher 置 "0" 姿势一致）
    _DRYRUN_TOKENS: frozenset[str] = frozenset({"0", "false", "no", "off"})

    def _do_check(self) -> CheckResult:
        # R8 P3 收敛: 原始 token 只做展示/歧义分诊, 与下行 env_truthy_strict_one
        # 同属直读白名单族 (env_str_raw: 进程环境唯一事实源, 不经 ConfigManager)
        allow_token = env_str_raw("XTQUANT_ALLOW_LIVE_TRADING")
        live_on = env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
        trader_on = xtquant_trader_enabled()

        detail = "\n".join(
            [
                f"  XTQUANT_ALLOW_LIVE_TRADING={allow_token or '(unset)'}",
                f"  XTQUANT_TRADER_ENABLED={trader_on}",
            ]
        )

        if allow_token and not live_on:
            if allow_token.lower() in self._DRYRUN_TOKENS:
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.PASS,
                    message=(
                        f"XTQUANT 实盘门控显式置 {allow_token!r} → dry-run"
                        "（launcher 默认姿势），不下真单"
                    ),
                    detail=detail,
                )
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=(
                    f"XTQUANT_ALLOW_LIVE_TRADING={allow_token!r} 不是严格 '1' —— "
                    "严格门控只认 '1'（'true'/'yes'/'on' 均视为未放行），"
                    "引擎将保持 dry-run 不下真单。确要实盘请改设 '=1'；"
                    "显式 dry-run 请改设 '=0'（或删除该变量）消除歧义"
                ),
                detail=detail,
            )

        if live_on and not trader_on:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=(
                    "XTQUANT_ALLOW_LIVE_TRADING=1 但 XTQUANT_TRADER_ENABLED 未启用 —— "
                    "真单闸已开但交易通道未装配，guard 注入列表将无 XTQUANT exec client"
                    "（'以为在跑、实际没有'）。请同时设置 XTQUANT_TRADER_ENABLED=1"
                ),
                detail=detail,
            )

        if live_on:
            # audit I-1 (2026-08-15 仿真链路预审): 账号级模拟白名单启动可见性 ——
            # 清单配置后 flag=1 也仅放行清单内账号；当前账号不在清单时真单将被
            # I-1 门控拒绝（模拟机配错账号 / 实盘机残留仿真清单，两种都要看见）。
            sim_ids = env_str_set("XTQUANT_SIM_ACCOUNT_IDS")
            sim_detail = f"  XTQUANT_SIM_ACCOUNT_IDS={sorted(sim_ids) if sim_ids else '(unset)'}"
            account = env_str("XTQUANT_ACCOUNT_ID", DEFAULT_XTQUANT_ACCOUNT_ID)
            if sim_ids:
                detail = "\n".join([detail, sim_detail, f"  XTQUANT_ACCOUNT_ID={account}"])
                if account in sim_ids:
                    return CheckResult(
                        name=self.name,
                        status=CheckStatus.PASS,
                        message=(
                            "XTQUANT 实盘门控=1 且账号在模拟白名单内 —— 仿真演练模式"
                            "（仅该清单内账号可下真单，实盘账号一律拒）"
                        ),
                        detail=detail,
                    )
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.WARN,
                    message=(
                        f"XTQUANT_ALLOW_LIVE_TRADING=1 但账号 {account!r} 不在 "
                        "XTQUANT_SIM_ACCOUNT_IDS 模拟白名单 —— 真单将被 I-1 账号门控"
                        "拒绝。若这是仿真机请核对 XTQUANT_ACCOUNT_ID；若这是实盘机"
                        "请显式清空 XTQUANT_SIM_ACCOUNT_IDS 后重启"
                    ),
                    detail=detail,
                )
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message="XTQUANT 实盘门控已显式 =1 且交易通道已启用，允许真实交易",
                detail=detail,
            )

        return CheckResult(
            name=self.name,
            status=CheckStatus.PASS,
            message=(
                "XTQUANT 实盘门控未设置 → dry-run 不下真单（推荐开发默认 posture）"
                + ("；交易通道已启用" if trader_on else "")
            ),
            detail=detail,
        )


# =============================================================================
# 11. 生产安全 posture (审计 HMAC + 风控管道严格模式)
# =============================================================================


class ProductionSecurityPostureCheck(BaseCheck):
    """生产环境安全 posture：审计 HMAC 强制 + 风控管道严格模式（fail-closed）.

    与 :class:`LiveTradingGuardEnvCheck` 同族，只校验 env 配置 posture，不探测
    运行时对象。覆盖两项实盘安全开关：

    - ``MT_AUDIT_HMAC_REQUIRED=1``：生产须开，否则审计日志缺 HMAC 签名强制，
      被篡改不会 fail-fast（见 ``common.audit``）。
    - ``MT_RISK_PIPELINE_STRICT``：不得在生产显式置 ``0``；严格模式下关键风控
      guard 加载失败即阻断启动（见 ``adapters.common.risk_pipeline``，默认 ON，
      故仅当被显式关闭时判不达标）。
    - ``MT_RISK_BYPASS``（B-8）：生产绝不允许 ``=1``（旁路 NT RiskEngine → 逐单
      风控失效）。运行时 ``hx_risk_engine_config`` 已对生产强制 ``bypass=False``，
      本检查在开盘自检期提前揪出误配。

    仅在 ``MT_ENV=production`` 下判 FAIL；非生产环境给 WARN/PASS。
    """

    name = "生产安全 posture"
    critical = True

    _FALSE_TOKENS: frozenset[str] = frozenset({"0", "false", "no", "off"})

    @staticmethod
    def _resolve_env_name() -> str:
        _c = _cfg()
        raw = (_c.get_str("env.name", "") if _c else "") or env_str("MT_ENV", "")
        return raw.strip().lower()

    @staticmethod
    def _token(name: str) -> str:
        return env_str(name, "").strip().lower()

    def _do_check(self) -> CheckResult:
        env_name = self._resolve_env_name()
        is_production = _is_production_env(env_name)
        hmac_token = self._token("MT_AUDIT_HMAC_REQUIRED")
        rps_token = self._token("MT_RISK_PIPELINE_STRICT")
        bypass_token = self._token("MT_RISK_BYPASS")
        hmac_on = hmac_token in _HMAC_TRUE_TOKENS
        rps_disabled = rps_token in self._FALSE_TOKENS
        # B-8 (2026-06-19): NT RiskEngine 旁路开关; 生产环境绝不允许 bypass=True.
        # 运行时 hx_risk_engine_config 已对 MT_ENV=prod/production 强制 bypass=False,
        # 本检查在开盘自检期提前揪出误配 (含 MT_ENV 写法不规范导致运行时未覆盖的边缘).
        bypass_on = bypass_token in _LOOSE_TRUE_TOKENS
        deployment_profile = self._token("MT_DEPLOYMENT_PROFILE") or "legacy_linux_huaxin"
        single_windows = deployment_profile == "windows_miniqmt_single"

        detail = "\n".join(
            [
                f"  MT_ENV={env_name or '(unset)'}",
                f"  MT_AUDIT_HMAC_REQUIRED={hmac_token or '(unset)'}",
                f"  MT_RISK_PIPELINE_STRICT={rps_token or '(unset, 默认 ON)'}",
                f"  MT_RISK_BYPASS={bypass_token or '(unset, 默认 False)'}",
                f"  MT_DEPLOYMENT_PROFILE={deployment_profile}",
            ]
        )

        if is_production:
            problems: list[str] = []
            if not hmac_on and not single_windows:
                problems.append("MT_AUDIT_HMAC_REQUIRED 未启用（审计日志缺签名强制，篡改不告警）")
            if rps_disabled:
                problems.append("MT_RISK_PIPELINE_STRICT=0（关键风控 guard 缺失时不阻断启动）")
            if bypass_on:
                problems.append("MT_RISK_BYPASS 启用（NT RiskEngine 被旁路，逐单风控失效）")
            if problems:
                return CheckResult(
                    name=self.name,
                    status=CheckStatus.FAIL,
                    message="生产环境安全 posture 不达标：" + "；".join(problems),
                    detail=detail,
                )
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=(
                    "生产安全 posture 达标：Windows MiniQMT 使用本地审计哈希链 + 风控严格模式"
                    if single_windows
                    else "生产安全 posture 达标：审计 HMAC 强制 + 风控管道严格模式"
                ),
                detail=detail,
            )

        if not hmac_on:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=(
                    "非生产环境：建议生产开启 MT_AUDIT_HMAC_REQUIRED=1 且不要关闭 MT_RISK_PIPELINE_STRICT"
                ),
                detail=detail,
            )
        return CheckResult(
            name=self.name,
            status=CheckStatus.PASS,
            message="安全 posture 达标（审计 HMAC 强制已开）",
            detail=detail,
        )


# =============================================================================
# 12. fat_finger 金额防护配置 (B-5)
# =============================================================================


class FatFingerNotionalConfigCheck(BaseCheck):
    """生产环境 fat-finger 金额防护配置强制检查.

    生产环境(任一通道实盘闸严格=="1" 或 MT_ENV=production)必须显式配置
    MT_RISK_FAT_FINGER_MAX_NOTIONAL 或 MT_RISK_FAT_FINGER_MAX_NAV_RATIO，
    否则单笔大额乌龙指无法被金额维度拦截，FatFingerGuard 将拒绝启动.

    与 :class:`LiveTradingGuardEnvCheck` 同族，直接读 env var（不依赖
    ConfigManager schema 默认值），确保运维明确知晓并显式配置金额防护.
    """

    name = "fat_finger 金额防护配置"
    critical = True

    def _do_check(self) -> CheckResult:
        _c = _cfg()
        env_name = (
            ((_c.get_str("env.name", "") if _c else "") or env_str("MT_ENV", "")).strip().lower()
        )
        allow_live_raw = env_str_raw("MT_LIVE_TRADING_ALLOW", "").strip()
        xt_live_raw = env_str_raw("XTQUANT_ALLOW_LIVE_TRADING", "").strip()
        ctp_live_raw = env_str_raw("CTP_ALLOW_LIVE_TRADING", "").strip()
        # 与运行时门控 env_truthy_strict_one 同口径：严格 == "1"（audit/#275）。
        # true/yes/on 在运行时被 fail-closed 拒绝，不得视为「生产放行」触发
        # 金额防护强制（否则自检与下单行为分叉）。
        # ENG-201 修复（引擎入口第二轮盲核）：运行时 FatFingerGuard 的生产判定
        # 已并三通道闸（HX/XTQUANT/CTP 严格=="1" 并集），本检查同步并集,
        # 消除 XTQUANT-only / CTP-only 实盘时自检漏报的分叉。
        is_production = (
            _is_production_env(env_name)
            or allow_live_raw == "1"
            or xt_live_raw == "1"
            or ctp_live_raw == "1"
        )

        # 直接读 env var，检查是否显式配置了金额防护（不依赖 schema 默认值）
        notional_raw = env_str_raw("MT_RISK_FAT_FINGER_MAX_NOTIONAL", "").strip()
        nav_ratio_raw = env_str_raw("MT_RISK_FAT_FINGER_MAX_NAV_RATIO", "").strip()

        max_notional = 0.0
        if notional_raw:
            with contextlib.suppress(ValueError):
                max_notional = float(notional_raw)

        max_nav_ratio = 0.0
        if nav_ratio_raw:
            with contextlib.suppress(ValueError):
                max_nav_ratio = float(nav_ratio_raw)

        amount_protected = max_notional > 0 or max_nav_ratio > 0

        detail = "\n".join(
            [
                f"  MT_ENV={env_name or '(unset)'}",
                f"  MT_LIVE_TRADING_ALLOW={allow_live_raw or '(unset)'}",
                f"  XTQUANT_ALLOW_LIVE_TRADING={xt_live_raw or '(unset)'}",
                f"  CTP_ALLOW_LIVE_TRADING={ctp_live_raw or '(unset)'}",
                f"  MT_RISK_FAT_FINGER_MAX_NOTIONAL={notional_raw or '(unset)'}",
                f"  MT_RISK_FAT_FINGER_MAX_NAV_RATIO={nav_ratio_raw or '(unset)'}",
            ]
        )

        if is_production and not amount_protected:
            return CheckResult(
                name=self.name,
                status=CheckStatus.FAIL,
                message=(
                    "生产环境必须配置 MT_RISK_FAT_FINGER_MAX_NOTIONAL"
                    "（10万账户建议设为 30000）或 MT_RISK_FAT_FINGER_MAX_NAV_RATIO，"
                    "否则 FatFingerGuard 将拒绝启动"
                ),
                detail=detail,
            )

        if not is_production and not amount_protected:
            return CheckResult(
                name=self.name,
                status=CheckStatus.WARN,
                message=(
                    "建议配置 MT_RISK_FAT_FINGER_MAX_NOTIONAL"
                    "（10万账户建议设为 30000）或 MT_RISK_FAT_FINGER_MAX_NAV_RATIO"
                ),
                detail=detail,
            )

        parts: list[str] = []
        if max_notional > 0:
            parts.append(f"max_notional={max_notional:,.0f}")
        if max_nav_ratio > 0:
            parts.append(f"max_nav_ratio={max_nav_ratio:.2%}")
        return CheckResult(
            name=self.name,
            status=CheckStatus.PASS,
            message=f"fat_finger 金额防护已配置（{', '.join(parts)}）",
            detail=detail,
        )


# =============================================================================
# R2-06: 统一依赖健康快照启动门控
# =============================================================================


class DependencyHealthCheck(BaseCheck):
    """R2-06: 消费统一依赖健康快照，发行版必需依赖不健康即判 FAIL（critical）。

    单一权威源 = ``common/dependency_health.dependency_health_snapshot(
    profile="release")``，其装配的 ``xtquant`` / ``xtdata datadir`` /
    ``MiniQMT 运行时`` / ``解释器契约`` 四个真实探针全部 ``required=True``
    （fail-closed）。任一探针缺失 / 未配置 / 未知 / 超时 → ``healthy=False``
    → 本检查项 FAIL。**绝不**把缺失探针当健康（不得静默放行）。

    消费面现状（2026-10-01 G10 审计 F-1 对齐，ED-D05 登记口径）：launcher 的
    自动消费面（``_run_pre_flight_checks_log_only``）对 FAIL **只留痕、不阻断
    启动**；本类的「拦截」效力体现在人肉 CLI 退出码 1 与 Engine IPC 报告面
    —— 阻断启动须独立裁决，勿按本 docstring 旧措辞「拒绝启动」理解端到端行为。
    """

    name = "依赖健康快照"
    critical = True

    def _do_check(self) -> CheckResult:
        from my_trader_pkg.common.dependency_health import dependency_health_snapshot

        snapshot = dependency_health_snapshot(profile="release")
        healthy = snapshot.get("healthy") is True
        deps = snapshot.get("dependencies") or []

        detail_lines: list[str] = []
        failing_required: list[str] = []
        healthy_count = 0
        for dep in deps:
            if not isinstance(dep, dict):
                continue
            status = str(dep.get("status", "unknown"))
            required = bool(dep.get("required"))
            is_ok = status == "healthy"
            healthy_count += int(is_ok)
            icon = _ICONS[CheckStatus.PASS] if is_ok else _ICONS[CheckStatus.FAIL]
            mark = "required" if required else "optional"
            detail_lines.append(
                f"  {icon} {dep.get('name', '?')} [{status}] ({mark}) {dep.get('detail', '')}"
            )
            if required and not is_ok:
                failing_required.append(str(dep.get("name", "?")))

        if healthy:
            return CheckResult(
                name=self.name,
                status=CheckStatus.PASS,
                message=f"发行版依赖健康（{healthy_count}/{len(deps)} 项探针 healthy）",
                detail="\n".join(detail_lines),
            )
        return CheckResult(
            name=self.name,
            status=CheckStatus.FAIL,
            message=(
                "发行版必需依赖不健康（critical FAIL，launcher 自动面只留痕）: "
                + (", ".join(failing_required) if failing_required else "依赖快照异常")
            ),
            detail="\n".join(detail_lines) or str(snapshot.get("error", "")),
        )


# =============================================================================
# PreFlightChecker
# =============================================================================

_ALL_CHECKS: list[type[BaseCheck]] = [
    HuaxinConnectivityCheck,
    IpcUdsAliveCheck,
    SqliteIntegrityCheck,
    PrometheusMetricsCheck,
    AlertNotifierChannelsCheck,
    DiskSpaceCheck,
    MemoryAvailableCheck,
    PositionPoolStatusCheck,
    OvernightOrdersStatusCheck,
    LiveTradingGuardEnvCheck,
    XtQuantLiveTradingGateCheck,
    ProductionSecurityPostureCheck,
    FatFingerNotionalConfigCheck,
    # R2-06 (2026-09-16): 统一依赖健康快照（发行版真实探针, fail-closed）。
    DependencyHealthCheck,
]


class PreFlightChecker:
    """实盘前环境自检编排器：逐项跑 ``_ALL_CHECKS`` 并汇总。

    消费形态（ED-D05 接线，2026-09-22；此前零生产消费方）：

    - CLI：``python pre_flight_check.py``（本模块 ``main``）—— 人肉一键自检，
      退出码 1 = 存在失败项（不启动任何东西）。
    - launcher：``run_xtquant_launcher.main`` 启动引擎前调用 ``run_all`` 并把
      逐项结果落日志 —— **只留痕，不阻断启动**；按结果分级处置（如阻断启动）
      属行为变更，须独立裁决后方可引入（见
      ``docs/audit-archive/batch-20260930/引擎核心装配层审计_发现台账_20260916.md`` §二 S 批移交 #5555 一节：
      #5555 实际未含 preflight 接线，意图不可考，故按最小接线落地）。
    """

    def __init__(
        self,
        *,
        skip: set[str] | None = None,
        use_color: bool = True,
    ) -> None:
        self._skip = skip or set()
        self._use_color = use_color and not _is_windows_git_bash_broken()

    def run_all(self) -> list[CheckResult]:
        results: list[CheckResult] = []
        for check_cls in _ALL_CHECKS:
            check = check_cls()
            if check.name in self._skip:
                results.append(
                    CheckResult(
                        name=check.name,
                        status=CheckStatus.SKIP,
                        message="用户跳过",
                        critical=check.critical,
                    )
                )
                continue
            result = check.run()
            results.append(result)
        return results

    def print_header(self) -> None:
        print()
        print("=" * 68)
        print("  pre_flight_check.py —— 实盘前一键环境自检")
        print(f"  项目: {_project_root()}")
        print(
            f"  平台: {sys.platform}  |  Python {sys.version_info.major}.{sys.version_info.minor}"
        )
        print(f"  时间: {_project_now_cn().strftime('%Y-%m-%d %H:%M:%S')}")
        print("=" * 68)
        print()

    def print_results(self, results: list[CheckResult]) -> None:
        for idx, r in enumerate(results, start=1):
            icon = _ICONS.get(r.status, "?")
            # ENG-011（2026-08-16）：删除死代码首赋值（原 `line = ...` 立即被
            # if/else 覆盖），line 直接在分支内赋值。
            if self._use_color:
                line = f"  {idx:2d}. {_color(r.status, icon + ' ' + r.name)}"
            else:
                line = f"  {idx:2d}. [{r.status}] {r.name}"
            print(line)

            if r.message:
                print(f"      {_color(r.status, r.message) if self._use_color else r.message}")

            if r.detail:
                for detail_line in r.detail.split("\n"):
                    print(f"      {detail_line}")

            if r.duration_ms > 0:
                print(f"      ({r.duration_ms:.0f}ms)")

            print()

    def print_summary(self, results: list[CheckResult]) -> int:
        pass_count = sum(1 for r in results if r.status == CheckStatus.PASS)
        fail_count = sum(1 for r in results if r.status == CheckStatus.FAIL)
        warn_count = sum(1 for r in results if r.status == CheckStatus.WARN)
        skip_count = sum(1 for r in results if r.status == CheckStatus.SKIP)

        critical_fail = sum(1 for r in results if r.status == CheckStatus.FAIL and r.critical)

        total = pass_count + fail_count + warn_count + skip_count

        print("=" * 68)
        print("  自检汇总")
        print("=" * 68)
        print()
        print(
            f"  {_GREEN if self._use_color else ''}通过: {pass_count}{_NC if self._use_color else ''}"
        )
        print(
            f"  {_RED if self._use_color else ''}失败: {fail_count}{_NC if self._use_color else ''}"
        )
        print(
            f"  {_YELLOW if self._use_color else ''}警告: {warn_count}{_NC if self._use_color else ''}"
        )
        print(
            f"  {_CYAN if self._use_color else ''}跳过: {skip_count}{_NC if self._use_color else ''}"
        )

        if total > 0:
            pct = (pass_count / total) * 100
            print(f"  通过率: {pct:.1f}%")
        print()

        if fail_count == 0 and warn_count == 0:
            print(
                f"  {_GREEN if self._use_color else ''}✅ 所有检查通过.可以安全启动实盘 Engine.{_NC if self._use_color else ''}"
            )
            return 0
        elif fail_count == 0:
            print(
                f"  {_YELLOW if self._use_color else ''}⚠️  有警告项但无致命失败.建议确认后启动.{_NC if self._use_color else ''}"
            )
            return 0
        else:
            print(f"  {_RED if self._use_color else ''}❌ 存在 {fail_count} 个失败项！")
            if critical_fail > 0:
                print(
                    f"     其中 {critical_fail} 个为关键项，修复前不建议启动实盘 Engine.{_NC if self._use_color else ''}"
                )
            else:
                print(f"     均为非关键项，可手动确认后启动.{_NC if self._use_color else ''}")
            return 1


def _is_windows_git_bash_broken() -> bool:
    return _is_windows() and env_str("TERM", "") == ""


def _parse_args(argv: list[str]) -> tuple[set[str], bool]:
    skip: set[str] = set()
    use_color = True

    valid_skip_names = {c.name for c in _ALL_CHECKS}

    i = 1
    while i < len(argv):
        arg = argv[i]
        if arg == "--no-color":
            use_color = False
        elif arg == "--skip" and i + 1 < len(argv):
            names = argv[i + 1].split(",")
            for n in names:
                n = n.strip()
                if n in valid_skip_names:
                    skip.add(n)
                else:
                    print(
                        f"未知检查项: {n!r}，可用: {', '.join(sorted(valid_skip_names))}",
                        file=sys.stderr,
                    )
            i += 1
        elif arg in ("-h", "--help"):
            print(__doc__)
            print("可用 --skip 项:")
            for n in sorted(valid_skip_names):
                print(f"  - {n}")
            sys.exit(0)
        else:
            print(f"未知参数: {arg}", file=sys.stderr)
            print(
                "用法: python pre_flight_check.py [--no-color] [--skip name1,name2]",
                file=sys.stderr,
            )
            sys.exit(2)
        i += 1

    return skip, use_color


def main() -> int:
    skip, use_color = _parse_args(sys.argv)

    checker = PreFlightChecker(skip=skip, use_color=use_color)
    checker.print_header()

    results = checker.run_all()
    checker.print_results(results)

    return checker.print_summary(results)


if __name__ == "__main__":
    sys.exit(main())
