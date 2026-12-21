"""统一配置管理器.

从原 ``config_manager.py`` 提取，职责: 配置读取/写入/订阅通知/审计.

"""

from __future__ import annotations

import logging
import math
import os
import threading
import time
from collections.abc import Callable
from contextlib import contextmanager, suppress
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .schema import ConfigSchema, _FieldType

logger = logging.getLogger(__name__)

# 路径修复 (audit/#275 D10=A, 2026-05-28):
# manager.py 位于 my_trader/python/configs/manager.py
#   .parent          = my_trader/python/configs/
#   .parent.parent   = my_trader/python/         (旧 _PROJECT_ROOT, 错的!)
#   .parent.parent.parent = my_trader/           (项目根, 修复后)
# 旧实现 _CONFIGS_DIR = my_trader/python/configs/ 指向了 Python 包目录,
# 该目录里只有 .py 文件没有 .yaml; _load_yaml 在 path.exists()==False 时
# 静默返回 {}, 导致 configs/*.yaml 从未被 ConfigManager 加载, 所有
# yaml 字段全部 fallback 到 ConfigSchema 内的 default. schema.py:300
# "A-10 收敛" 注释是这个 bug 的旧 workaround (把 schema default 强行
# 对齐 yaml), 现在 yaml 加载链路修通后, schema default 仅在 yaml/env
# 都缺失时兜底.
_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
_CONFIGS_DIR = _PROJECT_ROOT / "configs"

try:
    import yaml as _yaml
except ImportError:
    _yaml = None

from my_trader_pkg.common.runtime_paths import hot_config_dir
from my_trader_pkg.env_utils import _FALSE_SET as _FALSE_SET_IMPORT
from my_trader_pkg.env_utils import _TRUE_SET as _TRUE_SET_IMPORT

_TRUE_SET = _TRUE_SET_IMPORT
_FALSE_SET = _FALSE_SET_IMPORT


def _env_flag(name: str) -> bool:
    """功能开关 env 判定（R5-01, 2026-09-20）：仅 ``_TRUE_SET`` 为真，缺省/其他一律 False。"""
    return os.environ.get(name, "").strip().lower() in _TRUE_SET


def _coerce(raw: str, field_type: str) -> Any:
    raw = raw.strip()
    if not raw:
        return None
    if field_type == _FieldType.BOOL:
        v = raw.lower()
        if v in _TRUE_SET:
            return True
        if v in _FALSE_SET:
            return False
        return None
    elif field_type == _FieldType.INT:
        try:
            return int(raw)
        except (ValueError, TypeError):
            return None
    elif field_type == _FieldType.FLOAT:
        # 用独立命名 fval, 避免 mypy 把 BOOL 分支的 str 型 v 当作本分支的推断基线。
        try:
            fval = float(raw)
            if math.isnan(fval) or math.isinf(fval):
                return None
            return fval
        except (ValueError, TypeError):
            return None
    elif field_type == _FieldType.DECIMAL:
        # 同上: dval 独立命名, Decimal 方法调用不再被 str 推断污染。
        try:
            dval = Decimal(raw)
            if dval.is_nan() or dval.is_infinite():
                return None
            return dval
        except (InvalidOperation, ValueError, TypeError):
            return None
    elif field_type == _FieldType.STR:
        return raw
    return None


def _coerce_or_default(raw: str, field_type: str, default: Any) -> Any:
    coerced = _coerce(raw, field_type)
    return coerced if coerced is not None else default


@contextmanager
def _file_lock(lock_path: str) -> Any:
    """跨平台文件锁 context manager（M-07 fix）.

    使用独立锁文件实现排他锁，防止多进程并发写 YAML 丢更新。
    实现已收敛到共享库 common/audit.exclusive_file_lock (AR-03 / CI SPEC
    R11, 2026-08-27) —— 包域禁止第二份 msvcrt/fcntl 拷贝。
    """
    from my_trader_pkg.common.audit import exclusive_file_lock

    with exclusive_file_lock(lock_path):
        yield


def _load_yaml(path: Path) -> dict:
    if _yaml is None:
        return {}
    if not path.exists():
        logger.debug("YAML 配置文件不存在: %s", path)
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            data = _yaml.safe_load(f)
        return data if isinstance(data, dict) else {}
    except Exception as e:
        # B-03 修复 (2026-06-10): 从 debug 提升到 warning.
        # P0-07 修复 (2026-06-12): 关键配置（risk/engine）加载失败时提升到 ERROR，
        # 使运维能在日志中区分"可选配置缺失"与"核心配置损坏"。
        path_str = str(path)
        is_critical = any(p in path_str for p in ("risk.yaml", "engine.yaml", "web_monitor.yaml"))
        if is_critical:
            logger.error("关键配置文件加载失败 %s: %s", path, e)
        else:
            logger.warning("YAML 加载失败 %s: %s", path, e)
        return {}


def _yaml_resolve(data: dict, dotted_path: str) -> Any:
    parts = dotted_path.split(".")
    node = data
    for part in parts:
        if not isinstance(node, dict) or part not in node:
            return None
        node = node[part]
    return node


def _load_yaml_file(yaml_name: str) -> dict:
    path = _CONFIGS_DIR / yaml_name
    return _load_yaml(path)


def scan_env_prefix(prefix: str, *, underscore_to_dot: bool = True) -> dict[str, str]:
    """扫描以 ``prefix`` 开头的环境变量，返回 {key_without_prefix: value} 字典."""
    result: dict[str, str] = {}
    for k, v in os.environ.items():
        if k.startswith(prefix) and k != prefix.rstrip("_"):
            key = k[len(prefix) :]
            if not key:
                continue
            if underscore_to_dot:
                key = key.replace("_", ".")
            result[key] = v
    return result


class ConfigManager:
    """统一配置管理器.

    线程安全，支持运行时修改与订阅通知.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # audit/#275 M-03 (configs): _persist_to_hot 的 read-modify-write yaml
        # 文件不是原子的; 同一进程内并发 set_persist 会丢更新. 独立 RLock 包整段
        # IO, 避免和 _lock 嵌套 (set_persist 先 set→_lock→release, 再 _persist_to_hot,
        # 锁不交叉). 跨进程并发 (三进程同时改 runtime_overrides.yaml) 由
        # _persist_to_hot 内的文件级排他锁 (_file_lock, M-07 fix) 兜住, 已闭环.
        self._persist_lock = threading.RLock()
        self._values: dict[str, Any] = {}
        self._runtime_overrides: set[str] = set()
        self._subscribers: dict[str, list[Callable[[str, Any, Any], None]]] = {}
        self._loaded = False
        self._yaml_cache: dict[str, dict] = {}
        # get() env 快路径值域违规已告警的 key 集合，防止热路径每次 get 都刷 ERROR
        self._env_violation_logged: set[str] = set()
        # DOMAIN-006：审计开关的装配结果必须可由宿主读取。仅写 warning 会让
        # 上层无法区分「开关关闭」与「开关打开但审计接线失败」。
        self.config_audit_enabled = False
        self.config_audit_assembly_error: str | None = None
        # env-only 启动横幅的内容指纹，防止每次 load_all() 重发同一段横幅
        # (2026-09-18): 实测单会话 35 分钟内重发 34,948 次 ≈ 17/s，是批日志
        # 膨胀到 354MB 的直接放大器。None = 尚未发过。
        self._env_only_banner_fingerprint: str | None = None
        # R5-01 (2026-09-20): 配置变更审计自动接线。env 开关默认关（零回归）；
        # 开则惰性装配 ConfigChangeAuditor（订阅 "*" 全量 key）+ DynAuditEmitter,
        # 使「谁改了配置」进入审计事件流（audit_events 查询链/前端查看器）。
        # 惰性 import 避免 configs → audit → dyn_audit 的模块级依赖环；
        # 任何装配异常仅 warning，绝不影响 ConfigManager 本体可用性。
        if _env_flag("MT_CONFIG_AUDIT_ENABLED"):
            self.config_audit_enabled = True
            try:
                from my_trader_pkg.audit import get_config_change_auditor
                from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter

                get_config_change_auditor(emitter=get_dyn_audit_emitter()).install(self)
            except Exception as e:  # pragma: no cover - 防御性装配
                self.config_audit_assembly_error = f"{type(e).__name__}: {e}"
                logger.warning("ConfigChangeAuditor 自动接线失败（已跳过）: %s", e)

    def _get_yaml(self, yaml_name: str) -> dict:
        if yaml_name not in self._yaml_cache:
            self._yaml_cache[yaml_name] = _load_yaml_file(yaml_name)
        return self._yaml_cache[yaml_name]

    def _load_key(self, key: str) -> Any:
        info = ConfigSchema.field_info(key)
        if info is None:
            return None
        field_type, default, env_var, yaml_path, yaml_file = info

        if key in self._runtime_overrides:
            return self._values.get(key, default)

        env_val = os.environ.get(env_var, "")
        if env_val.strip():
            coerced = _coerce(env_val, field_type)
            if coerced is not None:
                return coerced
            # BUG-001 修复: env 值 coerce 失败属 silent misconfig (运维笔误导致风控阈值
            # 静默 fallback 到 default). 告知运维 env 配置错误已 fallback, 避免误判
            # 阈值已生效. _load_key 仅在 load_all/reset 调用 (非 get() 热路径, get 走
            # _values 缓存), 无刷屏风险, 故无需去重.
            logger.warning(
                "ConfigManager: env %s=%r 对字段 %s (类型 %s) 格式错误 coerce 失败, "
                "已 fallback 到 yaml/default. 请检查 env 配置.",
                env_var,
                env_val,
                key,
                field_type,
            )

        if yaml_path and yaml_file:
            yaml_data = self._get_yaml(yaml_file)
            yaml_val = _yaml_resolve(yaml_data, yaml_path)
            if yaml_val is not None:
                if isinstance(yaml_val, bool) and field_type == _FieldType.BOOL:
                    return yaml_val
                if (
                    not isinstance(yaml_val, bool)
                    and isinstance(yaml_val, (int, float))
                    and field_type
                    in (
                        _FieldType.INT,
                        _FieldType.FLOAT,
                    )
                ):
                    if field_type == _FieldType.INT:
                        return int(yaml_val)
                    return float(yaml_val)
                if isinstance(yaml_val, bool) and field_type == _FieldType.DECIMAL:
                    # BUG-003 修复: bool 是 int 子类, Decimal(str(True)) 抛
                    # InvalidOperation. bool 非合法 DECIMAL 值, fallback 到 default
                    # (配置错误语义, 不阻断启动). 与 INT/FLOAT 分支排除 bool 对齐.
                    return default
                if isinstance(yaml_val, (int, float)) and field_type == _FieldType.DECIMAL:
                    return Decimal(str(yaml_val))
                if isinstance(yaml_val, str) and field_type != _FieldType.STR:
                    return _coerce_or_default(yaml_val, field_type, default)
                return yaml_val

        return default

    def load_all(self) -> None:
        with self._lock:
            self._load_all_unlocked()
        logger.info("ConfigManager: 已加载 %d 个配置键", len(self._values))
        # SEC-07 fix: 打印 env-only 风控字段启动横幅
        self._print_env_only_banner()

    def _load_all_unlocked(self) -> None:
        """C-04 修复 (2026-06-11): 从 load_all 提取的不持锁版本，供热重载回调在已持锁时调用.

        C-P1-4 followup: 两阶段加载——先全部加载到临时 dict 并校验，全部通过后
        一次性写入 _values，防止校验失败时 _values 半残。
        PR#566 followup: 加载期间换用全新 _yaml_cache 读盘——reset() /
        _has_explicit_config() 会在运行期经 _get_yaml 填充缓存，若沿用旧缓存，
        热重载会读到陈旧 YAML(滞后一拍，日志却报重载成功)。失败时恢复加载前
        缓存(等价"保留旧缓存")，成功后不留缓存(维持运行期缓存为空的不变量)。
        """
        old_cache = self._yaml_cache
        self._yaml_cache = {}
        try:
            pending: dict[str, Any] = {}
            # SIM118 误报规避：ConfigSchema 是类（classmethod keys），非 dict
            schema_keys = ConfigSchema.keys()
            for key in schema_keys:
                val = self._load_key(key)
                self._validate_value(key, val)  # C-P1-03 修复:主加载路径加 schema 校验
                pending[key] = val
            # Backend 是跨字段的 canonical 选择器。仅在完整 schema 存在
            # ``xtquant.backend`` 时执行，兼容单测对 ConfigSchema.keys() 的
            # 最小替身；BigQMT profile 进入启动路径后必须完整校验身份、
            # Redis、schema 与 direct 字段互斥，绝不静默回落 MiniQMT。
            if "xtquant.backend" in pending:
                backend_violations = ConfigSchema.validate_backend_config(
                    pending,
                    require_fields=str(pending.get("xtquant.backend", "")).strip().lower()
                    == "bigqmt_rpc",
                )
                if backend_violations:
                    raise ValueError("配置 backend 校验失败: " + "; ".join(backend_violations))
        except BaseException:
            self._yaml_cache = old_cache
            raise
        self._yaml_cache = {}
        self._values.update(pending)
        self._loaded = True

    def _print_env_only_banner(self) -> None:
        """SEC-07 fix: 打印 yaml_path=None 的 env-only 风控/通道字段横幅，防止运维在 YAML 中配置无效.

        2026-08-08 扩展: 过滤前缀从仅 ``risk.`` 扩到 ``("risk.", "xtquant.")`` ——
        xtquant 全部 23 键 yaml 映射为 None (语义双轨, schema.py:1692-1700 警告),
        此前在 YAML 配置静默无效且无任何启动提示 (比 risk.* 更危险).
        敏感字段 (如 xtquant.token) 当前值脱敏为 ***, 防凭证明文进 WARNING 日志.

        2026-09-18 去重 (池序列超时定性衍生的 P2): 本横幅语义是「**启动**横幅」,
        旧版却在每次 ``load_all()`` 无条件重发 —— 实测单会话 35 分钟内该横幅
        打印 34,948 次 (≈ 17/s)，把 ``run_batch_*.log`` 放大数十 MB (实证
        354MB/80MB 批日志的主体)。单次发射 = 1 行表头 + 98 行字段行（合计 99 行，
        落盘时每行后带一空行 → 198 物理行）。改为**按键内容指纹去重**:
        内容不变不重发; 键值/环境变量真变了仍然重发 (热重载后的变更不会被静默
        吞掉)。刻意不做「无脑 once」—— 那会让运维漏看变更后的真实差异。
        """
        env_only_keys = []
        # SIM118 误报规避：ConfigSchema 是类（classmethod keys），非 dict
        schema_keys = ConfigSchema.keys()
        for key in schema_keys:
            info = ConfigSchema.field_info(key)
            if info is None:
                continue
            _, _, env_var, yaml_path, _ = info
            if yaml_path is None and env_var and key.startswith(("risk.", "xtquant.")):
                val = self._values.get(key, info[1])
                env_only_keys.append((key, env_var, val))
        if not env_only_keys:
            return
        rows = [
            (
                key,
                env_var,
                "***" if self.is_sensitive_key(key) and isinstance(val, str) and val else val,
            )
            for key, env_var, val in env_only_keys
        ]
        fingerprint = "\n".join(f"{k}\x00{e}\x00{v}" for k, e, v in rows)
        if fingerprint == self._env_only_banner_fingerprint:
            return
        self._env_only_banner_fingerprint = fingerprint
        lines = ["⚠️  以下风控/通道字段 yaml_path=None（YAML 中写入无效），仅环境变量生效："]
        for key, env_var, shown in rows:
            lines.append(f"  {key:45s} {env_var:35s} 当前值={shown}")
        logger.warning("\n".join(lines))

    def _ensure_loaded(self) -> None:
        if not self._loaded:
            self.load_all()

    def get(self, key: str, default: Any = None) -> Any:
        """获取配置值.

        已加载的 key 优先从 _values 读（保证热重载回滚后一致性）。
        环境变量的变更仅在以下时机被感知：
        1. 首次 load_all()
        2. 热重载回调触发
        3. 显式 set() / reset()

        回归修复 (2026-06-13): #610~#614 窗口曾改为 "env 始终优先于缓存"
        以迁就 monkeypatch.setenv，但该路径绕过 _validate_value 值域校验
        (C-P1-03)，且热重载校验失败回滚后 get() 仍读到坏 env 值——风控参数
        链路的校验+回滚机制被整体架空。此处还原 _values 优先语义；测试要让
        setenv 生效，应显式触发 load_all()/热重载而非依赖 get() 重读 env。
        """
        self._ensure_loaded()
        info = ConfigSchema.field_info(key)
        if info is None:
            with self._lock:
                if key in self._values:
                    return self._values[key]
            return default
        # 已加载的 key 优先从 _values 读（保证热重载回滚后一致性），
        # 仅 _loaded=False 时走 _load_key 重读 env/yaml。
        with self._lock:
            if self._loaded and key in self._values:
                val = self._values[key]
                # BUG-009 修复: _values 读路径加 _validate_value 校验,
                # 校验失败回退到 schema 默认值
                try:
                    self._validate_value(key, val)
                except ValueError:
                    logger.error(
                        "ConfigManager.get: %s 缓存值 %r 校验失败, 回退到 schema 默认值 %r",
                        key,
                        val,
                        info[1],
                    )
                    # AUDIT-BUG-008 修复: 将 _values[key] 修正为默认值，
                    # 避免 snapshot()/export() 仍返回坏值
                    self._values[key] = info[1]
                    return info[1]
                return val
            if key in self._runtime_overrides:
                val = self._values.get(key, info[1])
                # BUG-009 修复: runtime_overrides 路径同样校验
                try:
                    self._validate_value(key, val)
                except ValueError:
                    logger.error(
                        "ConfigManager.get: %s runtime override 值 %r 校验失败, 回退到 schema 默认值 %r",
                        key,
                        val,
                        info[1],
                    )
                    return info[1]
                return val
        val = self._load_key(key)
        # BUG-009 修复: _load_key fallback 路径同样校验
        try:
            self._validate_value(key, val)
        except ValueError:
            logger.error(
                "ConfigManager.get: %s 加载值 %r 校验失败, 回退到 schema 默认值 %r",
                key,
                val,
                info[1],
            )
            return info[1]
        return val

    def get_int(self, key: str, default: int = 0) -> int:
        val = self.get(key)
        if val is None:
            return default
        try:
            return int(val)
        except (TypeError, ValueError):
            return default

    def get_float(self, key: str, default: float = 0.0) -> float:
        val = self.get(key)
        if val is None:
            return default
        try:
            v = float(val)
            if math.isnan(v) or math.isinf(v):
                return default
            return v
        except (TypeError, ValueError):
            return default

    def get_decimal(self, key: str, default: str | Decimal = "0") -> str | Decimal:
        val = self.get(key)
        if val is None:
            if default == "":
                return ""  # 空字符串默认值: 调用方自行处理"未配置"语义
            return default if isinstance(default, Decimal) else Decimal(default)
        if isinstance(val, Decimal):
            return val
        try:
            v = Decimal(str(val))
            if v.is_nan() or v.is_infinite():
                if default == "":
                    return ""
                return default if isinstance(default, Decimal) else Decimal(default)
            return v
        except (InvalidOperation, ValueError, TypeError):
            if default == "":
                return ""
            return default if isinstance(default, Decimal) else Decimal(default)

    def get_bool(self, key: str, default: bool = False) -> bool:
        val = self.get(key)
        if val is None:
            return default
        if isinstance(val, bool):
            return val
        if isinstance(val, str):
            v = val.strip().lower()
            if v in _TRUE_SET:
                return True
            if v in _FALSE_SET:
                return False
            # P0-05 修复：非标准字符串（如 "false"/"no"/"off"）不再 fallback 到 bool(val)，
            # 避免 Python `bool("false") == True` 经典陷阱导致风控/交易开关意外开启。
            # 改为回退到默认值并输出 ERROR 日志，确保运维可感知。
            logger.error(
                "get_bool(%s): 无法解析 '%s' 为布尔值（不在 TRUE/FALSE 集合中），回退到默认值 %s",
                key,
                val,
                default,
            )
            return default
        logger.warning(
            "get_bool(%s): 非预期类型 %s，回退到默认值 %s", key, type(val).__name__, default
        )
        return default

    def get_bool_live(self, key: str, default: bool = False) -> bool:
        """读取布尔配置；无 runtime override 时重读当前 env/yaml/default。"""
        info = ConfigSchema.field_info(key)
        if info is None:
            return self.get_bool(key, default)
        with self._lock:
            if key in self._runtime_overrides:
                val = self._values.get(key, info[1])
            else:
                val = self._load_key(key)
            self._values[key] = val
        try:
            self._validate_value(key, val)
        except ValueError:
            logger.error(
                "ConfigManager.get_bool_live: %s 值 %r 校验失败, 回退到 schema 默认值 %r",
                key,
                val,
                info[1],
            )
            return bool(info[1]) if isinstance(info[1], bool) else default
        if val is None:
            return default
        if isinstance(val, bool):
            return val
        if isinstance(val, str):
            v = val.strip().lower()
            if v in _TRUE_SET:
                return True
            if v in _FALSE_SET:
                return False
        return default

    def refresh_env_only(self) -> dict[str, tuple[Any, Any]]:
        """重读全部 env-only 键（``yaml_path is None``），经 ``_validate_value`` 校验.

        2026-09-18 缺陷修复（"配置单例快照冻结"）：``get_config()`` 单例在**首次**
        构建时把 ``os.environ`` 快照进 ``_values`` 且此后不再重算；长驻进程
        （``run_hft_engine`` / ``run_strategy_worker``）的 **import 期**就会触发它，
        早于 ``main()`` 里的 ``load_env_file()``（``run_hft_engine.py:2590``）⇒
        **全部 env-only 键被永久冻结**。实证（2026-09-18）：

        - ``MT_RISK_ENGINE_MAX_POSITION=1000`` 引擎侧实读 **0**
          （真实日志 ``EPG 逐单硬限仓未配置: MT_RISK_ENGINE_MAX_POSITION=0``）；
        - 告警渠道七键全部冻结为空 ⇒ 673 条 critical 告警只落
          ``logs/alert_notifier_fallback.jsonl``，用户一条收不到。

        env-only 键的**权威源就是 ``os.environ``**，快照纯属缓存；本方法让
        「入口已加载的 env」在单例建成后依然生效。

        **刻意不重读 YAML 键、不触碰 runtime override**（最小副作用面）；
        且**必须经 ``_validate_value`` 值域校验** —— 2026-06-13 曾把 ``get()``
        改成「env 始终优先」，因绕过校验、架空风控参数的校验+回滚而被回退
        （见 :meth:`get` 的 docstring），本方法**不重蹈该形态**。
        校验失败的键**保留旧值**并告警（逐键隔离，单键违规不阻断其余键）。

        与 :meth:`get_bool_live` 的关系：后者是**单键按需**的实时读，本方法是
        **批量**版本（覆盖全部 env-only 键与全部字段类型），供 env 加载后一次接线。

        Returns
        -------
        dict[str, tuple[Any, Any]]
            ``{key: (旧生效值, 新生效值)}``，仅含**确实发生变化**的键；
            空 dict = 无变更。调用方可据此留痕/告警。
        """
        self._ensure_loaded()
        changed: dict[str, tuple[Any, Any]] = {}
        with self._lock:
            # SIM118 误报规避：ConfigSchema 是类（classmethod keys），非 dict
            schema_keys = ConfigSchema.keys()
            for key in schema_keys:
                info = ConfigSchema.field_info(key)
                if info is None:
                    continue
                _, default, env_var, yaml_path, _ = info
                if yaml_path is not None or not env_var:
                    continue  # 只管 env-only：YAML 键重读无意义且有回退风险
                if key in self._runtime_overrides:
                    continue  # 运行期覆盖优先级更高，不得被 env 冲掉
                new_val = self._load_key(key)
                old_val = self._values.get(key, default)
                if new_val == old_val:
                    continue
                try:
                    self._validate_value(key, new_val)
                except ValueError as e:
                    logger.error(
                        "ConfigManager.refresh_env_only: %s 新值 %r 校验失败(%s), 保留旧值 %r",
                        key,
                        self._mask_sensitive(key, new_val),
                        e,
                        self._mask_sensitive(key, old_val),
                    )
                    continue
                self._values[key] = new_val
                changed[key] = (old_val, new_val)
        # 订阅通知在锁外逐个调用（与 _notify 自身语义一致，避免回调内取锁死锁）。
        # EPG 的 max_position 订阅（engine_position_guard._on_max_position_changed）
        # 依赖此处通知才能感知限仓上限变化。
        for key, (old_val, new_val) in changed.items():
            self._notify(key, old_val, new_val)
        if changed:
            logger.warning(
                "ConfigManager.refresh_env_only: 重读 %d 个 env-only 键（此前被配置单例"
                "快照冻结）: %s",
                len(changed),
                ", ".join(
                    f"{k}: {self._mask_sensitive(k, o)!r}→{self._mask_sensitive(k, n)!r}"
                    for k, (o, n) in sorted(changed.items())
                ),
            )
        return changed

    def audit_env_only_freeze(self) -> list[tuple[str, str, Any, Any]]:
        """审计 env-only 键是否处于「env 有值、生效值却没跟上」的快照冻结态.

        与 :meth:`refresh_env_only` 的区别：**只读不改**，供启动自检/健康检查调用。

        存在意义：修复（``refresh_env_only``）依赖各进程入口经
        ``load_channel_env`` 接线；**若某入口漏接线，其 env-only 键仍是冻结的**。
        本审计让这种"漏接线"**可见**，而不是继续静默生效为默认值
        （S4「失败但无信号」类缺陷的哨兵）。

        Returns
        -------
        list[tuple[str, str, Any, Any]]
            ``[(key, env_var, 当前生效值, env 解析值), ...]``；空列表 = 无冻结。
        """
        self._ensure_loaded()
        frozen: list[tuple[str, str, Any, Any]] = []
        with self._lock:
            # SIM118 误报规避：ConfigSchema 是类（classmethod keys），非 dict
            schema_keys = ConfigSchema.keys()
            for key in schema_keys:
                info = ConfigSchema.field_info(key)
                if info is None:
                    continue
                field_type, default, env_var, yaml_path, _ = info
                if yaml_path is not None or not env_var:
                    continue
                if key in self._runtime_overrides:
                    continue
                raw = os.environ.get(env_var, "")
                if not raw.strip():
                    continue  # env 未配置 ⇒ 不属冻结
                env_val = _coerce(raw, field_type)
                if env_val is None:
                    continue  # 格式错误已在 _load_key 告警，此处不重复报
                if self._values.get(key, default) != env_val:
                    frozen.append((key, env_var, self._values.get(key, default), env_val))
        return frozen

    def get_str(self, key: str, default: str = "") -> str:
        val = self.get(key)
        if val is None:
            return default
        return str(val)

    def validate_backend_config(self, *, require_fields: bool | None = None) -> list[str]:
        """校验当前已解析的 canonical xtquant backend 配置。

        该公开 helper 供 launcher/preflight 在构造客户端前复用；它只消费
        ConfigManager 快照，不读取环境变量，也不改变配置。默认对
        ``bigqmt_rpc`` 启用完整字段校验，对历史 ``direct`` profile 仅做
        backend/互斥检查。
        """
        values = self.snapshot()
        if require_fields is None:
            require_fields = str(values.get("xtquant.backend", "")).strip().lower() == "bigqmt_rpc"
        return ConfigSchema.validate_backend_config(values, require_fields=require_fields)

    def set(self, key: str, value: Any) -> bool:
        info = ConfigSchema.field_info(key)
        if info is None:
            logger.warning("ConfigManager.set: 未知配置键 %s", key)
            return False

        field_type = info[0]
        if isinstance(value, str):
            coerced = _coerce(value, field_type)
            if coerced is None:
                logger.warning(
                    "ConfigManager.set: %s=%r 类型不匹配 (期望 %s)",
                    key,
                    value,
                    field_type,
                )
                return False
            new_value = coerced
        else:
            new_value = value

        old_value = self.get(key)
        self._validate_value(key, new_value)  # C-P1-03 修复:set() 路径加 schema 校验
        with self._lock:
            self._values[key] = new_value
            self._runtime_overrides.add(key)

        self._notify(key, old_value, new_value)
        self._audit_log(key, old_value, new_value)
        # G2 EXEC-B 独立审计（2026-09-28）：set 路径日志回显与 refresh/banner/export
        # 统一走 _mask_sensitive —— 敏感键（viewer_password / feishu_webhook / dsn）
        # 一旦经 Web 面板接线 set()/reset() 即明文进运行日志。_notify 收真实值
        # （功能通道），仅人读面（日志/审计文件）脱敏。
        logger.info(
            "ConfigManager.set: %s = %s → %s",
            key,
            self._mask_sensitive(key, old_value),
            self._mask_sensitive(key, new_value),
        )
        return True

    def set_persist(self, key: str, value: Any) -> bool:
        # P1-6 留痕 (2026-06-12 复核): 当前全仓无调用方。接线(如 Web 面板)前必读:
        # _persist_to_hot 写 hot/runtime_overrides.yaml, 而该文件无任何回读方;
        # 若它在 HotConfigWatcher.start() 时已存在于 hot 目录(start 只 glob 一次),
        # 写入会在 ≤poll 间隔内触发 _on_change → _runtime_overrides.clear() + 从主
        # configs 重读 → 刚 set 的值被自己触发的重载洗掉(自打环)。接线前需先让
        # 重载路径回灌 runtime_overrides.yaml, 或把该文件排除出热重载触发源。
        if not self.set(key, value):
            return False
        self._persist_to_hot(key, value)
        return True

    def reset(self, key: str) -> None:
        # BUG-002 修复: 对齐 set() (L498) / _on_change (L790) 模式 —— 锁外取 old,
        # 锁内做 mutation, 锁外对 old != new 调 _notify. 原 reset() 只改 _values
        # 不通知订阅者, 与 set/_on_change 不一致 → guard 缓存字段陈旧.
        old_value = self.get(key)
        with self._lock:
            self._runtime_overrides.discard(key)
            self._values[key] = self._load_key(key)
            new_value = self._values[key]
        if old_value != new_value:
            self._notify(key, old_value, new_value)
            self._audit_log(key, old_value, new_value)
        logger.info("ConfigManager.reset: %s 已恢复默认", key)

    def subscribe(self, key: str, callback: Callable[[str, Any, Any], None]) -> None:
        with self._lock:
            self._subscribers.setdefault(key, []).append(callback)

    def unsubscribe(self, key: str, callback: Callable[[str, Any, Any], None]) -> None:
        with self._lock:
            subs = self._subscribers.get(key, [])
            if callback in subs:
                subs.remove(callback)

    def subscribe_prefix(self, prefix: str, callback: Callable[[str, Any, Any], None]) -> None:
        def _wrapper(k: str, old: Any, new: Any) -> None:
            if k.startswith(prefix):
                callback(k, old, new)

        # SIM118 误报规避：ConfigSchema 是类（classmethod keys），非 dict
        schema_keys = ConfigSchema.keys()
        for k in schema_keys:
            if k.startswith(prefix):
                self.subscribe(k, _wrapper)

    def _notify(self, key: str, old_value: Any, new_value: Any) -> None:
        with self._lock:
            # R5-01 (2026-09-20): 补上 "*" 通配订阅分发 —— 原实现只查 key 专属
            # 订阅者，导致 ConfigChangeAuditor.install() 的 subscribe("*") 永远
            # 收不到回调（隐藏缺陷：审计器装配成功但零事件）。
            subs = list(self._subscribers.get(key, []))
            subs.extend(self._subscribers.get("*", []))
        for cb in subs:
            try:
                cb(key, old_value, new_value)
            except Exception as e:
                logger.error("ConfigManager 回调异常 %s: %s", key, e)

    def snapshot(self) -> dict[str, Any]:
        self._ensure_loaded()
        with self._lock:
            result = dict(self._values)
        # SIM118 误报规避：ConfigSchema 是类（classmethod keys），非 dict
        schema_keys = ConfigSchema.keys()
        for key in schema_keys:
            if key not in result:
                result[key] = self._load_key(key)
        for k, v in result.items():
            if isinstance(v, Decimal):
                result[k] = str(v)
        return result

    # P0-09 审计修复: 密码类敏感字段, export 时脱敏
    _SENSITIVE_KEY_PATTERNS: tuple[str, ...] = (
        "huaxin.password",
        "huaxin.trader_password",
        "huaxin.prod_password",
        "ctp.password",
        "ctp.auth_code",
    )

    # 凭证类键的**子串**特征（2026-09-21 修正）：schema 里承载秘密的 env-only 键命名
    # 多为下划线复合（web.auth.viewer_password / alert.feishu_webhook / auth.jwt_secret /
    # alert.telegram_token），纯「.password」点分 endswith 会**整体漏判**它们 ⇒ 明文进
    # refresh_env_only 日志与 export()。改按小写子串匹配一组秘密词根：宁可多遮（低危，
    # 且 _mask_sensitive 只遮非空字符串，bool/int 值天然不受影响）不可漏遮（高危，凭证
    # 落 49MB watchdog 日志、常被分享排障）。
    _SENSITIVE_KEY_SUBSTRINGS: tuple[str, ...] = (
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        # AUD-05 (anchor-wave3): 补 apikey/jwt —— 与 audit/config_change_auditor
        # 词表双向收敛（该侧已改引用本表为单源 ∪ 地板集）。
        "apikey",
        "webhook",
        "dsn",
        "auth_code",
        "credential",
        "private_key",
        "jwt",
    )

    @property
    def yaml_cache(self) -> dict[str, dict]:
        """已加载 YAML 的缓存视图（**只读**，供测试与诊断断言缓存行为）。

        2026-09-21 公开化：原测试直接断言 ``cm._yaml_cache`` 属「断言耦合私有实现」
        （`tests_assert_private` 棘轮 ceiling=11 超 2）；改为公开只读属性后，
        测试走公开面、缓存语义不变。调用方**不得**依赖此视图做写操作。
        """
        return self._yaml_cache

    @staticmethod
    def is_sensitive_key(key: str) -> bool:
        if key in ConfigManager._SENSITIVE_KEY_PATTERNS:
            return True
        lowered = key.lower()
        return any(tok in lowered for tok in ConfigManager._SENSITIVE_KEY_SUBSTRINGS)

    @staticmethod
    def _mask_sensitive(key: str, value: Any) -> Any:
        """日志/导出的值回显脱敏单一口径：敏感键的非空字符串值 → 前缀 2 字符 + ``***``。

        2026-09-21（NT 仿真账户巡检）：``refresh_env_only`` 的变更 WARNING 与校验失败
        ERROR 曾直接回显 env-only 键明文值，把 ``web.auth.viewer_password`` /
        ``alert.feishu_webhook``（webhook token）/ ``error_reporting.dsn``（DSN key）写进
        watchdog stderr 日志（``mc_watchdog_error.log`` 达 49MB，常被分享排障）——
        banner 与 export 都脱敏，唯独这两处漏了。三处统一经本函数，防「同语义、双实现」
        漂移（authority_sources）。非敏感键 / 非字符串 / 空值原样返回（保留诊断价值）。
        """
        if ConfigManager.is_sensitive_key(key) and isinstance(value, str) and value:
            return value[:2] + "***" if len(value) > 2 else "***"
        return value

    def export(self) -> dict[str, Any]:
        snap = self.snapshot()
        result: dict[str, Any] = {}
        for key, value in snap.items():
            info = ConfigSchema.field_info(key)
            if info is None:
                continue
            is_runtime = key in self._runtime_overrides
            # P0-09: 密码/凭证类字段脱敏（与 banner/refresh_env_only 同口径 _mask_sensitive）
            value = self._mask_sensitive(key, value)
            result[key] = {
                "value": value,
                "env_var": info[2],
                "is_runtime_override": is_runtime,
            }
        return result

    def _persist_to_hot(self, key: str, value: Any) -> None:
        """把单条 runtime override 持久化到 hot yaml.

        audit/#275 M-03 (configs): RLock 包整段 read-modify-write, 防止同一
        进程内并发 set_persist 丢更新. M-07 fix: 加文件级排他锁, 防止跨进程
        并发写 YAML 丢更新.

        R11-A-6: 目录解析收敛到 ``runtime_paths.hot_config_dir()``（env
        ``MT_HOT_CONFIG_DIR`` → 缺省 ``<state_root>/configs/hot``）。旧默认
        ``_CONFIGS_DIR / "hot"`` 锚的是**代码根**（发行态 = Program Files，只读），
        set_persist 在客户机上必失败。读侧 ``HotConfigWatcher`` 走同一解析器同源。
        """
        hot_dir = hot_config_dir()
        hot_dir.mkdir(parents=True, exist_ok=True)
        try:
            import yaml
        except ImportError:
            logger.warning("PyYAML 未安装，无法持久化热配置 %s", key)
            return
        yaml_name = "runtime_overrides.yaml"
        yaml_path = hot_dir / yaml_name
        # M-07 fix: 文件级排他锁保护 read-modify-write
        lock_path = str(yaml_path) + ".lock"
        with _file_lock(lock_path), self._persist_lock:
            existing: dict = {}
            if yaml_path.exists():
                try:
                    with open(yaml_path, encoding="utf-8") as f:
                        existing = yaml.safe_load(f) or {}
                except Exception:
                    logger.critical(
                        "runtime_overrides.yaml 已损坏，拒绝覆盖以免丢失用户配置。路径: %s",
                        yaml_path,
                    )
                    return
            parts = key.split(".")
            target = existing
            for part in parts[:-1]:
                if part not in target or not isinstance(target[part], dict):
                    target[part] = {}
                target = target[part]
            if isinstance(value, Decimal):
                target[parts[-1]] = str(value)
            else:
                target[parts[-1]] = value
            # P1-6 加固: temp + os.replace 原子写, 消除并发读方
            # (HotConfigWatcher 2s 轮询 / 其他进程) 读到半个文件的窗口。
            tmp_path = yaml_path.with_name(yaml_path.name + ".tmp")
            try:
                with open(tmp_path, "w", encoding="utf-8") as f:
                    yaml.dump(existing, f, default_flow_style=False, allow_unicode=True)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, yaml_path)
            except BaseException:
                with suppress(OSError):
                    tmp_path.unlink()
                raise

    def _audit_log(self, key: str, old_value: Any, new_value: Any) -> None:
        # D-06 收敛 (2026-05-08): 委托到 AuditWriter, 走统一文件锁/轮转/脱敏.
        # G2 EXEC-B 独立审计（2026-09-28）：write_jsonl 的 sanitize_dict 按记录
        # **键名**脱敏，而此处记录键名是 old/new（与敏感配置键名无关）⇒ 值不会被
        # 遮；敏感值须在入记录前显式走 _mask_sensitive（与 set 日志同口径）。
        _old_masked = self._mask_sensitive(key, old_value)
        _new_masked = self._mask_sensitive(key, new_value)
        record = {
            "ts": time.time(),
            "key": key,
            "old": str(_old_masked) if _old_masked is not None else None,
            "new": str(_new_masked) if _new_masked is not None else None,
        }
        try:
            from my_trader_pkg.common.audit import get_config_audit_writer

            get_config_audit_writer().write_jsonl(record)
        except Exception as e:
            logger.error("配置审计日志写入失败: %s", e)

    def is_runtime_override(self, key: str) -> bool:
        return key in self._runtime_overrides

    # C-P1-03 修复:明确不应为负值的风控参数白名单
    # (risk.stress.* 的负值是合法阈值,不在此列)
    _NON_NEGATIVE_RISK_KEYS: frozenset[str] = frozenset(
        {
            "risk.max_notional_per_order",
            "risk.min_order_value",
            "risk.price_protection.max_deviation_pct",
            "risk.position_limits.max_position_qty",
            "risk.position_limits.max_position_value",
            "risk.position_limits.max_total_notional",
            "risk.position_limits.max_open_orders_per_inst",
            "risk.position_limits.max_daily_trades",
            "risk.daily_loss.max_daily_loss",
            "risk.daily_loss.max_daily_loss_pct",
            "risk.daily_loss.alert_pct",
        }
    )

    def _validate_value(self, key: str, value: Any) -> None:
        """C-P1-03 修复:配置值范围校验,拒绝无效值(NaN/Inf/风控参数负值)."""
        if value is None:
            return
        # 数值类: 拒绝 NaN/Inf
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            raise ValueError(f"配置 {key} 值 {value} 无效(NaN/Inf)")
        if isinstance(value, Decimal) and (value.is_nan() or value.is_infinite()):
            raise ValueError(f"配置 {key} 值 {value} 无效(NaN/Inf)")
        # 风控参数白名单: 拒绝负值
        if (
            key in self._NON_NEGATIVE_RISK_KEYS
            and isinstance(value, (int, float, Decimal))
            and value < 0
        ):
            raise ValueError(f"配置 {key} 值 {value} 无效(风控参数不允许负数)")
        # C-P1-4: 值域校验（零值/超限等）—— 硬拦截，防止风控参数配置错误
        violations = ConfigSchema.validate(key, value)
        if violations:
            raise ValueError(f"配置值域违规: {'; '.join(violations)}")

    def is_explicitly_configured(self, key: str) -> bool:
        # D-05 修复 (2026-06-26): 移除 YAML 检查分支。
        # YAML 文件含 schema-defined 默认值（如 risk.yaml 的 half_open_success_threshold:3），
        # 不代表用户显式设置——只有 runtime override 或 env var 才算"显式配置"。
        # 旧实现把 YAML 默认值误判为"显式配置"，导致 CB(half_open_max_attempts=1) 时
        # threshold 被 YAML 默认值 3 强覆盖，CB 永远卡在 HALF_OPEN。
        info = ConfigSchema.field_info(key)
        if info is None:
            return False
        _, _, env_var, _yaml_path, _yaml_file = info

        if key in self._runtime_overrides:
            return True

        return bool(env_var and env_var in os.environ)

    def start_hot_reload(self, *, hot_dir: Path | None = None) -> None:
        from .hot_watcher import HotConfigWatcher as _HotWatcher

        _hot: _HotWatcher | None = None
        try:
            from my_trader_pkg.configs import get_hot_watcher as _get_hw

            _hot = _get_hw()
        except ImportError:
            logger.debug("get_hot_watcher 不可用，回退新建实例: %r", _HotWatcher, exc_info=True)
            pass
        if _hot is None:
            _hot = _HotWatcher()
        if hot_dir is not None:
            _hot.set_dir(str(hot_dir))

        def _on_change(config_name: str, data: dict) -> None:
            logger.info("ConfigManager 检测到热配置变更: %s，重新加载...", config_name)
            # C-04 修复 (2026-06-11): 消除 _runtime_overrides.clear() 与 load_all() 之间的竞态窗口。
            # 原实现在 clear() 释放锁后、load_all() 获取锁前，并发 get() 会读到
            # 已清空 _runtime_overrides 但 _values 仍为旧值的短暂不一致状态。
            # 修复：将 clear + load_all 合并到同一个锁范围内，保证原子性。
            # C-P1-4 followup: 热重载失败时回滚到旧快照，防止 _values 半残。
            # _yaml_cache 由 _load_all_unlocked 自管(加载期间换新缓存读盘，
            # 失败时自行恢复加载前缓存)；此处快照仅作为意外路径的双保险。
            # C-01 修复 (audit/GLM-5.2-20260620): 重载成功后对值发生变化的 key 派发
            # _notify,让 _cfg.subscribe(cb) 注册的 guard 回调刷新缓存字段。旧实现只更新
            # _values 不通知,导致 guard 构造期缓存的配置字段在热重载后陈旧,运维收紧风控
            # 阈值(如 MT_RISK_MAX_DAILY_LOSS)静默不生效 → fail-open silent misconfig。
            # 仅对 old != new 的 key 派发(避免无变化 key 抖动回调);回滚分支不派发(值未变)。
            # 锁外派发,与 set() L486 模式一致(_notify 内部自取锁拷贝订阅者表后释放再回调)。
            notify_diff: list[tuple[str, Any, Any]] = []
            with self._lock:
                snapshot_values = dict(self._values)
                snapshot_overrides = set(self._runtime_overrides)
                snapshot_cache = dict(self._yaml_cache)
                try:
                    self._runtime_overrides.clear()
                    self._load_all_unlocked()
                except (ValueError, TypeError):
                    # 值域/类型校验失败：回滚到重载前的状态
                    self._values = snapshot_values
                    self._runtime_overrides = snapshot_overrides
                    self._yaml_cache = snapshot_cache
                    logger.error(
                        "ConfigManager 热重载失败（配置校验异常），已回滚到重载前状态: %s",
                        config_name,
                        exc_info=True,
                    )
                except Exception:
                    # 意外异常：同样回滚，但提升日志级别
                    self._values = snapshot_values
                    self._runtime_overrides = snapshot_overrides
                    self._yaml_cache = snapshot_cache
                    logger.critical(
                        "ConfigManager 热重载遇到意外异常，已回滚到重载前状态: %s",
                        config_name,
                        exc_info=True,
                    )
                else:
                    # 重载成功:计算变化 key 的 diff,锁外派发 _notify
                    new_values = dict(self._values)
                    for key, new_val in new_values.items():
                        old_val = snapshot_values.get(key)
                        if old_val != new_val:
                            notify_diff.append((key, old_val, new_val))
            # 锁外派发通知(回调可能调用 cm.get()/set(),需避免持锁)
            for key, old_val, new_val in notify_diff:
                self._notify(key, old_val, new_val)

        _hot.subscribe("*", _on_change)
        _hot.start()
        logger.info("ConfigManager 热加载已启用")


__all__ = ["ConfigManager", "scan_env_prefix"]
