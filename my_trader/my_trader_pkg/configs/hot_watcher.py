"""热配置文件监控器.

从原 ``config_manager.py`` 提取，职责单一：监控 YAML 文件变化并通知订阅者.

"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import json
import logging
import os
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import hot_config_dir

logger = logging.getLogger(__name__)

try:
    import yaml as _yaml
except ImportError:
    _yaml = None

_HOT_SCHEMAS: dict[str, dict[str, type | tuple[type, ...]]] = {
    "risk": {
        "circuit_breaker.failure_rate_threshold": (int, float),
        "circuit_breaker.min_sample_size": int,
        # 字段名对齐权威 ConfigSchema 的 risk.yaml yaml_path（schema.py:461/489，
        # 与生产熔断器 circuit_breaker.py 的 failure_window/recovery_timeout 一致）：
        # 旧私有名 window_seconds/recovery_seconds 在真实 risk.yaml 中根本不存在（risk.yaml 用新名），
        # 故旧条目对真实配置恒走 _validate_schema 的 continue 空转 → 这两个字段的热重载类型守卫
        # （类型/NaN/Inf/负值 fail-closed）静默失效。对齐到真实 yaml_path 后恢复覆盖。
        "circuit_breaker.failure_window": (int, float),
        "circuit_breaker.recovery_timeout": (int, float),
        "daily_loss.max_daily_loss": (int, float),
        # 移除已废弃的私有字段 position_guard.default_max：主 ConfigSchema 无对应 risk.yaml
        # yaml_path（EnginePositionGuard 的上限走 env-only 的 risk.engine_position.max_position，
        # 无 yaml 落点），该条目恒空转，保留只会让 set_persist 写出读不回的字段。
    },
}

# P1-6 加固 (2026-06-12 复核): 截在顶层键之间的 YAML 仍是合法 YAML, safe_load
# 返回残缺 dict, 而 _validate_schema 对缺失键一律 continue → 残缺配置可 100%
# 过校验。风控热配置的核心段必须存在(且为 dict), 缺失即拒绝整个重载
# (走 _check_and_reload 的 schema 失败路径: ERROR 告警 + 保留旧配置)。
_HOT_REQUIRED_TOP_KEYS: dict[str, tuple[str, ...]] = {
    "risk": ("circuit_breaker", "daily_loss"),
}


class HotConfigWatcher:
    """YAML 热配置文件监控器.

    监控 ``configs/hot/`` 目录中的 YAML 文件变化，自动重载配置
    并通知所有订阅者.
    """

    def __init__(self, hot_dir: str | None = None) -> None:
        # R11-A-6: 未显式给目录时走 runtime_paths.hot_config_dir()（env
        # MT_HOT_CONFIG_DIR → 缺省 <state_root>/configs/hot），与写侧
        # ConfigManager._persist_to_hot 同源。旧实现缺省 "" ⇒ Path("") 即进程 CWD，
        # 模板会被写进计划任务链的 CWD（C:\Windows\System32）。
        self._hot_dir = hot_dir or str(hot_config_dir())
        self._subscribers: dict[str, list[Callable[[str, dict], None]]] = {}
        self._configs: dict[str, dict] = {}
        self._lock = threading.Lock()
        self._watcher_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._poll_interval = float(os.environ.get("MT_HOT_CONFIG_POLL_INTERVAL", "2.0"))
        self._last_mtime: dict[str, float] = {}

    def set_dir(self, hot_dir: str) -> None:
        self._hot_dir = hot_dir

    def _ensure_hot_dir(self) -> None:
        Path(self._hot_dir).mkdir(parents=True, exist_ok=True)
        for name, default in [
            (
                "risk.yaml",
                {
                    "circuit_breaker": {
                        "failure_rate_threshold": 0.5,
                        "min_sample_size": 5,
                        # 与权威 schema 对齐（见 _HOT_SCHEMAS 注释）：默认值沿用 risk.yaml
                        # 的 failure_window=60 / recovery_timeout=10。
                        "failure_window": 60,
                        "recovery_timeout": 10,
                    },
                    "daily_loss": {"max_daily_loss": 50000},
                },
            ),
            ("strategies.yaml", {}),
        ]:
            fp = Path(self._hot_dir) / name
            if not fp.exists() and _yaml is not None:
                # P1-6 加固: temp + os.replace 原子落地, 写中断不留半个模板
                # (残缺 risk.yaml 一旦落地, 下次启动 exists() 为真不再重生成)。
                tmp = fp.with_name(fp.name + ".tmp")
                try:
                    with open(tmp, "w", encoding="utf-8") as f:
                        _yaml.dump(default, f, default_flow_style=False, allow_unicode=True)
                        f.flush()
                        os.fsync(f.fileno())
                    os.replace(tmp, fp)
                except BaseException:
                    with contextlib.suppress(OSError):
                        tmp.unlink()
                    raise
                logger.info("热配置模板已生成: %s", fp)

    def _load_config(self, name: str) -> dict | None:
        fp = Path(self._hot_dir) / name
        if not fp.exists():
            return None
        if _yaml is None:
            return None
        try:
            with open(fp, encoding="utf-8") as f:
                data = _yaml.safe_load(f)
            if data is None:
                # P1-6 加固: 空文件/纯注释文件 safe_load 返回 None —— 多为写入
                # 半途或人为清空, 走跳过路径保留旧配置, 不当成空 dict 接受。
                logger.warning("热配置文件为空, 跳过本次加载: %s", name)
                return None
            return data if isinstance(data, dict) else {}
        except Exception as e:
            logger.error("热配置加载失败 %s: %s", name, e)
            return None

    @staticmethod
    def _validate_schema(name: str, data: dict) -> list[str]:
        sub_key = name.rsplit(".", 1)[0] if "." in name else name
        schema = _HOT_SCHEMAS.get(sub_key)
        required = _HOT_REQUIRED_TOP_KEYS.get(sub_key, ())
        if schema is None and not required:
            return []
        errors: list[str] = []
        # P1-6 加固: 必需顶层键存在性校验, 堵"残缺但合法的 YAML 过校验"
        for req_key in required:
            if not isinstance(data.get(req_key), dict):
                errors.append(f"{req_key}: 必需顶层键缺失或非 dict (疑似截断/残缺配置)")
        for dotted_path, expected_type in (schema or {}).items():
            parts = dotted_path.split(".")
            obj: Any = data  # 遍历嵌套结构, 中途可置 None 或下钻子节点
            for part in parts[:-1]:
                if not isinstance(obj, dict) or part not in obj:
                    obj = None
                    break
                obj = obj[part]
            if obj is None:
                continue
            last_key = parts[-1]
            if not isinstance(obj, dict) or last_key not in obj:
                continue
            val = obj[last_key]
            if not isinstance(val, expected_type):
                errors.append(
                    f"{dotted_path}: expected {expected_type}, got {type(val).__name__} ({val!r})"
                )
            elif isinstance(val, float) and (
                val != val or val == float("inf") or val == float("-inf")
            ):
                errors.append(f"{dotted_path}: NaN/Inf not allowed ({val!r})")
            elif isinstance(val, (int, float)) and val < 0:
                errors.append(f"{dotted_path}: negative value not allowed ({val!r})")
            elif dotted_path == "circuit_breaker.failure_rate_threshold" and (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not (0.0 < float(val) <= 1.0)
            ):
                # 与 adapters.common.circuit_breaker._validate_parameters 对齐：
                # 必须在 (0.0, 1.0]。0 / >1 / bool 都会让熔断失效或启动 ValueError。
                errors.append(f"{dotted_path}: must be in (0.0, 1.0], got {val!r}")
            elif dotted_path == "circuit_breaker.min_sample_size" and (
                isinstance(val, bool) or not isinstance(val, int) or val <= 0
            ):
                # 与 CircuitBreaker._validate_parameters：必须为正整数，bool 当 1。
                errors.append(f"{dotted_path}: must be a positive int, got {val!r}")
            elif dotted_path in (
                "circuit_breaker.failure_window",
                "circuit_breaker.recovery_timeout",
            ) and (isinstance(val, bool) or not isinstance(val, (int, float)) or float(val) <= 0):
                errors.append(f"{dotted_path}: must be a positive number, got {val!r}")
            elif dotted_path == "daily_loss.max_daily_loss" and isinstance(val, bool):
                # 0 仍允许（killer）；bool 是 int 子类，true 会漂成 1 元日亏阈值。
                errors.append(f"{dotted_path}: bool is not a loss limit, got {val!r}")
        return errors

    def _audit_log(self, name: str, old_cfg: dict, new_cfg: dict) -> None:
        # D-06 收敛 (2026-05-08): 委托到 AuditWriter, 与 ConfigManager 共用
        # 同一个 ``config_audit.jsonl`` writer (统一文件锁/轮转/脱敏).
        try:
            diff_keys = sorted(set(list(old_cfg.keys()) + list(new_cfg.keys())))
            changes = []
            for k in diff_keys:
                old_v = old_cfg.get(k)
                new_v = new_cfg.get(k)
                if old_v != new_v:
                    changes.append({"key": k, "old": old_v, "new": new_v})
            record = {
                "ts": time.time(),
                "config": name,
                "old_sha256": hashlib.sha256(
                    json.dumps(old_cfg, sort_keys=True, default=str, allow_nan=False).encode()
                ).hexdigest()[:16],
                "new_sha256": hashlib.sha256(
                    json.dumps(new_cfg, sort_keys=True, default=str, allow_nan=False).encode()
                ).hexdigest()[:16],
                "changes": changes,
            }
            from my_trader_pkg.common.audit import get_config_audit_writer

            get_config_audit_writer().write_jsonl(record)
        except Exception as e:
            logger.error("配置审计日志写入失败: %s", e)

    def _check_and_reload(self, name: str) -> None:
        fp = Path(self._hot_dir) / name
        if not fp.exists():
            return
        try:
            mtime = fp.stat().st_mtime
        except OSError:
            return
        with self._lock:
            old_mtime = self._last_mtime.get(name, 0.0)
        # LV-B5-05 (2026-09-16): 旧判据 mtime <= old 漏判回退 —— 备份回滚 /
        # os.utime 保时间戳的恢复工具会把文件换回 mtime 更旧的版本, 旧 (可能
        # 更激进) 配置无限期保留。与 registry 族 (ab_live/counterfactual 用 !=)
        # 同口径改 !=, 回退亦触发重载。等值不同内容仍漏 (需内容哈希才闭环),
        # 属已知残差: 下一轮 mtime 变化即自愈。
        if mtime == old_mtime:
            return
        new_cfg = self._load_config(name)
        if new_cfg is None:
            return
        schema_errors = self._validate_schema(name, new_cfg)
        if schema_errors:
            logger.error("热配置 schema 校验失败 %s: %s", name, "; ".join(schema_errors))
            return
        sub_key = name.rsplit(".", 1)[0] if "." in name else name
        with self._lock:
            self._last_mtime[name] = mtime
            old_cfg = self._configs.get(name, {})
            self._configs[name] = new_cfg
            # DSV4-C1: 收集具名订阅者 + 通配符 "*" 订阅者
            # (master 上 sub_key 永不为 "*", 致 ConfigManager 全局热重载唯一桥
            #  manager.py 的 _hot.subscribe("*", ...) 永不触发)。
            subs = list(self._subscribers.get(sub_key, []))
            wildcard_subs = self._subscribers.get("*", [])
            if wildcard_subs:
                subs.extend(wildcard_subs)
        if new_cfg != old_cfg:
            logger.info("热配置已更新: %s", name)
            # 先通知订阅者再写审计：_audit_log 可能较慢/阻塞，若放在回调前，
            # 并发的另一次 _check_and_reload 可能已读到新配置并因 new==old 跳过通知，
            # 造成订阅者丢失本次变更（审计回归 C1 门禁 flaky 根因）。
            for cb in subs:
                try:
                    cb(name, new_cfg)
                except Exception as e:
                    logger.error("热配置回调异常 %s: %s", name, e)
            self._audit_log(name, old_cfg, new_cfg)

    def _watcher_loop(self) -> None:
        logger.info("热配置监控已启动 (dir=%s, poll=%ss)", self._hot_dir, self._poll_interval)
        while not self._stop_event.is_set():
            try:
                with self._lock:
                    names = list(self._last_mtime.keys())
                for name in names:
                    self._check_and_reload(name)
                with self._lock:
                    extra = set(self._configs.keys()) - set(self._last_mtime.keys())
                for name in extra:
                    self._check_and_reload(name)
                # AUDIT-BUG-009 修复: 每轮扫描热目录，检测新增的 YAML 文件
                try:
                    known = set(self._last_mtime.keys()) | set(self._configs.keys())
                    for fp in Path(self._hot_dir).glob("*.yaml"):
                        if fp.name not in known:
                            self._check_and_reload(fp.name)
                except Exception:
                    logger.debug("热目录 glob 失败，跳过新增检测: %r", self._hot_dir, exc_info=True)
                    pass
            except Exception as e:
                logger.error("热配置监控异常: %s", e)
            self._stop_event.wait(self._poll_interval)
        logger.info("热配置监控已停止")

    def subscribe(self, name: str, callback: Callable[[str, dict], None]) -> None:
        key = str(name)
        if key.endswith(".yaml"):
            key = key[: -len(".yaml")]
        with self._lock:
            self._subscribers.setdefault(key, []).append(callback)
        yaml_name = "*.yaml" if key == "*" else f"{key}.yaml"
        self._check_and_reload(yaml_name)

    def get_config(self, name: str) -> dict:
        with self._lock:
            return copy.deepcopy(self._configs.get(f"{name}.yaml", {}))

    def get(self, name: str, key: str, default: Any = None) -> Any:
        cfg = self.get_config(name)
        keys = key.split(".")
        val: Any = cfg  # 逐层下钻 dict, 中途可变为 .get() 的任意值或 None
        for k in keys:
            if isinstance(val, dict):
                val = val.get(k)
            else:
                return default
            if val is None:
                return default
        return val

    def start(self) -> None:
        self._ensure_hot_dir()
        for fp in Path(self._hot_dir).glob("*.yaml"):
            name = fp.name
            # 与 _check_and_reload 同口径：先 stat 再 load。
            # 先 load 再 stat 会把「旧内容 + 新 mtime」钉死，盘中永久不再生效。
            try:
                mtime = fp.stat().st_mtime
            except OSError:
                logger.debug("热配置启动 stat 失败, 跳过 %s", name)
                continue
            cfg = self._load_config(name)
            if cfg is None:
                continue
            # R3-T1-K-RELIAB-01: 启动加载必须与盘中重载同一套 schema 守卫。
            # 旧实现只 _load_config，已存在的残缺但合法 YAML 会直接进 _configs。
            schema_errors = self._validate_schema(name, cfg)
            if schema_errors:
                logger.error(
                    "热配置启动加载 schema 校验失败 %s: %s",
                    name,
                    "; ".join(schema_errors),
                )
                continue
            with self._lock:
                self._configs[name] = cfg
                self._last_mtime[name] = mtime
            logger.info("热配置已加载: %s", name)
        # 先 clear 再判 is_alive：stop() join 超时后线程仍活着时，
        # 不清 stop 会让旧线程退出且不启新线程（监控静默死亡）。
        self._stop_event.clear()
        if self._watcher_thread is not None and self._watcher_thread.is_alive():
            return
        self._watcher_thread = threading.Thread(
            target=self._watcher_loop, daemon=True, name="hot-config-watcher"
        )
        self._watcher_thread.start()

    start_watcher = start

    def stop(self) -> None:
        self._stop_event.set()
        if self._watcher_thread is not None and self._watcher_thread.is_alive():
            self._watcher_thread.join(timeout=5.0)

    stop_watcher = stop


__all__ = ["_HOT_REQUIRED_TOP_KEYS", "_HOT_SCHEMAS", "HotConfigWatcher"]
