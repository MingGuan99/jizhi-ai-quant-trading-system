"""统一推理入口（Phase 2 S2.5，2026-05-15）。

research 训练并注册模型后，调用方通过网关按 version_id/champion 加载和推理。
模型注册、artifact 校验、延迟/QPS/失败统计及血缘在此收口，避免各调用方重复加载。
提供 online 同步、batch 分块（默认 1000）和 streaming 生成器三种模式。
Predictor 协议只要求 predict(X)；适配 LightGBM、普通 Callable 和延迟加载的 ONNX。

predict_with_shadow 对接 shadow.ShadowRunner，影子推理不发单并写入
shadow_predictions.jsonl；开关途径以 shadow.runner 的模块说明为准。
网关运行于服务进程，禁止进入 HFT 的 import 链；HFT 通过 mmap 信号快照消费分数。
"""

from __future__ import annotations

import hashlib
import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Protocol,
    runtime_checkable,
)
from my_trader_pkg.errors import MyTraderError

if TYPE_CHECKING:
    from my_trader_pkg.research.model_registry import ModelRegistry


logger = logging.getLogger(__name__)


# 异常


class InferenceError(MyTraderError):
    """推理时的运行时错误 (predict 抛出 / 输入校验失败)."""


class ModelNotRegisteredError(InferenceError):
    """请求的 version_id (或 champion model_id) 没在网关里注册."""


def _normalize_sha(value: str) -> str:
    """哈希串归一化: 去空白/``sha256:`` 前缀, 统一小写 hex."""
    return value.strip().lower().removeprefix("sha256:")


def _sha256_file(path: str) -> str | None:
    """分块读文件算 sha256 (模型 artifact 可能较大, 不整读进内存).

    文件不存在 / 不可读时返回 ``None`` — 存在性校验交给 artifact_loader
    (保持 load_from_registry 对路径缺失的旧行为), 哈希校验只在文件可读时生效.
    """
    digest = hashlib.sha256()
    try:
        with Path(path).open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
    except OSError:
        return None
    return digest.hexdigest()


# Predictor 协议 + 内置适配器


@runtime_checkable
class Predictor(Protocol):
    """任何"能 predict"的对象, 鸭子类型协议."""

    def predict(self, X: Any) -> Any: ...


class CallableAdapter:
    """把任意可调用包装成 ``Predictor``.

    ::

        gw.register("v1", CallableAdapter(lambda X: X.sum(axis=1)))
    """

    def __init__(self, fn: Callable[[Any], Any]) -> None:
        if not callable(fn):
            raise TypeError("CallableAdapter 需要 callable")
        self._fn = fn

    def predict(self, X: Any) -> Any:
        return self._fn(X)


class LightGBMAdapter:
    """LightGBM ``LGBMModel`` / ``Booster`` 适配器.

    自动识别两种:
    - ``LGBMRegressor`` / ``LGBMClassifier``: ``.predict(X)`` (sklearn 风格)
    - ``Booster``: ``.predict(X)`` 也走得通 (内部接受 ndarray / DataFrame)

    ``predict_kwargs`` 透传给底层 ``predict``, e.g. ``num_iteration`` /
    ``raw_score`` / ``pred_leaf``.
    """

    def __init__(self, model: Any, **predict_kwargs: Any) -> None:
        if not hasattr(model, "predict"):
            raise TypeError(f"LightGBMAdapter 要求 model 有 .predict(); got {type(model).__name__}")
        self._model = model
        self._kwargs = predict_kwargs

    def predict(self, X: Any) -> Any:
        return self._model.predict(X, **self._kwargs)


def load_lgbm_booster_artifact(path: str) -> LightGBMAdapter:
    """从 LightGBM 原生 txt 反序列化 ``Booster``，包成 ``LightGBMAdapter``.

    专门给 :meth:`InferenceGateway.load_from_registry` 的 ``artifact_loader`` 用 ——
    研究侧 ``research.qlib_baseline.save_lgbm_artifact`` 落盘的 txt 由此加载::

        gw.load_from_registry(vid, artifact_loader=load_lgbm_booster_artifact)

    lightgbm 走 lazy import，不在网关顶层引入（网关对序列化保持中立；这只是给最常见
    的 LGBM 场景提供一个开箱即用 loader）.
    """
    import lightgbm as lgb  # lazy: 网关不强依赖 lightgbm

    booster = lgb.Booster(model_file=str(path))
    return LightGBMAdapter(booster)


class ONNXAdapter:
    """ONNX Runtime 适配器 (可选依赖, lazy import).

    ``session_or_path`` 可以是:
    - 已构造的 ``onnxruntime.InferenceSession``
    - 路径字符串 — 自动 ``InferenceSession(path)``

    ``input_name`` 缺省自动取 session 的第一个输入名.
    """

    def __init__(
        self,
        session_or_path: Any,
        *,
        input_name: str | None = None,
        output_name: str | None = None,
    ) -> None:
        if isinstance(session_or_path, (str, bytes)):
            try:
                import onnxruntime as ort
            except ImportError as e:  # pragma: no cover
                raise ImportError(
                    "ONNXAdapter 需要 onnxruntime 安装; pip install onnxruntime"
                ) from e
            session = ort.InferenceSession(session_or_path)
        else:
            session = session_or_path
        if not hasattr(session, "run") or not hasattr(session, "get_inputs"):
            raise TypeError("ONNXAdapter 要求 onnxruntime.InferenceSession 兼容对象")
        # B-6 (2026-09-15): session 输入元数据校验 —— 此前对 get_inputs() 零校验:
        # 零输入 session 走 get_inputs()[0] 直接 IndexError; 自定义 input_name 拼错
        # 静默落到底层 run 的 KeyError (延迟到推理才炸, 报文不含语义).
        inputs = list(session.get_inputs())
        if not inputs:
            raise TypeError("ONNXAdapter: session 没有输入定义 (get_inputs() 为空)")
        names = [str(getattr(i, "name", "")) for i in inputs]
        if input_name is None:
            input_name = names[0]
        elif input_name not in names:
            raise ValueError(f"ONNXAdapter: input_name={input_name!r} 不在 session 输入 {names}")
        self._session = session
        self._input_name = input_name
        self._input_meta = next(i for i in inputs if str(getattr(i, "name", "")) == input_name)
        self._output_name = output_name  # None → 取全部输出第一个

    def predict(self, X: Any) -> Any:
        # ONNX runtime 要 float32 ndarray
        import numpy as np

        arr = np.asarray(X, dtype=np.float32)
        # M-2 (2026-09-15): NaN/Inf 特征 fail-closed 拒绝 —— 垃圾特征进模型
        # 出来的是看起来有效的垃圾信号 (形状校验见下方 B-6 内联段).
        if not np.isfinite(arr).all():
            raise ValueError(
                "ONNXAdapter: 输入含 NaN/Inf 特征, 拒绝推理 (fail-closed, "
                "垃圾特征进模型出来的是看起来有效的垃圾信号)"
            )
        # B-6 (2026-09-15): 声明了静态维度的输入做秩/宽度校验 —— ONNX 按位置
        # 取数, 宽度不符不是报错而是静默错预测 (或在内核层报晦涩错误).
        # shape 常见形态 [None, n_features] (batch 动态 + 特征数静态), 只对
        # int 维度做校验, None/字符串维度 (动态) 跳过.
        shape = [d for d in (getattr(self._input_meta, "shape", None) or [])]
        if shape and all(isinstance(d, int) for d in shape) and arr.ndim != len(shape):
            raise ValueError(
                f"ONNXAdapter: 输入秩 {arr.ndim} 与声明 {len(shape)} 不符 (shape={shape})"
            )
        if (
            len(shape) >= 2
            and isinstance(shape[1], int)
            and arr.ndim == 2
            and arr.shape[1] != shape[1]
        ):
            raise ValueError(
                f"ONNXAdapter: 输入宽度 {arr.shape[1]} 与声明 {shape[1]} 不符 (shape={shape})"
            )
        outputs = self._session.run(
            [self._output_name] if self._output_name else None,
            {self._input_name: arr},
        )
        return outputs[0]


# 延迟统计
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class InferenceStats:
    """单个 version_id 的运行时统计.

    所有时间单位 = 微秒. 调用 ``snapshot()`` 拿可序列化的 dict.
    """

    n_calls: int = 0
    n_errors: int = 0
    sum_latency_us: int = 0
    max_latency_us: int = 0
    last_call_ts: float = 0.0
    _recent_latencies_us: deque[int] = field(default_factory=lambda: deque(maxlen=1024))
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self, latency_us: int, error: bool) -> None:
        with self._lock:
            self.n_calls += 1
            self.last_call_ts = time.time()
            if error:
                self.n_errors += 1
                # C-19 (2026-09-15): 慢失败也要进 max/分位窗口 —— 旧实现 error
                # 早退, 慢失败对 p99/max 完全不可见; avg 仍按成功口径 (sum 只累计成功)。
                self.max_latency_us = max(self.max_latency_us, latency_us)
                self._recent_latencies_us.append(latency_us)
                return
            self.sum_latency_us += latency_us
            self.max_latency_us = max(self.max_latency_us, latency_us)
            self._recent_latencies_us.append(latency_us)

    def _percentile(self, p: float) -> float:
        """从 recent deque 估 p 分位 (0..1). 空 deque 返回 0.0."""
        if not self._recent_latencies_us:
            return 0.0
        s = sorted(self._recent_latencies_us)
        idx = max(0, min(len(s) - 1, int(p * (len(s) - 1))))
        return float(s[idx])

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            ok = self.n_calls - self.n_errors
            avg = self.sum_latency_us / ok if ok > 0 else 0.0
            p50 = self._percentile(0.50)
            p99 = self._percentile(0.99)
            p999 = self._percentile(0.999)
            return {
                "n_calls": self.n_calls,
                "n_errors": self.n_errors,
                "n_success": ok,
                "error_rate": (self.n_errors / self.n_calls) if self.n_calls else 0.0,
                "avg_latency_us": avg,
                "max_latency_us": self.max_latency_us,
                "p50_latency_us": p50,
                "p99_latency_us": p99,
                "p999_latency_us": p999,
                "last_call_ts": self.last_call_ts,
            }


# ──────────────────────────────────────────────────────────────────────────────
# 网关内部条目
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class _ModelEntry:
    version_id: str
    predictor: Predictor
    metadata: dict[str, Any] = field(default_factory=dict)
    expected_features: tuple[str, ...] | None = None
    registered_at: float = field(default_factory=time.time)
    stats: InferenceStats = field(default_factory=InferenceStats)
    enabled: bool = True


# ──────────────────────────────────────────────────────────────────────────────
# InferenceGateway
# ──────────────────────────────────────────────────────────────────────────────


class InferenceGateway:
    """统一推理入口. 多版本并存, 按 ``version_id`` 或 ``champion:<model_id>`` 路由.

    线程安全: 注册 / 注销 / champion 解析有锁, 推理本身依赖 predictor 自身.

    Parameters
    ----------
    model_registry : ModelRegistry, optional
        若提供, ``predict()`` 可接受 ``"champion:<model_id>"`` 形式并自动
        解析到当前冠军版本; 也支持 ``load_from_registry`` 拉 artifact 元数据.
    champion_cache_ttl_s : float
        冠军解析缓存 TTL, 防止每次 predict 都查 sqlite. 默认 5 秒.
    environment : str
        实例固定部署环境，缺省 production；切换环境需新建实例。
    """

    def __init__(
        self,
        *,
        model_registry: ModelRegistry | None = None,
        owns_model_registry: bool = False,
        champion_cache_ttl_s: float = 5.0,
        environment: str = "production",
    ) -> None:
        if not environment:
            raise ValueError("InferenceGateway 必须指定部署环境")
        self._environment = environment
        self._registry = model_registry
        self._owns_model_registry = owns_model_registry
        self._closed = False
        self._entries: dict[str, _ModelEntry] = {}
        self._champion_cache: dict[tuple[str, str], tuple[str, float]] = {}
        self._champion_ttl = champion_cache_ttl_s
        self._lock = threading.RLock()

    def close(self) -> None:
        """释放 gateway 与其拥有的 ModelRegistry。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            registry = self._registry if self._owns_model_registry else None
            self._registry = None
            self._entries.clear()
            self._champion_cache.clear()
        if registry is not None:
            close = getattr(registry, "close", None)
            if callable(close):
                close()

    @property
    def environment(self) -> str:
        """实例固定的部署环境，缺省为 production；切换环境须新建实例。"""
        return self._environment

    # ──────────────────────────────────────────────────────────────────
    # 注册 / 注销
    # ──────────────────────────────────────────────────────────────────

    def register(
        self,
        version_id: str,
        predictor: Predictor,
        *,
        metadata: dict[str, Any] | None = None,
        expected_features: list[str] | tuple[str, ...] | None = None,
        replace: bool = False,
    ) -> None:
        """注册一个模型版本.

        ``replace=False`` 时, 重复注册同 version_id 抛 ``InferenceError``.
        ``expected_features`` 用于 ``predict()`` 在 DataFrame 输入时做列存在性 + 顺序校验.
        """
        if not isinstance(predictor, Predictor):
            # runtime_checkable Protocol: 检测 .predict 是否存在
            raise TypeError(f"predictor 必须实现 .predict(X); got {type(predictor).__name__}")
        with self._lock:
            if version_id in self._entries and not replace:
                raise InferenceError(f"version_id={version_id} 已注册; replace=True 覆盖")
            self._entries[version_id] = _ModelEntry(
                version_id=version_id,
                predictor=predictor,
                metadata=dict(metadata or {}),
                expected_features=tuple(expected_features) if expected_features else None,
            )
        logger.info("InferenceGateway: 注册 version_id=%s", version_id)

    def deregister(self, version_id: str) -> None:
        with self._lock:
            self._entries.pop(version_id, None)
            # 清掉指向它的 champion 缓存
            for mid, (vid, _) in list(self._champion_cache.items()):
                if vid == version_id:
                    self._champion_cache.pop(mid, None)

    def enable(self, version_id: str, *, enabled: bool = True) -> None:
        """快速软下线 / 上线 (不删 entry, 保留 stats)."""
        with self._lock:
            e = self._entries.get(version_id)
            if e is None:
                raise ModelNotRegisteredError(version_id)
            e.enabled = enabled

    def list_registered(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "version_id": e.version_id,
                    "registered_at": e.registered_at,
                    "enabled": e.enabled,
                    "expected_features": list(e.expected_features or ()),
                    "metadata": dict(e.metadata),
                }
                for e in self._entries.values()
            ]

    # ──────────────────────────────────────────────────────────────────
    # ModelRegistry 集成
    # ──────────────────────────────────────────────────────────────────

    def load_from_registry(
        self,
        version_id: str,
        *,
        artifact_loader: Callable[[str], Predictor],
        replace: bool = False,
    ) -> None:
        """从 ``ModelRegistry`` 读 artifact 路径, 用 ``artifact_loader`` 载入.

        ``artifact_loader(artifact_path) -> Predictor``. 一般这样用::

            def load_lgbm(path):
                import joblib
                m = joblib.load(path)
                return LightGBMAdapter(m)

            gw.load_from_registry("alpha_lgbm__v3", artifact_loader=load_lgbm)

        网关只负责"按 registry 元数据加载并注册"; **不** 介入怎么序列化模型.
        这是有意为之: 不同框架/团队序列化方式天差地别, 网关保持中立.

        Metadata 自动从 registry 拷过来: model_id / version / status /
        feature_set / training_dataset_hash / 该版本的 ModelCard 摘要.
        """
        if self._registry is None:
            raise InferenceError("InferenceGateway 没绑定 ModelRegistry")
        ver = self._registry.get_version(version_id)
        if ver is None:
            raise ModelNotRegisteredError(f"version 不存在于 registry: {version_id}")
        if not ver.get("model_artifact_path"):
            raise InferenceError(f"version={version_id} 在 registry 里没有 model_artifact_path")
        # C-017: 加载前校验 artifact 哈希 — registry 登记了期望 sha256
        # (artifact_sha256 / artifact_hash) 时逐文件比对, 不符拒载 (防篡改 / 错版).
        # 文件不可读时的策略按「期望 sha 是否已登记」分岔 (C-17, 2026-09-15 收口):
        #   · 已登记 → **拒载** (下方 raise): 否则把文件换成不可读/独占占位即可
        #     绕过比对, 防篡改控制形同虚设;
        #   · 未登记 → 告警后继续装载, 不把路径缺失升级成哈希失败。
        # 本条注释 2026-09-17 订正 —— 原文「未登记**或文件不可读**时加载并告警」
        # 与下方 raise 自相矛盾, 是 C 组审计测试按旧语义断言放行的误导源头。
        # (2026-08-23 收口: registry v3 起 create_version 登记即自动算哈希,
        #  本分支不再是结构性死代码; 比较前统一归一化 hex 大小写/``sha256:`` 前缀.)
        actual_sha = _sha256_file(ver["model_artifact_path"])
        expected_sha = _normalize_sha(ver.get("artifact_sha256") or ver.get("artifact_hash") or "")
        if expected_sha and actual_sha is not None:
            if _normalize_sha(actual_sha) != expected_sha:
                raise InferenceError(
                    f"version={version_id} artifact 哈希不匹配 "
                    f"(expected={expected_sha[:12]}…, actual={actual_sha[:12]}…)"
                )
        elif expected_sha:
            # C-17 (2026-09-15): 期望 sha 已登记 = 防篡改控制已激活, 文件不可读
            # 时旧实现仅告警继续装载 —— 换成不可读/独占占位即可绕过比对。改拒载
            # (真被锁的文件 loader 同样读不了, 不存在「校验读不了而装载读得了」
            # 的合法常态)。
            raise InferenceError(
                f"version={version_id} artifact 文件不可读, 无法完成已登记的哈希校验, 拒载"
            )
        elif actual_sha is None:
            logger.warning(
                "InferenceGateway: version=%s artifact 文件不可读且未登记期望 sha, 跳过校验",
                version_id,
            )
        else:
            logger.warning(
                "InferenceGateway: version=%s registry 未登记 artifact_sha256, 实际=%s",
                version_id,
                actual_sha,
            )
        predictor = artifact_loader(ver["model_artifact_path"])
        # 抽 metadata
        import json

        raw_feature_set = ver.get("feature_set")
        if isinstance(raw_feature_set, (list, tuple)):
            # C-18 (2026-09-15): registry 直接返回 list 时旧实现 json.loads 抛
            # TypeError 被吞成 [] —— 特征列校验静默关闭。list 形态直读。
            feature_set = [str(c) for c in raw_feature_set]
        else:
            try:
                feature_set = json.loads(raw_feature_set or "[]")
            except (TypeError, ValueError):
                # 解析失败也留痕（旧实现静默吞, 校验悄悄失效无人知晓）
                logger.warning(
                    "InferenceGateway: version=%s feature_set 非法 JSON, 特征校验降级为关闭: %r",
                    version_id,
                    raw_feature_set,
                )
                feature_set = []
            else:
                # ML-03 (2026-09-30 首审): JSON 合法但非 list (标量字符串等) 时
                # 旧实现落到 tuple(feature_set) 被按字符拆解成 ('a','b','c'),
                # 特征契约静默失真 —— 与非法 JSON 同走告警降级。
                if not isinstance(feature_set, list):
                    logger.warning(
                        "InferenceGateway: version=%s feature_set 非 list 形态 (%r), "
                        "特征校验降级为关闭",
                        version_id,
                        type(feature_set).__name__,
                    )
                    feature_set = []
        meta = {
            "model_id": ver["model_id"],
            "version": ver["version"],
            "status": ver["status"],
            "artifact_path": ver["model_artifact_path"],
            "feature_set": feature_set,
            "training_dataset_hash": ver.get("training_dataset_hash") or "",
        }
        if actual_sha is not None:
            meta["artifact_sha256"] = actual_sha
        # ModelCard summary (best-effort)
        try:
            card = self._registry.get_model_card(version_id)
        except Exception as card_exc:
            # ML-04 (2026-09-30 首审): best-effort 不抛可以, 零留痕不行 ——
            # 与同文件其他 best-effort 分支的 warning 口径对齐。
            logger.debug(
                "InferenceGateway: ModelCard 加载失败 version=%s: %s", version_id, card_exc
            )
            card = None
        if card:
            meta["card"] = {
                "intended_use": card.get("intended_use", ""),
                "owner": card.get("owner", ""),
                "regulatory_flags": card.get("regulatory_flags", []),
            }
        self.register(
            version_id,
            predictor,
            metadata=meta,
            expected_features=tuple(feature_set) if feature_set else None,
            replace=replace,
        )

    # ──────────────────────────────────────────────────────────────────
    # 路由解析
    # ──────────────────────────────────────────────────────────────────

    def _resolve(self, version_or_champion: str) -> str:
        """把 ``champion:<model_id>`` 解到当前冠军 version_id; 普通 vid 直返."""
        if not version_or_champion.startswith("champion:"):
            return version_or_champion
        if self._registry is None:
            raise InferenceError("champion:* 解析需要绑定 ModelRegistry")
        model_id = version_or_champion[len("champion:") :]
        if not model_id:
            raise ModelNotRegisteredError("champion 路由缺少 model_id")
        key = (model_id, self.environment)
        now = time.time()
        with self._lock:
            cached = self._champion_cache.get(key)
            if cached and (now - cached[1] < self._champion_ttl):
                return cached[0]
            ver = self._registry.get_champion_version(model_id, environment=self.environment)
            if ver is None:
                self._champion_cache.pop(key, None)
                raise ModelNotRegisteredError(
                    f"model_id={model_id} environment={self.environment} 当前无 champion "
                    "(registry 里没 active deployment)"
                )
            vid = ver["id"]
            self._champion_cache[key] = (vid, now)
        return vid

    def invalidate_champion_cache(self, model_id: str | None = None) -> None:
        """显式失效 champion 缓存 (e.g. 触发 rollback 后立即生效)."""
        with self._lock:
            if model_id is None:
                self._champion_cache.clear()
            else:
                self._champion_cache.pop((model_id, self.environment), None)

    # ──────────────────────────────────────────────────────────────────
    # 推理
    # ──────────────────────────────────────────────────────────────────

    def _get_entry(self, version_id: str) -> _ModelEntry:
        with self._lock:
            e = self._entries.get(version_id)
        if e is None:
            raise ModelNotRegisteredError(version_id)
        if not e.enabled:
            raise InferenceError(f"version_id={version_id} 已软下线")
        return e

    def _validate_features(self, entry: _ModelEntry, X: Any) -> Any:
        """校验并按 ``expected_features`` 规整输入 (B-6 / C-019 收口, 2026-09-15).

        返回规整后的输入 (调用方必须使用返回值, 不得丢弃):
        - DataFrame: 缺失列抛 ``InferenceError`` (不变); 多余列剔除并告警;
          列序与 expected 不一致时**重排为 expected 顺序** —— 旧实现仅 warning
          不 reorder, 位置敏感模型 (ONNX 位置取数 / Booster ndarray 路径) 按错误
          列序取数, 静默产出错预测 (B-6 主缺陷).
        - ndarray (2D): 宽度必须等于 ``len(expected_features)`` —— 旧实现零校验,
          宽度不符的位置语义错误直接进模型.
        - 其他无 columns/shape 的输入 (list 等) 维持原样返回.

        特征列名重复的 DataFrame (``X[expected]`` 选择语义歧义) 显式拒绝.
        """
        if entry.expected_features is None:
            return X
        expected = list(entry.expected_features)
        if hasattr(X, "columns"):
            cols = list(X.columns)
            # 缺失列
            missing = [c for c in expected if c not in cols]
            if missing:
                raise InferenceError(f"version_id={entry.version_id} 缺失特征列: {missing}")
            if len(set(cols)) != len(cols):
                raise InferenceError(
                    f"version_id={entry.version_id} 输入 DataFrame 含重复列名, 无法按 "
                    "expected_features 规整"
                )
            extra = [c for c in cols if c not in expected]
            if extra:
                logger.warning(
                    "InferenceGateway: version_id=%s 输入含未注册特征列 %s, 已按 "
                    "expected_features 契约剔除",
                    entry.version_id,
                    extra,
                )
            if extra or cols[: len(expected)] != expected:
                # 重排 (并剔除 extra) 为 expected 顺序 —— 对位置敏感消费方是唯一安全形态
                logger.info(
                    "InferenceGateway: version_id=%s 输入列序与 expected_features 不一致, 已重排",
                    entry.version_id,
                )
                return X[expected]
            return X
        if hasattr(X, "ndim") and hasattr(X, "shape") and getattr(X, "ndim", 0) == 2:
            width = int(X.shape[1])
            if width != len(expected):
                raise InferenceError(
                    f"version_id={entry.version_id} 输入宽度 {width} 与 expected_features "
                    f"数 {len(expected)} 不符 (ndarray 按位置取数, 宽度不符=静默错预测)"
                )
        return X

    def predict(self, version_or_champion: str, X: Any) -> Any:
        """同步推理 (``online`` 模式).

        Parameters
        ----------
        version_or_champion : str
            ``"model_xxx__v3"`` 或 ``"champion:model_xxx"``.
        X : Any
            特征矩阵, 一般是 ``pandas.DataFrame`` / ``numpy.ndarray`` / 二维 list.
        """
        vid = self._resolve(version_or_champion)
        entry = self._get_entry(vid)
        # ML-01 (2026-09-30 首审): 校验失败也进统计面 —— 特征契约破坏是上游
        # 数据面劣化的强信号, 旧实现 t0/record 只包 predictor.predict, 校验异常
        # 直接逃逸 → n_calls/n_errors 双零, error_rate/p99 对契约破坏全盲
        # (与同文件 C-19「慢失败也要进分位窗口」的可观测精神矛盾)。
        t0 = time.perf_counter_ns()
        err = False
        try:
            X = self._validate_features(entry, X)
            return entry.predictor.predict(X)
        except Exception as e:
            err = True
            logger.exception("InferenceGateway predict 失败 version_id=%s", vid)
            raise InferenceError(f"predict failed: {e}") from e
        finally:
            latency_us = (time.perf_counter_ns() - t0) // 1_000
            entry.stats.record(int(latency_us), err)

    def predict_batch(
        self,
        version_or_champion: str,
        X: Any,
        *,
        chunk_size: int = 1000,
    ) -> Any:
        """批量推理. 当 X 行数 > ``chunk_size`` 时分块调底层 predictor.

        分块只是节流 (大数组一次 predict 可能 OOM); 上层看不到分块.
        对单个 chunk 仍走 predict() 路径, 因此 stats 算的是子调用而非整批.
        """
        vid = self._resolve(version_or_champion)
        entry = self._get_entry(vid)
        n = self._row_count(X)
        if n <= chunk_size:
            return self._predict_chunk(entry, X)
        # 分块
        results = []
        for start in range(0, n, chunk_size):
            end = min(n, start + chunk_size)
            chunk = self._slice_rows(X, start, end)
            results.append(self._predict_chunk(entry, chunk))
        return self._concat_results(results)

    def predict_streaming(
        self,
        version_or_champion: str,
        feature_chunks: Iterable[Any],
    ) -> Iterator[Any]:
        """流式推理: 上游推一批就 yield 一批. 适合 Kafka 消费 / 数据湖回灌.

        没有 batch buffering. 调用方自己保证每个 chunk 不会 OOM.
        """
        vid = self._resolve(version_or_champion)
        entry = self._get_entry(vid)
        for chunk in feature_chunks:
            yield self._predict_chunk(entry, chunk)

    def _predict_chunk(self, entry: _ModelEntry, X: Any) -> Any:
        # ML-01: 同 predict —— 校验失败也进统计面
        t0 = time.perf_counter_ns()
        err = False
        try:
            X = self._validate_features(entry, X)
            return entry.predictor.predict(X)
        except Exception as e:
            err = True
            logger.exception("InferenceGateway chunk predict 失败 version_id=%s", entry.version_id)
            raise InferenceError(f"predict failed: {e}") from e
        finally:
            latency_us = (time.perf_counter_ns() - t0) // 1_000
            entry.stats.record(int(latency_us), err)

    @staticmethod
    def _row_count(X: Any) -> int:
        if hasattr(X, "shape"):
            return int(X.shape[0])
        if isinstance(X, dict):
            # C-020: dict 的 len 是键数, 分块/切片语义错位 — 显式拒绝,
            # 调用方转 DataFrame / ndarray.
            raise InferenceError(
                "predict_batch 不支持 dict 输入 (len=键数, 分块语义错位); "
                "请转 pandas.DataFrame / numpy.ndarray"
            )
        try:
            return len(X)
        except TypeError:
            return 0

    @staticmethod
    def _slice_rows(X: Any, start: int, end: int) -> Any:
        if hasattr(X, "iloc"):  # pandas DataFrame / Series
            return X.iloc[start:end]
        return X[start:end]

    @staticmethod
    def _concat_results(results: list[Any]) -> Any:
        if not results:
            return results
        first = results[0]
        # pandas Series / DataFrame
        if hasattr(first, "iloc") and hasattr(first, "index"):
            import pandas as pd

            # 仅把各块重新从零计数的无名默认索引视为位置索引。
            # 股票代码、日期、具名索引及重复业务标签须保留，不能因分块丢失。
            reset_index = all(
                isinstance(result.index, pd.RangeIndex)
                and result.index.name is None
                and result.index.start == 0
                and result.index.step == 1
                and result.index.stop == len(result)
                for result in results
            )
            return pd.concat(results, axis=0, ignore_index=reset_index)
        # numpy
        if hasattr(first, "shape"):
            try:
                import numpy as np

                return np.concatenate(results, axis=0)
            except Exception as exc:
                # ML-05 (2026-09-30 首审): 降级平铺 fallback 须留痕 —— 返回
                # 类型从 ndarray 无感变 list, 零日志 = 静默降级。
                logger.warning(
                    "InferenceGateway: numpy 结果聚合失败, 降级平铺 fallback "
                    "(各块形状/类型不一致?): %s",
                    exc,
                )
        # fallback: 平铺 list
        out: list[Any] = []
        for r in results:
            try:
                out.extend(r)
            except TypeError:
                out.append(r)
        return out

    # ──────────────────────────────────────────────────────────────────
    # 健康 / 统计
    # ──────────────────────────────────────────────────────────────────

    def health(self, version_id: str) -> dict[str, Any]:
        """版本健康卡片. 包含 enabled / 注册时间 / 最近一次调用 / 错误率."""
        entry = self._get_entry_loose(version_id)
        if entry is None:
            return {"version_id": version_id, "registered": False}
        snap = entry.stats.snapshot()
        return {
            "version_id": version_id,
            "registered": True,
            "enabled": entry.enabled,
            "registered_at": entry.registered_at,
            "metadata": dict(entry.metadata),
            "expected_features_count": (
                len(entry.expected_features) if entry.expected_features else 0
            ),
            **snap,
        }

    def _get_entry_loose(self, version_id: str) -> _ModelEntry | None:
        with self._lock:
            return self._entries.get(version_id)

    def stats(self, version_id: str) -> dict[str, Any]:
        entry = self._get_entry_loose(version_id)
        if entry is None:
            raise ModelNotRegisteredError(version_id)
        return entry.stats.snapshot()

    def all_stats(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {vid: e.stats.snapshot() for vid, e in self._entries.items()}

    # ──────────────────────────────────────────────────────────────────
    # Phase 4 S4.1 — Shadow Model hook
    # ──────────────────────────────────────────────────────────────────

    def predict_with_shadow(
        self,
        champion_version_id: str,
        shadow_version_ids: list[str],
        X: Any,
        *,
        model_id: str = "",
        runner: Any | None = None,
        tag: str = "",
        request_id: str | None = None,
    ) -> Any:
        """冠军 + 影子并行推理. **影子结果只观测, 不影响返回**.

        薄包装, 委托给 :class:`shadow.ShadowRunner`. AI Service 长跑已装配
        进程级默认 runner 时优先复用 (同 gateway); 否则临时新建并 shutdown.

        Parameters
        ----------
        champion_version_id : str
            冠军版本 (或 ``champion:<model_id>``).
        shadow_version_ids : list[str]
            影子版本列表; 与 champion 相同的 id 自动跳过.
        X : Any
            特征矩阵, 与 ``predict`` 同语义.
        model_id : str
            业务模型 id, 写入 journal 供报告维度切分. 留空 → 用 champion_version_id.
        runner : ShadowRunner, optional
            复用调用方持有的 runner (线程池缓存). ``None`` → 优先
            ``get_default_runner()`` (同 gateway), 否则临时新建并 shutdown.

        Returns
        -------
        ShadowResult
            ``.champion_pred`` 是冠军预测原值, ``.record.shadows`` 是影子对照.
        """
        from my_trader_pkg.shadow.runner import (
            ShadowRunner,
            get_default_runner,
        )  # 局部 import 避免循环依赖

        # 长跑优先复用 AI Service 装配的进程级单例 (复用线程池 + 持久化 journal);
        # 仅当默认 runner 绑定的就是本 gateway 时复用, 避免跨实例串台.
        # 未装配 / gateway 不匹配 → 临时新建并 shutdown (一次性调用代价).
        owned = False
        if runner is None:
            default = get_default_runner()
            if default is not None and getattr(default, "_gateway", None) is self:
                runner = default
            else:
                runner = ShadowRunner(gateway=self)
                owned = True
        try:
            return runner.predict(
                model_id=model_id or champion_version_id,
                champion_version_id=champion_version_id,
                shadow_version_ids=shadow_version_ids,
                X=X,
                tag=tag,
                request_id=request_id,
            )
        finally:
            if owned:
                runner.shutdown(wait=False)


# ──────────────────────────────────────────────────────────────────────────────
# 模块全局实例 (可选 — AI Service 进程内单例; 不强制)
# ──────────────────────────────────────────────────────────────────────────────


_default_gateway: InferenceGateway | None = None
_default_gateway_lock = threading.Lock()


def get_default_gateway() -> InferenceGateway:
    """进程级默认 gateway. 调用方需要时按需提升到自己的 DI 容器里."""
    global _default_gateway
    with _default_gateway_lock:
        if _default_gateway is None:
            _default_gateway = InferenceGateway()
    return _default_gateway


def set_default_gateway(gw: InferenceGateway) -> None:
    """注入进程级默认 gateway (AI Service bootstrap 用).

    必须在首次 ``get_default_gateway()`` 懒创建之前调用, 或显式覆盖已有单例,
    否则 Shadow/CF 会锁死在「无 ModelRegistry」的空壳上.
    """
    global _default_gateway
    if gw is None:
        raise ValueError("set_default_gateway: gw 不可为 None")
    with _default_gateway_lock:
        old, _default_gateway = _default_gateway, gw
    if old is not None and old is not gw:
        old.close()


def reset_default_gateway(*, shutdown: bool = False) -> None:
    """清空默认 gateway；``shutdown`` 时同步释放其拥有的资源。"""
    global _default_gateway
    with _default_gateway_lock:
        old, _default_gateway = _default_gateway, None
    if shutdown and old is not None:
        old.close()


__all__ = [
    "CallableAdapter",
    "InferenceError",
    "InferenceGateway",
    "InferenceStats",
    "LightGBMAdapter",
    "ModelNotRegisteredError",
    "ONNXAdapter",
    "Predictor",
    "get_default_gateway",
    "load_lgbm_booster_artifact",
    "reset_default_gateway",
    "set_default_gateway",
]
