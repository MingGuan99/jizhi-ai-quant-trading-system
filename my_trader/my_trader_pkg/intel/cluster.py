"""语义聚簇 (1C-⑥) — MiniLM 384 本地向量 + 阈值近邻归簇.

替代 Phase 0 的 (code, kind) 键近似: 同事件跨源证据归并为簇
(v4 §3.2: 财联社快讯 + 次日研报 + 董秘回复 = 同一事件三个证据).

工程裁决 (2026-08-19):
- 向量后端 = 本地 MiniLM (sentence-transformers, 主 venv 已装); 不可用时
  返回 None → 管线降级跳过聚簇 (确定性 ETL 降级路径, 不炸批), 但降级经
  embedder_status() 与批心跳 embedder 字段可见, 不再静默 (2026-11-20);
- 近邻检索 = numpy 暴力余弦 (日均 ~120 簇 × 384 维, 毫秒级) —— 不为
  此规模引入 Qdrant 进程依赖; 向量持久化在 SQLite clusters 表 JSON;
- DSH 边界: 纯数值/向量层, 无拟合点, 维持自研 (P1 复审判定, 聚簇条有
  插件清单实证: DSH 无 embedding/向量/RAG 能力).
"""

from __future__ import annotations

import hashlib
import importlib.util
import logging
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_str_raw, env_truthy_strict_one

logger = logging.getLogger("intel.cluster")

_SIM_THRESHOLD = 0.85

_MODEL = None  # 模块级单例: 模型加载数秒级, 逐文档重载会拖垮批处理
# B3 负缓存 (2026-09-09): 加载失败后不再逐文档重试慢加载 (数秒级空耗)
_MODEL_FAILED = False
# 负缓存根因留痕: embedder_status() 要能把「为什么不可用」讲清楚 (可行动原因),
# 不能只留一个 _MODEL_FAILED=True 的布尔 (2026-11-20 静默降级收口)。
_MODEL_LAST_ERROR = ""
_MODEL_NAME = "paraphrase-multilingual-MiniLM-L12-v2"
#: HF repo id —— sentence-transformers 对裸模型名默认补 sentence-transformers/ 组织前缀,
#: 预置脚本按本值 snapshot_download, 运行期按 _MODEL_NAME 加载, 二者必须同一模型。
MODEL_REPO_ID = f"sentence-transformers/{_MODEL_NAME}"
#: 钉定 revision（= 生产缓存 snapshot 目录名）：下载与离线加载都按它取版，
#: 保证「代码 / 预置 / 运行期」同一权重（Bandit B615 亦要求显式 revision）。
MODEL_REVISION = "e8f8c211226b894fcb81acc59f3b34ba3efd5f42"
#: HF hub 缓存内的模型目录名 (models--<org>--<name>, hub 布局唯一口径)。
MODEL_DIR_NAME = "models--" + MODEL_REPO_ID.replace("/", "--")

#: 缓存完整性判据: 配置齐 + 至少一份分词器文件 + 至少一份权重文件。刻意不逐文件钉全仓
#: (上游 revision 增删 README/ONNX 等文件不应把可用缓存误判为损坏)。
SNAPSHOT_REQUIRED_FILES: tuple[str, ...] = (
    "config.json",
    "modules.json",
    "config_sentence_transformers.json",
    "1_Pooling/config.json",
)
SNAPSHOT_TOKENIZER_FILES: tuple[str, ...] = (
    "tokenizer.json",
    "sentencepiece.bpe.model",
    "vocab.txt",
)
#: 权重完整性: safetensors 或 bin 任一完整即可。2026-11-20 实测（cache_folder
#: 显式对齐后）sentence-transformers 6.0.1 在缺 model.safetensors 时会回落到
#: pytorch_model.bin 并 encode 出 384 维，故不得把 bin-only 缓存误判为不可用。
#: 安装脚本默认两种格式都下载（生产缓存必须含官方权重之一，建议含 safetensors）。\n#: 官方 model.safetensors 可由直连端点取得，见 PR #10971 正文的环境说明。
SNAPSHOT_WEIGHT_FILES: tuple[str, ...] = ("model.safetensors", "pytorch_model.bin")

#: HF 缓存根键 (HF_HOME 语义: hub 缓存默认在其 hub/ 子目录)。显式覆盖优先,
#: 缺省按 state 派生 (knowledge/state_paths.py 是 HF_HOME 三键唯一权威)。
_HF_HOME_ENV = "HF_HOME"
_HF_HUB_CACHE_ENV = "HF_HUB_CACHE"


def _get_model() -> Any:
    global _MODEL
    if _MODEL_FAILED:  # 负缓存: 已失败不再重试 (B3)
        raise RuntimeError("embedding model unavailable (negative-cached)")
    if _MODEL is None:
        from sentence_transformers import SentenceTransformer  # 懒加载

        # 本地优先 (2026-09-15 事故): 模型已完整缓存在本机 (916MB),
        # 默认仍会走 HF Hub 校验 → 本机到 huggingface.co 需经 CDN, 2026-09-15
        # afterclose/irm_full 两批因此卡在 HF 重试上 (进程 0.7% CPU + 443
        # CloseWait, 37min 零日志, 批永不完成; 下游 zt_pool 缺失 → 三泳道冰点)。
        # 故批内一律 ``local_files_only=True`` —— 零网络、命中即加载、缓存损坏
        # 则快速失败走既有降级路径。确需联网重下时显式设
        # ``MT_INTEL_EMBED_ALLOW_DOWNLOAD=1`` (人工运维窗口用, 批内不设)。
        # 开关语义 = 严格 ``"1"`` (同 ``MT_LIVE_TRADING_ALLOW`` 家族口径), 故用
        # ``env_truthy_strict_one`` 而非宽松 ``env_bool`` (后者把 true/yes/on 也
        # 视为开, 会让运维窗口外的拼写误触联网重下) —— 亦为棘轮 env_bypass 口径
        # 要求的 env_utils 单一读取入口。
        allow_download = env_truthy_strict_one("MT_INTEL_EMBED_ALLOW_DOWNLOAD")
        # 缓存目录必须**显式**传给 ST（2026-11-20 缺口实证）：批进程没有设
        # HF_HOME（register_intel_scheduled_tasks.py 零处），只给 local_files_only=True
        # 时 ST 会去用户目录找缓存 —— 模型预置进 state 也不生效，embed() 返回 None。
        # ST 的 cache_folder 语义 = HF hub 缓存根（models--<org>--<name> 的父目录），
        # 与 hf_cache_dirs() 返回的 hub 缓存同层；HF_HUB_CACHE / HF_HOME 显式值仍优先。
        # 落点解析失败时**不做 fail-open 回落**（用户目录兜底会让预置被静默绕过）：
        # 直接抛带可行动信息的异常，由 embed() 统一降级（负缓存 + 日志 + 心跳可见）。
        try:
            _hf_home, hub_cache = hf_cache_dirs()
        except Exception as exc:
            raise RuntimeError(
                "embedding 缓存落点解析失败（拒绝用用户目录兜底，避免预置被静默绕过）: "
                f"{type(exc).__name__}: {exc}；请检查 MT_INTEL_DATA_DIR / HF_HOME / HF_HUB_CACHE"
            ) from exc
        _MODEL = SentenceTransformer(
            _MODEL_NAME,
            revision=MODEL_REVISION,
            cache_folder=str(hub_cache),
            local_files_only=not allow_download,
        )
    return _MODEL


def hf_cache_dirs() -> tuple[Path, Path]:
    """返回 (HF_HOME, hub 缓存目录) —— 运行期模型缓存的唯一解析口径。

    优先级：显式 HF_HUB_CACHE > 显式 HF_HOME > state 派生
    <intel_data_dir>/knowledge_rag/hf-cache。state 派生的子目录名与
    intel_data_dir 解析都复用仓库既有权威（knowledge/state_paths.py +
    IntelConfig.from_env()），本模块不复制路径布局，也不硬编码 state 路径。
    """
    from my_trader_pkg.knowledge.state_paths import HF_CACHE_SUBDIR, knowledge_rag_root

    hub_raw = env_str_raw(_HF_HUB_CACHE_ENV).strip()
    home_raw = env_str_raw(_HF_HOME_ENV).strip()
    if hub_raw:
        hub = Path(hub_raw)
        return (Path(home_raw) if home_raw else hub.parent), hub
    if home_raw:
        home = Path(home_raw)
        return home, home / "hub"
    from my_trader_pkg.intel.config import IntelConfig

    home = knowledge_rag_root(IntelConfig.from_env().data_dir) / HF_CACHE_SUBDIR
    return home, home / "hub"


def hf_cache_diagnosis() -> str:
    """缓存落点诊断（只读）：说明批内实际查找的 hub 缓存、来源及是否存在。

    批内 ``local_files_only=True`` 不走网络，但 HF 抛出的异常文案是
    "couldn't connect to huggingface"（2026-11-27 实证：宿主用户级 HF_HOME 指向不存在
    的目录被批进程继承，降级日志因此被误读成网络问题）。本函数让降级日志与
    ``embedder_status`` 直接写出实际查找路径，并在目录不存在时点明来源。
    """
    try:
        _hf_home, hub = hf_cache_dirs()
    except Exception as exc:  # 落点解析失败本身也要可见
        return f"缓存落点解析失败: {type(exc).__name__}: {exc}"
    if env_str_raw(_HF_HUB_CACHE_ENV).strip():
        source = f"环境变量 {_HF_HUB_CACHE_ENV}"
    elif env_str_raw(_HF_HOME_ENV).strip():
        source = f"环境变量 {_HF_HOME_ENV}"
    else:
        source = "state 派生"
    if hub.is_dir():
        return f"实际查找缓存目录 {hub}（来源 {source}）"
    return (
        f"实际查找缓存目录 {hub}（来源 {source}）不存在；批内只读本地缓存、不走网络，"
        "多为该环境变量被宿主值覆盖或模型未预置，并非网络故障"
    )


def cached_snapshot(hub_cache: Path | str | None = None) -> Path | None:
    """在 hub 缓存里找**代码钉定 revision**的完整 snapshot；无则 None（只读、不联网）。

    只看 snapshots/<MODEL_REVISION>：revision 已随下载/加载固定，别的 revision
    即使文件完整也不视为可用缓存 —— 避免「缓存与代码不对版」被静默当成命中。
    """
    hub = Path(hub_cache) if hub_cache is not None else hf_cache_dirs()[1]
    entry = hub / MODEL_DIR_NAME / "snapshots" / MODEL_REVISION
    if not entry.is_dir():
        return None
    if not all((entry / name).is_file() for name in SNAPSHOT_REQUIRED_FILES):
        return None
    if not any((entry / name).is_file() for name in SNAPSHOT_TOKENIZER_FILES):
        return None
    if not any((entry / name).is_file() for name in SNAPSHOT_WEIGHT_FILES):
        return None
    return entry


def embedder_status() -> dict[str, Any]:
    """embedding 可用性快照（只读、不加载模型、不联网）。

    返回键：available / reason / model / revision / cache_dir（HF_HOME）/
    hub_cache / snapshot / snapshot_revision。reason 必须可行动：缺缓存时给出预置
    命令，加载失败时带根因，缺依赖时给出解释器路径。revision 与 snapshot_revision
    同值才表示「缓存与代码对版」。

    这是批处理降级可见化的单一事实源：run_batch_doc_pipeline 在首次观测到
    聚簇降级时把它写进 stats["embedder"]，再由 run_batch._write_heartbeat
    透传进既有心跳通道 —— 不另造第二套健康账本。
    """
    status: dict[str, Any] = {
        "available": False,
        "reason": "",
        "model": _MODEL_NAME,
        "revision": MODEL_REVISION,
        "cache_dir": "",
        "hub_cache": "",
        "snapshot": "",
        "snapshot_revision": "",
    }
    try:
        hf_home, hub_cache = hf_cache_dirs()
    except Exception as exc:  # 落点解析失败本身也要可见（不抛给批管线）
        status["reason"] = f"embedding 缓存落点解析失败: {type(exc).__name__}: {exc}"
        return status
    snapshot = cached_snapshot(hub_cache)
    status["cache_dir"] = str(hf_home)
    status["hub_cache"] = str(hub_cache)
    status["snapshot"] = str(snapshot) if snapshot is not None else ""
    status["snapshot_revision"] = snapshot.name if snapshot is not None else ""
    if _MODEL is not None:
        status["available"] = True
        status["reason"] = "模型已加载（本进程可用）"
        return status
    if _MODEL_FAILED:
        detail = _MODEL_LAST_ERROR or "未知错误"
        status["reason"] = (
            f"模型加载失败（本进程已负缓存，不再重试）: {detail}；"
            "修复后运行 python scripts/install_embed_model.py --force --verify，并重启批进程"
        )
        return status
    if snapshot is None:
        model_dir = hub_cache / MODEL_DIR_NAME
        if model_dir.is_dir():
            status["reason"] = (
                f"模型缓存不完整（缺权重/分词器/配置）: {hub_cache}；"
                "运行 python scripts/install_embed_model.py --force --verify 重下"
            )
        else:
            status["reason"] = (
                f"模型缓存缺失: {hf_cache_diagnosis()}；"
                f"运行 python scripts/install_embed_model.py --verify 预置（目标 {hf_home}）"
            )
        return status
    try:
        installed = importlib.util.find_spec("sentence_transformers") is not None
    except (ImportError, ValueError):
        installed = False
    if not installed:
        status["reason"] = (
            f"未安装 sentence-transformers（当前解释器 {sys.executable}）；"
            "批内请用安装态解释器运行，开发环境 pip install sentence-transformers"
        )
        return status
    status["available"] = True
    status["reason"] = f"模型缓存完整，可离线加载: {snapshot}"
    return status


def embed(text: str) -> list[float] | None:
    """MiniLM 384 向量; 模型缺失/加载失败返回 None (降级跳过)."""
    global _MODEL_FAILED, _MODEL_LAST_ERROR
    if _MODEL_FAILED:  # B3 负缓存: 失败后不再重试
        return None
    try:
        return _get_model().encode(text[:1000]).tolist()  # ndarray → list[float]
    except Exception as e:  # 模型缺失是环境常态, 不视为故障
        _MODEL_FAILED = True
        _MODEL_LAST_ERROR = f"{type(e).__name__}: {e}"
        # 降级不再静默: 日志给出根因与预置命令; 可用性快照同时经 stats→心跳可见
        # (2026-11-20: state 缺 hf-cache 时 19 万文档 0 聚簇且无任何告警)。
        logger.warning(
            "embedding 不可用, 语义聚簇降级跳过 (批内 clustered 将恒 0): %s；%s；"
            "预置命令: python scripts/install_embed_model.py --verify",
            e,
            hf_cache_diagnosis(),
        )
        return None


def assign_cluster(st: Any, doc_id: str, text: str) -> str | None:
    """文档 → 最近簇 (cos ≥ 0.85 归入, 否则开新簇). 返回 cluster_id 或 None.

    st 为 IntelStore (注入避免环依赖); 幂等: 同 doc_id 已分簇直接返回.
    """
    existing = st.cluster_of(doc_id)
    if existing:
        return existing
    vec = embed(text)
    if vec is None:
        return None
    hit = st.find_nearest_cluster(vec)
    if hit is not None:
        cid, sim = hit
        if sim >= _SIM_THRESHOLD:
            st.add_doc_to_cluster(cid, doc_id, vec)
            return cid
    cid = _new_cluster_id(text, doc_id)
    try:
        st.create_cluster(cid, doc_id, vec)
    except Exception as e:
        # 同文哈希撞 PRIMARY KEY（或盐后仍撞）：并入已有簇，避免文档永久失聚。
        logger.warning("create_cluster 撞键, 并入已有簇 %s: %s", cid, e)
        st.add_doc_to_cluster(cid, doc_id, vec)
    return cid


def _new_cluster_id(text: str, doc_id: str = "") -> str:
    """簇 ID：文本 + doc_id 盐。纯文本哈希会在跨源同文 + 质心漂移时撞主键。"""
    payload = f"{doc_id}\0{text}".encode()
    return "c-" + hashlib.sha256(payload).hexdigest()[:16]


__all__ = [
    "MODEL_DIR_NAME",
    "MODEL_REPO_ID",
    "MODEL_REVISION",
    "SNAPSHOT_REQUIRED_FILES",
    "SNAPSHOT_TOKENIZER_FILES",
    "SNAPSHOT_WEIGHT_FILES",
    "assign_cluster",
    "cached_snapshot",
    "embed",
    "embedder_status",
    "hf_cache_dirs",
    "hf_cache_diagnosis",
]
