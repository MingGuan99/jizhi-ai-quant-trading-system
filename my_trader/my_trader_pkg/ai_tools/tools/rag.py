"""RAG 检索 AI 工具 (DSH 迁移新增, 2026-08-17).

工具清单
========
1. ``rag_search`` —— 向量检索知识库 chunk (研报/公告/新闻), 返回带引用标签的文档切片;
   **另透传受控来源字段** (``source.source_url`` / ``title`` / ``publish_date``,
   见下文「来源透传」); 可选 ``enrich_kg`` 走 KG 邻居增强检索.

背景
====
自研 agent 全家 (explainer 等) 是 RAG 的唯一消费路径; DSH 迁移删除该路径后,
知识库资产经本模块只读工具供给 dsh 研究侧循环 (经 mcp_server 暴露).

红线 (R1)
=========
- 仅调用 ``knowledge.rag_retriever`` 只读入口, 不进 HFT 域, 不写知识库.
- 空库 / 未 ingest 时返回空结果 + success=true (fail-soft 只读语义),
  与 ``knowledge`` 生产空库 fail-closed 的启动门卫分工: 后者管 AI Service 启动,
  本工具管单次查询的优雅降级.
"""

from __future__ import annotations

import calendar
import contextlib
import datetime as _dt
import logging
import re
import threading
import time
from collections.abc import Mapping
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.rag")


def _default_qdrant_path() -> str:
    """默认 Qdrant 本地库路径: 显式键 > 权威派生 > fail-loud > 仓库锚点。

    2026-08-18 新增: DSH 研究侧 rag_search 首次检索时若未配置
    ``MT_QDRANT_PATH`` 等 env, 会静默保持内存空库 —— 即便知识库已 ingest
    过。参照 ``knowledge.dedup.default_dedup_path`` 的仓库锚点惯例
    (``Path(__file__).resolve().parents[3]`` = ``my_trader/``), 缺省探测本地
    嵌入库, 让 rag_search 开箱即用; 显式 env 仍优先。

    2026-10-15 (Windows 侧接线, 落点收敛): 解析整体委托唯一权威
    ``knowledge.state_paths.resolve_qdrant_path`` ——

    1. 显式 ``MT_QDRANT_PATH`` 直接返回；
    2. ``MT_INTEL_DATA_DIR`` + ``MT_WEB_LOG_DIR`` 同时在场 ⇒
       ``<intel_data_dir>/knowledge_rag/qdrant``（runtime 注入形态）；
    3. 二者皆缺且本机存在**活动 runtime 安装** ⇒ ``RuntimeError``（fail-loud）：
       旧实现回落到代码根 ``<install>/data/qdrant``，而发行树里该目录**不存在**
       ⇒ 恒返回空串 ⇒ 内存空库 + ``success=true``（2026-10-15 调查确认的
       「rag_search 恒空」形态）；活动 runtime 机器上必须报错而不是静默空结果；
    4. 普通开发机 ⇒ 仓库锚点目录存在则返回其绝对路径，否则空串（fail-soft 不变）。
    """
    from pathlib import Path

    from my_trader_pkg.knowledge.state_paths import resolve_qdrant_path

    # 模块位置派生: ``__file__`` 恒由导入机器注入串, ``parents[3]`` 即 my_trader/。
    # 原 ``except (OSError, IndexError): return ""`` 属 fail-open 兜底 ——
    # 万一真的取不到锚点, 静默空串会被上层当成「未配置」而退回内存空库
    # (与 docstring 第 3 条 fail-loud 口径相反), 故改为**不捕获**: 异常上抛给
    # ``resolve_qdrant_path`` 的调用方, 不再把「拿不到代码根」伪装成「无本地库」。
    return resolve_qdrant_path(Path(__file__).resolve().parents[3])  # = my_trader/


# ──────────────────────────────────────────────────────────────────────────────
# 默认 retriever 注入生命周期 (2026-10-15: 首败可有界恢复)
# ──────────────────────────────────────────────────────────────────────────────
#
# 缺口: 原实现无论注入成功 / 失败 / 跳过, 末尾都无条件置
# ``_MT_RAG_TOOL_INJECTED=1`` —— 已配置后端首次构造抛异常时, 该标记把「失败」
# 记成「已完成」: 后端随后恢复可用, 同进程后续查询仍走内存空库并返回
# success=true/count=0, 必须人工清标记或重启才能恢复命中。
#
# 现语义 (互斥五态, 经 :func:`rag_inject_diagnostics` 可观测):
#   ``unconfigured`` 未配置持久后端 ⇒ 保持内存空库, 终态 (fail-soft 空结果)
#   ``memory``       显式选择内存后端 ⇒ 同上, 终态
#   ``injected``     已成功注入       ⇒ 终态, 后续查询复用同一实例
#   ``external``     默认单例已由外部装配点注入 ⇒ 尊重外部不覆盖, 终态
#   ``failed``       已配置后端构造失败 ⇒ **非终态**: 有界指数退避后由后续查询重试
#
# 边界: 只改本模块的注入生命周期 —— 检索结果字段 (来源透传批次)、嵌入空间与集合
# 身份判定 (嵌入空间批次 #7790)、切片更新协议 (重索引批次 #7786) 均不重做。
# 后端构造一律走 ``knowledge.cli.build_vector_store`` 唯一入口, 且照 #7790 契约带上
# ``embedding_space``: 重试只重跑同一调用, 不复刻兼容性检查、不换后端绕行, 故
# 嵌入空间的拒绝条件 (``EmbeddingSpaceUnavailable`` 等) 不会被重试绕过。
_RAG_INJECTED_ENV = "_MT_RAG_TOOL_INJECTED"  # 终态标记 (兼容既有测试与装配点)

#: 退避预算 (可注入: 测试替换本名字即可验证退避边界, 无须真实等待)
RAG_INJECT_RETRY_BASE_SEC = 5.0
RAG_INJECT_RETRY_MAX_SEC = 300.0

#: 退避计时基准 (可注入时钟; 同款缝合惯例见 ``common/clock.py`` 的模块级可替换名)
RAG_INJECT_CLOCK: Any = time.monotonic

_inject_lock = threading.Lock()
_inject_state = "pending"
_inject_backend = ""
_inject_failures = 0
_inject_last_error = ""
_inject_next_retry_monotonic = 0.0
_self_injected_retriever: Any = None


def _rag_production_mode() -> bool:
    """生产环境的 RAG 必须绑定持久后端并可重启复读。"""
    from my_trader_pkg.knowledge.cli import _rag_production_mode as _is_production

    return _is_production()


def _retry_delay_sec(failures: int) -> float:
    """第 ``failures`` 次失败后的退避秒数: 指数增长 + 上限封顶 (有界, 不无界重建)."""
    exponent = max(1, failures) - 1
    return min(RAG_INJECT_RETRY_BASE_SEC * (2.0**exponent), RAG_INJECT_RETRY_MAX_SEC)


def _default_retriever_is_external() -> bool:
    """默认单例是否由**外部装配点**注入 (是则不得覆盖)。

    复用 ``rag_retriever`` 的来源契约: ``lazy`` 是它自己懒构造的空库兜底, 不算
    有效外部注入, 可被本模块替换; ``external`` 才是外部显式注入, 必须尊重。
    契约缺失 (更早版本) 时返回 False —— 退回「照常注入」的既有行为, 不臆断。

    导入面: ``knowledge.rag_retriever`` 是本模块检索路径的**硬依赖**, 导入失败
    必然使注入不可用; 原 ``except ImportError: return False`` 把导入失败折叠成
    「非外部注入」继续走注入, 掩盖了真实的不可用状态, 故改为**不捕获**(导入
    异常原样上抛), 与 ``_default_qdrant_path`` 同款 fail-loud 口径。
    """
    from my_trader_pkg.knowledge import rag_retriever as rag_retriever_mod

    origin_fn = getattr(rag_retriever_mod, "default_retriever_origin", None)
    if callable(origin_fn):
        return origin_fn() == "external"
    return False


def _close_quietly(obj: Any) -> None:
    """关闭失败构造残留的资源 (无 ``close`` 能力的对象 no-op, 关闭失败不上抛).

    关闭失败不得改变注入结论, 故按 ``contextlib.suppress`` 显式表达「有意吞掉」
    (原 ``except Exception:`` 内只记 debug 日志 —— 该处理器在静态棘轮
    ``code_debt_fail_open_returns`` 里按 fail-open 计债, 且当时靠覆盖率排除注释
    掩盖未覆盖行; 改 suppress 后语义逐字不变, 只是不再靠异常处理器承载
    「有意吞掉」这一声明)。
    """
    closer = getattr(obj, "close", None)
    if not callable(closer):
        return
    with contextlib.suppress(Exception):
        closer()


def _mark_inject_terminal(state: str) -> None:
    """记录终态并置幂等标记: 后续查询直接复用, 不再重建."""
    global _inject_state
    import os

    _inject_state = state
    os.environ[_RAG_INJECTED_ENV] = "1"


def _injection_fault_fields() -> dict[str, Any]:
    """已配置后端注入失败时的诊断事实 (供工具结果与外部观测读取)。

    ``failed`` / ``blocked`` 态返回内容 —— memory / 未配置 / 真实空库仍守
    开发与离线诊断的 fail-soft 契约, 不把合法空结果改写成错误。
    """
    if _inject_state not in {"failed", "blocked"}:
        return {}
    status = "init_failed" if _inject_state == "failed" else "blocked"
    return {
        "rag_backend_status": status,
        "rag_backend": _inject_backend,
        "rag_backend_error": _inject_last_error,
    }


def rag_inject_diagnostics() -> dict[str, Any]:
    """注入生命周期诊断快照 (只读; 排障与观测用)。"""
    return {
        "state": _inject_state,
        "backend": _inject_backend,
        "failure_count": _inject_failures,
        "last_error": _inject_last_error,
        "retry_in_sec": max(0.0, _inject_next_retry_monotonic - RAG_INJECT_CLOCK()),
        "injected": _self_injected_retriever is not None,
    }


def reset_rag_inject_state() -> None:
    """清空注入生命周期状态 (测试 / 重新装配用): 与 ``reset_default_retriever`` 配对。"""
    global _inject_state, _inject_backend, _inject_failures, _inject_last_error
    global _inject_next_retry_monotonic, _self_injected_retriever
    import os

    with _inject_lock:
        _inject_state = "pending"
        _inject_backend = ""
        _inject_failures = 0
        _inject_last_error = ""
        _inject_next_retry_monotonic = 0.0
        _self_injected_retriever = None
        os.environ.pop(_RAG_INJECTED_ENV, None)


def _inject_configured_backend(backend: str) -> None:
    """构造并注入已配置的持久后端; 失败只记退避与诊断事实, **不记终态**.

    返回后由调用方按 :func:`rag_inject_diagnostics` 的 ``state`` 决定是否置
    幂等标记 —— 失败态必须保持可重试。
    """
    global _inject_state, _inject_backend, _inject_failures, _inject_last_error
    global _inject_next_retry_monotonic, _self_injected_retriever

    import os

    with _inject_lock:
        # 双检: 并发线程可能已在本线程等锁期间完成注入 / 跳过
        if os.environ.get(_RAG_INJECTED_ENV, ""):
            return
        if _default_retriever_is_external():
            _mark_inject_terminal("external")
            return
        if _inject_failures and RAG_INJECT_CLOCK() < _inject_next_retry_monotonic:
            return  # 退避窗口内: 本查询不重建 (有界, 不形成重试风暴)
        _inject_backend = backend
        try:
            from my_trader_pkg.knowledge.cli import build_vector_store
            from my_trader_pkg.knowledge.embedder import build_default_embedder
            from my_trader_pkg.knowledge.rag_retriever import RAGRetriever, set_default_retriever
            from my_trader_pkg.knowledge.vector_store import resolve_embedding_space

            embedder = build_default_embedder()
            # 2026-10-15 (#7790 契约): 把实际生效的嵌入空间身份绑定到 store ——
            # 「查询向量空间 ≠ 索引向量空间」必须在检索前拒绝, 而不是拿跨空间
            # cosine 分数当检索结果。重试路径同样经此入口, 故其拒绝不被绕过。
            store: Any = None
            try:
                store = build_vector_store(
                    backend,
                    dim=getattr(embedder, "dim", None),
                    strict=(backend == "qdrant"),
                    embedding_space=resolve_embedding_space(embedder),
                )
                retriever = RAGRetriever(embedder=embedder, vector_store=store)
            except BaseException:
                # 失败构造不留半开资源 (store 的进程级文件锁由 close 释放)
                _close_quietly(embedder)
                _close_quietly(store)
                raise
        except Exception as exc:
            _inject_failures += 1
            _inject_last_error = f"{type(exc).__name__}: {exc}"
            delay = _retry_delay_sec(_inject_failures)
            _inject_next_retry_monotonic = RAG_INJECT_CLOCK() + delay
            _inject_state = "failed"
            logger.warning(
                "rag_search: RAG 后端注入失败 (第 %d 次, backend=%s), %.1fs 后重试: %s",
                _inject_failures,
                backend,
                delay,
                exc,
                exc_info=True,
            )
            return
        set_default_retriever(retriever)
        _self_injected_retriever = retriever
        _inject_failures = 0
        _inject_last_error = ""
        logger.info("rag_search: RAG 默认单例已注入 backend=%s", backend)
        _mark_inject_terminal("injected")


def _lazy_inject_default_retriever() -> None:
    """首次检索前把生产向量库注入 RAG 默认单例 (DSH 迁移自 run_ai_service 收敛).

    ``MT_RAG_BACKEND=qdrant`` / 配置了 ``MT_QDRANT_URL``/``MT_QDRANT_HOST``/
    ``MT_QDRANT_PATH`` 时注入真后端; 未配置时探测默认本地库
    (``<my_trader>/data/qdrant``, 见 :func:`_default_qdrant_path`); 均不可用
    则保持内存空库 (检索为空).

    幂等与恢复 (2026-10-15)
    ----------------------
    未配置 / 显式 memory / 注入成功 / 外部已注入 ⇒ 记**终态**并置
    ``_MT_RAG_TOOL_INJECTED``, 后续查询复用同一实例; 已配置后端**构造失败**不再
    被记成完成 —— 只记失败与有界指数退避 (``RAG_INJECT_RETRY_BASE_SEC`` 起、
    ``RAG_INJECT_RETRY_MAX_SEC`` 封顶), 退避窗外的后续查询重试同一后端构造:
    后端恢复后同进程无需清标记 / 重启即可恢复命中, 持续故障也不会每次查询都
    重建。并发由 ``_inject_lock`` 串行化, 同一时刻至多一次构造, 不重复争抢本地
    库文件锁; 失败构造已建资源经 :func:`_close_quietly` 关闭。
    """
    global _inject_backend, _inject_last_error

    import os

    if os.environ.get("_MT_RAG_TOOL_INJECTED", ""):
        return
    backend = os.environ.get("MT_RAG_BACKEND", "").strip().lower()
    if not backend:
        if _rag_production_mode():
            _inject_backend = "qdrant"
            _inject_last_error = (
                "生产环境必须显式设置 MT_RAG_BACKEND=qdrant；"
                "未配置持久后端，拒绝以内存空库伪装为知识库"
            )
            _mark_inject_terminal("blocked")
            return
        default_path = _default_qdrant_path()
        url = os.environ.get("MT_QDRANT_URL", "").strip()
        host = os.environ.get("MT_QDRANT_HOST", "").strip()
        path = os.environ.get("MT_QDRANT_PATH", "").strip()
        has_qdrant = bool(url or host or path or default_path)
        if not has_qdrant:
            _mark_inject_terminal("unconfigured")
            return
        backend = "qdrant"
        # 2026-08-18 修复: build_vector_store 只从 os.environ 读 MT_QDRANT_PATH,
        # 默认探测结果必须回写 env, 否则 store 构造时 path=None 走 http 服务器
        # 模式 (127.0.0.1:6333) 超时, 检索落空. setdefault 保证显式 env 优先.
        # 24h 审计 F4 (2026-08-19) 守卫: QdrantConfig 中 path 与 url/host 互斥且
        # path 优先 —— 服务器部署 (仅设 MT_QDRANT_URL/HOST) 时若回写默认本地
        # path, 会把检索静默倒置为本地陈旧库 (还叠加本地模式进程级文件锁),
        # 故仅「未显式配置服务器端点」时才回写本地默认路径。
        if not (url or host or path):
            os.environ["MT_QDRANT_PATH"] = default_path
    if backend == "memory":
        if _rag_production_mode():
            _inject_backend = backend
            _inject_last_error = "生产环境禁止使用 memory RAG 后端"
            _mark_inject_terminal("blocked")
            return
        _mark_inject_terminal("memory")
        return
    # 幂等标记只由 _mark_inject_terminal 在**终态**路径写入 (成功注入 / 明确跳过);
    # 构造失败保持无标记, 使退避窗外的后续查询能重试 —— 这是 2026-10-15 修复要点。
    _inject_configured_backend(backend)


# ──────────────────────────────────────────────────────────────────────────────
# 来源透传 (2026-10-15): 普通 / KG 增强检索结果的受控来源字段
# ──────────────────────────────────────────────────────────────────────────────
#
# 缺口: 采集侧把「真实详情页地址」与「内部 canonical 身份」分存两键, 并随
# ``Document.to_metadata`` 落进 chunk metadata:
#   - ``source_url`` = 巨潮 / 东财**详情页**地址 (人工核验入口);
#   - ``url`` = ``akshare://announcement/<内容指纹>`` 去重键 (内部身份, 不可浏览)。
# 但工具此前只回 document_id / chunk_index / content / score / citation ——
# 已入库的来源字段**没有出口**, 研究者拿到引用标签无法回到原文核验。
#
# 本节只补出口: 不动采集、去重 ID、canonical URI、索引更新、嵌入与检索行为。
#
# 红线:
# - 只按白名单读 metadata, **不**把 metadata 原样塞进普通结果
#   (防内部信息与本地文件路径外泄);
# - 不猜造地址或日期: 取不到合法 http(s) 原文时字段留 ``None``, 用 ``status``
#   说明不可用原因; 不补协议、不拼域名、不拿当前时间兜底;
# - 不发网络请求、不读本地原文; ``status`` 只描述**字段可用性**,
#   不代表该地址已探活 (本工具不承担网络核验职责)。

#: 可浏览原文仅允许的协议 (``file:`` / ``javascript:`` / ``data:`` 等一律拒收)
_EXTERNAL_URL_SCHEMES = frozenset({"http", "https"})

#: 内部 canonical URI 协议 —— 属内部身份, 不得伪装成可浏览原文链接。
#: 目前 RAG 面唯一实际产出者是公告 canonical (``knowledge/ingestion/fetchers/
#: cninfo.py::announcement_canonical_url``)。其它内部身份 URI (如 intel 域的
#: ``jgdy_detail://``) 只落 intel 库、不进 RAG metadata; 万一出现, 会归
#: ``unsupported_scheme`` —— 同样**不会**被当成可浏览链接返回, 只是原因文案不同。
_INTERNAL_URI_SCHEMES = frozenset({"akshare"})

#: ``source.status`` 受控词表 (消费者可稳定分支; 仅取下列值)
SOURCE_STATUS_EXTERNAL = "external"
"""有可浏览的 http(s) 原文地址。"""

SOURCE_STATUS_MISSING = "missing"
"""无任何来源字段 (或字段为空)。"""

SOURCE_STATUS_INVALID = "invalid"
"""来源字段存在但类型 / 内容非法 (非字符串、超长、内嵌空白、缺 host、本地路径)。"""

SOURCE_STATUS_INTERNAL_URI = "internal_uri"
"""只有内部 canonical URI —— 内部身份可用, 但不是可浏览原文链接。"""

SOURCE_STATUS_UNSUPPORTED_SCHEME = "unsupported_scheme"
"""地址协议不在 http(s) 之内 (如 ``ftp:`` / ``file:``)。"""

SOURCE_STATUS_NOT_APPLICABLE = "not_applicable"
"""非文档切片 (纯 KG 实体片段): 网页出处不适用, 不强造来源。"""

_MAX_URL_CHARS = 2048
_MAX_TITLE_CHARS = 300

#: 发布日期文本形状白名单 —— 采集侧 ``date.isoformat()`` 的唯一口径。
#: 先按形状判定再校验日历: ``fromisoformat`` 在 3.11+ 还接受 ``20260817`` /
#: ``2026-W33-1`` 等变体, 那些形态一律不收 (不猜格式)。
_PUBLISH_DATE_TEXT_RE = re.compile(r"(\d{4})-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])")


def _looks_like_local_path(text: str) -> bool:
    """UNC / POSIX 绝对路径 / Windows 盘符路径 —— 可能泄本地文件位置, 不当原文地址。"""
    if text.startswith("/") or text.startswith("\\\\"):
        return True
    return len(text) >= 3 and text[0].isalpha() and text[1] == ":" and text[2] in "\\/"


def _external_url_ok(url: str) -> bool:
    """``http(s)`` 地址是否可浏览: 必须有非空 host, 且不得携带凭证。

    纯**语法判定** (不调用会抛异常的解析器, 也就没有「解析炸了折成空值」这条路):
    从 ``scheme://authority`` 里切出 authority, 去掉 query / fragment, 再判
    host 非空且无 ``user:pass@`` 凭证。拒收 ``https:foo`` / ``https:///x`` /
    ``https://?a=1`` / ``https://#f`` / ``https://:8080/x`` / ``https://user:pass@h/x``;
    IPv6 字面量要求括号闭合且括号内非空。
    """
    rest = url.split(":", 1)[1]
    if not rest.startswith("//"):
        return False
    authority = rest[2:].split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    if not authority or "@" in authority:
        return False
    if authority.startswith("["):
        closing = authority.find("]")
        if closing <= 1:
            return False
        return bool(authority[1:closing])
    return bool(authority.split(":", 1)[0])


def _normalize_url_candidate(raw: Any) -> tuple[str | None, str]:
    """归一单个 URL 候选字段 → ``(可浏览地址 | None, status)``。

    只接受类型合法、长度合理、无内嵌空白 / 控制字符 (含 DEL)、非本地路径、且
    形如可浏览 ``http(s)`` 的地址; 其余按原因归类。**不做任何猜测性修补** ——
    唯一的归一动作是 ``strip()`` 去掉首尾空白, 不补协议、不拼域名。
    """
    if raw is None:
        return None, SOURCE_STATUS_MISSING
    if not isinstance(raw, str):
        return None, SOURCE_STATUS_INVALID
    text = raw.strip()
    if not text:
        return None, SOURCE_STATUS_MISSING
    if len(text) > _MAX_URL_CHARS:
        return None, SOURCE_STATUS_INVALID
    if any(ch.isspace() or not ch.isprintable() for ch in text):
        return None, SOURCE_STATUS_INVALID
    if _looks_like_local_path(text):
        return None, SOURCE_STATUS_INVALID
    scheme, sep, _rest = text.partition(":")
    if not sep:
        return None, SOURCE_STATUS_INVALID
    scheme = scheme.lower()
    if scheme in _EXTERNAL_URL_SCHEMES:
        if _external_url_ok(text):
            return text, SOURCE_STATUS_EXTERNAL
        return None, SOURCE_STATUS_INVALID
    if scheme in _INTERNAL_URI_SCHEMES:
        return None, SOURCE_STATUS_INTERNAL_URI
    return None, SOURCE_STATUS_UNSUPPORTED_SCHEME


def _pick_external_url(meta: Mapping[str, Any]) -> tuple[str | None, str]:
    """按固定优先级取可浏览原文地址。

    候选顺序 ``source_url`` → ``url``: 前者是各 fetcher 保留的**真实详情页**,
    后者在公告双通道下是内部 canonical URI。取第一个可用者; 全不可用时, 报
    第一个**具体**原因 (``missing`` 最弱, 让位于 invalid / internal_uri /
    unsupported_scheme), 一个候选都没有才报 ``missing``。
    """
    fallback = SOURCE_STATUS_MISSING
    for key in ("source_url", "url"):
        if key not in meta:
            continue
        url, reason = _normalize_url_candidate(meta.get(key))
        if url is not None:
            return url, SOURCE_STATUS_EXTERNAL
        if reason != SOURCE_STATUS_MISSING and fallback == SOURCE_STATUS_MISSING:
            fallback = reason
    return None, fallback


def _clean_title(raw: Any) -> str | None:
    """标题白名单归一: 非空字符串 → 空白折叠成单行 + 上限 ``_MAX_TITLE_CHARS``; 其余 ``None``。

    单行化同时挡住「用换行伪造引用结构」的注入面; 超长标题按上限截断
    (metadata 由采集侧写入, 不设上限会把响应体撑爆), 截断事实写入 schema 描述。
    """
    if not isinstance(raw, str):
        return None
    text = " ".join(raw.split())
    if not text:
        return None
    return text[:_MAX_TITLE_CHARS]


def _clean_publish_date(raw: Any) -> str | None:
    """发布日期归一成 ISO ``YYYY-MM-DD``; 形态/日历不合法时一律 ``None``。

    只认**采集侧唯一口径** ``Document.to_metadata()`` 的 ``date.isoformat()``
    (``YYYY-MM-DD``) 以及等价的 ``date`` / ``datetime`` 对象 —— 都无歧义。
    其它形态 (``2026/08/17`` / ``20260817`` / ``2026-W33-1`` / 带时刻的串 /
    自然语言) 一律 ``None``: **不猜格式、不本地化、不取当前时间兜底**。

    实现上**先形状白名单、再用 ``calendar`` 校验日历** (月长/闰年), 全程不依赖
    「解析异常 → 空值」这条会把真实失败折叠掉的路径: ``2026-02-30`` 这类
    形状合法但日历非法的输入在**进入**判定前就被拒掉。
    """
    if isinstance(raw, _dt.datetime):
        return raw.date().isoformat()
    if isinstance(raw, _dt.date):
        return raw.isoformat()
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    matched = _PUBLISH_DATE_TEXT_RE.fullmatch(text)
    if matched is None:
        return None
    year, month, day = (int(part) for part in matched.groups())
    if year < 1 or day > calendar.monthrange(year, month)[1]:
        return None
    return text


def _source_info(metadata: Any) -> dict[str, Any]:
    """白名单提取来源信息 —— 普通 / KG 增强两条路径共用的唯一契约。

    字段名沿用采集侧既有契约: ``source_url`` (fetcher 的 extra 键)、``title`` /
    ``publish_date`` (``Document`` 契约字段)。不可用的字段一律 ``None``,
    由 ``status`` 表达原因 (见 ``SOURCE_STATUS_*``)。
    """
    meta: Mapping[str, Any] = metadata if isinstance(metadata, Mapping) else {}
    url, status = _pick_external_url(meta)
    return {
        "source_url": url,
        "title": _clean_title(meta.get("title")),
        "publish_date": _clean_publish_date(meta.get("publish_date")),
        "status": status,
    }


def _source_not_applicable() -> dict[str, Any]:
    """非文档切片的来源槽位: 网页出处不适用, 不强造来源。"""
    return {
        "source_url": None,
        "title": None,
        "publish_date": None,
        "status": SOURCE_STATUS_NOT_APPLICABLE,
    }


def _non_document_hit_source(chunk: Mapping[str, Any]) -> dict[str, Any]:
    """没有文档身份的 chunk 的来源槽位 —— 只按 metadata **实况**判定。

    - 纯 KG 实体片段 (metadata 只有 entity_id / source=kg / entity_source) ⇒
      无来源字段 ⇒ ``not_applicable``: 网页出处本就不适用, 不强造;
    - metadata **确有**来源字段却缺 ``document_id`` (例如经 ``VectorStore.upsert``
      直写的向量记录, 或存储记录被外部改写) ⇒ 如实透传该来源, 不因缺文档身份
      丢掉已入库的原文地址 —— 这正是「普通/KG 两路来源语义一致」要求的面。
    """
    envelope = _source_info(chunk.get("metadata"))
    if envelope["status"] == SOURCE_STATUS_MISSING:
        return _source_not_applicable()
    return envelope


def _document_hit_payload(
    document_id: str,
    chunk_index: int,
    content: str,
    score: float | None,
    metadata: Mapping[str, Any],
    *,
    citation: str,
) -> dict[str, Any]:
    """文档命中载荷 —— 普通 / KG 增强两条路径共用的唯一构造点。

    ``citation`` 由调用方取自 ``RetrievedDoc.citation_tag()`` (引用格式权威唯一,
    不在此复写); ``score`` 为 ``None`` 时如实输出 ``None`` (KG chunk 允许缺分)。
    普通路径的 document_id / chunk_index / content / score / citation 取值与改动前
    逐字等价; KG 路径由 :func:`_kg_vector_hit_payload` 喂入等价的取值表达式。
    """
    return {
        "document_id": document_id,
        "chunk_index": chunk_index,
        "content": content,
        "score": round(float(score), 4) if score is not None else None,
        "citation": citation,
        "source": _source_info(metadata),
    }


def _citing_retrieved_doc(document_id: str, chunk_index: int, metadata: Mapping[str, Any]) -> Any:
    """仅为借 ``RetrievedDoc.citation_tag()`` 的引用格式而造的轻量实例。

    KG 增强路径交回的是 raw dict (没有 RetrievedDoc 实例); 直接在此复写一次
    ``[id#idx | source=..]`` 格式即「同语义双实现」, 故复用同一实现。
    ``citation_tag`` 只读 document_id / chunk_index / metadata, 其余字段仅占位。
    """
    from my_trader_pkg.knowledge.rag_retriever import RetrievedDoc

    return RetrievedDoc(
        chunk_id=f"{document_id}#{chunk_index}",
        document_id=document_id,
        chunk_index=chunk_index,
        content="",
        score=0.0,
        metadata=dict(metadata),
    )


def _kg_vector_hit_payload(chunk: Mapping[str, Any]) -> dict[str, Any] | None:
    """KG 增强路径里**向量文档命中** dict chunk → 与普通路径同形的结果。

    判定依据 = metadata 里有非空 ``document_id`` (``enrich_query`` 的向量命中
    由 ``_to_retrieved_doc`` 补齐该键; 纯 KG 实体片段的 metadata 只有
    entity_id / source=kg / entity_source)。判不出来即返回 ``None``, 交由
    :func:`_non_document_hit_source` 按 metadata 实况定来源 ——
    宁可退回「非文档切片」也不猜造文档身份。

    ``content`` / ``score`` 的取值口径 (改动前 dict 分支是 ``doc.get(...)`` +
    ``float()``): ``content`` 原样取 ``text``/``content``; ``score`` 只收真实数值
    (``int``/``float``, 排除 ``bool``) 并按 ``round(..., 4)`` 输出, 其余形态给
    ``None``。与改动前的差别仅在**改动前会上抛或强转**的形态: ``enrich_query``
    的向量命中恒写 ``content: str`` + ``score: float``, 故正常路径逐字等价。
    """
    meta = chunk.get("metadata")
    if not isinstance(meta, Mapping):
        return None
    document_id = meta.get("document_id")
    if not isinstance(document_id, str) or not document_id:
        return None
    # 切片序号只收真实 int (``_index_chunks`` 恒写 ``c.index``); 其它形态不猜、不强转
    raw_chunk_index = meta.get("chunk_index", 0)
    if isinstance(raw_chunk_index, bool) or not isinstance(raw_chunk_index, int):
        return None
    chunk_index = raw_chunk_index
    raw_score = chunk.get("score")
    score = (
        round(float(raw_score), 4)
        if isinstance(raw_score, (int, float)) and not isinstance(raw_score, bool)
        else None
    )
    raw_content = chunk.get("text", chunk.get("content", ""))
    return _document_hit_payload(
        document_id,
        chunk_index,
        raw_content,
        score,
        meta,
        citation=_citing_retrieved_doc(document_id, chunk_index, meta).citation_tag(),
    )


async def _rag_search_impl(
    query: str,
    *,
    top_k: int = 5,
    min_score: float | None = None,
    enrich_kg: bool = False,
) -> dict[str, Any]:
    if not query or not query.strip():
        return _err("query 必填 (例: '贵州茅台 2026 中报 业绩')")
    top_k = max(1, min(int(top_k or 5), 20))

    try:
        from my_trader_pkg.knowledge.rag_retriever import RetrievedDoc, enrich_query, search
    except ImportError as exc:
        logger.warning("knowledge.rag_retriever 不可导入: %s", exc)
        return _err("rag_unavailable", reason=f"knowledge 模块不可导入: {exc}")

    _lazy_inject_default_retriever()

    # 生产 profile 未完成持久后端绑定、或 Qdrant 初始化失败时，拒绝把
    # ``[]`` 当成“知识库为空”的成功结果。开发/离线诊断继续保留原有
    # memory/未配置 fail-soft 语义。
    if _rag_production_mode() and _inject_state not in {"injected", "external"}:
        blocked = _injection_fault_fields()
        return _err(
            "rag_blocked",
            reason=blocked.get("rag_backend_error", "生产 RAG 后端未就绪"),
            **blocked,
        )

    try:
        if enrich_kg:
            raw = enrich_query(query, top_k=top_k, min_score=min_score)
            # enrich_query 返回 {"chunks": [...], "expanded_query": str, ...}
            docs = list(raw.get("chunks", []))
        else:
            docs = list(search(query, top_k=top_k, min_score=min_score))
    except Exception as exc:
        logger.warning("rag 检索异常: %s", exc)
        return _err("rag_error", reason=str(exc))

    results: list[dict[str, Any]] = []
    for doc in docs:
        if isinstance(doc, RetrievedDoc):
            results.append(
                _document_hit_payload(
                    doc.document_id,
                    doc.chunk_index,
                    doc.content,
                    float(doc.score),
                    doc.metadata,
                    citation=doc.citation_tag(),
                )
            )
        elif isinstance(doc, dict):
            # KG 增强路径的 chunk 形状: {"text", "metadata", "score"}
            hit_payload = _kg_vector_hit_payload(doc)
            if hit_payload is not None:
                # 向量文档命中: 与普通路径同形的 document_id/chunk_index/citation/source,
                # 并保留既有 metadata 键 (向后兼容, 不删既有字段)。
                hit_payload["metadata"] = doc.get("metadata", {})
                results.append(hit_payload)
            else:
                # 非文档切片: 保持既有 content/score/metadata, 来源按 metadata 实况。
                results.append(
                    {
                        "content": doc.get("text", doc.get("content", "")),
                        "score": round(float(doc["score"]), 4)
                        if doc.get("score") is not None
                        else None,
                        "metadata": doc.get("metadata", {}),
                        "source": _non_document_hit_source(doc),
                    }
                )
    payload = _ok(query=query, count=len(results), results=results)
    # 2026-10-15: 已配置后端注入失败时如实带出诊断事实 —— 空结果不得与「真实空库 /
    # 未配置」不可区分; memory / 未配置 / 真实空库仍是干净的成功空结果 (不加字段),
    # success=true 的 fail-soft 契约不变。
    payload.update(_injection_fault_fields())
    return payload


def register_all(dispatcher: Any = None) -> None:
    """注册 rag.* 只读工具 (三进程统一经 ai_tools.bootstrap 装配)."""
    reg = get_tool_registry()

    reg.register(
        ToolSchema(
            name="rag_search",
            description=(
                "向量检索本地知识库 (研报/公告/新闻 chunks), 返回带引用标签的文档切片, "
                "并透传受控来源字段 (source.source_url/title/publish_date) 供回到原文核验. "
                "研究侧多步检索的主力入口; 空库时返回空结果."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "query": p("string", "检索词 (支持中文自然语言)"),
                    "top_k": p("integer", "返回文档数", default=5),
                    "min_score": p("number", "最低相似度阈值 (可选)", default=None),
                    "enrich_kg": p(
                        "boolean",
                        "是否先经 KG 实体邻居增强 query 再检索",
                        default=False,
                    ),
                },
                "required": ["query"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "query": p("string"),
                    "count": p("integer"),
                    "results": p(
                        "array",
                        "文档切片 (document_id/chunk_index/content/score/citation/source)",
                        items=p(
                            "object",
                            properties={
                                "document_id": p(
                                    "string", "文档 ID —— 引用 ID 主键, 与改动前稳定一致"
                                ),
                                "chunk_index": p("integer", "切片序号 —— 引用 ID 另一半"),
                                "content": p("string", "切片正文"),
                                # 可空字段用联合类型 (p() 只表达单类型), 故此处直接给 schema
                                "score": {
                                    "type": ["number", "null"],
                                    "description": "相似度分数; 该片段无分数时为 null",
                                },
                                "citation": p(
                                    "string", "引用标签 [document_id#chunk_index | source=...]"
                                ),
                                "source": p(
                                    "object",
                                    "受控来源信息 (原文核验用); 不可用字段为 null, 原因见 status",
                                    properties={
                                        "source_url": {
                                            "type": ["string", "null"],
                                            "description": (
                                                "可浏览的 http(s) 原文地址 (优先采集侧 "
                                                "source_url, 否则合法 http(s) url); "
                                                "不可用时 null。内部 canonical URI / "
                                                "非 http(s) 协议 / 本地路径一律不返回"
                                            ),
                                        },
                                        "title": {
                                            "type": ["string", "null"],
                                            "description": (
                                                "原文标题 (换行折叠为单行, 上限 300 字符); "
                                                "缺失/非法时 null"
                                            ),
                                        },
                                        "publish_date": {
                                            "type": ["string", "null"],
                                            "description": (
                                                "发布日期 (ISO YYYY-MM-DD); 只接受该口径的"
                                                "文本或 date/datetime 对象, 其它形态/非法"
                                                "日历一律 null"
                                            ),
                                        },
                                        "status": p(
                                            "string",
                                            "可用性: external=有原文地址; missing=无来源字段; "
                                            "invalid=字段非法; internal_uri=仅内部 canonical "
                                            "URI (非可浏览链接); unsupported_scheme=协议非 "
                                            "http(s); not_applicable=非文档切片 (KG 实体片段, "
                                            "网页出处不适用)",
                                            enum=[
                                                SOURCE_STATUS_EXTERNAL,
                                                SOURCE_STATUS_MISSING,
                                                SOURCE_STATUS_INVALID,
                                                SOURCE_STATUS_INTERNAL_URI,
                                                SOURCE_STATUS_UNSUPPORTED_SCHEME,
                                                SOURCE_STATUS_NOT_APPLICABLE,
                                            ],
                                        ),
                                    },
                                    required=[
                                        "source_url",
                                        "title",
                                        "publish_date",
                                        "status",
                                    ],
                                ),
                                "metadata": p(
                                    "object",
                                    "KG 增强路径保留的原始 chunk metadata (向后兼容; "
                                    "普通路径不返回)",
                                ),
                            },
                        ),
                    ),
                },
            },
            category="knowledge",
            latency_class="ai_decision",
            side_effect="read",
            tags=["RAG", "知识库", "检索", "研究"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 80},
        ),
        handler=_rag_search_impl,
    )

    logger.info("RAG AI 工具已注册 (1 个: rag_search)")
