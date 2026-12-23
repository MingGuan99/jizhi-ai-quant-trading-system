"""intel 批编排工具函数（审计工单 L-06，2026-12-19 自 ``run_batch`` 逐字迁出）.

泳道包与根层领域模块原先以函数级延迟导入向 ``run_batch`` 借用这些工具：网络环境准备、
dotenv、批日志落盘、项目派发身份重验与跨日认领、应采条目落库、fetcher 可选形参透传、
市场级文档直插、全市场清单、历史包业务日判定。迁到本中立模块后借用方直接导入这里；
``run_batch`` 保留同名再导出，壳内调用点经壳命名空间取现值，既有
``setattr(run_batch, ...)`` 打桩对壳内路径照旧生效（借用方路径的打桩改落本模块）。

约束：本模块禁止导入 ``run_batch``（含函数体内），由
``tests/test_run_batch_no_borrowed_tools_20261219.py`` 机械钉住；函数体与缺省参数逐字不变。
logger 沿用壳同名记录器（logging 按名单例），日志路由与原先一致。
"""

from __future__ import annotations

import datetime as _dt
import inspect
import logging
import os
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

from my_trader_pkg.common.logging_setup import BeijingFormatter
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.intel.collect_expected import expected_rows_from_listing
from my_trader_pkg.intel.run_batch_ingest_support import _doc_published_at

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.knowledge.ingestion.base import Document

logger = logging.getLogger("intel.run_batch")

# 本模块挂到 root logger 的批日志 handler 台账 (路径 → handler), 供 _detach 摘除。
# 见 _attach_batch_file_log / _detach_batch_file_log 的 2026-09-18 注释。
_BATCH_LOG_HANDLERS: dict[str, logging.FileHandler] = {}

#: 批级日志目录覆盖键 (见 _attach_batch_file_log 2026-12-18 注释)。
BATCH_LOG_DIR_ENV = "MT_INTEL_BATCH_LOG_DIR"


def _now_ts() -> _dt.datetime:
    from my_trader_pkg.common.tz_utils import CN_TZ

    return _dt.datetime.now(tz=CN_TZ)


def _prepare_network_env(timeout: float = 30.0) -> None:
    """批处理入口统一网络环境准备 (ths_fetch docstring 契约的兑现, 24h 审计 F3).

    - 清代理 env: 本机代理常挂, akshare 尊重 http(s)_proxy env,
      死代理会让全部外呼走代理超时降级 (llm.py 已用 trust_env=False 自护);
    - **禁代理回落 (2026-09-18, 池序列超时定性 P0-2)**: 仅 pop env 代理**不够** ——
      ``urllib.request.getproxies()`` 在 env 缺失时会回落到 **Windows 注册表**代理
      (本机实测: env ``127.0.0.1:56356`` → 注册表 ``127.0.0.1:7897``), 于是「清代理」
      反而把外呼切换到另一个(可能已死的)代理上, 成为无界挂死的来源 ——
      实测栈里出现 ``urllib3.connectionpool._prepare_proxy``。设 ``no_proxy=*``
      显式声明「一律不走代理」, 令 requests 的 ``should_bypass_proxies`` 提前放行,
      与本节「清代理」的意图一致, 且不再依赖平台注册表状态。
    - socket 默认超时: akshare 内部 requests 不带 timeout 且无法注入,
      不设兜底则单接口挂死可无限阻塞计划任务挂载的批进程.
    仅在 CLI 入口 main() 调用 (短命批进程, 进程级副作用可接受), 不在
    run_* 函数内调用以免影响测试与库态复用方.
    """
    import socket

    for key in (
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
    ):
        os.environ.pop(key, None)
    # 进程级网络环境写入（**写**而非读配置）: 显式声明「一律不走代理」。
    # 形态用 update（同 env_utils.scoped_env 的原子映射操作）—— 权威登记
    # authority_sources.md「环境变量访问权威入口」: 进程级 env 覆盖走
    # pop/update, 不经 ConfigManager 也不属「绕过权威源读业务配置」的债务语义。
    # 与启动器 register_common.py 生成的 `set NO_PROXY=*` 同口径（双保险:
    # 直跑/开发态绕开 .bat 时仍需 Python 侧自护）。
    os.environ.update({"no_proxy": "*", "NO_PROXY": "*"})
    socket.setdefaulttimeout(timeout)


def _load_dotenv() -> None:
    """加载 my_trader/.env (GLM_API_KEY 等), 与仓库各入口同款 (env_utils)."""
    try:
        from my_trader_pkg.env_utils import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    except Exception:  # 兜底: 无 .env 时 os.environ 已有值照样工作
        logger.debug("load_dotenv 失败 (忽略)", exc_info=True)


def _attach_batch_file_log(tag: str, log_dir: Path | None = None) -> Path | None:
    """批级日志落盘 (2026-09-07): pythonw 隐藏运行无 stderr, afterclose 挂死
    7.8h 无日志可查 —— 根 logger 追加 logs/run_batch_<tag>_<YYYYMMDD>.log
    (a 模式, 同日多批共存). 目录不可写时静默降级返回 None, 不炸批.

    2026-09-18 幂等 (池序列超时定性 P0-3): 同 tag 同路径只挂 **一个** handler。
    旧版每次调用都新挂一个 —— 同进程重复调用会把每条日志写 N 份, 放大批日志。

    2026-12-18 落点覆盖: 未传 ``log_dir`` 时先认 ``MT_INTEL_BATCH_LOG_DIR`` (批日志专用,
    不进 ConfigManager schema), 缺省才回落 ``runtime_log_dir``。pytest 早期插件
    ``tests/_envns_bootstrap.py`` 以此把测试批日志钉到临时目录, 防写进生产/仓库 logs。
    """
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT
    from my_trader_pkg.env_utils import env_str_raw

    safe = "".join(c if (c.isalnum() or c in "_-") else "-" for c in tag) or "batch"
    override = env_str_raw(BATCH_LOG_DIR_ENV).strip()
    if log_dir is not None:
        root_dir = log_dir
    elif override:
        root_dir = Path(override)
    else:
        root_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
    try:
        root_dir.mkdir(parents=True, exist_ok=True)
        path = root_dir / f"run_batch_{safe}_{_now_ts().date():%Y%m%d}.log"
        if str(path) in _BATCH_LOG_HANDLERS:
            return path  # 幂等: 已挂过同一路径, 不重复挂
        fh = logging.FileHandler(path, mode="a", encoding="utf-8")
        fh.setFormatter(BeijingFormatter(_INTEL_BATCH_LOG_FORMAT))
        logging.getLogger().addHandler(fh)
        _BATCH_LOG_HANDLERS[str(path)] = fh
        return path
    except Exception:
        logger.warning("批级日志落盘失败 (tag=%s), 降级为仅 stderr", safe)
    return None


def _detach_batch_file_log(path: Path | None = None) -> int:
    """摘除本模块挂到 root logger 的批日志 handler, 返回摘除数 (2026-09-18).

    为什么必需: handler 挂在 **root logger** 上, 短命批进程靠进程退出释放没问题,
    但**长驻进程 / pytest 会话**里只要真实调过一次批 ``main()``, 该进程**后续全部
    日志**都会被追加进批日志文件 —— 实证 ``run_batch_market_data_sync_20260915.log``
    **354MB**、``run_batch_pool_series_20260915.log`` **80MB**, 而两者批自身内容仅
    ~2.4KB / ~1.2KB (差额 99.999% 是 pytest 会话日志与单测临时路径)。
    旧版无任何摘除入口 ⇒ 该污染不可逆、只能靠人工删文件。

    ``path=None`` 摘除本模块挂过的全部; 传入路径则只摘该路径。幂等。
    """
    removed = 0
    root = logging.getLogger()
    targets = [str(path)] if path is not None else list(_BATCH_LOG_HANDLERS)
    for key in targets:
        fh = _BATCH_LOG_HANDLERS.pop(key, None)
        if fh is None:
            continue
        root.removeHandler(fh)
        fh.close()
        removed += 1
    return removed


def _validate_project_entry(
    market_schedule: dict[str, Any] | None = None, *, market_component: str | None = None
) -> bool:
    """项目动作在真实业务入口重验原槽；残缺身份不能伪装成人工调用。"""
    from my_trader_pkg.env_utils import env_str_raw

    identities = {
        key: env_str_raw("MT_PROJECT_" + key.upper()).strip()
        for key in ("invocation_id", "task_id", "slot")
    }
    if not any(identities.values()) and market_component is None:
        return True
    if not all(identities.values()):
        logger.error("项目派发身份残缺，拒绝业务入口")
        return False
    from sqlite3 import Error as SqliteError

    rejected = False
    try:
        from my_trader_pkg.common.project_schedule import validate_invocation_start
        from my_trader_pkg.common.tz_utils import now_cn

        now = now_cn()
        window = validate_invocation_start(
            identities["task_id"],
            identities["slot"],
            now,
            invocation_id=identities["invocation_id"],
        )
        if market_schedule is not None and market_component is not None:
            from my_trader_pkg.intel.market_data.phase_resume import (
                require_recorded_market_component_resume,
            )

            market_schedule.update(
                permit=require_recorded_market_component_resume(
                    market_component, **identities, observed_at=now, window=window
                ),
                invocation_id=identities["invocation_id"],
                execution_deadline=window.execution_deadline,
            )
        elif market_schedule is not None and identities["task_id"] in {
            "mynautilustrader_intel_market_data_sync",
            "mynautilustrader_intel_market_data_sync_retry",
        }:
            market_schedule.update(
                invocation_id=identities["invocation_id"],
                execution_deadline=window.execution_deadline,
            )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, SqliteError) as exc:
        # 校验失败 = 本项目调用不可核；统一在函数出口拒绝，不在 except 内折叠返回值
        logger.error("项目动作实际业务启动被拒绝: %s", exc)
        rejected = True
    return not rejected


def carry_over_authorized(batch: str, requested_day: date, run_today: date) -> bool:
    """业务日 D 的池批在下一交易日 09:15 前、由原槽认领驱动时按当日正常产物放行。

    2026-11-30 用户裁决：D 的池产物只要在 ``next_trading_day(D)`` 09:15 前完成即属正常。
    这里只放行**同一业务日槽位**的受调度调用（完整 ``MT_PROJECT_*`` 身份且账本能核到本轮
    running 认领）；无派发身份的裸跑仍按历史 ``--date`` 拒绝，避免虚计 C14 观测日。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.market.trading_session import carry_over_deadline, next_trading_day

    if next_trading_day(requested_day) != run_today:
        return False
    if now_cn() >= carry_over_deadline(requested_day):
        return False
    identity = [
        env_str_raw("MT_PROJECT_" + key, "").strip() for key in ("INVOCATION_ID", "TASK_ID", "SLOT")
    ]
    if not all(identity):
        return False
    if identity[2][:10] != requested_day.isoformat():
        return False
    return _validate_project_entry()


def _record_expected_rows(
    st: IntelStore,
    stats: dict[str, Any],
    rows_factory: Callable[[], list[dict[str, Any]]],
    *,
    count_key: str,
    batch: str,
) -> int | Unknown:
    """构造并落库一轮应采条目 (容错边界: 构造与写入的异常都只降级, 不炸批).

    - ``count_key`` = 本轮**观测到**的条目数 (与写入成败无关, 恒留痕; 失败时记 0);
    - ``count_key + "_error"`` 仅失败时出现 (构造/写入失败的事实面);
    - ``run_kind`` 由本处按批次戳上 —— gov_watch 侧只负责观测事实, 批次语境由本
      统一入口补 (fetch_gov_watch 签名不含 batch, 不给它造第二份批次来源);
    - 返回值 = 实际写入条数; 失败时不返回 ``0`` 这一「确定空值」(棘轮
      ``code_debt_fail_open_returns`` 靶面 —— 调用方会把 0 读成「确认零条」),
      改返回三态 :data:`~my_trader_pkg.common.unknown.Unknown`, 与「确实零条」可区分。
    """
    try:
        rows = rows_factory()
        if batch:
            for row in rows:
                row["run_kind"] = batch
        stats[count_key] = len(rows)
        return int(st.record_expected_items(rows))
    except Exception as e:
        logger.warning("应采条目记录失败 (%s): %s", count_key, e)
        stats[count_key] = 0
        stats[f"{count_key}_error"] = f"{e!r}"[:200]
        return Unknown(f"expected items record failed: {count_key}: {e!r}")


def _record_expected_from_listing(
    st: IntelStore,
    stats: dict[str, Any],
    sink: list[dict[str, Any]],
    *,
    source_id: str,
    biz_date: date,
    batch: str,
    default_note: str = "",
    known_keys: set[str] | None = None,
) -> None:
    """把某源 fetcher 暴露的「列表页条目」sink 转成应采行并落库 (契约 §3.1/§6).

    2026-10-15 覆盖扩源的单点接线: 各源只负责在 fetcher 侧 append 事实
    (``collect_expected.listing_entry`` 形状), 键生成/时间档/observed_at/run_kind
    全在 ``expected_rows_from_listing`` 一处完成 —— 禁逐源复制粘贴转换逻辑。

    容错边界与 ``_record_expected_rows`` 完全一致 (构造与写入异常都只降级到本源自己的
    ``expected_<source_id>`` / ``_error`` 计数, 采集主链不受影响)。``observed_at`` 取
    **本批记录墙钟** (CN ISO): 它只声明「我们何时看的」, 对 ``listed_at`` 为空的行是
    唯一的窗口定位值, 但**不得**被当作源侧发布时间 (契约 §4 禁则)。

    **有意不返回** ``_record_expected_rows`` 的返回值: 该函数的写失败语义正由并发会话
    收敛为三态 (``int | Unknown``; ``Unknown`` = 失败/不可判, **不是**「确认零条」),
    而本接线点的调用方只读 ``stats`` (计数键 + ``_error`` 键) —— 不做二态消费即没有
    「把 Unknown 当 0」的误读面, 也不与那次签名收敛耦合。

    ``known_keys`` 非 None 时先按条目键过滤已登记行 (高频 live 轮询用: ``record_expected_items``
    本身按主键幂等 upsert, 过滤只是省掉每轮重复写; 计数键随之表示**本轮新登记**条数,
    全量扫描条数由调用方另记)。落库仍是单事务 upsert, 语义不变。
    """
    observed_at = _dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds")

    def build() -> list[dict[str, Any]]:
        rows = expected_rows_from_listing(
            sink,
            source_id=source_id,
            biz_date=biz_date,
            observed_at=observed_at,
            run_kind=batch,
            default_note=default_note,
        )
        if known_keys:
            rows = [row for row in rows if row["item_key"] not in known_keys]
        return rows

    _record_expected_rows(
        st,
        stats,
        build,
        count_key=f"expected_{source_id}",
        batch=batch,
    )


def _call_with_expected_sink(
    fetch_fn: Callable[..., Any],
    *args: Any,
    expected_sink: list[dict[str, Any]] | None,
    **kwargs: Any,
) -> Any:
    """调用 fetcher 并在其**可接受**时透传 ``expected_sink`` (兼容既有测试替身).

    契约签名含 ``expected_sink``, 但仓内多处测试替身只声明原形参 (``lambda until=None``
    等) —— 故仅在目标可接受 (显式形参或 ``**kwargs``) 时透传, 否则按原形参调用
    (观测面在这些替身上为 0 行; 生产真实函数恒接受)。探形参与
    ``engine_assembly`` / ``after_hours_trading`` 的同类可选形参处理同法。
    """
    try:
        params = dict(inspect.signature(fetch_fn).parameters)
    except (TypeError, ValueError):
        params = {}
    accepts = "expected_sink" in params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
    )
    if accepts:
        return fetch_fn(*args, expected_sink=expected_sink, **kwargs)
    return fetch_fn(*args, **kwargs)


def _insert_market_doc(
    st: IntelStore,
    cfg: IntelConfig,
    doc: Document,
    source_id: str,
    today: date,
    stats: dict[str, Any],
) -> None:
    """市场级汇总文档直插 documents 留痕 (不走池): 两融/ETF 等无标的源."""
    from my_trader_pkg.intel.source_registry import SOURCES, authority_for, extra_json_for

    spec = SOURCES[source_id]
    doc_authority = authority_for(
        str(getattr(doc, "author", "") or ""), spec.authority if spec else 0.5
    )
    if not st.insert_document(
        {
            "doc_id": doc.doc_id,
            "source": doc.source,
            "url": doc.url,
            "title": doc.title,
            "content": doc.content,
            "publish_date": doc.publish_date.isoformat(),
            "published_at": _doc_published_at(doc),
            "symbols": list(doc.symbols),
            "event_kind": "市场数据",
            "direction": "中性",
            "source_id": source_id,
            "doc_type": spec.doc_type,
            "authority": doc_authority,
            "author": getattr(doc, "author", "") or "",
            "extra_json": extra_json_for(spec, getattr(doc, "extra", None) or {}),
        }
    ):
        return  # 幂等: 同日重跑不重复处理
    stats["docs_new"] += 1


def _all_market_codes() -> list[str]:
    """全市场沪深 A 股 6 位裸码清单 (irm_full 覆盖域; xtquant 不可用降级空跑).

    xtquant 缺失（非 Windows / 未装 SDK）是**已裁决的降级面**：记 warning 后按空
    清单降级（irm_full 空跑），档位与退出码由批次事实与哨兵承担。降级出参走具名
    变量而非 ``return []`` 字面量 —— 后者是棘轮 ``code_debt_fail_open_returns``
    的「except 内 return 确定空值」形态，会让「清单取不到」与「确实零条」同形。
    """
    empty_codes: list[str] = []
    try:
        from xtquant import xtdata

        codes = xtdata.get_stock_list_in_sector("沪深A股")
        market_codes = [str(c).split(".")[0] for c in codes if c]
    except Exception as e:
        logger.warning("全市场清单获取失败 (irm_full 降级空跑): %s", e)
        return empty_codes
    return market_codes


def _backfill_historical_date(pack: Any, day: date | None) -> date | None:
    """``purpose=backfill`` 包 → 该批显式历史日；生产当日包一律 ``None``。

    历史日只能由包身份触发（不得凭 ``--date`` 把生产包当历史包），故这里以
    ``payload.purpose`` 为唯一判据；``day`` 缺省（未给 ``--date``）时返回 ``None``，
    由包合同自己 fail-closed（缺显式历史日）。
    """
    payload = getattr(pack, "payload", None)
    if isinstance(payload, dict) and payload.get("purpose") == "backfill":
        return day
    return None
