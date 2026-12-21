"""信息采集补齐 fetcher — 互动易 / 机构调研 / 龙虎榜涨停池 / 美股隔夜 (1B-⑤).

设计 (与 knowledge 采集层同构, 但本模块按 intel 轻量契约自持):
- 每个源一个 ``fetch_since(since) -> list[dict]``, 产出 raw dict 对齐
  ``knowledge.ingestion.base.Document`` 契约字段 (url/title/content/
  publish_date/symbols/author/extra) —— 由 run_batch 统一转 Document;
- 美股源特殊: 产出「隔夜异动清单」无标的, 走知识库关键词映射链
  (run_batch 内 match_text → 题材节点入池), 不在本模块做映射;
- akshare 懒加载 + 清代理 env 由调用方保证 (批处理短命进程 + 附录 D.4 坑);
- 失败语义: 涨停池/龙虎榜通过 source_health 分别报告失败并保留成功部分；
  未接诊断的调用方遇失败抛错，其余源维持原有失败口径。

DSH 边界 (2026-08-19 总原则): 本模块为确定性 ETL (增量/限频/结构化),
DSH 无拟合点, 维持自研.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import math
from typing import Any
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("intel.fetchers")


# 去交易所后缀 (与 fetchers_c3._clean_code 同口径): 只剥 .SH/.SZ/.BJ,
# 禁止 translate 删单字母 —— 「000001.SZ」删 S 会剩 000001Z 被当成非法丢行.
_EXCHANGE_SUFFIXES = (".SH", ".SZ", ".BJ")

#: 无回答时的稳定「待答」版本键 —— 与「有回答」(内容哈希) 天然不同,
#: 保证「无回答 → 有回答」是一次**版本变更** (可追溯), 而重复抓取同一
#: 未答问题保持幂等 (同问题 `问题编号` + 同 `noans` → 同 doc_id)。
_IRM_NO_ANSWER_KEY = "noans"


def fetch_irm(
    since: _dt.date,
    code_list: list[str] | None = None,
    *,
    day: _dt.date | None = None,
    until: _dt.date | None = None,
) -> list[dict[str, Any]]:
    """互动易问答 (先手辅助源: 董秘题材联想).

    stock_irm_cninfo 按个股查 (无全市场接口) —— code_list 由调用方给
    (知识库核心+主要节点, ~50-120 只); 空清单则跳过.

    空结果语义: 上游 irm.cninfo.com.cn 2026-09-08/09 迁移后大量公司
    question 接口返回空 (茅台/工行等实证), akshare 对 rows=[] 抛列选择
    KeyError —— 按诚实零行跳过不计 ERROR, 批次 n_rows 汇总仍可见缺失面.

    增量判据 (2026-10-15 修复「旧问题新增回答被机械漏掉」):
    akshare 输出列 提问时间(pubDate)/更新时间(updateDate)/问题编号(indexId)/
    回答ID(attachedId)/回答内容(attachedContent) 是**两条独立时间轴** ——
    问题发布时间 ≠ 记录更新时间。旧实现只按「提问时间」做窗口判据 ⇒
    10-01 提问、10-15 才被回答/修订的老问题在 since=10-12 窗口里整条被丢。
    现判据 = 两条可用时间的**较晚者** ``max(提问时间, 更新时间)`` ≥ ``since``:
    老问题只要在窗口内被回答/修订即被采到。双时戳全缺的行判不了窗口 ⇒
    诚实跳过 (留痕计数), **不**冒充新回答。

    回答身份与版本 (复用既有文档身份 + SPEC §9.5「修订作为新文档进入」,
    不新建版本系统):
    - ``问题编号`` = **问题身份** (稳定) —— 保留在 URL 前缀与 extra;
    - URL = ``irm://{code}/{问题编号}/{回答版本}``; 回答版本 = **回答内容
      逐字节哈希** ⇒ 内容实质变化 → 新 doc_id (按 §9.5 作为新文档进入,
      旧内容不覆盖); 仅更新时间/回答ID 变化而内容逐字节相同 ⇒ 版本不变,
      重扫幂等、不制造伪版本放大事件证据。回答ID 仅作**追溯字段**, 不参与
      身份判据 (平台内部改号但内容相同不构成实质修订);
    - 无回答 ⇒ 版本 = ``noans`` (稳定「待答」身份, 不冒充回答); 回答到达
      即换版本 → 形成可追溯新版本进入正常文档加工链。

    时间口径: akshare **丢弃**了上游 ``attachedPubDate`` (答复公开时刻),
    故答复/修订的公开时刻**不可知** —— 不猜、不用更新时间冒充。文档
    ``publish_date`` 一律取**首次采集可得日** (``day`` 业务日), **不**回填
    为问题发布时间 (防新回答以旧问题日期落库破坏 PIT); 问题发布时间/
    更新时间作为**追溯字段**落 extra, 按既有规则限制用途, 不伪造 PIT。

    ``until`` 非空 = 历史窗口回补的上界 (2026-11-23): 只保留
    ``max(提问时间, 更新时间) <= until`` 的记录。live 链不传, 行为不变;
    回补传入时, 目标日之后才被回答/修订的老问题不会被塞回历史日。
    """
    import akshare as ak
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError

    avail_day = business_day(day)  # 首采可得日 (文档可得时间, 见 docstring)
    out: list[dict[str, Any]] = []
    failed_codes: list[str] = []
    empty = 0
    no_ts = 0
    for code in code_list or []:
        try:
            try:
                df = ak.stock_irm_cninfo(symbol=code)
            except (KeyError, IndexError) as e:
                # akshare 空结果缺陷: rows=[] → 空 DataFrame 无列 → 列选择
                # KeyError ("None of [Index([...])] are in the [columns]")；
                # 部分新股/退市股的组织查询返回 []，akshare 在 _fetch_org_id
                # 处抛 ``IndexError: list index out of range``，同样表示上游
                # 没有该标的记录。其余 KeyError/IndexError (真 schema 变更或
                # 非空行解析错误) 照旧上抛，避免把坏响应记成完整覆盖。
                if "are in the [columns]" in str(e) or (
                    isinstance(e, IndexError) and str(e) == "list index out of range"
                ):
                    empty += 1
                    continue
                raise
            if df is None or df.empty:
                empty += 1
                continue
            for _, row in df.iterrows():
                ask = _to_date(row.get("提问时间"))
                upd = _to_date(row.get("更新时间"))
                if ask is None and upd is None:
                    # 双时戳全缺: 判不了窗口 —— 诚实跳过, 不当新回答
                    no_ts += 1
                    continue
                latest = max(t for t in (ask, upd) if t is not None)
                if latest < since:
                    continue
                if until is not None and latest > until:
                    continue
                title = str(row.get("问题") or "")[:80]
                qid = str(row.get("问题编号") or "")
                if not qid:
                    # R2-B2: 列缺失/None 时按问题+回答内容 B 档复合哈希兜底 ——
                    # 原同股全量问答共 url 只入第一条 (akshare 列变更即触发);
                    # 纯 title 键属 C 档禁用模式 (title-only hash, SPEC §9.1)
                    qid = hashlib.sha256(
                        f"{title}|{row.get('回答内容') or ''}".encode()
                    ).hexdigest()[:8]
                answer = str(row.get("回答内容") or "").strip()
                aid = str(row.get("回答ID") or "").strip()
                if answer:
                    # 有实质回答: 版本 = 回答内容逐字节哈希 (实质修订才换版本)
                    ans_key = hashlib.sha256(answer.encode("utf-8")).hexdigest()[:8]
                else:
                    # 无实质回答: 独立稳定「待答」身份, 不冒充回答
                    ans_key = _IRM_NO_ANSWER_KEY
                extra: dict[str, Any] = {
                    "doc_type": "irm",
                    "问题编号": qid,
                    "回答版本": ans_key,
                }
                if aid:
                    extra["回答ID"] = aid  # 追溯字段, 不参与身份判据
                if ask is not None:
                    extra["问题时间"] = ask.isoformat()  # 问题身份时间 (追溯)
                if upd is not None:
                    extra["更新时间"] = upd.isoformat()  # 记录更新标记 (追溯)
                out.append(
                    {
                        "url": f"irm://{code}/{qid}/{ans_key}",
                        "title": title,
                        "content": f"{title}\n答: {answer}"[:2000],
                        "publish_date": avail_day.isoformat(),
                        "symbols": [code],
                        "author": "互动易",
                        "extra": extra,
                        **_top_extra(extra),
                    }
                )
        except Exception as e:
            failed_codes.append(code)
            logger.error("互动易采集失败 (%s): %s", code, e)
    if empty:
        logger.info(
            "互动易空返回 %d/%d 只 (无问答数据或上游迁移期缺失)", empty, len(code_list or [])
        )
    if no_ts:
        logger.info("互动易双时戳全缺跳过 %d 行 (判不了窗口, 不冒充新回答)", no_ts)
    if failed_codes or no_ts:
        raise FetchCoverageError(
            "irm",
            out,
            {
                "requested_codes": list(code_list or []),
                "failed_codes": failed_codes,
                "unplaced_rows": no_ts,
                "empty_codes_n": empty,
                "request_ok": not failed_codes,
                "history_coverage": "UNKNOWN",
            },
        )
    return out


def fetch_jgdy(
    since: _dt.date,
    *,
    day: _dt.date | None = None,
    until: _dt.date | None = None,
) -> list[dict[str, Any]]:
    """机构调研 (机构注意力前兆源). stock_jgdy_tj_em 统计表按日期查,
    含个股代码 —— 直接按统计表入库, 不拉明细 (全市场详查太慢).

    day 为批次业务日 (历史回放传入, 修复 date.today() 前视缺陷:
    回放历史日必须抓历史日统计表, 否则当天数据漏进回放截面).

    until 非空 = **历史窗口回补**模式 (2026-11-23): akshare 的 ``date`` 参数是
    「公告日期 > date」的下界, 不是目标日; 只按 ``day-1/day`` 两天查会漏掉更早
    公告、也无法重抓历史。窗口模式只查一次 ``since-1`` 下界, 再按**接待日期**
    闭区间 ``[since, until]`` 过滤 —— 与实时链同一条目口径, 不把窗口外
    (尤其晚于 until 的未来接待) 混入回放。区间倒挂显式拒绝, 不静默返空。
    """
    import akshare as ak
    from my_trader_pkg.intel.source_registry import SOURCES, retry_call

    if until is not None and since > until:
        raise ValueError(f"机构调研回补窗口倒挂: since={since} > until={until}")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _stats(day_str: str) -> Any:
        def _fetch_stats() -> Any:
            frame = ak.stock_jgdy_tj_em(date=day_str)
            if frame is None:
                raise RuntimeError("机构调研接口返回 None")
            return frame

        stats_fn = ak.stock_jgdy_tj_em
        try:
            stats_module = stats_fn.__module__
        except AttributeError:
            stats_module = ""
        if str(stats_module).startswith("akshare."):
            return retry_call(SOURCES["jgdy"], _fetch_stats)
        # 测试替身及其它显式注入实现只调用一次，避免把桩异常重放成
        # 多次网络请求；生产 akshare 实现仍按注册表 fixed3 重试。
        return _fetch_stats()

    def _append(frame: Any, *, fallback: _dt.date | None, upper: _dt.date | None) -> None:
        if frame is None or frame.empty:
            return
        for _, row in frame.iterrows():
            code = _clean(row.get("代码"))
            raw_pub = _to_date(row.get("接待日期") or row.get("最新接待日期"))
            pub = raw_pub if raw_pub is not None else fallback
            if not code or pub is None or pub < since:
                continue
            if upper is not None:
                if pub > upper:
                    continue
                # PIT: 上游 date 只过滤公告日下界, 历史窗口还会返回 until 之后
                # 才公告的记录; 公告日晚于 until 的记录在目标日尚不可得, 必须剔除。
                notice = _to_date(row.get("公告日期"))
                if notice is None or notice > upper:
                    continue
            url = f"jgdy://{code}/{pub.isoformat()}"
            if url in seen:
                continue
            seen.add(url)
            title = f"机构调研: {row.get('名称', '')}"
            extra = {
                "doc_type": "jgdy",
                "机构数": str(row.get("接待机构数量") or ""),
                "调研次数": str(row.get("调研次数") or ""),
                "机构类型": str(row.get("机构类型") or ""),
            }
            out.append(
                {
                    "url": url,
                    "title": title[:80],
                    "content": (
                        f"接待机构数 {row.get('接待机构数量', '?')} 家; "
                        f"调研次数 {row.get('调研次数', '?')}; 机构类型 {row.get('机构类型', '')}"
                    )[:800],
                    "publish_date": pub.isoformat(),
                    "symbols": [code],
                    "author": "机构调研",
                    "extra": extra,
                    **_top_extra(extra),
                }
            )

    if until is not None:
        # 历史窗口: 公告日下界 since-1 一次拉全, 再按接待日期闭区间过滤。
        query_day = since - _dt.timedelta(days=1)
        try:
            _append(_stats(query_day.strftime("%Y%m%d")), fallback=None, upper=until)
        except Exception as e:
            raise RuntimeError(f"机构调研采集失败 ({query_day}~{until}): {e}") from e
        return out

    # 统计表按接待日发布, 盘中当日可能未出 → 查昨日与今日两天并集
    today = business_day(day)
    for d in ((today - _dt.timedelta(days=1)), today):
        try:
            _append(_stats(d.strftime("%Y%m%d")), fallback=d, upper=None)
        except Exception as e:
            # 今日腿 (d == today): akshare ``stock_jgdy_tj_em`` 用
            # ``NOTICE_DATE > date`` 过滤 (见 akshare stock_jgdy_em.py), 当日公告尚未
            # 发布时 ``result`` 为 null → TypeError('NoneType' object is not subscriptable),
            # 属合法「当日暂无数据」而非源失败 —— 降级跳过 (昨日腿已覆盖
            # ``NOTICE_DATE=今日`` 的公告). 昨日腿保持 fail-loudly (既有 #6486 契约:
            # 失败登记降级、水位不推进).
            if d == today:
                logger.warning("机构调研今日腿无数据/失败, 降级跳过 (%s): %s", d, e)
                continue
            raise RuntimeError(f"机构调研采集失败 ({d}): {e}") from e
    return out


#: 涨停池 ``stock_zt_pool_em(date=...)`` 的**实测可达深度**（自然日；超出即返回空表，
#: 不是「当日无涨停」）。2026-09-13 真机探针：2026-08-24 → 46 条、08-25 → 65、08-28 → 82、
#: 09-11 → 40 **可**；2026-08-21 → 0、08-20/08-14/08-01/07-01/06-15 全 0（更早一律空）。
#: 故该源的 ``backfill`` 档位由 L1 改判 **L2**（部分可回溯），回补窗口须过深度闸
#: （见 ``backfill._fetch_raw`` 的 zt_pool 分支），**不得**静默返回 0 条冒充成功。
ZT_POOL_REACH_DAYS = 21

#: 本地 1d 自算兜底的 health 前缀 (2026-10-29 用户裁决): 外部不可用但本地有行时
#: 记 ``fallback_local_1d: <cause>``, 既保留可追溯, 又不伪装成外部采集成功;
#: 尾部「部分采集失败」聚合按该前缀区分「已用本地数据救回」与「真失败」。
_LOCAL_FALLBACK_PREFIX = "fallback_local_1d: "
#: UP-V2-04：本地读取未证足量 (读故障或同日覆盖不足) 时只保留已见事实，
#: health 记该前缀并按真失败计，不把局部样本升级成完整的本地回退。
_LOCAL_PARTIAL_PREFIX = "partial_local_1d: "


def _local_zt_pool_or_empty(
    day: _dt.date, cause: str, health: dict[str, str]
) -> list[dict[str, Any]]:
    """外部涨停池不可用时的本地 1d 自算兜底.

    外部抛异常或已完成交易日返回空表 → 调 ``zt_pool_local.build_local_zt_pool``
    (xtdata 懒加载, 与仓库既有写法一致):
    - 本地有行且读取证据足量 (``read_evidence.complete``: 读取成功、同日覆盖达到
      ``feed_freshness`` 既有阈值) → 返回行, 并记 ``health["zt_pool"] = "fallback_local_1d: <cause>"``;
    - 本地有行但证据不足 (UP-V2-04: 如 500 码仅 1 码有同日帧) → 仍返回已见行
      (provider 照旧 ``local_1d``), health 记 ``partial_local_1d: <覆盖>; <cause>``,
      按真失败计, 不当作完整本地回退;
    - 本地也为空或本地路径抛错 → 记**原失败原因** (health 非空)、返回空列表,
      保持既有 fail 语义, 不伪造零行;
    - 外部成功时不会走到本函数 (调用方保证), 避免重复计算。
    """
    rows: list[dict[str, Any]] = []
    evidence: dict[str, Any] = {}
    try:
        from xtquant import xtdata

        from my_trader_pkg.intel.zt_pool_local import build_local_zt_pool

        rows = build_local_zt_pool(xtdata, day, external_error=cause, read_evidence=evidence)
    except Exception as e:
        # 本地路径失败也照原失败语义走 (下面统一记 health), 不在 handler 里折叠空值.
        logger.error("涨停池本地 1d 兜底失败 (保持原失败语义): %s", e)
    if not rows:
        logger.warning("本地 1d 自算无当日涨停行, 保持原失败语义: %s", cause[:120])
        health["zt_pool"] = cause
        return []
    if evidence.get("complete") is not True:
        freshness = evidence.get("freshness")
        fresh = freshness if isinstance(freshness, dict) else {}
        coverage = (
            f"status={evidence.get('status') or 'unknown'} "
            f"fresh={fresh.get('fresh_n', '?')}/{fresh.get('sample_n', '?')}"
        )
        health["zt_pool"] = f"{_LOCAL_PARTIAL_PREFIX}{coverage}; {cause}"[:300]
        logger.warning(
            "涨停池外部不可用 (%s), 本地 1d 仅局部可证 (%s), 保留 %d 行已见事实, 不作完整回退",
            cause[:120],
            coverage,
            len(rows),
        )
        return rows
    health["zt_pool"] = f"{_LOCAL_FALLBACK_PREFIX}{cause}"[:300]
    logger.warning("涨停池外部不可用 (%s), 已改用本地 1d 自算 %d 行兜底", cause[:120], len(rows))
    return rows


def _lhb_backup_or_record(
    lhb_day: _dt.date,
    cause: str,
    out: list[dict[str, Any]],
    health: dict[str, str],
    day_key: str,
) -> bool:
    """主源 lhb 腿空/异常时的候选链降级 (2026-11-29 用户裁决: AKShare 备源).

    只在主源不可得时被调用 (主源成功不调, 不双写); 备源供数 → 追加与主源同形的 raw
    并记 ``lhb_backup:`` 前缀 health (已采到但字段降级, 不算失败腿); 备源也空/异常 →
    把两源原因写 health 并返回 False (下游保持 ``not_collected``, 不写 0、不伪造行)。
    """
    from my_trader_pkg.intel.fetchers_lhb_backup import NOTE_PREFIX, fetch_lhb_backup_day

    rows, backup_err = fetch_lhb_backup_day(lhb_day, cause=cause)
    if rows:
        out.extend(rows)
        health[day_key] = (
            f"{NOTE_PREFIX}{cause[:120]}; 备源(新浪每日详情)已供数 {len(rows)} 行, "
            "字段降级: 净买额/机构买卖/席位"
        )[:300]
        logger.warning(
            "龙虎榜主源不可得 (%s), 已改用备源(新浪每日详情) %d 行, 净买额/机构买卖/席位诚实缺失",
            cause[:120],
            len(rows),
        )
        return True
    health[day_key] = f"{cause}; 备源亦不可得: {backup_err}"[:300]
    logger.warning("龙虎榜主源与备源均不可得: %s", health[day_key])
    return False


def fetch_zt_lhb(
    since: _dt.date,
    *,
    day: _dt.date | None = None,
    source_health: dict[str, str] | None = None,
    source_id: str | None = None,
) -> list[dict[str, Any]]:
    """涨停池+龙虎榜 (发酵度燃料源). stock_zt_pool_em 本机实测可用
    (79 只: 所属行业/连板数/炸板次数/封板资金); 龙虎榜仅取榜单代码
    作标的级事件 (机构席位信息 extra 承载).

    day 为批次业务日 (历史回放传入; 修复 date.today() 前视缺陷).
    source_health 接收各腿的诊断，龙虎榜另按交易日记覆盖结果。
    """
    import akshare as ak
    from my_trader_pkg.intel.source_registry import SOURCES, retry_call

    # 子源独立重试。lhb:<交易日> 记录盘后健康结论，lhb 保留既有异常汇总语义。
    # 调用方接收健康状态时保留成功腿；未接收诊断的回补入口则必须显式报错。
    health = source_health if source_health is not None else {}
    if source_id not in (None, "zt_pool", "lhb"):
        raise ValueError(f"无效子源: {source_id}")
    health.clear()
    health.update(zt_pool="", lhb="")

    out: list[dict[str, Any]] = []
    d = business_day(day)
    # 仅已完成交易日可入库 (B01 审计 A-B01-2, 2026-09-10 实证): 盘前/非交易日
    # 调用时 akshare 静默返回上一交易日名单, 却被盖当日 publish_date ——
    # 00:17 批内容 99% 归属前一交易日、周六/周日各 82 行错标 (st 审计 SPEC
    # §0.4 N1)。cn_trading_day() 返回民用日, 周末调用即得非交易日 d。
    now = now_cn()
    if d > now.date() or (d == now.date() and now.time() < _dt.time(15, 0)):
        logger.info("涨停池/龙虎榜跳过: %s 尚未收盘, 当日数据尚不存在", d)
        return out
    from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

    if not is_trading_day(_dt.datetime.combine(d, _dt.time(12, 0))):
        logger.info("涨停池/龙虎榜跳过: %s 非交易日 (数据源将静默返回上一交易日名单)", d)
        return out
    # 涨停池与龙虎榜各自独立 try: 盘中当日龙虎榜未出属正常, 互不拖累
    zt_cause = ""
    zt_raised = False
    try:
        zt = (
            retry_call(SOURCES["zt_pool"], lambda: ak.stock_zt_pool_em(date=d.strftime("%Y%m%d")))
            if source_id != "lhb"
            else None
        )
        if zt is not None and not zt.empty:
            for _, row in zt.iterrows():
                code = _clean(row.get("代码"))
                if not code:
                    continue
                title = f"涨停: {row.get('名称', '')} ({row.get('连板数', 1)}板)"
                # R2-B2: NaN 防护 —— 数值列缺测 (盘初/列变更) 时 str(nan)="nan"
                # 落 extra (c3._s 同款口径, 原 only-None 防护漏 NaN)
                # P1 补齐 (短线池 SPEC 20260909 v1.1 §5.2): 首封时间/换手率/
                # 流通市值/连板数/名称 入 extra (接口有但此前未持久化)
                extra: dict[str, Any] = {
                    "doc_type": "zt_pool",
                    "industry": str(row.get("所属行业") or ""),
                    "名称": str(row.get("名称") or ""),
                    "连板数": _num_or(row.get("连板数"), None),
                    "炸板次数": _num_or(row.get("炸板次数"), 0),
                    "封板资金": _num_or(row.get("封板资金"), 0),
                    "首次封板时间": _text_or_none(row.get("首次封板时间")),
                    "换手率": _num_or(row.get("换手率"), None),
                    "流通市值": _num_or(row.get("流通市值"), None),
                }
                out.append(
                    {
                        "url": f"zt://{code}/{d.isoformat()}",
                        "title": title[:80],
                        "content": (
                            f"所属行业 {row.get('所属行业', '')}; 炸板次数 "
                            f"{row.get('炸板次数', 0)}; 封板资金 {row.get('封板资金', 0)}; "
                            f"首次封板 {row.get('首次封板时间', '')}; "
                            f"换手率 {row.get('换手率', 0)}%; "
                            f"流通市值 {row.get('流通市值', 0)}"
                        )[:800],
                        "publish_date": d.isoformat(),
                        "symbols": [code],
                        "author": "涨停池",
                        "extra": extra,
                        **_top_extra(extra),
                    }
                )
        elif source_id is None:
            # 已完成交易日外部返回空表 ≠ 当日无涨停 (2026-08-21/08-24 实测空表),
            # 批路径转本地 1d 自算; 单源回补 (source_id) 语义保持不变。
            zt_cause = "外部涨停池返回空表"
    except Exception as e:
        logger.error("涨停池采集失败: %s", e)
        zt_raised = True
        zt_cause = str(e) or type(e).__name__
    if zt_cause:
        out.extend(_local_zt_pool_or_empty(d, zt_cause, health))
    # 龙虎榜取最近两个交易日 (当日榜单收盘后才出, 盘中查会 None)
    for lhb_day in () if source_id == "zt_pool" else (previous_trading_day(d), d):
        day_key = f"lhb:{lhb_day}"
        phase = "provider"
        n_before = len(out)
        try:
            ds = lhb_day.strftime("%Y%m%d")

            def _fetch_lhb(day: str = ds) -> Any:
                # 具名函数代替 `lambda ds=ds: ...`（默认参数让 mypy 无法推断 lambda 类型：
                # fetchers_phase2.py:247 "Cannot infer type of lambda"）。
                return ak.stock_lhb_detail_em(start_date=day, end_date=day)

            lhb = retry_call(SOURCES["lhb"], _fetch_lhb)
            phase = "parse"
            if lhb is None or lhb.empty:
                kind = "None" if lhb is None else "empty DataFrame"
                cause = f"{lhb_day} provider {kind}: 未证实业务日覆盖"
                # 主源空 → 候选链降级到备源 (2026-11-29 用户裁决); 备源也空则保持原失败语义
                if _lhb_backup_or_record(lhb_day, cause, out, health, day_key):
                    continue
                logger.warning("龙虎榜采集未证实覆盖: %s", health[day_key])
                continue
            # 盘后健康需要供应商原始日期。单源回补仍保留既有 raw/异常契约。
            if source_health is not None and (
                "上榜日" not in lhb or not lhb["上榜日"].eq(lhb_day).fillna(False).all()
            ):
                raise ValueError("上榜日缺失或与请求日不符")
            # P1 补齐 (短线池 SPEC 20260909 v1.1 §5.2): 机构席位明细 via
            # 机构买卖每日统计接口 (best-effort, 不可用/为空 → 无席位字段,
            # 资金维席位因子诚实缺失由封板资金/换手代理)
            inst_map: dict[tuple[str, str], dict[str, Any]] = {}
            try:
                inst = ak.stock_lhb_jgmmtj_em(start_date=ds, end_date=ds)
                if inst is not None and not inst.empty:
                    for _, irow in inst.iterrows():
                        icode = _clean(irow.get("代码"))
                        if icode:
                            # 同股可同时有单日榜和三日榜，席位金额不能跨原因串用。
                            inst_reason = str(irow.get("上榜原因") or "").strip()
                            inst_map[(icode, inst_reason)] = {
                                "机构买入净额": _num_or(irow.get("机构买入净额"), None),
                                # 官方 stock_lhb_jgmmtj_em 列名不带“龙虎榜”前缀。
                                "买方机构数": _num_or(irow.get("买方机构数"), None),
                                "卖方机构数": _num_or(irow.get("卖方机构数"), None),
                            }
            except Exception as e:
                logger.info("机构席位明细采集跳过 (%s): %r", lhb_day, e, exc_info=True)
            # 营业部席位补采（§14-2 缺口，2026-09-13）：按 |净买额| 前 N 只、
            # 每只 2 次接口调用；有界（_LHB_SEAT_MAX_STOCKS）+ 计数留痕。
            seat_map: dict[str, list[dict[str, Any]]] = {}
            ranked: list[tuple[float, str]] = []
            for _, r0 in lhb.iterrows():
                c0 = _clean(r0.get("代码"))
                if not c0:
                    continue
                try:
                    net0 = float(r0.get("龙虎榜净买额"))
                except (TypeError, ValueError):
                    net0 = 0.0
                ranked.append((net0 if math.isfinite(net0) else 0.0, c0))
            ranked.sort(key=lambda t: abs(t[0]), reverse=True)
            for _net, scode in ranked[:_LHB_SEAT_MAX_STOCKS]:
                try:
                    got = _fetch_lhb_seats(scode, ds)
                except Exception as exc:
                    logger.info("营业部席位解析跳过 %s %s: %r", scode, ds, exc, exc_info=True)
                    continue
                if got:
                    seat_map[scode] = got
            if ranked:
                logger.info(
                    "龙虎榜营业部席位: %s 补采 %d/%d 只 (按 |净买额| 排序取前 %d)",
                    ds,
                    len(seat_map),
                    len(ranked),
                    _LHB_SEAT_MAX_STOCKS,
                )
            for _, row in lhb.iterrows():
                code = _clean(row.get("代码"))
                if not code:
                    continue
                # 解读列可为 pandas NaN (float): 裸切片 TypeError 会被 per-day
                # try 吞成「榜单未出」, 整日剩余行丢弃 (B2 审计)
                desc = row.get("解读")
                desc = desc[:30] if isinstance(desc, str) else ""
                title = f"龙虎榜: {row.get('名称', '')} {desc}"
                reason = str(row.get("上榜原因") or "").strip()
                extra = {
                    "doc_type": "lhb",
                    "上榜原因": reason,
                    "名称": str(row.get("名称") or ""),
                    "龙虎榜净买额": _num_or(row.get("龙虎榜净买额"), None),
                    "换手率": _num_or(row.get("换手率"), None),
                    "流通市值": _num_or(row.get("流通市值"), None),
                }
                inst_x = inst_map.get((code, reason)) or {}
                if inst_x:
                    extra.update(inst_x)
                seats = seat_map.get(code)
                if seats:
                    # 营业部席位明细（§14-2 缺口补齐，2026-09-13）：榜上按 |净买额| 前 N 只
                    # 才有（有界补采），缺失即无该键 = 诚实缺失，不伪造
                    extra["营业部席位"] = seats
                # R2-B2: 幂等键行级区分 —— 同股同日多榜/多上榜原因原共 url,
                # INSERT OR IGNORE 只入第一条 (采集 SPEC §9.1 B 档)
                url_digest = hashlib.sha256(reason.encode("utf-8")).hexdigest()[:8]
                out.append(
                    {
                        "url": f"lhb://{code}/{ds}/{url_digest}",
                        "title": title[:80],
                        "content": f"上榜原因 {row.get('上榜原因', '')}"[:600],
                        "publish_date": lhb_day.isoformat(),
                        "symbols": [code],
                        "author": "龙虎榜",
                        "extra": extra,
                        **_top_extra(extra),
                    }
                )
        except Exception as e:
            cause = f"{lhb_day} {phase} {type(e).__name__}: {e}"
            # 主源异常 → 候选链降级到备源; 备源也失败才记 lhb 失败腿 (原语义)。
            # health 由降级函数写成「主源原因; 备源亦不可得」, 不在这里覆盖掉备源失败面。
            if _lhb_backup_or_record(lhb_day, cause, out, health, day_key):
                continue
            logger.warning("龙虎榜采集失败: %s", health[day_key], exc_info=True)
            health["lhb"] = health[day_key]
        else:
            health[day_key] = ""
            if n_before == len(out):
                cause = f"{lhb_day} parse: 榜单无有效代码"
                if not _lhb_backup_or_record(lhb_day, cause, out, health, day_key):
                    logger.warning("龙虎榜采集未取得有效行: %s", health[day_key])
    # 「本地 1d 已救回」不算真失败: 只有非 fallback 前缀的 health 才触发无诊断
    # 调用方的硬错误 (数据已在手, 仍留 WARNING 与 health 记录可追溯)。
    hard_failures = {
        key: health[key]
        for key in ("zt_pool", "lhb")
        if health[key] and not health[key].startswith(_LOCAL_FALLBACK_PREFIX)
    }
    # raise 口径保持历史语义: 外部**抛异常**且本地未救回、或龙虎榜失败才硬错;
    # 「外部空表 + 本地不可得」由 health 记录失败 (批路径可见, 不静默), 但不为
    # 无诊断调用方新增异常 (历史口径: 空表返回空列表)。
    zt_hard_failure = zt_raised and bool(hard_failures.get("zt_pool"))
    lhb_hard_failure = bool(hard_failures.get("lhb"))
    if source_health is None and (zt_hard_failure or lhb_hard_failure):
        raise RuntimeError(f"涨停池/龙虎榜部分采集失败: {hard_failures}")
    return out


def fetch_overseas_us(
    since: _dt.date,
    *,
    watch: dict[str, Any] | None = None,
    quotes_fn: Any | None = None,
    day: _dt.date | None = None,
) -> list[dict[str, Any]]:
    """美股隔夜异动 (先手源) —— 指数事实 + 关注清单异动 (2026-08-19 v2).

    数据通道实证: 腾讯 qt.gtimg.cn 免费无 key 国内直连秒回 (GBK), 单请求
    批量 30 只; 东财 stock_us_spot 全量数分钟不返回 / famous_spot 被 WAF
    —— 已弃. 「拉全量筛异动」改为「固定关注清单」: us_watch.json 定义
    题材×美股龙头对应 (themes 直连知识库 theme_id), 超阈值异动直接
    携带 themes 进 extra, 由 _process_overseas 走题材直达映射
    (match_text 文本回退兜底).
    """
    import akshare as ak

    try:
        zh = ak.index_us_stock_sina(symbol=".INX")
        nas = ak.index_us_stock_sina(symbol=".IXIC")
        facts = [
            f"标普500 最新涨跌幅 {_last_pct(zh)}",
            f"纳斯达克 最新涨跌幅 {_last_pct(nas)}",
        ]
    except Exception as e:
        logger.error("美股指数采集失败: %s", e)
        facts = []

    movers: list[dict[str, Any]] = []
    wl = list((watch or {}).get("watchlist", []))
    if wl:
        threshold = float((watch or {}).get("threshold_pct", 3.0))
        fn = quotes_fn or _tencent_us_quotes
        try:
            quotes = fn([str(w["symbol"]) for w in wl])
        except Exception as e:
            logger.error("美股关注清单行情失败: %s", e)
            quotes = {}
        for w in wl:
            q = quotes.get(str(w["symbol"]))
            if not q:
                continue
            pct = float(q.get("pct", 0.0))
            if abs(pct) < threshold:
                continue
            movers.append(
                {
                    "symbol": str(w["symbol"]),
                    "name": str(w.get("name") or q.get("name") or w["symbol"]),
                    "pct": pct,
                    "themes": list(w.get("themes", [])),
                }
            )
            facts.append(f"{movers[-1]['name']} {pct:+.2f}%")
    if not facts:
        return []
    d = business_day(day)
    # 注: movers 放顶层字段 —— raw_to_document 会把非契约字段收进
    # Document.extra, 嵌套 "extra" 键会被再包一层 (Phase 1 实证坑).
    return [
        {
            "url": f"overseas-us://{d.isoformat()}",
            "title": "隔夜美股映射: " + " | ".join(facts)[:80],
            "content": "隔夜美股市场概况:\n" + "\n".join(facts),
            "publish_date": d.isoformat(),
            "symbols": [],
            "author": "overseas_us",
            "doc_type": "overseas_us",
            "movers": movers,
        }
    ]


def _tencent_us_quotes(symbols: list[str]) -> dict[str, dict[str, Any]]:
    """腾讯美股行情 (qt.gtimg.cn, GBK, 免费无 key 国内直连).

    字段位实证 2026-08-19: 1名称 3现价 4昨收 31涨跌 32涨跌幅 33高 34低.
    """
    import requests

    sess = requests.Session()
    sess.trust_env = False
    out: dict[str, dict[str, Any]] = {}
    for i in range(0, len(symbols), 30):
        chunk = symbols[i : i + 30]
        try:
            resp = sess.get(f"https://qt.gtimg.cn/q={','.join(chunk)}", timeout=8)
            # R2-B2: 4xx/5xx 不属于 RequestException, 原错误页 GBK 解码后
            # 无 "=" 行 → 全部 movers 静默丢失且零日志
            resp.raise_for_status()
        except requests.RequestException as e:
            logger.error("腾讯美股行情失败 (%s...): %s", chunk[0], e)
            continue
        for line in resp.content.decode("gbk", errors="replace").strip().split(";"):
            line = line.strip()
            if "=" not in line:
                continue
            var, payload = line.split("=", 1)
            sym = var.replace("v_", "").strip()
            fields = payload.strip().strip('"').split("~")
            if len(fields) <= 34:
                continue
            try:
                out[sym] = {
                    "name": fields[1],
                    "price": float(fields[3]),
                    "prev": float(fields[4]),
                    "chg": float(fields[31]),
                    "pct": float(fields[32]),
                }
            except (ValueError, IndexError):
                logger.debug("腾讯美股字段解析失败跳过该标的: sym=%r", sym, exc_info=True)
                continue
    return out


def _last_pct(df: Any) -> str:
    if df is None or df.empty or "涨跌幅" not in df.columns:
        return "?"
    try:
        return f"{float(df.iloc[-1]['涨跌幅']):+.2f}%"
    except (TypeError, ValueError, IndexError):
        return "?"


def _to_date(v: Any) -> _dt.date | None:
    if v is None:
        return None
    s = str(v).strip()[:10]
    try:
        return _dt.date.fromisoformat(s)
    except ValueError:
        return None


def _clean(v: Any) -> str:
    """任意值 → 6 位裸码 (去 .SH/.SZ/.BJ); 非法 → 空串."""
    s = str(v or "").strip()
    upper = s.upper()
    for suf in _EXCHANGE_SUFFIXES:
        if upper.endswith(suf):
            s = s[: -len(suf)]
            break
    return s if len(s) == 6 and s.isdigit() else ""


#: 龙虎榜「营业部席位」补采上限：每日按 |龙虎榜净买额| 取前 N 只（2 次接口调用/只）
_LHB_SEAT_MAX_STOCKS = 40
#: 单只保留的席位数（按 |净额| 排序）
_LHB_SEAT_MAX_KEEP = 5


def _fetch_lhb_seats(
    code: str, ds: str, *, keep: int = _LHB_SEAT_MAX_KEEP
) -> list[dict[str, Any]] | None:
    """个股龙虎榜「交易营业部名称」明细（买入 + 卖出）→ 按 |净额| 取前 ``keep`` 条。

    接口 = akshare ``stock_lhb_stock_detail_em``（2026-09-13 实证可用：返回
    交易营业部名称/买入金额/卖出金额/净额/类型）。**失败或空 → None**（诚实缺失，
    不伪造；调用方按缺字段处理）。同一营业部在买入/卖出榜同时出现时按名称合并。
    """
    import akshare as ak

    merged: dict[str, dict[str, float]] = {}
    for flag in ("买入", "卖出"):
        try:
            df = ak.stock_lhb_stock_detail_em(symbol=code, date=ds, flag=flag)
        except Exception as e:  # 单档失败不静默：留痕后试下一档
            logger.info("营业部席位采集跳过 %s %s %s: %r", code, ds, flag, e, exc_info=True)
            continue
        if df is None or getattr(df, "empty", True):
            continue
        for _, row in df.iterrows():
            name = str(row.get("交易营业部名称") or "").strip()
            if not name:
                continue
            item = merged.setdefault(name, {"buy": 0.0, "sell": 0.0})
            for key, col in (("buy", "买入金额"), ("sell", "卖出金额")):
                try:
                    val = float(row.get(col))
                except (TypeError, ValueError):
                    logger.debug(
                        "席位金额不可解析, 跳过该列: name=%s col=%s val=%r", name, col, row.get(col)
                    )
                    continue
                if math.isfinite(val):
                    item[key] += val
    if not merged:
        return None
    out: list[dict[str, Any]] = [
        {
            "营业部": name,
            "买入金额": round(v["buy"], 2),
            "卖出金额": round(v["sell"], 2),
            "净额": round(v["buy"] - v["sell"], 2),
        }
        for name, v in merged.items()
    ]
    out.sort(key=lambda x: abs(float(x["净额"])), reverse=True)
    return out[: max(1, int(keep))]


def _num_or(v: Any, default: Any) -> str | None:
    """数值列 → str；新字段 default=None 时缺测/非有限值保持 JSON null。"""
    if default is None:
        try:
            return str(v) if math.isfinite(float(v)) else None
        except (TypeError, ValueError, OverflowError):
            return None
    if v is None:
        return str(default)
    try:
        if v != v:  # NaN 检测
            return str(default)
    except (TypeError, ValueError):
        return str(v)
    return str(v)


def _text_or_none(v: Any) -> str | None:
    """可选文本缺测保持 null，避免首次封板时间出现字面量 nan/inf。"""
    text = str(v).strip() if v is not None else ""
    return None if text.lower() in ("", "nan", "inf", "-inf", "<na>") else text


def _top_extra(extra: dict[str, Any]) -> dict[str, Any]:
    """把注册表 extra_fields 摊到 raw 顶层, 供 raw_to_document 收进 Document.extra.

    嵌套 extra 仍保留 (zt_pool/lhb 拆分记账读 raw['extra']['doc_type']).
    只嵌套不摊顶层 → extra_json_for 得到空 dict (第七圈 F0 实证).
    """
    return {k: v for k, v in extra.items() if k != "doc_type"}


#: 营业部质量排行统计列 (akshare stock_lhb_yybph_em, 2026-09-14 探针实测)
_YYBPH_COLS = (
    "上榜后1天-买入次数",
    "上榜后1天-平均涨幅",
    "上榜后1天-上涨概率",
    "上榜后2天-买入次数",
    "上榜后2天-平均涨幅",
    "上榜后2天-上涨概率",
    "上榜后3天-买入次数",
    "上榜后3天-平均涨幅",
    "上榜后3天-上涨概率",
    "上榜后5天-买入次数",
    "上榜后5天-平均涨幅",
    "上榜后5天-上涨概率",
    "上榜后10天-买入次数",
    "上榜后10天-平均涨幅",
    "上榜后10天-上涨概率",
)


def fetch_lhb_yybph(day: _dt.date | None = None) -> list[dict[str, Any]]:
    """龙虎榜营业部质量排行 (akshare stock_lhb_yybph_em, 当日截面) → raw.

    bc 名册「活跃 → 知名」升级的数据面第一步 (SPEC 20260912 §6.1/§14-2
    注记: 需质量分历史逐日积累, 无历史不代理伪造, 同 B11 纪律): 本 fetcher
    **只落盘不消费** —— 逐日落「近一月」营业部表现截面 (上榜后 1/2/3/5/10
    天买入次数/平均涨幅/上涨概率, 2026-09-14 起接线), 名册升级逻辑不动。

    接口无日期参数 (2026-09-14 真探针实证: 仅 symbol 窗口选择, 默认
    '近一月', 全市场 898 行; '全部' KeyError) → 注册表 backfill=L3
    (仅当日截面, 历史不可回溯, 与 hot_rank 同族), 回放由 run_batch 的
    L3 门跳过。
    """
    import akshare as ak

    day = business_day(day)
    if not hasattr(ak, "stock_lhb_yybph_em"):
        logger.warning("akshare 缺 stock_lhb_yybph_em, 营业部质量排行降级空列表")
        return []
    try:
        df = ak.stock_lhb_yybph_em()
    except Exception as e:
        # 上抛 fail-visible (2026-09-15 增量审计 IE-4): 本源 backfill=L3 (仅当日
        # 截面, 历史不可回溯) —— 失败日截面**永久缺失**, 吞异常返回空列表会让
        # _fetch 记 ok=True + n_rows=0 假绿行, 且次日无以补 (与证券报族
        # 「宁可红得可见」契约一致; _fetch 捕获后记健康度红 + fail_note)。
        raise RuntimeError(f"营业部质量排行采集失败: {e}") from e
    if df is None or getattr(df, "empty", True):
        return []
    out: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        try:
            name = str(row.get("营业部名称") or "").strip()
            if not name:
                continue
            extra = {k: _num_or(row.get(k), "") for k in _YYBPH_COLS}
            url = (
                f"lhbyybph://{day.isoformat()}/"
                f"{hashlib.sha256(name.encode('utf-8')).hexdigest()[:8]}"
            )
            out.append(
                {
                    "url": url,
                    "title": f"营业部质量: {name} (近一月)",
                    "content": (
                        f"上榜后1天买入 {extra.get('上榜后1天-买入次数', '')} 次 / "
                        f"上涨概率 {extra.get('上榜后1天-上涨概率', '')}%; "
                        f"上榜后10天上涨概率 {extra.get('上榜后10天-上涨概率', '')}%"
                    ),
                    "publish_date": day.isoformat(),
                    "symbols": [],
                    "author": "龙虎榜",
                    "extra": extra,
                    **extra,
                }
            )
        except Exception as e:
            logger.warning("营业部质量排行单行合成失败, 跳过: %s", e)
    return out


__all__ = ["fetch_irm", "fetch_jgdy", "fetch_lhb_yybph", "fetch_overseas_us", "fetch_zt_lhb"]
