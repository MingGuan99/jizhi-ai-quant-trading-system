"""S 级实时通道 (v4 §5 / 信息源扩容 SPEC §8/§9) — 盘中快讯单轮扫描.

设计 (短命进程模式, 计划任务每分钟触发):
- 信息时段 07:00-23:00 **每日**采集 (SPEC §8.1, D3): 交易分钟
  (交易日 09:30-15:00) 每 1 分钟一轮, 其余信息时段每 3 分钟一轮
  (schtasks 仍每分钟触发, 进程内节奏分层);
- 快讯滚动流 (THS+新浪+金十+wscn 四路) + 新华社电稿通道 (xinhua_roll);
- 附加腿 (2026-11-25): 生产入口注入欧美要闻中文通道 (investing_cn 英为财情 /
  overseas_media_cn 欧美媒体中文网经本机代理), 欧美消息常领先国内二手聚合;
  独立健康度/水位/应采观测面 (见 :func:`default_extra_legs`);
- 水位线深回看 (SPEC §8.2): published_at 时间戳水位线替代「最新页」,
  缺口自动扩窗回补 (min 30min 窗口 ∪ 水位线-5min), 消灭隔夜漏采;
- 归因接线 (SPEC §9.6): 每条新文档经 AttributionEngine L1 词典直提 +
  L2 题材成分映射 → doc_attribution 落库; S 级 + 高 impact 走分级队列
  H 通道 (即刻归因 + 可选 L3), 其余 L 通道 (归因只落库不烧 LLM);
- S 级判定 = 政策文号/国家级关键词 (attribution.is_s_level 唯一权威) +
  源站官方「重要」标记; 方向复核可选 LLM (classify_fn);
- 全链路 dry-run: 只落库/推送展示, 不下单不接交易通道 (研究域契约 9).

用法: python -m my_trader_pkg.intel.live_scan [--once] (心跳写 heartbeat/live.json)
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import sys
from collections.abc import Callable, Sequence
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ, parse_iso_cn
from my_trader_pkg.market.trading_session import is_trading_day

logger = logging.getLogger("intel.live_scan")

_INFO_START = _dt.time(7, 0)
_INFO_END = _dt.time(23, 0)
_TRADE_START = _dt.time(9, 30)
_TRADE_END = _dt.time(15, 0)

# S 级判定唯一权威在 attribution.is_s_level (政策文号 + 国家级关键词);
# 本模块重新导出保消费方单一入口 (authority_sources 铁律: 同语义单实现)
# R2-B2: E402 noqa 消除 (模块级 import 先于常量无依赖, 棘轮减负)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel import policy_turn
from my_trader_pkg.intel.attribution import is_s_level as _is_s_level

# 2026-10-06 #4 阶段 3: 判据实现体已上收到唯一咽喉 ``store.insert_document`` ——
# 本名是**转发别名** (不是第二个 def), 全仓 ``def content_identity`` 仍只有 store.py
# 一处。保留本名的 import 路径只因两条链的历史引用与既有测试。
from my_trader_pkg.intel.store import content_identity as content_identity

# 水位线深回看安全余量 (分钟): 回看起点再提前, 防边界重发漏采
_WM_MARGIN_MINUTES = 5
# 单轮处理条数上限: 超出部分留下轮 (水位线保证不丢, 防突发洪峰拖死分钟节奏)
_MAX_PER_RUN = 80
# 归因补处理单轮上限 (2026-10-15): **不新造预算算法/阈值** —— 默认沿用采集侧同口径
# 的单轮限流常量, 并允许配置上限进一步收紧 (取小), 防补处理挤占本轮采集节奏。
_MAX_ATTR_RECOVERY_PER_RUN = _MAX_PER_RUN
# 单文档归因重试预算 (次): 全部尝试 (首轮主循环 + 历轮补处理) 累计达上限转
# `exhausted` (待人工处置, 不再自动重试)。计数持久在 `doc_attribution_state.attempts`
# —— **不是**内存失败列表; 默认给 3 次, 使「一轮内失败一次」的瞬时故障下一轮可自愈。
_MAX_ATTR_ATTEMPTS = 3
# 失败记账三态 (见 `_note_attribution_failure`): 落状态行 / 无状态行(历史或替身) / 状态写入失败
_ATTR_FAIL_TRACKED = "tracked"
_ATTR_FAIL_UNTRACKED = "untracked"
_ATTR_FAIL_WRITE_FAILED = "write_failed"


def _retryable_attr_states() -> tuple[str, ...]:
    """可恢复状态枚举 —— **唯一源**在 `store.ATTRIBUTION_STATES_RETRYABLE` (延迟导入).

    本模块不自造第二套状态字面量 (authority_sources 铁律: 同语义单实现)。
    """
    from my_trader_pkg.intel.store import ATTRIBUTION_STATES_RETRYABLE

    return ATTRIBUTION_STATES_RETRYABLE


def _attr_exhausted_count(st: Any) -> int:
    """取 `exhausted` 处理状态行数; 存储替身无该能力时恒 0 (不向替身外扩契约).

    与既有 `insert_document_tracked` 对 `identity_merged_docs` 的「按能力取值」同纪律:
    只为观测面, 缺能力不构成链路失败。**不吞异常**: 真存储的计数查询失败应当上抛
    (同一连接后续写入同样会失败), 不得静默把「查不到」伪装成 0。
    """
    counter = getattr(st, "attribution_state_counts", None)
    if not callable(counter):
        return 0
    return int(counter().get("exhausted", 0))


def _insert_document_tracked_pending(st: Any, rec: dict[str, Any]) -> bool:
    """落库并登记「归因待处理」; 最小存储替身无新能力时退回裸落库 (行为等价).

    生产 :class:`IntelStore` 走 `insert_document_with_attribution` (**落库 + pending
    同事务**, 无状态窗口); 只有 `insert_document` 的替身退回它 —— 与既有
    `insert_document_tracked` 适配器同款「按能力降级、不外扩替身契约」纪律。
    """
    dual = getattr(st, "insert_document_with_attribution", None)
    if callable(dual):
        return bool(dual(rec, attribution_pending=True))
    return bool(st.insert_document(rec))


def _recover_pending_attributions_enabled(st: Any) -> bool:
    """存储是否具备归因状态面 (无可恢复面时补处理整体跳过, 不打断采集轮)."""
    return callable(getattr(st, "attribution_pending_docs", None))


def _mark_attribution_done(st: Any, doc_id: str) -> bool:
    """标记归因完成; 替身无该能力时跳过 (不外扩替身契约)."""
    marker = getattr(st, "mark_attribution_done", None)
    if not callable(marker):
        return False
    try:
        marker(doc_id)
    except Exception:
        logger.warning("归因完成状态写失败 (观测面): %s", doc_id, exc_info=True)
    return True


def _note_attribution_failure(st: Any, doc_id: str, error: str, max_attempts: int) -> str:
    """记一次归因失败, 返回三态: `_ATTR_FAIL_TRACKED` / `_ATTR_FAIL_UNTRACKED` /
    `_ATTR_FAIL_WRITE_FAILED` (不用布尔默认值把「写失败」与「无状态行」压成同一事实).

    **本函数绝不抛**: 它在 `except` 分支里调用 —— 若因存储缺能力再抛, 异常会穿透
    本轮循环, 正是 R3-06 要防的「单条失败炸整批」。
    """
    note = getattr(st, "note_attribution_failure", None)
    if not callable(note):
        return _ATTR_FAIL_UNTRACKED
    try:
        status = note(doc_id, error=error, max_attempts=max_attempts)
    except Exception:
        logger.error("归因失败状态写失败 (状态面受损): %s", doc_id, exc_info=True)
        return _ATTR_FAIL_WRITE_FAILED
    return _ATTR_FAIL_TRACKED if status else _ATTR_FAIL_UNTRACKED


def _flush_store(st: Any) -> None:
    """提交挂起状态写; 替身无 flush 时跳过 (其写方法自带提交)."""
    flush = getattr(st, "flush", None)
    if callable(flush):
        flush()


def in_info_session(now: _dt.datetime) -> bool:
    """信息时段判定 (SPEC §8.1): 每日 07:00-23:00, 与交易日无关."""
    return _INFO_START <= now.time() <= _INFO_END


def in_trading_session(now: _dt.datetime) -> bool:
    """交易分钟判定 (节奏分层用): 交易日 09:30-15:00 每 1 分钟一轮."""
    return is_trading_day(now) and _TRADE_START <= now.time() <= _TRADE_END


def should_scan(now: _dt.datetime, info_interval_minutes: int = 3) -> bool:
    """本轮是否执行采集 (节奏分层): 交易分钟恒执行, 其余信息时段取模."""
    if not in_info_session(now):
        return False
    if in_trading_session(now):
        return True
    return now.minute % info_interval_minutes == 0


def fetch_latest_flash(
    cfg: Any,
    st: Any,
    today: _dt.date,
    *,
    stats: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """默认抓取: gov_flash 四路 (水位线窗口).

    水位线深回看: since = min(now-30min, watermark-5min); 轮末水位线由
    run_live_scan 写回. 单源失败降级 (fetcher 内部), 整路挂由调用方记红.
    新华社电稿通道不在此函数 (run_live_scan 内独立抓取, 独立健康度与
    shadow 闸).

    可达深度下限 (2026-10-15 P0 前置修复): 上式对**陈旧锚点无下界** —— 生产
    实证 ``gov_flash`` 锚点停在 2026-10-06 而当轮 10-15, 启用盘中链后首轮即
    拉 9 天窗。金十 ``fetch_flash`` 以 ``_MAX_PAGES=120`` 向历史翻页
    (``REACH_DAYS=4`` 天即「必越界」界), 越窗部分满 120 页空翻后**静默丢弃**:
    既白烧单轮预算, 又不留任何痕迹。故 since 钳到 ``now-(REACH_DAYS-1)天`` ——
    **只抬下限**: 正常小时窗 (now-live_lookback_minutes) 新于该下限时零影响。
    命中时向可选 ``stats['reach_clamped']`` 记一笔 (心跳可见)。
    """
    from my_trader_pkg.intel.fetchers_gov import fetch_gov_flash
    from my_trader_pkg.intel.fetchers_jin10 import REACH_DAYS

    now = _dt.datetime.now(tz=CN_TZ)
    since = now - _dt.timedelta(minutes=cfg.live_lookback_minutes)
    wm = st.watermark_ts_get("gov_flash")
    if wm:
        # 水位线 naive/aware 归一 (快讯四路 published_at 混装: 金十/新浪裸串、
        # THS/wscn 带 +08:00; naive 与 aware 直接比较必 TypeError 且
        # except ValueError 拦不住 → 整轮 fetch 失败; #4913 覆盖 #4902
        # 本修后 2026-09-11 复发实证 live 链 09-09 09:54 起整轮失败);
        # 未来时间戳钳制: 源时钟漂移/编辑标错时不压制深回看
        wm_dt = parse_iso_cn(wm)
        if wm_dt is None:
            # 留痕不静默: 不可解析水位按默认窗口
            logger.debug("live_scan 水位解析失败 (%r), 按默认窗口", wm)
        else:
            if wm_dt > now:
                wm_dt = now
            if wm_dt < since:
                since = wm_dt - _dt.timedelta(minutes=_WM_MARGIN_MINUTES)
    # 可达深度下限钳制 (2026-10-15): 上面的深回看式子对陈旧锚点**无下界**, 会
    # 让整轮去够金十根本翻不到的历史窗 (满页空翻 + 超窗静默丢弃); 且 capped 一
    # 触发又冻结水位推进, 两力合成自锁死。钳下限即同时解开这两端。
    reach_floor = now - _dt.timedelta(days=REACH_DAYS - 1)
    if since < reach_floor:
        since = reach_floor
        if stats is not None:
            stats["reach_clamped"] = stats.get("reach_clamped", 0) + 1
    source_status: dict[str, bool] = {}
    source_health: dict[str, bool] = {}
    rows = fetch_gov_flash(until=today, since=since, status=source_status, health=source_health)
    if stats is not None:
        stats["flash_source_status"] = source_status
        stats["flash_source_health"] = source_health
    return rows


def _make_rec(raw: dict[str, Any], today: _dt.date) -> dict[str, Any] | None:
    """raw → documents 记录 (幂等键 sha256(url|title|**权威发布日**)).

    键的日期分量取 ``publish_date`` 优先（**禁取采集时刻** —— 逐日翻新会让同一
    文章每天生成新 doc_id, 2026-09-13 24h 审计）。

    源推导: 显式 `_src` 标记 > 注册表 `site_id` > :func:`sid_from_url`
    (URL 归属唯一权威, 2026-10-06 决策 1: scheme 优先、host 次之, 残余 = gov_flash)
    —— 禁靠 author 猜测 (新浪 media_name 转发新华社通稿时="新华社", 会误判
    xinhua_roll, 2026-09-08 审计 P0-2)。
    """
    from my_trader_pkg.intel.source_registry import SOURCES

    title = str(raw.get("title") or "")
    if not title:
        return None
    url = str(raw.get("url") or "")
    # R2-B2: 时戳分量取日期粒度 —— THS 直连形态 (分钟级 published_at) 与
    # akshare 兜底形态 (仅 publish_date) 对同一快讯须生成同一键, 否则主备
    # 切换后同快讯双入库、S 级双计。
    # 2026-09-13 24h 审计: 日期分量取**权威发布日 publish_date** 优先 —— 原序
    # 优先 published_at, 过去该字段对部分源曾是采集时刻，逐日翻新 ⇒ 同一篇文章在首页过夜即生成新
    # doc_id → 跨日重复入库 (生产实证: 617 行/293 url, 133 组跨日重复; 对照
    # cctv_roll 同窗口 0 重复)。其余 11 个源 publish_date 与 published_at 日期
    # 逐行一致 (生产库实测零不一致) ⇒ 本次调序对其**行为不变**; publish_date
    # 缺失时才回落 published_at (金十/新浪裸串形态), 与旧行为一致。
    key_ts = str(raw.get("publish_date") or raw.get("published_at") or "")[:10]
    key_src = f"{url or '?'}|{title}|{key_ts}"
    explicit = str(raw.get("_src") or "")
    site_id = str(raw.get("site_id") or "")
    if explicit:
        source_id = explicit
    elif site_id in SOURCES:
        source_id = site_id
    else:
        # URL 归属**唯一权威** (2026-10-06 决策 1): 原实现在此处硬编码
        # jin10/xinhua+news.cn + 其余 gov_flash, 与 run_batch 的同名推导互不相同
        # ⇒ 同一 raw 走两链得不同 source_id/doc_type。现两链同调 sid_from_url。
        # 残余 (判不出) 仍归 gov_flash —— 本通道的合并聚合桶, **不新增 unknown 源**。
        from my_trader_pkg.intel.source_registry import sid_from_url

        source_id = sid_from_url(url) or "gov_flash"
    spec = SOURCES.get(source_id)
    return {
        "doc_id": f"live-{hashlib.sha256(key_src.encode('utf-8')).hexdigest()[:16]}",
        "source": "news",
        "url": url or f"gov-flash://{title[:20]}",
        "title": title,
        "content": str(raw.get("content") or "")[:800],
        "publish_date": str(raw.get("publish_date") or ""),
        "published_at": str(raw.get("published_at") or raw.get("publish_date") or ""),
        "symbols": [],
        "event_kind": "快讯",
        "direction": "中性",
        "source_id": source_id,
        "doc_type": spec.doc_type if spec else "flash",
        # 审计 P2 (2026-09-09): 权威三态 —— 显式源 ( _src / site_id) 给 spec 权威;
        # url 域特征推导的聚合路置 None, 批量链走 authority_for 厂商映射
        # (author 仅属聚合厂商元数据, 不参与源推导, 防「新华社」误判 xinhua_roll)。
        "authority": (spec.authority if spec else 0.5)
        if (explicit or site_id in SOURCES)
        else None,
        "author": str(raw.get("author") or ""),
    }


def _attribute_round(
    engine: Any,
    st: Any,
    rec: dict[str, Any],
    *,
    today: _dt.date,
    stats: dict[str, Any],
    s_levels: list[dict[str, Any]],
    classify_fn: Any,
    s_level_override: bool | None,
    max_attempts: int,
) -> str:
    """单文档归因 + 下游效果 + 处理状态落库 (首轮与补处理**同一段代码**).

    返回处理状态: ``done`` (归因按契约完成, 含噪声/合法零命中) / ``skipped``
    (S 级方向复核丢弃 —— 同样属「已按契约处理」) / ``failed`` (抛异常).

    **R3-06 纪律保留**: 归因异常绝不穿透本轮 (单条失败不炸整批); 新增的是失败事实的
    **持久化** (`note_attribution_failure`) 与可恢复状态, 不是删掉异常捕获后重新抛错。

    调用方保证状态行已存在 (`insert_document_with_attribution(attribution_pending=True)`
    在落库同事务内写 pending), 故 `note_attribution_failure` 恒有行可记;
    `s_level_override` 显式传入, 使首轮 (`is_s_level or raw.important`) 与恢复路径
    (`is_s_level`) 的分级口径来源可辨 (恢复路径无原始 raw 标记);
    `max_attempts` 由调用方按同一预算口径传入 (首轮与补处理同源, 不各算一套)。
    """
    from my_trader_pkg.intel.attribution import association_codes

    s_level = s_level_override if s_level_override is not None else _is_s_level(rec["title"])
    try:
        attr = engine.attribute(rec, today=today, llm=s_level, stats=stats)
    except Exception as exc:
        stats["attr_failed"] = stats.get("attr_failed", 0) + 1
        # 失败事实**落库**(不是只活在 stats 里): 同文档下轮/新进程可被补处理。
        # 三态: untracked = 该文档无状态行 (历史遗留/替身无能力) ⇒ **不**凭空造失败事实;
        # write_failed = 状态写入本身失败 (状态面受损, 必须与「无状态行」区分开)。
        failed_note = _note_attribution_failure(
            st, rec["doc_id"], f"{type(exc).__name__}: {exc}", max_attempts
        )
        _flush_store(st)
        if failed_note == _ATTR_FAIL_UNTRACKED:
            stats["attr_failed_untracked"] = stats.get("attr_failed_untracked", 0) + 1
        elif failed_note == _ATTR_FAIL_WRITE_FAILED:
            stats["attr_state_write_failed"] = stats.get("attr_state_write_failed", 0) + 1
        logger.warning("归因失败, 跳过该条: %s", rec["title"][:50], exc_info=True)
        return "failed"
    # 正常返回 = 归因**按契约完成** (零命中/噪声过滤同样完成, 不按 doc_attribution 行数判)
    _mark_attribution_done(st, rec["doc_id"])
    _flush_store(st)
    if attr["mentions"]:
        stats["attr_dict"] += len(attr["mentions"])
    if attr["beneficiaries"]:
        stats["attr_theme"] += 1
    if attr["llm_used"]:
        stats["attr_llm"] += 1
    codes = association_codes(attr)
    if codes and codes != list(rec.get("symbols") or []):
        st.update_document_symbols(rec["doc_id"], codes)
        stats["attr_symbols_written"] = stats.get("attr_symbols_written", 0) + 1
    lv = (
        "attr_s" if attr.get("s_level") else ("attr_a" if attr.get("priority") == "H" else "attr_l")
    )
    stats[lv] = stats.get(lv, 0) + 1
    if not s_level:
        return "done"
    direction = "利好"
    if classify_fn:
        try:
            direction = classify_fn(rec["title"])
        except Exception:
            stats["s_classify_failed"] = stats.get("s_classify_failed", 0) + 1
            logger.warning("S 级方向复核失败, 跳过该条: %s", rec["title"][:50], exc_info=True)
            return "skipped"
        if direction != "利好":
            return "skipped"
    stats["s_level"] += 1
    top_code = ""
    if attr["beneficiaries"]:
        top_code = max(attr["beneficiaries"], key=lambda b: b["conf"])["code"]
    s_levels.append(
        {
            "code": top_code,
            "title": rec["title"][:80],
            "url": rec["url"],
            "beneficiaries": attr["beneficiaries"][:5],
            "themes": attr["themes"],
            "novelty": attr["novelty"],
        }
    )
    try:
        st.insert_s_level(rec["url"], top_code, rec["title"][:80], direction="利好")
    except Exception:
        stats["s_level_insert_failed"] = stats.get("s_level_insert_failed", 0) + 1
        logger.warning("S 级落库失败: %s", rec["title"][:50], exc_info=True)
    return "done"


def _recover_pending_attributions(
    cfg: Any,
    st: Any,
    engine: Any,
    *,
    today: _dt.date,
    stats: dict[str, Any],
    s_levels: list[dict[str, Any]],
    classify_fn: Any,
    max_attempts: int,
) -> None:
    """有界、幂等的归因补处理 (首轮失败 / 落库后中途退出 → 下一轮或新进程自愈).

    可恢复面 = `doc_attribution_state.status ∈ ATTRIBUTION_STATES_RETRYABLE`
    (pending/failed); `done` 不重加工, `exhausted` 不再自动重试, **无状态行的历史文档
    不补算** (历史限制) 只计数。边界: 单轮条数上限 = `_MAX_ATTR_RECOVERY_PER_RUN`
    (沿用采集侧同口径单轮限流常量); 单文档尝试上限 = `_MAX_ATTR_ATTEMPTS` (调用方传入,
    首轮与补处理同源)。LLM 预算仍由既有 `attribution_daily_cap` / `monthly_budget_yuan`
    护栏在 `run_l3` 内裁决 (**不修改预算算法与阈值**)。

    恢复记录取自 `documents` 既有行 (不重复插入), 归因产物经既有主键
    `(doc_id, attr_kind, theme_id, code)` upsert ⇒ 重试不累积重复归因行;
    `documents.symbols` 回写为幂等赋值, 重复处理不产生重复下游效果。
    """
    if not _recover_pending_attributions_enabled(st):
        # 最小存储替身 (无归因状态面): 无「已落库未完成」事实面可恢复, 如实跳过
        logger.debug("存储无归因状态面, 本轮跳过补处理")
        return
    cap = _MAX_ATTR_RECOVERY_PER_RUN
    # 单轮条数边界: `cap` 交给状态查询 (LIMIT); 每文档单轮至多补处理 1 次 ⇒
    # 「本轮尝试数 ≤ cap」由查询上限直接保证, 无需二次计数。
    pending = st.attribution_pending_docs(limit=cap)
    for doc_id in pending:
        row = st.attribution_state_get(doc_id)
        status, attempts = row if row is not None else ("", 0)
        if status not in _retryable_attr_states():
            continue
        if attempts >= max_attempts:
            stats["attr_recovery_exhausted_skip"] = stats.get("attr_recovery_exhausted_skip", 0) + 1
            continue
        rec = st.document_rec_for_attribution(doc_id)
        if rec is None:
            # 状态行悬空 (documents 行不存在): 如实计数, 不伪造处理结果
            stats["attr_recovery_orphan"] = stats.get("attr_recovery_orphan", 0) + 1
            _note_attribution_failure(st, doc_id, "missing_document", max_attempts)
            _flush_store(st)
            continue
        stats["attr_recovery_attempted"] = stats.get("attr_recovery_attempted", 0) + 1
        outcome = _attribute_round(
            engine,
            st,
            rec,
            today=today,
            stats=stats,
            s_levels=s_levels,
            classify_fn=classify_fn,
            # 恢复路径没有原始 raw 的 `important` 标记 (采集侧事实, 未落 documents),
            # 故只用 is_s_level 权威判定 —— 与首轮 `is_s_level(title) or raw.important`
            # 相比只可能**少**触发 S 级推送, 不会误升; 如实登记为恢复路径的已知限制。
            s_level_override=_is_s_level(rec["title"]),
            max_attempts=max_attempts,
        )
        if outcome == "failed":
            stats["attr_recovery_failed"] = stats.get("attr_recovery_failed", 0) + 1
        else:
            stats["attr_recovery_ok"] = stats.get("attr_recovery_ok", 0) + 1
            if outcome == "skipped":
                stats["attr_recovery_s_dropped"] = stats.get("attr_recovery_s_dropped", 0) + 1


#: 附加腿 = (source_id, fetcher); fetcher 形参同滚动流族 ``(until, *, expected_sink=None)``。
LiveLeg = tuple[str, Callable[..., Any]]


def default_extra_legs() -> tuple[LiveLeg, ...]:
    """生产入口注入的附加腿 (2026-11-25 欧美要闻中文通道).

    只由 :func:`main` 注入 —— :func:`run_live_scan` 的 ``extra_legs`` 默认空, 既有
    调用方 (含测试替身) 行为逐项不变、零新增触网。登记见注册表 ``investing_cn`` /
    ``overseas_media_cn`` (后者经本机代理, 代理不可用只记该腿红)。
    """
    from my_trader_pkg.intel.fetchers_western import fetch_investing_cn, fetch_overseas_media

    return (
        ("investing_cn", fetch_investing_cn),
        ("overseas_media_cn", fetch_overseas_media),
    )


def _record_live_expected(
    st: Any,
    stats: dict[str, Any],
    entries: list[dict[str, Any]],
    *,
    source_id: str,
    today: _dt.date,
) -> None:
    """live 轮询的应采条目落库 (只登记本轮**新暴露**条目; 容错不断轮询).

    全量扫描条数记 ``expected_<sid>_seen``; 先按主键前缀取当日已登记键集, 查询失败
    只降级为空集 (回到幂等 upsert, 不丢观测面)。落库与 ``_error`` 计数走批侧单点
    ``run_batch._record_expected_from_listing``。
    """
    stats[f"expected_{source_id}_seen"] = len(entries)
    known_keys: set[str] = set()
    if entries:
        try:
            known_keys = {
                str(row["item_key"])
                for row in st.query_rows(
                    "SELECT item_key FROM expected_items WHERE biz_date=? AND source_id=?",
                    (today.isoformat(), source_id),
                )
            }
        except Exception as e:  # 查询失败只降级为空集 ⇒ 回到幂等 upsert (不丢观测面)
            logger.warning("%s 已登记应采键查询失败, 本轮按全量 upsert: %s", source_id, e)
            known_keys = set()
    from my_trader_pkg.intel.run_batch import _record_expected_from_listing

    _record_expected_from_listing(
        st,
        stats,
        entries,
        source_id=source_id,
        biz_date=today,
        batch="live",
        known_keys=known_keys,
    )


def _call_fetcher_with_sink(fetch_fn: Any, today: _dt.date, sink: list[dict[str, Any]]) -> Any:
    """调用滚动流 fetcher 并透传应采 sink (2026-10-15 覆盖扩源).

    复用批侧单点 ``run_batch._call_with_expected_sink``: 只在目标**可接受**该关键字时
    透传, 否则按原形参调用 —— 既有测试替身 (``lambda until=None`` / 只声明旧形参的
    假模块) 一律不受影响。懒导入避免模块级循环 (run_batch 不反向依赖 live_scan)。
    """
    from my_trader_pkg.intel.run_batch import _call_with_expected_sink

    return _call_with_expected_sink(fetch_fn, until=today, expected_sink=sink)


def run_live_scan(
    cfg: Any,
    *,
    store: Any = None,
    today: _dt.date | None = None,
    fetcher_fn: Any = None,
    classify_fn: Any = None,
    extra_legs: Sequence[LiveLeg] = (),
) -> dict[str, Any]:
    """单轮扫描 (含归因 + 归因补处理). 返回 {ok, stats, s_levels}.

    ``extra_legs``: 附加滚动流腿 (默认空; 生产入口注入 :func:`default_extra_legs`)。
    每腿独立 shadow 闸 / 健康度 / 水位 / 应采观测面, 单腿失败只降级该腿。
    """
    from my_trader_pkg.intel.attribution import AttributionEngine
    from my_trader_pkg.intel.source_registry import in_shadow
    from my_trader_pkg.intel.store import IntelStore

    today = business_day(today)
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    stats: dict[str, Any] = {
        "seen": 0,
        "new": 0,
        "s_level": 0,
        "attr_dict": 0,
        "attr_theme": 0,
        "attr_llm": 0,
    }
    # 默认取数腿把本轮 stats 传下去: 让「锚点陈旧 ⇒ since 被钳到可达下限」在心跳
    # 里可见 (观测字段 reach_clamped)。显式注入的 fetcher_fn 替身照旧不传。
    fn = fetcher_fn or (lambda: fetch_latest_flash(cfg, st, today, stats=stats))
    s_levels: list[dict[str, Any]] = []
    try:
        shadow_list = tuple(getattr(cfg, "shadow_sources", ()) or ())
        if in_shadow("gov_flash", today, shadow_list):
            return {"ok": True, "stats": stats, "s_levels": [], "note": "source_shadow"}
        if "gov_flash" in st.degraded_sources():
            st.record_source_health("gov_flash", "live", today, False, note="degraded_skip")
            return {"ok": True, "stats": stats, "s_levels": [], "note": "source_degraded"}
        seen_raws: list[dict[str, Any]] = []
        run_ok = True
        try:
            seen_raws = list(fn())
        except Exception as e:
            run_ok = False
            logger.warning("快讯滚动流单轮失败: %s", e, exc_info=True)
        # R3-20 修复 (2026-09-13, 三轮审计 S3): 记 gov_flash 健康度必须用**本通道**
        # 行数。原实现传 stats["seen"] —— 那是 gov_flash + xinhua_roll + cctv_roll
        # 的合并计数 (见下方 211/225 合并与 233 自增), 使该源 n_rows 变成全通道
        # 总数 → 下游 store.zero_row_sources(ok=1 且 n_rows 恒 0) → source_doctor
        # 的 silent_empty 段对 gov_flash 永不命中, 「静默空跑」观测面失效。
        # 此处冻结合并前的本通道计数 (对照正确口径: run_batch.py 按源过滤记账)。
        flash_n = len(seen_raws)
        engine = AttributionEngine(st, cfg)
        # 新华社电稿通道 (A2): 独立抓取 + 独立 shadow 闸 + 独立健康度
        # (2026-09-08 审计 P0-3: shadow 期旁路与失败仍记 ok 假绿防复发)
        xh_raws: list[dict[str, Any]] = []
        xh_ok = True
        xh_shadow = in_shadow("xinhua_roll", today, shadow_list)
        if not xh_shadow:
            try:
                from my_trader_pkg.intel.fetchers_xinhua import fetch_xinhua_roll

                xh_raws = fetch_xinhua_roll(until=today)
            except Exception as e:
                xh_ok = False
                logger.warning("新华社电稿通道单轮失败: %s", e, exc_info=True)
        seen_raws = [*seen_raws, *xh_raws]
        # 央视网滚动快讯通道 (2026-09-12 接入): 权威媒体双通道之另一半, 秒级
        # 发布时间 (focus_date); 独立 shadow 闸与独立健康度 (同 xh 通道纪律)
        cc_raws: list[dict[str, Any]] = []
        cc_ok = True
        # 应采条目 sink (2026-10-15 覆盖扩源): fetcher 只声明「列表页看见了什么」
        # (真事实), 键生成/落库在批侧单点完成; sink=None 语义由 fetcher 保证零变化。
        cc_expected: list[dict[str, Any]] = []
        cc_shadow = in_shadow("cctv_roll", today, shadow_list)
        if not cc_shadow:
            try:
                from my_trader_pkg.intel.fetchers_cctv_roll import fetch_cctv_roll

                cc_raws = _call_fetcher_with_sink(fetch_cctv_roll, today, cc_expected)
            except Exception as e:
                cc_ok = False
                logger.warning("央视网滚动快讯通道单轮失败: %s", e, exc_info=True)
        seen_raws = [*seen_raws, *cc_raws]
        # 附加腿 (2026-11-25, 欧美要闻等): 与 xh/cc 通道同纪律 —— 独立抓取、独立
        # shadow 闸、独立健康度; 失败只降级本腿 (记红), 不影响快讯主轮与其他腿。
        leg_ok: dict[str, bool] = {}
        leg_rows: dict[str, int] = {}
        leg_expected: dict[str, list[dict[str, Any]]] = {}
        for leg_sid, leg_fetch in extra_legs:
            if in_shadow(leg_sid, today, shadow_list):
                continue
            leg_sink: list[dict[str, Any]] = []
            leg_expected[leg_sid] = leg_sink
            leg_raws: list[dict[str, Any]] = []
            try:
                leg_raws = list(_call_fetcher_with_sink(leg_fetch, today, leg_sink))
                leg_ok[leg_sid] = True
            except Exception as e:
                leg_ok[leg_sid] = False
                logger.warning("附加腿 %s 单轮失败: %s", leg_sid, e, exc_info=True)
            leg_rows[leg_sid] = len(leg_raws)
            seen_raws = [*seen_raws, *leg_raws]
        # gov-watch 政务官网巡检 (A1) 已于 2026-09-12 拆为独立批
        # (run_batch --batch gov_watch; schtasks 30 分钟节拍 :05/:35 错峰,
        # 避开 preopen 07:30 腿)——原轮内 minute%30==0 触发会串行阻塞 S 级
        # 快讯轮 1-5 分钟/次 (生产实测 3.7h 仅完成 4 轮) 且有触发漂移静默
        # 跳过; 抓取/落库/归因由该批的 _process_news 全链承接, 本链不再参与。
        max_published: dict[str, str] = {}
        # 本轮快讯合并腿的最大 published_at。用途见水位线写回块的
        # 聚合锚点推进: gov_flash 桶自身几乎永不新增 (四路 raw 多经 URL 归属落到
        # jin10/ths_flash/wscn/sina 等自有 sid), 只有它需要另喂。
        run_max = ""
        # #4 阶段 3 (2026-10-06 上收): 判据已收口到**唯一咽喉**
        # ``IntelStore.insert_document`` (四项逐字节全同 ⇒ 复用已在库 doc_id、本链
        # 零写入; 任一不同 ⇒ 两条都留)。本链不再自建预装索引 / 不再自持判据 ——
        # 只经唯一适配器 ``insert_document_tracked`` 调用咽喉, 并按计数器差值记
        # ``dup_merged`` (键名与语义与上收前逐字一致)。
        # 边界不变: 不改 doc_id 生成 (live-/news- 世代语义保持, 不引入第三套前缀),
        # 不改既有行, 不写 doc_attribution/events, 不做历史迁移。
        # 2026-10-15 (归因补处理): 「采集落库」与「归因完成」分离 —— 落库与
        # `pending` 处理状态**同事务**写 (无状态窗口), 归因结果再置 `done`/`failed`;
        # 首轮失败的文档在下一轮经 `_recover_pending_attributions` 补处理,
        # **不再**因为 documents 里已有该行就永久跳过归因。
        pairs = [(raw, _make_rec(raw, today)) for raw in seen_raws]
        exhausted_before_round = _attr_exhausted_count(st)
        for index, (raw, rec) in enumerate(pairs):
            stats["seen"] += 1
            if rec is None:
                continue
            # 先限流再落库，避免余量提前占用幂等键、下轮永远跳过归因。
            if stats["new"] >= _MAX_PER_RUN:
                stats["capped"] = stats.get("capped", 0) + 1
                continue  # 洪峰截断: 剩余留下轮 (水位线保证不丢)
            # L1 词典直提先行: documents.symbols 写入 mention codes
            # (SPEC §9.7 契约: news 类 symbols 不再恒空)
            mentions = engine.mentions(rec["title"], rec["content"])
            if mentions:
                rec["symbols"] = [m["code"] for m in mentions]
            identity_before = int(getattr(st, "identity_merged_docs", 0))
            if not _insert_document_tracked_pending(st, rec):
                # 幂等: 已处理过 (doc_id 命中 / PIT 拒收 / 保守内容同一性命中)。
                # 处理状态另经 `pending`/`done` 判定, 不以 documents 是否存在为准;
                # `dup_merged` 口径与 ``insert_document_tracked`` 适配器逐字一致
                # (按咽喉计数器差值记「保守内容同一性命中」)。
                if int(getattr(st, "identity_merged_docs", 0)) > identity_before:
                    stats["dup_merged"] = stats.get("dup_merged", 0) + 1
                continue
            stats["new"] += 1
            sid = rec["source_id"]
            precise_time = rec["published_at"] if len(rec["published_at"]) > 10 else ""
            precise_dt = parse_iso_cn(precise_time)
            old_source_dt = parse_iso_cn(max_published.get(sid, ""))
            old_run_dt = parse_iso_cn(run_max)
            if precise_dt is not None and (old_source_dt is None or precise_dt > old_source_dt):
                max_published[sid] = precise_time
            if (
                index < flash_n
                and precise_dt is not None
                and (old_run_dt is None or precise_dt > old_run_dt)
            ):
                run_max = precise_time
            # 归因 (SPEC §9.6): L1/L2 同步; LLM 仅 S 级/高 impact (分级 H)
            # R3-06 修复保留: 归因异常只降级该条并计数, 不穿透整轮 (水位线写回 /
            # 源健康度记账 / 原始归档照常执行); 失败事实另落 `failed` 状态供补处理。
            # 重大政策转折点 (2026-12-05 用户裁决): 与 S 级归因并列、互不替代;
            # 识别/落库失败只计数不穿透 (同 R3-06 纪律), 不影响下方归因。
            policy_turn.record_if_turn(st, rec, stats)
            s_level = _is_s_level(rec["title"]) or bool(raw.get("important"))
            _attribute_round(
                engine,
                st,
                rec,
                today=today,
                stats=stats,
                s_levels=s_levels,
                classify_fn=classify_fn,
                s_level_override=s_level,
                max_attempts=_MAX_ATTR_ATTEMPTS,
            )
            # R3-06 修复 (2026-09-13, 三轮审计 S2): 原调用无 try —— 归因内部
            # (L2/L3 解析 LLM 文本) 任一异常都会穿透本轮循环, 使循环之后的
            # 水位线写回 / 源健康度记账 / 原始归档**整段被跳过** (整轮白跑,
            # 且 pythonw 无控制台时 traceback 不落文件)。单条失败只降级该条
            # 并计数, 与同文件 s_classify_failed / s_level_insert_failed 同纪律。
            # 该纪律与归因状态落库同在 `_attribute_round` 一处 (首轮/补处理同源)。
        # 归因补处理 (2026-10-15): 首轮失败或落库后中途退出的文档, 本轮按预算补处理。
        # 位置在水位线写回**之前**且不参与 `max_published` —— 补处理不推进采集水位。
        _recover_pending_attributions(
            cfg,
            st,
            engine,
            today=today,
            stats=stats,
            s_levels=s_levels,
            classify_fn=classify_fn,
            max_attempts=_MAX_ATTR_ATTEMPTS,
        )
        # 重试耗尽 (主循环首败即耗尽 / 补处理达上限) 只在本轮**新**出现时记一次,
        # 避免同一事实每轮重复累加 (失败/待处理/完成/耗尽四态可辨识)。
        exhausted_after_round = _attr_exhausted_count(st)
        exhausted_new = exhausted_after_round - exhausted_before_round
        if exhausted_new > 0:
            stats["attr_exhausted_this_round"] = exhausted_new
        # 水位线写回 (SPEC §8.2): 本轮已见最大 published_at.
        # 洪峰截断轮冻结推进 (2026-09-08 审计 P2): 被截条目若早于
        # 「已入库最大 ts − 回看窗」, 水位线跳前沿会把它们永久滑出
        # 下轮取数窗 (jin10 类分页源无全量自愈); 冻结一轮让下轮全量
        # 重取 + 幂等跳过, 代价仅一轮多拉.
        if not stats.get("capped") and today == _dt.datetime.now(tz=CN_TZ).date():
            flash_status = stats.get("flash_source_status", {})
            for sid, ts in max_published.items():
                source_ok = (
                    flash_status.get(sid, False)
                    if sid in flash_status
                    else leg_ok.get(
                        sid,
                        xh_ok if sid == "xinhua_roll" else cc_ok if sid == "cctv_roll" else False,
                    )
                )
                ts_dt = parse_iso_cn(ts)
                old_dt = parse_iso_cn(st.watermark_ts_get(sid))
                if source_ok and ts_dt is not None and (old_dt is None or ts_dt > old_dt):
                    st.watermark_ts_set(sid, ts)
            # 聚合锚点随轮推进 (2026-10-15 P0 前置修复, 消除自我锁死):
            # ``gov_flash`` 是四路合并桶, 而回看起点取 min(now-30min, wm-5min)
            # ⇒ 该桶陈旧即整轮拉深窗 (锚点停 2026-10-06 而当日 10-15, 首轮开 9 天
            # 窗)。本桶自身几乎永不新增 (raw 多经 URL 归属落自有 sid, 只有判不出
            # 归属的残余才落本桶), 原实现下锚点**自我锁死**: 永远不动 → 永远深窗
            # → 金十满页空翻触及 _MAX_PER_RUN 上限 → capped → 连按源水位推进
            # 也一起冻结。仅用四路合并腿的最大 published_at 喂本桶。
            # 仅在未截断轮 (截断轮冻结同上方纪律) 且 run_max 可解析时写; 比较走
            # 解析后的时间戳 (桶内混装裸串/带偏移形态, 裸串比大小会得出错误序)。
            run_max_dt = parse_iso_cn(run_max)
            from my_trader_pkg.intel.fetchers_gov import GOV_FLASH_SOURCE_IDS

            required = GOV_FLASH_SOURCE_IDS
            if (
                run_ok
                and required <= flash_status.keys()
                and all(flash_status[s] for s in required)
                and run_max_dt is not None
            ):
                anchor_dt = parse_iso_cn(st.watermark_ts_get("gov_flash"))
                if anchor_dt is None or run_max_dt > anchor_dt:
                    st.watermark_ts_set("gov_flash", run_max)
        # 每 run 每源一条记账 (零新文档也记账, 失败可见性契约)
        # 六缺口⑤(b) 补赋值点: 三个直连调用按 (ok, 本通道行数) 自洽声明
        # silent_empty —— 「成功但零行」过去在该列恒 0, 观测面不可见。
        # 聚合桶只要仍有一路请求成功就可继续采集；各路失败和完整性分别保留在 stats。
        # 否则单路连续失败会把整个桶自动降级，连带停掉仍健康的源。
        flash_health = stats.get("flash_source_health")
        st.record_source_health(
            "gov_flash",
            "live",
            today,
            run_ok and (flash_health is None or any(flash_health.values())),
            n_rows=flash_n,
            silent_empty=run_ok and flash_n == 0,
        )
        if not xh_shadow:
            st.record_source_health(
                "xinhua_roll",
                "live",
                today,
                xh_ok,
                n_rows=len(xh_raws),
                silent_empty=xh_ok and len(xh_raws) == 0,
            )
        if not cc_shadow:
            st.record_source_health(
                "cctv_roll",
                "live",
                today,
                cc_ok,
                n_rows=len(cc_raws),
                silent_empty=cc_ok and len(cc_raws) == 0,
            )
        for leg_sid, ok in leg_ok.items():
            st.record_source_health(
                leg_sid,
                "live",
                today,
                ok,
                n_rows=leg_rows[leg_sid],
                silent_empty=ok and leg_rows[leg_sid] == 0,
            )
        # cctv_roll 应采条目落库 (2026-10-15 覆盖扩源; 漏采/时效校准契约 §6) ——
        # live 是分钟级轮询, 与批侧「每批全量重写」不同: 先用一次**主键前缀**查询
        # (biz_date, source_id) 取当日已登记条目键集 (O(当日该源行数), 走 PK 索引),
        # 只把本轮列表页**新暴露**的条目交给 ``record_expected_items`` 幂等 upsert;
        # 全量扫描条数另记 ``expected_cctv_roll_seen`` (观测面), ``expected_cctv_roll``
        # = 本轮新登记数。容错单点: 记录失败只 warning + ``expected_cctv_roll_error``,
        # 绝不断 live 轮询 (与采集主链、源健康度记账、归档互不污染)。
        # 时间语义由 fetcher 保证: ``focus_date`` 秒级 ⇒ minute; 缺失 ⇒ none (绝不拿
        # 采集墙钟冒充源侧发布时间; 契约 §4 禁则)。
        _record_live_expected(st, stats, cc_expected, source_id="cctv_roll", today=today)
        for leg_sid, leg_sink in leg_expected.items():
            _record_live_expected(st, stats, leg_sink, source_id=leg_sid, today=today)
        from my_trader_pkg.intel import raw_archive

        raw_archive.archive_raws(cfg, "gov_flash", today, seen_raws)
        # 转折点飞书投递放在本轮记账/归档之后: 渠道慢或失败不拖累采集主链;
        # 未确认送达的留 pending, 下一轮 (≤1 分钟) 重试。
        policy_turn.deliver_pending(st, stats)
        return {"ok": True, "stats": stats, "s_levels": s_levels}
    finally:
        if own_store:
            st.close()


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", default=True)
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import ensure_basic_logging, _INTEL_BATCH_LOG_FORMAT

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # R2-B2: pythonw 无控制台守卫 (#4834 同族) —— live_scan 独立 pythonw 进程
    # (intel_live.bat), 其 fetch 链含不经 ths_fetch._call 咽喉的裸 akshare 调用
    # (fetchers_gov 新浪路/THS 兜底路), stdout=None 写 tqdm 会 AttributeError
    # 被内层 except 吞掉 → 实时链静默缩水; 进程级守卫幂等零介入
    from my_trader_pkg.intel.headless_stdio import ensure_headless_stdio

    ensure_headless_stdio()
    # 实时链日志落盘 (2026-09-11): pythonw 隐藏运行无 stderr, 水位线 TypeError
    # 曾致整轮静默失败 2.5 天不可见 —— 复用批级同款 FileHandler
    # (logs/run_batch_live_<date>.log, a 模式; 目录不可写静默降级不炸链)
    from my_trader_pkg.intel.run_batch import _attach_batch_file_log, _prepare_network_env

    _attach_batch_file_log("live")

    # 网络超时兜底 (24h 审计 R1): akshare 内部 requests 不带 timeout 且无法
    # 注入 (run_batch._prepare_network_env 同款口径), 不设兜底则新浪 zhibo
    # 连接后不响应时本进程永久挂死 —— schtasks 每分钟调度 + 默认多实例策略
    # 下即 S 级盘中通道静默停滞. 仅 CLI 入口调用 (短命进程, 进程级副作用可接受).

    _prepare_network_env()
    from my_trader_pkg.common.tz_utils import now_cn as _now_cn

    now = _now_cn()  # R2-B2: 机器钟 → CN 权威
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.source_registry import batch_key_fields

    # R8 P3 收敛: 原始真值语义 (任意非空串即强制, 含 "0"), 走 env_str_raw
    from my_trader_pkg.env_utils import env_str_raw

    if not in_info_session(now) and not env_str_raw("MT_LIVE_SCAN_FORCE"):
        logger.info("信息时段外, live_scan 退出")
        # XP-019 豁免: 本分支在采集链**之前**秒级返回 (ts 与写入时刻实质等同,
        # 不携带任何链路耗时) —— 与链尾 D-1 修的形态不同, 属正当用法。
        write_heartbeat(
            "live",
            data_dir=IntelConfig.from_env().data_dir,
            ts=now,  # xt-pattern: XP-019
            mode="skip",
            reason="outside_window",
        )
        return 0

    cfg = IntelConfig.from_env()
    if not should_scan(now, cfg.live_info_interval_minutes) and not env_str_raw(
        "MT_LIVE_SCAN_FORCE"
    ):
        # 节奏分层 (SPEC §8.1, D3): 非交易分钟取模跳过 (计划任务全时段挂不空转)
        # XP-019 豁免: 同上一分支, 链前秒级返回, ts 与写入时刻实质等同。
        write_heartbeat(
            "live",
            data_dir=cfg.data_dir,
            ts=now,  # xt-pattern: XP-019
            mode="skip",
            reason="info_interval",
        )
        return 0

    result = run_live_scan(cfg, extra_legs=default_extra_legs())
    # 心跳 mode 分层 (SPEC §8.1): trade=交易分钟, info=信息时段非交易分钟
    result["stats"]["mode"] = "trade" if in_trading_session(now) else "info"
    # D-1 (2026-09-17 巡检): 心跳 ts 必须取**写入时刻**, 不得复用进程启动时刻 `now` ——
    # 两者相差 = 单轮端到端耗时 (实测三日 556 轮: p50=2.95min, p90=12.13min,
    # max=60.03min, >12min 占 10%), 而 watchdog 判据 `now - ts > 0.2h`(=12min)
    # 只允许 12min 龄. 复用启动时刻 ⇒ 慢轮写完心跳即"出生已超阈", 必然假停滞告警
    # (近 3 日实测 8/6/3 次); 更严重的是真停滞 (进程挂死) 与慢轮**不可区分**,
    # 阈值失去判别力. 传 ts=None 让 write_heartbeat 取当前时刻 (其文档口径:
    # "ts/date 缺省时取当前时刻")。业务判定仍用启动时刻 `now` (窗口/节奏语义不变),
    # 启动时刻另存 started_at 供排障区分"慢轮"与"挂死".
    write_heartbeat(
        "live",
        data_dir=cfg.data_dir,
        stats=result["stats"],
        started_at=now.isoformat(),
        **batch_key_fields("live", cfg.data_dir),
    )
    logger.info("live_scan: %s", result["stats"])
    return 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "default_extra_legs",
    "in_info_session",
    "in_trading_session",
    "should_scan",
    "fetch_latest_flash",
    "content_identity",
    "run_live_scan",
]
