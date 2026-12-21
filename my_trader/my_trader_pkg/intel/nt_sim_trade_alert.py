"""NT 仿真账户成交实时推送 —— 有新成交即经告警通道投递给用户.

背景 (2026-09-18 用户需求): NT 仿真账户 (MC 五户 / EBB 两户 / Paper 组合 /
长线池 / MS 两户 / 短线池, 共 12 户, 权威清单 ``ACCOUNT_CATALOG``) 各自跑
独立 Sandbox 引擎, 成交散落在各家族落盘产物里。用户要「一有买卖成交就第一
时间知道」, 现成的 ``collect_nt_sim_fills`` 能逐户取当日逐笔明细, 但**没有
任何推送环节** —— 本模块补这一环。

设计要点:

- **只读**: 只调 ``collect_nt_sim_accounts`` / ``collect_nt_sim_fills`` 聚合落盘,
  不写账本、不下单、不碰账户状态 (与本仓「只报不修」纪律一致)。
- **幂等游标**: 已推送成交按**内容指纹**记入 ``cursor_path`` 指向的 JSON;
  同一笔成交绝不推第二次 (进程重启 / 任务重入 / 交易时段重复扫描均安全)。
  指纹取值优先 ``trade_id``, 缺 trade_id 时回落
  ``(date, account, code, side, qty, px)`` 组合 —— MC 账本部分成交行无
  trade_id (历史数据实证), 只靠 trade_id 会反复重推。
  未遂成交 (投递失败) 另入 ``pending_fills`` 队列: 当日由「游标不前移 +
  下一轮重试」兜底; **跨日后** ``collect_nt_sim_fills`` 只取当日、该笔从
  found 永久消失, 由 pending 与新增并轮补推 (G7 独立审计 2026-09-30
  补的面 —— 原设计「宁可重复报, 不可静默丢」只护住了同日)。
- **成交口径**: 只推**当日**成交 (``collect_nt_sim_fills`` 已按日切片)。
  历史成交日 (如游标首次建立时) 存量不补推 —— 首轮只记游标不发送, 避免
  建库瞬间把几个月的历史成交一次性轰给用户。
- **critical 必达**: 成交是用户明确要的「第一时间」事件, 用 critical 级别
  投递 (绕开 ``AlertNotifier`` 的非交易时段静默闸; 成交本就只发生在交易时段,
  但 15:00 后结算窗口的边界成交需保证不被静默吞掉)。
- **不编造**: 无成交即静默 (用户明示「没有买卖成交不用发我」); 取数失败
  单独告警一次 (区分「真无成交」与「取不到数」—— 后者静默会让用户误以为
  账户没交易)。
- **投递判定不吞单**: ``AlertNotifier`` 的空返回值与哨兵键 (``_deduped`` /
  ``_silent``) **均不得**算作送达, 未送达的根因按四类分开上报; 且未送达时
  游标原地不动以便下一轮自动重试 (宁可重复报, 不可静默丢)。判定单源于
  ``_classify_delivery`` —— 这是当日 13 笔成交「已推送」却一条未达的收口点。

用法::

    python -m my_trader_pkg.intel.nt_sim_trade_alert              # 单轮扫描并推送
    python -m my_trader_pkg.intel.nt_sim_trade_alert --dry-run    # 只判不发
    python -m my_trader_pkg.intel.nt_sim_trade_alert --init-cursor # 只建游标不发送
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import sys
from pathlib import Path
from typing import Any

# ── ★★ 启动期环境加载 —— 必须在**本项目任何 config 取用之前**执行 ──────────
# 2026-09-18 事故修复: ``configs.get_config()`` 是**进程级单例**
# (``configs/__init__.py``: 首次调用即 ``load_all()`` 并缓存, 之后永不重建),
# 而 ``AlertNotifier._is_configured`` 读的 ``get_alert_config()`` 正是经它取数。
# ⇒ 单例若在 ``.env`` 加载前建成, ``MT_ALERT_*`` 就**永久**为空, 告警全部被判
# 「无渠道可达」落 ``logs/alert_notifier_fallback.jsonl`` 静默丢失 (当日实测:
# 13 笔成交推送全部投递失败, 用户一条未收到)。放在 ``run_once()`` 里加载已
# **太晚** —— 模块 import 链早已把单例建成。故必须在最顶部先加载。
# 计划任务 bat 头只设代理/PYTHONPATH、**不加载 .env**, 凡被 schtasks / automation
# 直接拉起的模块都须自行补这一步。
from my_trader_pkg.env_utils import load_channel_env as _load_channel_env

_ENV_ROOT = Path(__file__).resolve().parents[2]  # my_trader/（.env 所在）
_load_channel_env(_ENV_ROOT, _ENV_ROOT.parent)

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import date_stamp, now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.nt_sim_accounts import (
    ACCOUNT_CATALOG,
    FAMILY_LABELS,
    collect_nt_sim_fills,
)

logger = logging.getLogger("intel.nt_sim_trade_alert")

# 游标容积上限: 只保留最近 N 笔已推送指纹 (跨日滚动), 防文件无界增长。
# 2000 笔对 12 户的日成交量级有数个数量级富余。
_CURSOR_MAX = 2000

# 未遂成交队列 (pending) 容积上限: 投递失败跨日补推的兜底面积, 按总笔数
# 截尾保留最新。12 户日成交 × 连续多日渠道故障的量级下 500 笔有充分富余;
# 超限属渠道长期瘫痪的极端态, 截尾丢最老并 ERROR 留痕 (优于无界增长)。
_PENDING_MAX = 500

# 单条告警正文最多列出的成交笔数 (超出折叠计数), 防超长消息被渠道截断。
_MAX_LINES = 40


def cursor_path(cfg: IntelConfig | None = None) -> Path:
    """游标文件落点 (与各泳道心跳同目录, 便于排障四查)."""
    c = cfg or IntelConfig.from_env()
    return c.heartbeat_dir / "nt_sim_trade_alert.json"


def _load_cursor(path: Path) -> list[str] | Unknown:
    """读已推送指纹表; 文件不存在 → ``[]`` (确定空 = 首轮), 读不动 → ``Unknown``。

    三态语义（``common/unknown.py`` 权威）:

      - 路径不存在 → ``[]``: **确定无游标**, 首轮语义（只记不发）;
      - 文件在但读不动/不是 JSON → ``Unknown``: 已推送集合**不可知**,
        不得折叠成 ``[]``（那会把「历史不可知」伪装成「确定无历史」）。

    消费方契约（``run_once``）: 收到 ``Unknown`` 时**显式**按「历史指纹全未知」
    处理 —— 当日成交全部按新增重推。为什么选这个方向: 游标损坏时若反而静默
    前移（把当前全量写成已推送），则此前**投递失败因而未被前移**的成交会被
    永久标记已推送 ⇒ **永久漏报**; 重复报的代价远低于静默丢单（本模块设计
    要点第 5 条）。此处的关键是「不可知」必须**显式可见**（ERROR 留痕），
    而不是靠一个空表默默掩盖。
    """
    if not path.exists():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.error("游标读取失败 —— 已推送集合不可知 (按「历史全未知」处理): %s", exc)
        return Unknown(f"游标不可读: {type(exc).__name__}: {exc}")
    if not isinstance(payload, dict):
        logger.warning("游标非 JSON 对象 (%s), 按首轮处理", type(payload).__name__)
        return []
    sent = payload.get("sent")
    if not isinstance(sent, list):
        return []
    return [str(x) for x in sent]


def _load_pending_fills(path: Path) -> dict[str, list[dict[str, Any]]] | Unknown:
    """读未遂成交队列 (``pending_fills`` 键, 跨日补推兜底面).

    G7 独立审计 2026-09-30 (#5742 合并后缺口): 投递失败的成交当日游标
    不前移、下一轮同日可重试 —— 但 ``collect_nt_sim_fills`` 只取**当日**
    成交, 跨到 T+1 后该笔从 found 里永久消失 ⇒ 未遂成交静默丢单。pending
    面积把失败轮的成交**本体**存进游标, 跨日后与新增并轮补推, 兑现本模块
    「宁可重复报, 不可静默丢」的设计要点 (原 fail-closed 只护住了同日)。

    三态（``common/unknown.py`` 权威, 不折叠 ``{}`` —— except 内返回空容器
    字面量属 ``code_debt_fail_open_returns`` 清偿方向的机械违规, 且会把
    「历史不可知」伪装成「确定无历史」）:

      - 文件不存在 / 无该键 / 值非 dict ⇒ ``{}`` (确定无 pending);
      - 读不动 / 非 JSON ⇒ ``Unknown``: pending 队列不可知。消费方显式
        处理 —— 当日全量重推由 ``_load_cursor`` 的 Unknown 路径兜底,
        跨日老未遂在此极端态下无法补推, ERROR 留痕。
    """
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.error("游标读取失败 —— pending 队列不可知: %s", exc)
        return Unknown(f"pending 不可读: {type(exc).__name__}: {exc}")
    if not isinstance(payload, dict):
        return {}
    raw = payload.get("pending_fills")
    if not isinstance(raw, dict):
        return {}
    out: dict[str, list[dict[str, Any]]] = {}
    for acc, fills in raw.items():
        if isinstance(fills, list):
            rows = [f for f in fills if isinstance(f, dict)]
            if rows:
                out[str(acc)] = rows
    return out


def _trim_pending(pending: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    """pending 超容积时截尾保留最新 (按填入顺序展平取尾部再分组)."""
    total = sum(len(v) for v in pending.values())
    if total <= _PENDING_MAX:
        return {a: list(v) for a, v in pending.items()}
    logger.error(
        "未遂成交 pending 超 %d 笔 (现 %d), 截尾丢弃最老 —— 渠道长期瘫痪需人工介入",
        _PENDING_MAX,
        total,
    )
    flat: list[tuple[str, dict[str, Any]]] = [(a, f) for a, fills in pending.items() for f in fills]
    out: dict[str, list[dict[str, Any]]] = {}
    for acc, f in flat[-_PENDING_MAX:]:
        out.setdefault(acc, []).append(f)
    return out


def _fill_fingerprint(account_id: str, fill: dict[str, Any]) -> str:
    """成交内容指纹 —— 优先 trade_id, 缺失时用业务字段组合.

    MC 账本历史数据里部分成交行没有 trade_id (实证 2026-08-31 账本), 只用
    trade_id 会让这些行每轮都被判为「新成交」而反复重推。组合键在单户单日
    内唯一性足够 (同代码同方向同价同量的两笔同日成交概率极低; 若真发生,
    表现为该笔少推一条 —— 重复报的代价高于漏一条明细)。
    """
    tid = str(fill.get("trade_id") or "").strip()
    if tid:
        return f"{account_id}|{tid}"
    return "{}|{}|{}|{}|{}|{}".format(
        account_id,
        fill.get("ts") or "",
        fill.get("code") or "",
        fill.get("side") or "",
        fill.get("qty"),
        fill.get("price"),
    )


def _save_cursor(
    path: Path,
    sent: list[str],
    *,
    day: str,
    pending: dict[str, list[dict[str, Any]]] | None = None,
) -> None:
    """游标落盘 (原子写, 保留最近 _CURSOR_MAX 条; pending 为未遂成交队列)."""
    trimmed = sent[-_CURSOR_MAX:]
    atomic_write_json(
        path,
        {
            "ts": now_cn().isoformat(timespec="seconds"),
            "date": day,
            "sent_n": len(trimmed),
            "sent": trimmed,
            "pending_fills": _trim_pending(pending or {}),
        },
    )


def _fmt_fill(fill: dict[str, Any]) -> str:
    """单笔成交的展示行 (账户由分组标题给出, 此处只列成交本体).

    时间口径**按数据源如实呈现**, 不伪造精度:

    - NT journal 来源 (pf / lt) 带 ``HH:MM:SS`` 时刻 → 显示时刻;
    - MC 账本来源只有 ``YYYYMMDD`` 日期 (账本 schema 无时刻字段) → 显示日期,
      并**不补一个假时刻** —— 补假值会让用户以为能看到 MC 户的成交分钟级时点,
      而实际无法核查。这是数据源的客观限制, 展示层如实暴露。

    ``virtual`` 虚拟冲销 (引擎重启产生, 非真实成交) 显式标注 —— 抹掉会让用户
    把「引擎重启的账面冲销」误当真实卖出看到。
    """
    side = str(fill.get("side") or "").upper()
    side_cn = {"BUY": "买入", "SELL": "卖出"}.get(side, side)
    qty = fill.get("qty")
    px = fill.get("price")
    amt = fill.get("amount")
    qty_s = f"{int(qty)}股" if isinstance(qty, (int, float)) else str(qty)
    px_s = f"{px:.3f}" if isinstance(px, (int, float)) else str(px)
    amt_s = f"{amt:,.0f}元" if isinstance(amt, (int, float)) else "-"
    ts = str(fill.get("ts") or "")
    if len(ts) >= 19:
        tpart = ts[11:19]  # 有真实时刻
    elif len(ts) >= 10:
        tpart = ts[:10] + "(账本仅记到日)"  # MC 账本: 无时刻, 如实说明
    else:
        tpart = ts
    note = str(fill.get("note") or "").strip()
    tail = f" [{note}]" if note else ""
    return f"  {tpart} {side_cn} {fill.get('code')} {qty_s} @ {px_s} = {amt_s}{tail}"


def _scan(*, day: _dt.date, cfg: IntelConfig) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    """扫全 12 户当日成交 (只读). 返回 (账户 → 成交列表, 取数失败说明).

    逐户 try/except: 单户取数失败不阻断整轮 (其余户的成交照常推), 但失败
    明细收集后单独告警 —— 「取不到数」与「真无成交」必须区分, 否则用户会
    把监控盲区误读成账户安静。
    """
    found: dict[str, list[dict[str, Any]]] = {}
    failures: list[str] = []
    for spec in ACCOUNT_CATALOG:
        try:
            detail = collect_nt_sim_fills(spec.account_id, day, intel_cfg=cfg)
        except Exception as exc:  # 单户异常不得中断全量扫描
            logger.warning("账户 %s 成交取数失败: %s", spec.account_id, exc)
            failures.append(f"{spec.account_id}: {type(exc).__name__}")
            continue
        fills = detail.get("fills") or []
        if fills:
            found[spec.account_id] = list(fills)
    return found, failures


def _format_message(
    new_by_account: dict[str, list[dict[str, Any]]], day: _dt.date
) -> tuple[str, str]:
    """生成告警标题与正文 (逐笔明细, 按账户分组, 账户内按时间序).

    标题笔数只计**真实成交**; 虚拟冲销 (``virtual`` 标记, 引擎重启的账面产物)
    在标题里单列计数 —— 用户要监控的是「有没有在买卖」, 把虚拟冲销算进成交笔数
    会让「引擎重启过」被误读成「策略出手了」(两者对策略有效性的含义完全相反)。
    """
    real_by_acc: dict[str, list[dict[str, Any]]] = {}
    virt_by_acc: dict[str, list[dict[str, Any]]] = {}
    for acc, fills in new_by_account.items():
        for f in fills:
            if str(f.get("trade_id") or "").upper().startswith("VIRT") or "virtual" in str(
                f.get("note") or ""
            ):
                virt_by_acc.setdefault(acc, []).append(f)
            else:
                real_by_acc.setdefault(acc, []).append(f)
    real_n = sum(len(v) for v in real_by_acc.values())
    virt_n = sum(len(v) for v in virt_by_acc.values())

    title = f"NT 仿真账户成交 {real_n} 笔 ({day.isoformat()})"
    if virt_n:
        title += f" + 虚拟冲销 {virt_n} 笔"

    lines: list[str] = []
    shown = 0
    total_lines = real_n + virt_n
    for spec in ACCOUNT_CATALOG:  # 固定 catalog 顺序, 与前端展示一致
        acc_fills = new_by_account.get(spec.account_id)
        if not acc_fills:
            continue
        fam = FAMILY_LABELS.get(spec.family, spec.family)
        n_real = len(real_by_acc.get(spec.account_id, []))
        n_virt = len(virt_by_acc.get(spec.account_id, []))
        head = f"【{spec.account_id}】{spec.name} ({fam})"
        if n_real:
            buys = sum(
                1
                for f in real_by_acc.get(spec.account_id, [])
                if str(f.get("side") or "").upper() == "BUY"
            )
            head += f" 买{buys}/卖{n_real - buys}"
        if n_virt:
            head += f" | 虚拟冲销{n_virt}"
        lines.append(head)
        for f in acc_fills:
            if shown >= _MAX_LINES:
                lines.append(f"  … 其余 {total_lines - shown} 笔略")
                shown = total_lines
                break
            lines.append(_fmt_fill(f))
            shown += 1
        lines.append("")
    return title, "\n".join(lines).rstrip()


# ``AlertNotifier.send()`` 用 ``"_"`` 前缀的键回传「非渠道」元信息
# (``_deduped`` / ``_silent``)。任何把这些键当渠道计数的判定都会把「没送出」读成成功。
_RESULT_META_PREFIX = "_"


def _classify_delivery(results: Any) -> tuple[bool, str]:
    """把 ``AlertNotifier.send()`` 的返回值分成「是否真送达」+「未送达的根因」.

    2026-09-18 事故修复第三处: 旧版把这四种语义完全不同的返回统一压成
    ``ok = any(v for v in results.values() if v)``, 再配一句
    ``"成交告警投递失败 (无渠道成功)"`` —— 排障时无法分辨根因, 而这四种根因
    对用户的处置动作**恰好相反**:

    ==============================  ====================================  ==========================
    返回值                           根因                                  该做什么
    ==============================  ====================================  ==========================
    ``{}`` (空 dict)                 **零渠道被尝试**: ``.env`` 未加载 /      改配置 (重试无效)
                                     ``MT_ALERT_*`` 未生效, 与网络无关
    ``{"_deduped": True}``           被去重窗口抑制。★ 正文**并不相同**       游标不得前移, 待窗口
                                     (标题同笔数、明细不同), 用户没看到这条     过期后自动重试
    ``{"feishu": False, ...}``        真实渠道被尝试但全部失败:               重试可能自愈
                                     网络 / 凭据 / HTTP 错误
    ``{"feishu": True}``              至少一个渠道送达                      无需动作
    ==============================  ====================================  ==========================

    ★ 其中 ``{"_deduped": True}`` 是最隐蔽的一格: 旧版 ``any(...)`` 读到 ``True``
    ⇒ 判成功 ⇒ ``run_once`` 前移游标 ⇒ 那批成交被永久标记「已推送」, 而用户从未
    收到; 且因 ``any(results.values())`` 为真, ``AlertNotifier`` 也**不会**落
    ``alert_notifier_fallback.jsonl`` ⇒ 正文彻底消失, 连事后取证都取不回。
    这与当日 13 笔成交丢失是**同一类**静默丢单, 故必须在同一处收口。

    返回 ``(是否送达, 根因标签)``。根因标签供日志分流 (可 grep, 见 ``_DELIVERY_LOG``):
    ``delivered`` / ``no_channel_attempted`` / ``deduped_suppressed`` / ``all_channels_failed``。
    """
    if not isinstance(results, dict):
        # 契约异常 (非 dict): 无法判定送达 ⇒ 按未送达处理。
        # 方向必须是 fail-closed —— 判错了只是多推一次, 判成功则会永久丢单。
        return False, "no_channel_attempted"
    channels = {str(k): v for k, v in results.items() if not str(k).startswith(_RESULT_META_PREFIX)}
    if not channels:
        if results.get("_deduped"):
            return False, "deduped_suppressed"
        return False, "no_channel_attempted"
    if any(bool(v) for v in channels.values()):
        return True, "delivered"
    return False, "all_channels_failed"


# 未送达根因 → 日志标签。**分开上报**: 「配置缺失」与「网络抖动」必须一眼可辨,
# 否则值班的人会对着 ``results={}`` 去排查网络 (2026-09-18 事故复盘教训)。
_DELIVERY_LOG: dict[str, str] = {
    "no_channel_attempted": (
        "[零渠道被尝试] 配置层缺陷 (.env 未加载 / MT_ALERT_* 未生效), 与网络无关, 重试无效"
    ),
    "deduped_suppressed": (
        "[去重窗口内被抑制] 本条正文未送达 (窗口内已有同标题告警), 游标不得前移, 待窗口过期后重试"
    ),
    "all_channels_failed": "[渠道尝试后全部失败] 网络 / 凭据 / HTTP 错误, 下一轮自动重试",
}


def _alert(title: str, message: str, *, level: str = "critical") -> bool | Unknown:
    """经 alert_notifier 单源投递; 返回是否**真的送达**至少一个渠道.

    三态（``common/unknown.py`` 权威）:

      - ``True``  = 至少一个渠道确认送达;
      - ``False`` = 判定链给出**确定结论**但未送达（零渠道 / 去重抑制 / 全失败）;
      - ``Unknown`` = 投递链自身抛异常 ⇒ **投递结果不可知**。这是最危险的一格
        （当日事故形态: 模块自述「推送成功」而用户一条没收到），故**禁止**把
        它折叠成某个确定值 —— 既不能当成功，也不能当「确定没送出去」。

    消费方契约（``run_once``）: ``Unknown`` 按**未送达**处理 ⇒ 游标不前移 ⇒
    下一轮自动重试（宁可重复报, 不可静默丢）。
    """
    try:
        from my_trader_pkg.adapters.alert_notifier import Alert, AlertNotifier

        notifier = AlertNotifier()
        results = notifier.send(
            Alert(
                level=level,
                category="nt_sim_trade",
                title=title,
                message=message,
            )
        )
        ok, reason = _classify_delivery(results)
        if ok:
            logger.info("成交告警已送达: %s", results)
        else:
            logger.error("成交告警未送达 %s results=%s", _DELIVERY_LOG[reason], results)
        return ok
    except Exception as exc:  # 告警失败不得让扫描器自身崩
        logger.error(
            "成交告警发送异常 —— 投递结果不可知 (按未送达处理: 游标不前移, 下一轮重试): %s", exc
        )
        return Unknown(f"告警投递异常: {type(exc).__name__}: {exc}")


def _ensure_env_loaded() -> None:
    """加载 ``.env``（幂等；本模块被定时任务直接调用时必须自己补这一步）.

    **为什么必须**（2026-09-18 实证缺陷）：``AlertNotifier._is_configured`` 读
    ``common.config_constants.get_alert_config()``，而后者在**未加载 ``.env``**
    的环境里返回空渠道 ⇒ 告警被判为「无渠道可达」→ 全部落
    ``logs/alert_notifier_fallback.jsonl``（``no_channel_reachable``）**静默丢失**。
    而计划任务的 bat 头（``register_common.bat_head``）只设代理 / ``PYTHONUTF8``
    / ``PYTHONPATH``，**不加载 ``.env``** —— 凡被 schtasks / automation 直接拉起的
    模块都必须自行加载，否则告警形同不存在。

    当日事故实证：09-18 盘中 MC 五户 13 笔买入成交已发生，推送调用确实执行了，
    但全部投递失败落入 fallback —— 用户**一条都没收到**，而模块自述「推送成功」
    之外毫无异常信号。这正是本仓 S4「失败但 exit 0」类最高危缺陷的同型。

    不设 module-level 一次性标志（避免 ``py-module-global-test-pollution`` 那类
    跨测试污染）：``load_channel_env`` 是 ``setdefault`` 语义（不覆盖已设的 OS
    环境变量）且只读一个小文件，重复调用安全且代价可忽略。

    返回 None；加载失败不抛（告警链路本身不得因加载失败而崩，届时走 fallback
    留痕，比静默好）。
    """
    try:
        from my_trader_pkg.env_utils import load_channel_env

        root = Path(__file__).resolve().parents[2]  # my_trader/（.env 所在）
        load_channel_env(root, root.parent)
    except Exception as exc:  # 加载失败不得阻断扫描
        logger.warning("加载 .env 失败 (告警渠道可能不可达): %s", exc)


def run_once(
    *,
    day: _dt.date | None = None,
    dry_run: bool = False,
    init_cursor: bool = False,
) -> dict[str, Any]:
    """单轮: 扫全户当日成交 → 与游标比对 → 推新增 → 游标前移.

    首轮 (游标不存在, 即 ``sent`` 为空且文件未落盘) **只建游标不发送** ——
    避免监控上线瞬间把当日已有成交当作「新发生」推送 (用户要的是「一有最新
    成交」, 不是「上线时的一堆旧成交」)。
    """
    # ── --date 回放污染守卫 (20261003 审计 F-16) ──────────────────────────
    # 非 dry-run 的历史日回放: 历史成交会判「新增」真投递; 渠道失败时本体进
    # pending + 游标 date 被改写为回放日 —— 下一正常轮把历史成交真推上
    # critical 通道 (#6818 只给 dry-run 侧补了不落盘守卫, 本面此前敞开)。
    # 拒绝在任何扫描/落盘**之前**生效; 生产语义日 = business_day(None)。
    if not dry_run and day is not None and business_day(day) != business_day(None):
        _prod_day = business_day(None)
        logger.error(
            "--date 历史回放必须搭配 --dry-run (防历史成交灌入 pending/cursor, "
            "20261003 审计 F-16): day=%s != 生产语义日=%s, 本轮拒绝执行",
            day.isoformat(),
            _prod_day.isoformat(),
        )
        return {
            "date": date_stamp(day),
            "scanned_n": 0,
            "found_n": 0,
            "new_n": 0,
            "pushed": False,
            "mode": "rejected_date_replay",
            "failures": [],
        }
    # 必须在任何 get_alert_config() / AlertNotifier 取用**之前**加载 (该配置
    # 有进程级缓存, 先被谁读到空值就会一直是空值) —— 见 _ensure_env_loaded。
    _ensure_env_loaded()
    stamp_day = business_day(day)
    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    cpath = cursor_path(cfg)
    first_run = not cpath.exists()

    found, failures = _scan(day=stamp_day, cfg=cfg)

    all_fps: list[str] = []
    for account_id, fills in found.items():
        for f in fills:
            fp = _fill_fingerprint(account_id, f)
            all_fps.append(fp)

    loaded_prior = _load_cursor(cpath)
    prior: list[str]
    if is_unknown(loaded_prior):
        # 游标损坏 ⇒ 已推送集合**不可知**（不是「确定没有」）。显式按「历史全未知」
        # 处理: 当日成交全部按新增重推 —— 宁可重复报, 不可把此前投递失败（因而
        # 未被前移）的成交静默标记成已推送后永久丢失。
        logger.error(
            "游标已推送集合不可知 (%s) —— 本轮按「历史全未知」处理: 当日成交全部按新增",
            loaded_prior.reason,
        )
        prior = []
    else:
        prior = loaded_prior
    prior_set = set(prior)
    # 未遂成交队列 (跨日补推面): 上轮投递失败且已不在当日 found 里的成交本体。
    # 三态消费: Unknown (游标读不动) ⇒ pending 不可知, 当空处理并 ERROR 留痕
    # —— 跨日老未遂在此极端态下无法补推 (当日全量重推已由 sent 侧兜底)。
    loaded_pending = _load_pending_fills(cpath)
    pending_prior: dict[str, list[dict[str, Any]]]
    if is_unknown(loaded_pending):
        logger.error(
            "pending 队列不可知 (%s) —— 跨日未遂补推面本轮失效, 待游标恢复",
            loaded_pending.reason,
        )
        pending_prior = {}
    else:
        pending_prior = loaded_pending
    if first_run or init_cursor:
        # 首轮/初始化: 只记不发 (存量成交不补推); 显式 init 重置 pending。
        # dry-run 一律不落盘（与下游两个 _save_cursor 分支同守卫口径; 24h 审计
        # 2026-10-01 独立复审: 本分支是三个落盘点中唯一漏带守卫的）——预演若建
        # 游标, 当日存量成交会被静默标记为已发送（吞掉真实首轮的 init 语义）,
        # 且违背 CLI --dry-run「只判不发 (不改游标)」的自述、销毁「监控从未
        # 运行过」的取证状态。
        if not dry_run:
            _save_cursor(cpath, all_fps, day=date_stamp(stamp_day))
            logger.info("首轮建立游标: 记 %d 笔存量成交, 不发送", len(all_fps))
        else:
            logger.info(
                "[dry-run] 首轮预演: 实跑将只建游标不发送 (记 %d 笔存量成交), 预演不落盘",
                len(all_fps),
            )
        result = {
            "date": date_stamp(stamp_day),
            "scanned_n": len(ACCOUNT_CATALOG),
            "found_n": sum(len(v) for v in found.values()),
            "new_n": 0,
            "pushed": False,
            "mode": "init_cursor",
            "failures": failures,
        }
        return result

    new_by_account: dict[str, list[dict[str, Any]]] = {}
    for account_id, fills in found.items():
        fresh = [f for f in fills if _fill_fingerprint(account_id, f) not in prior_set]
        if fresh:
            new_by_account.setdefault(account_id, []).extend(fresh)

    # 未遂成交并入本轮补推 (跨日面): found 已含的指纹不重复计 (同日重试走
    # found 判新增), 已进 sent 的不重推 (历史已送达)。
    found_fp_set = set(all_fps)
    for account_id, fills in pending_prior.items():
        for f in fills:
            fp = _fill_fingerprint(account_id, f)
            if fp in found_fp_set or fp in prior_set:
                continue
            new_by_account.setdefault(account_id, []).append(f)

    new_n = sum(len(v) for v in new_by_account.values())
    pushed = False
    if new_n and not dry_run:
        title, message = _format_message(new_by_account, stamp_day)
        delivered = _alert(title, message, level="critical")
        if is_unknown(delivered):
            # 投递结果不可知 ⇒ fail-closed 按「未送达」: 游标不前移, 下一轮重试。
            logger.error(
                "成交告警投递结果不可知 (%s) —— 按未送达处理: 游标不前移, 下一轮自动重试",
                delivered.reason,
            )
            pushed = False
        else:
            pushed = delivered
    elif new_n and dry_run:
        title, message = _format_message(new_by_account, stamp_day)
        logger.info("[dry-run] 将推送: %s\n%s", title, message)

    # 游标保存:
    # - 成功 (或无新增): sent 前移 = prior + found 指纹 + pending 来源指纹,
    #   pending 清空 (全部送达);
    # - 有新增但投递失败: sent **原地不动** (既有契约), 但 pending 必须更新为
    #   「旧 pending ∪ 本轮全部未遂成交本体」—— 否则跨日后 collect 只取当日,
    #   未遂成交从 found 永久消失 = 静默丢单 (G7 独立审计 2026-09-30 P2)。
    if not dry_run and (new_n == 0 or pushed):
        delivered_fps = list(all_fps)
        found_fp_only = set(all_fps)
        for account_id, fills in pending_prior.items():
            for f in fills:
                fp = _fill_fingerprint(account_id, f)
                if fp not in found_fp_only:
                    delivered_fps.append(fp)
        merged: list[str] = []
        seen: set[str] = set()
        for fp in prior + delivered_fps:
            if fp in seen:
                continue
            seen.add(fp)
            merged.append(fp)
        _save_cursor(cpath, merged, day=date_stamp(stamp_day))
    elif new_n and not pushed and not dry_run:
        # dry-run 一律不落盘（与上一分支的 not dry_run 守卫对称）——预演若写
        # pending，--date 回放会把陈旧成交灌进待推队列（下一正常轮真实推上
        # critical 通道），且会原子覆盖已损坏的游标文件、销毁取证现场
        # （24h 审计 2026-10-01：#6818 修复时本分支漏带守卫）。
        pending_next: dict[str, list[dict[str, Any]]] = {}
        seen_p: set[tuple[str, str]] = set()
        for acc, fills in list(pending_prior.items()) + list(new_by_account.items()):
            for f in fills:
                key = (acc, _fill_fingerprint(acc, f))
                if key in seen_p:
                    continue
                seen_p.add(key)
                pending_next.setdefault(acc, []).append(f)
        _save_cursor(cpath, prior, day=date_stamp(stamp_day), pending=pending_next)
        logger.error(
            "有 %d 笔新成交但告警投递失败, sent 游标不前移 ⇒ 下一轮自动重试; "
            "%d 笔未遂成交已入 pending 队列 (跨日兜底, 防永久丢单)",
            new_n,
            sum(len(v) for v in pending_next.values()),
        )

    # 取数失败必须单独喊出来 (区分「真无成交」与「看不到」)
    if failures and not dry_run:
        _alert(
            f"NT 仿真账户成交取数失败 {len(failures)} 户",
            "以下账户本轮成交明细取数异常, 其成交**未被监控**:\n  "
            + "\n  ".join(failures)
            + "\n\n请核查对应产物/账本是否可读。",
            level="critical",
        )

    result = {
        "date": date_stamp(stamp_day),
        "scanned_n": len(ACCOUNT_CATALOG),
        "found_n": sum(len(v) for v in found.values()),
        "new_n": new_n,
        "pushed": pushed,
        "mode": "dry_run" if dry_run else "normal",
        "failures": failures,
    }
    logger.info(
        "扫描完成: 户=%d 当日成交=%d 新增=%d 推送=%s 失败户=%d",
        result["scanned_n"],
        result["found_n"],
        new_n,
        pushed,
        len(failures),
    )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NT 仿真账户成交实时推送")
    parser.add_argument("--dry-run", action="store_true", help="只判不发 (不改游标)")
    parser.add_argument("--init-cursor", action="store_true", help="只建游标不发送")
    parser.add_argument("--date", default="", help="指定日期 YYYY-MM-DD (排障用)")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )
    day: _dt.date | None = None
    if args.date.strip():
        try:
            day = _dt.date.fromisoformat(args.date.strip())
        except ValueError:
            logger.error("--date 格式应为 YYYY-MM-DD: %r", args.date)
            return 2
    try:
        result = run_once(day=day, dry_run=bool(args.dry_run), init_cursor=bool(args.init_cursor))
    except Exception:  # 计划任务入口必须以失败码暴露配置/扫描故障
        logger.exception("nt_sim_trade_alert 入口失败")
        return 2
    # --date 历史回放未搭配 --dry-run: run_once 已拒绝并留痕, CLI 以 rc=2
    # 显式报错 (20261003 审计 F-16), 让计划任务/人工立即可见「什么都没做」。
    if result.get("mode") == "rejected_date_replay":
        return 2
    # 计划任务合同：任一账户取数失败或新增成交未送达都必须向哨兵暴露失败，
    # 不能把“监控盲区/告警未送达”压成成功退出码。
    if result.get("failures") or (
        not args.dry_run and result.get("new_n", 0) and not result.get("pushed")
    ):
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
