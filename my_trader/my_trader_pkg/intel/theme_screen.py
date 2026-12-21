"""题材初筛可重放化 + 别名/关系导入 (SPEC §8.4/§7.3/§7.4, G3).

- screen_candidates: 分析师/LLM 判定表 (batch8 JUDGE 同 schema) → 机械
  复核 (已存在题材拦截) → 落 obs_batchN_screen_YYYYMMDD.json, 可重放;
- match_existing: 候选概念名 vs themes/theme_aliases 的确定性命中判定;
- import_aliases: THS 概念列表 (ths_concept_list 表) → theme_aliases
  (名称精确同义 exact=1; 双向包含 exact=0, source=ths_auto 供周度 diff 审计);
- import_relations: 初筛 JSON 的 overlap_subject → theme_relations(overlap).

判定口径 (SPEC §8.4 机械层): REJECT_已存在 = 名称/别名精确命中或双向包含;
REJECT_流动性不足 与 常驻/热点/脉冲 三档属于分析师/LLM 判定 (batch8 表
驱动, 本模块只做复核与落盘, 不虚构判定).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("intel.theme_screen")
from my_trader_pkg.intel.store import IntelStore

_EXISTING_DECISION = "REJECT_已存在"


def _norm_name(s: str) -> str:
    return str(s or "").strip()


def auto_theme_id(name: str) -> str:
    """概念名 → 稳定幂等观察池 theme_id (afterclose 自动观察/题材雷达共用)."""
    return (
        "auto-"
        + hashlib.md5(  # nosec B324 -- 概念名稳定 id, 非安全用途
            str(name or "").strip().encode("utf-8"), usedforsecurity=False
        ).hexdigest()[:8]
    )


def _is_word_embedded(name: str, hay: str, at: int) -> bool:
    """命中处两侧被 ASCII 字母数字包住 = 词内子串 (不可信)."""
    end = at + len(name)
    if (
        name[0].isascii()
        and name[0].isalnum()
        and at > 0
        and hay[at - 1].isascii()
        and hay[at - 1].isalnum()
    ):
        return True
    return bool(
        name[-1].isascii()
        and name[-1].isalnum()
        and end < len(hay)
        and hay[end].isascii()
        and hay[end].isalnum()
    )


def _contains_name(short: str, long: str) -> bool:
    """``short`` 是否作为**名字片段**出现在 ``long`` 中 (排除 ASCII 词内子串).

    2026-09-14 实测: 原实现用裸 ``cname in tn`` —— ``'AI PC'`` 是
    ``'AI PCB（高多层/HDI）'`` 的子串 (差一个 B, 语义反转), 致题材 ``pcb``
    拿到 ``'AI PC'`` 这条错别名。CJK 片段不受影响 (``'光纤' ⊂ '光纤光缆'`` 仍命中)。
    """
    if not short or not long or len(short) >= len(long):
        return False
    at = long.find(short)
    while at != -1:
        if not _is_word_embedded(short, long, at):
            return True
        at = long.find(short, at + 1)
    return False


_CONCEPT_SUFFIXES = ("概念", "板块", "指数", "主题")

_THEME_PAREN_CLOSERS = {"）": "（", ")": "("}


def _theme_main_title(tn: str) -> str:
    """题材名「主标题」: 去掉末尾括注及其内容 (2026-10-15 E5)。

    名字类分层 (②③) 的匹配面只取主标题 —— 括注是**枚举/释义**, 不是题材身份:
    实测不加此面时概念名 ``'旅游概念'`` (核心 ``'旅游'``) 会被
    ``'冰雪产业（冰雪装备/冰雪旅游）'`` 吞掉 (括注里的 ``'冰雪旅游'`` 让「宽概念
    ⊂ 窄题材」的层② 成立, 属跨域错配); 而 ``'机器人概念'``(⊂ 主标题 ``'人形机器人'``)、
    ``'芯片概念'``(⊂ ``'AI算力芯片'``)、``'光纤概念'``(⊂ ``'光纤光缆'``) 不受影响。

    实测面上 (active 100 题材 / 391 概念名 / 139 条命中): 该面**只**让
    ``'旅游概念'`` 从 ``ice-snow`` 变为无归属, 其余 138 条归属与 exact 全不变。
    """
    s = tn.strip()
    while len(s) >= 2 and s[-1] in _THEME_PAREN_CLOSERS:
        at = s.rfind(_THEME_PAREN_CLOSERS[s[-1]])
        if at <= 0:
            break
        s = s[:at].strip()
    return s


def _is_keyword_evidence(kw: str, cname: str, core: str, tn: str) -> bool:
    """层④ 关键词证据 (2026-10-15 E5 收紧)。

    旧口径 ``len(kw) >= 2`` 且关键词是概念名/核心名片段即算证据 —— 实测
    ``commercial-space`` 的关键词 ``'回收'`` (语义为**火箭回收**) 因此把
    ``'动力电池回收'``/``'金属回收'`` 判给商业航天, ``'旅游概念'`` 之外的跨域错配
    即由此产生。新口径 (层①②③ 优先序与 exact 语义不变, 只抬高最弱证据层):

    - 关键词与概念名/核心名**全等**; 或
    - 关键词是**所属题材名**片段 (关键词体现题材身份, 如 ``'PVDF'``⊂概念名且与该
      题材同域); 或
    - 关键词长度 **≥3** 且为概念名/核心名片段 (三字以上片段才够具体, 二字泛词
      ``'回收'``/``'农村'``/``'热泵'`` 不再单独作为归属证据)。

    保留 ``_contains_name`` 的 ASCII 词内子串防护 (``'PE'`` 仍不得命中 ``'PEEK材料'``)。
    """
    if len(kw) < 2:
        return False
    if not (kw in (cname, core) or _contains_name(kw, cname) or _contains_name(kw, core)):
        return False
    return kw in (cname, core) or _contains_name(kw, tn) or len(kw) >= 3


def _core_name(cname: str) -> str:
    """概念名去掉尾部通用后缀 (「概念/板块/指数/主题」) 作匹配核心.

    别名**必须原样保留** (板名含后缀, `_ths_board` 按板名精确匹配); 核心只用于
    选归属 —— 实测 '雅下水电概念' 与题材名 '雅下水电（雅鲁藏布江下游水电）' 仅差
    后缀, 不归一就会被弱关键词证据 ('水电') 抢到 `pumped-storage`。
    """
    s = cname
    for suf in _CONCEPT_SUFFIXES:
        if len(s) - len(suf) >= 2 and s.endswith(suf):
            return s[: -len(suf)]
    return s


def _best_alias_owner(themes: list[dict[str, Any]], cname: str) -> tuple[str, bool] | None:
    """概念名 → ``(theme_id, is_exact)``; 确定性分层最佳匹配, 无命中 None.

    替换原「first-match + break」式遍历 (2026-09-14 实测其顺序依赖后果:
    ``'创新药'`` 被发给遍历序在前的 ``mrna-vaccine`` 而非正主 ``innovative-drug``)。

    分层 (SPEC §7.3):
      ① 题材名与概念名/核心名全等 → exact=1 (严格同义);
      ② 核心名是题材名片段 (题材更具体, 如 ``'光纤' ⊂ '光纤光缆（…）'``) → exact=0;
      ③ 题材名是概念名/核心名片段 (概念更具体, 如 ``'光伏' ⊂ '光伏概念'``) → exact=0;
      ④ 题材 keywords 含核心名 → exact=0。
    名称证据 (②③) 恒优先于关键词证据 (④)。

    **2026-10-15 E5 跨域收紧** (活库只读复算 139 条命中为据):
    - ②③ 的匹配面改取题材名**主标题** (``_theme_main_title``, 去末尾括注);
      主标题与概念名/核心名全等仍算名字命中 —— 否则「题材名 == 核心名」的题材
      (如 ``'先进封装（…）'``) 会掉进层④, 实测会把 ``'创新药'`` 重新判给 ``cxo``。
    - 层④ 改走 ``_is_keyword_evidence`` (二字泛关键词不再单独作证据)。
    面上效果: 139 条 → 131 条, 三条跨域错配消失 (``'动力电池回收'`` 由
    ``commercial-space`` 改判 ``lithium-battery``; ``'金属回收'``/``'旅游概念'``
    不再归属), 点名保留样例 ``光纤概念``/``雅下水电概念``/``MLCC概念``/``CRO概念``/
    ``AIGC概念`` 归属不变。

    **同类内取「题材名长度最接近核心名」者** —— 越接近越可能「就是这个题材」。
    不可用「题材名越长越具体」: 实测 ``'创新药'`` 下 ``cxo`` 名 '创新药CXO（…）'
    比正主 ``innovative-drug`` 名 '创新药（…）' 长, 长名优先会判给 cxo。
    距离仍按**完整**题材名计 (含括注): 只换包含判定面, 不换既有排序口径 ——
    实测改用主标题长度会把 ``'华为概念'`` 从 ``harmonyos`` 挪到 ``pangu-model``。
    """
    core = _core_name(cname)
    eq = sorted(
        t["theme_id"]
        for t in themes
        if _norm_name(t["name"]) in (cname, core) or _core_name(_norm_name(t["name"])) == core
    )
    if eq:
        return str(eq[0]), True
    best: tuple[tuple[int, int, str], str] | None = None
    for t in themes:
        tid = str(t["theme_id"])
        tn = _norm_name(t["name"])
        face = _theme_main_title(tn)
        tier: tuple[int, int, str] | None = None
        if _contains_name(core, face) or face in (cname, core):
            tier = (2, abs(len(tn) - len(core)), tid)
        elif _contains_name(face, cname) or _contains_name(face, core):
            tier = (3, abs(len(tn) - len(core)), tid)
        elif any(_is_keyword_evidence(str(k), cname, core, tn) for k in (t.get("keywords") or [])):
            # 关键词分支同样走 `_contains_name` 边界防护 —— 裸 `in` 会让短 ASCII
            # 关键词在词内误命中: 实测 kw='PE' ⊂ 'PEEK材料' ⇒ 该概念被判给 `vc-pe` 创投。
            # 等值单列 (`_contains_name` 是严格包含, 不含自身): 关键词**就是**概念名
            # 是最强的关键词证据, 不得漏。
            tier = (4, abs(len(tn) - len(core)), tid)
        if tier is not None and (best is None or tier < best[0]):
            best = (tier, tid)
    return (best[1], False) if best else None


def import_aliases(st: IntelStore) -> dict[str, int]:
    """THS 概念列表 → theme_aliases (自动源, 可周期重跑). 返回计数.

    审计 2026-09-12 · TH-B2-01: 计数按**实际写入**统计; 被来源闸保留的
    (既有非自动源登记) 计入 ``kept`` 而非 ``exact``/``partial`` —— 统计口径与
    落库事实一致, 防「报已灌 N 条」而实际一条未写。

    **2026-09-14 四修** (接线为周期批的前置; 均有生产实证):
    1. **只对 ``status='active'`` 题材匹配** —— 原实现吃全量, 而 31 个零成员
       observed 空壳的名字**就是**概念名 (由 `ths_concept_summary` driver 自动观测
       生成), 精确名分支因此把 **32 条别名发给了空壳** (多为 exact=1), 正主 active
       题材反拿不到 —— 实测 `星闪概念`/`雅下水电概念`/`MLCC概念`/`光纤概念` 全被空壳
       截胡, 对应题材长期未命中板块。
    2. **分层最佳匹配取代 first-match+break** (`_best_alias_owner`): 原遍历取首个
       命中者, 结果依赖 ``get_themes`` 返回顺序 (实测 `创新药` → `mrna-vaccine`)。
    3. **ASCII 词内子串防护** (`_contains_name`): 原裸 `cname in tn` 让 `'AI PC'`
       命中 `'AI PCB（高多层/HDI）'`。
    4. **自动源收敛** (`prune_auto_aliases`): 本轮未再产出的 ``ths_auto`` 别名
       (限定在本轮扫描的概念名范围内) 一并删除, 使自动源集合 = 当前规则的产出集合,
       不再累积陈旧行 (原实现只增不减, 规则收窄后旧错别名会永久留存)。

    **2026-09-14 口径裁决 (用户) —— 概念名来源取 ①∪②**:
    ①``ths_concept_list`` (SPEC §7.3 指定, 周更全量) 与 ②``ths_flow_summary
    kind='concept'`` (**`_ths_board` 的实际匹配面**) 差 15 个名字
    (`CRO概念`/`AIGC概念`/`MicroLED概念`/`Web3.0`/`光伏建筑一体化` …) ——
    只读 ① 时这些板**永远生成不出别名**, 实测 `cxo`↔`CRO概念` 因此长期未命中。
    ② 取**全表 distinct**(板名集合稳定, 不随单日断供缩水); 收敛 scope 同用并集 ——
    ② 某日为空时 scope 收窄 ⇒ **少删不误删**, 方向安全 (与「空匹配面禁收敛」同族)。
    """
    exact = 0
    partial = 0
    concepts = 0
    kept = 0
    # 别名只服务**活跃**题材的板块/事件归一 (SPEC §7.3 用途①); 空壳无成分,
    # 拿别名无用且会截胡正主 → 排除。人工源不受影响 (来源闸在 store 侧)。
    themes = st.get_themes(status="active")
    keep: set[tuple[str, str]] = set()
    scanned: set[str] = set()
    # 概念名来源 = ① (ths_concept_list) ∪ ② (ths_flow_summary concept, 即实际匹配面)
    names: set[str] = set()
    for r in st._conn.execute("SELECT name FROM ths_concept_list").fetchall():
        names.add(_norm_name(r["name"]))
    for r in st._conn.execute(
        "SELECT DISTINCT board FROM ths_flow_summary WHERE kind='concept'"
    ).fetchall():
        names.add(_norm_name(r["board"]))
    for cname in sorted(n for n in names if len(n) >= 2):
        scanned.add(cname)
        concepts += 1
        hit = _best_alias_owner(themes, cname)
        if hit is None:
            continue
        tid, is_exact = hit
        keep.add((tid, cname))
        if st.upsert_alias(cname, tid, "ths_auto", exact=is_exact):
            if is_exact:
                exact += 1
            else:
                partial += 1
        else:
            kept += 1
    # 收敛只在**真有匹配面**时执行: active 题材集为空 (库半初始化 / 状态被批量
    # 改动) 时 keep 必为空, prune 会把面内自动别名**全删** —— 那是「空输入 ⇒
    # 静默撤回」的 fail-open, 与本批「数据面失败不撤回」的口径相反 (别名下一轮
    # 还能重生成, 但被删的瞬间覆盖率是无解释下跌)。无匹配面 ⇒ 本轮不下结论。
    removed = st.prune_auto_aliases(keep, scope=scanned) if themes else 0
    return {
        "exact": exact,
        "partial": partial,
        "concepts": concepts,
        "kept": kept,
        "removed": removed,
    }


def match_existing(st: IntelStore, candidate_name: str) -> str | None:
    """候选概念名 → 已存在题材 theme_id; 无命中 None (确定性判定)."""
    name = _norm_name(candidate_name)
    if not name:
        return None
    # 1) 别名精确命中 (含 THS 概念名同义)
    hit = st.alias_theme(name)
    if hit:
        return hit[0]
    # 2) 题材名精确命中
    for t in st.get_themes(status=None):
        if t["name"] == name:
            return t["theme_id"]
    # 3) 双向包含 (≥2 字才判定, 防单字误伤)
    if len(name) >= 2:
        for t in st.get_themes(status=None):
            tn = _norm_name(t["name"])
            if len(tn) >= 2 and (name in tn or tn in name):
                return t["theme_id"]
    return None


def screen_candidates(
    st: IntelStore,
    judge_items: list[Any],
    *,
    output_path: Path,
    batch: str = "",
) -> dict[str, Any]:
    """判定表机械复核 → 落盘 (schema 与 batch8 一致: candidate_name/decision/
    reason/overlap_subject). 返回 {total, overridden_existing, path}.

    judge_items 来自分析师口径表 (screen_batchN_table.py) 或 LLM 判定,
    每项 {candidate_name, decision, reason, overlap_subject}.
    """
    rows: list[dict[str, Any]] = []
    overridden = 0
    for item in judge_items:
        if not isinstance(item, dict):
            continue
        name = _norm_name(item.get("candidate_name") or "")
        decision = str(item.get("decision") or "")
        reason = str(item.get("reason") or "")
        overlap = item.get("overlap_subject") or []
        tid = match_existing(st, name)
        if tid and decision.startswith("PASS_"):
            # 机械拦截: 分析师判 PASS 但库内已存在 → 覆写 REJECT_已存在
            decision = _EXISTING_DECISION
            reason = f"已存在题材: {tid}"
            overridden += 1
        rows.append(
            {
                "candidate_name": name,
                "decision": decision,
                "reason": reason[:60],
                "overlap_subject": [str(o) for o in overlap],
            }
        )
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.tz_utils import now_cn

    payload = {"batch": batch, "date": now_cn().date().isoformat(), "rows": rows}
    atomic_write_json(output_path, payload)
    return {
        "total": len(rows),
        "overridden_existing": overridden,
        "path": str(output_path),
    }


def import_relations(st: IntelStore, screen_path: Path) -> dict[str, Any]:
    """初筛 JSON 的 overlap_subject → theme_relations(overlap). 返回新增关系数.

    R2-B4 (B4-F8): 读文件失败原静默返回 {"relations": 0} —— 「路径错/半写
    损坏」与「确实无关系」三种结局不可区分, 操作者会当作已处理。
    """
    try:
        data = json.loads(screen_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("初筛 JSON 读取失败, 关系导入未执行 (%s): %s", screen_path, e)
        return {"relations": 0, "error": str(f"{type(e).__name__}: {e}")}
    rows = data.get("rows") if isinstance(data, dict) else data
    n = 0
    for item in rows or []:
        name = _norm_name(item.get("candidate_name") or "")
        tid = match_existing(st, name)
        if not tid:
            continue
        for other in item.get("overlap_subject") or []:
            other_id = match_existing(st, str(other))
            if not other_id or other_id == tid:
                continue
            st.upsert_relation(tid, other_id, "overlap", note="batch8 overlap_subject")
            n += 1
    return {"relations": n}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 题材初筛/别名/关系 (G3)")
    parser.add_argument("--data-dir", default="")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("import-aliases")
    p_rel = sub.add_parser("import-relations")
    p_rel.add_argument("--screen-json", required=True)
    p_screen = sub.add_parser("screen")
    p_screen.add_argument("--judge-json", required=True, help="判定表 JSON (batch8 schema)")
    p_screen.add_argument("--batch", default="")
    args = parser.parse_args(argv)
    if args.data_dir:
        # 进程级 env 覆盖只对本次 main 生效 (env_utils 权威源, 禁 os.environ 直写)
        from my_trader_pkg.env_utils import scoped_env

        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _main_body(args)
    return _main_body(args)


def _main_body(args: argparse.Namespace) -> int:
    cfg = IntelConfig.from_env()
    st = IntelStore(cfg.db_path)
    try:
        if args.cmd == "import-aliases":
            print(json.dumps(import_aliases(st), ensure_ascii=False, allow_nan=False))
            return 0
        if args.cmd == "import-relations":
            print(
                json.dumps(
                    import_relations(st, Path(args.screen_json)),
                    ensure_ascii=False,
                    allow_nan=False,
                )
            )
            return 0
        judge = json.loads(Path(args.judge_json).read_text(encoding="utf-8"))
        items = judge if isinstance(judge, list) else judge.get("rows", [])
        from my_trader_pkg.common.tz_utils import now_cn

        out = (
            cfg.knowledge_dir
            / f"obs_batch{args.batch or 'N'}_screen_{now_cn().date().strftime('%Y%m%d')}.json"
        )
        print(
            json.dumps(
                screen_candidates(st, items, output_path=out, batch=args.batch),
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 0
    finally:
        st.close()


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "auto_theme_id",
    "match_existing",
    "screen_candidates",
    "import_aliases",
    "import_relations",
]
