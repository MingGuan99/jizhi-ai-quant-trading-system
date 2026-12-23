#!/usr/bin/env python3
"""池序列重建编排 (股票池 × NT 回测整合 SPEC 20260825 §7.3).

三级降级路径 (优先级从高到低, method=auto 自动逐级回落):
1. replay_chain      跑 replay_backtest.run_day(day) 三批链重建 (与生产同口径,
                     含 PIT 可投域重建 + 准入闸 + 冷却), 从回放库 15:45 快照
                     + 当日准入留痕合成层字段;
2. admission_replay  回放链跑不动时, 用生产 pool_admission_log 当日 admitted
                     记录近似池成员;
3. universe_backfill 只有可投域快照时, 用当日 in_investable=1 集合作 L1 域序列。

任一降级都写清 source 与 universe_ok (fail-visible, SPEC 设计原则 5)。
幂等: 同 trade_date 原子替换 (replace_date 单事务), 可重跑; 空集拒绝覆盖
(防降级路径把已有更优序列清成 0 行)。

用法: python scripts/rebuild_pool_series.py --day 20260822 [--method auto]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import sys
from pathlib import Path
from typing import Any
from uuid import UUID

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from scripts.replay_backtest import run_day  # noqa: E402  (回放链权威实现, 测试可 patch 本引用)

from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry  # noqa: E402

_DEFAULT_SERIES_DB = _ROOT / "data" / "intel_replay" / "pool_series.sqlite"
_DEFAULT_REPLAY_ROOT = _ROOT / "data" / "intel_replay"
_DEFAULT_PROD_DB = _ROOT / "data" / "intel" / "intel.sqlite"

#: 起跑前探活 xtdata 的快速失败标记；父进程（run_batch）据此把批结果标 degraded 并点名
#: 连接失败原因，而不是等 2850s 超时只留一句「池序列重建失败」。
POOL_SERIES_XTDATA_UNREACHABLE = "pool_series_xtdata_unreachable"


def _xtdata_unreachable_reason() -> str | None:
    """起跑前判活 xtdata；只有「确证连不上」才快速失败。

    复用 ``market_data_sync_probe`` 的唯一探针实现（调官方 ``get_client()``）：
    SDK 缺失或没有探针 API 时返回 ``None`` 放行，不把「无法判断」误判成「服务不可达」。
    """
    try:
        from xtquant import xtdata
    except Exception:
        return None
    from my_trader_pkg.intel.market_data_sync_probe import probe_xtdata_service

    probe = probe_xtdata_service(xtdata)
    if probe.get("ok"):
        return None
    return str(probe.get("error") or probe.get("reason_code") or "xtquant_service_unreachable")


def _admitted_layers_by_code(admissions: list[dict[str, Any]]) -> dict[str, set[str]]:
    from my_trader_pkg.intel.pools_ui import POOL_REGISTRY

    # lt/mt/ms/st 研究泳道准入日志包含仅观察种子和研究建议；不能并进主链
    # 回测选股域。泳道身份从目录权威推导，覆盖 lt_hypothesis 等非目录研究
    # 支撑日志。ms/st 为 2026-09-10 补齐 (24h 审计: st_scan 每日自动写
    # admitted, 原清单遗漏会把研究候选混入主链回测序列)。
    research_lanes = {spec.lane for spec in POOL_REGISTRY if spec.lane in {"lt", "mt", "ms", "st"}}
    out: dict[str, set[str]] = {}
    for r in admissions:
        layer = str(r.get("pool_layer") or "unknown")
        if r.get("decision") != "admitted" or layer.partition("_")[0] in research_lanes:
            continue
        out.setdefault(str(r["code"]), set()).add(layer)
    return out


def rebuild_replay_chain(
    day: _dt.date,
    *,
    replay_root: Path,
    series_db: Path,
    prod_db: Path = _DEFAULT_PROD_DB,
    force: bool = False,
    allow_approximate: bool = True,
) -> dict[str, Any]:
    """回放链重建: 跑当日三批链 → 15:45 快照 + 准入留痕层 → 池序列."""
    from my_trader_pkg.intel.pool_series import (
        APPROXIMATE_REPLAY_SOURCE,
        TRUE_POOL_SOURCE,
        PoolSeriesStore,
        payload_to_row,
    )
    from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE
    from my_trader_pkg.intel.store import read_admission_rows, read_pool_snapshot_payloads

    res = run_day(day, replay_root=replay_root, prod_db=prod_db)
    if not isinstance(res, dict) or res.get("day") != day.isoformat():
        raise RuntimeError(f"回放返回异常: {res!r}")
    source = res.get("pool_source")
    if source not in (TRUE_POOL_SOURCE, APPROXIMATE_REPLAY_SOURCE):
        failures = {
            name: res[name].get("error")
            for name in ("preopen", "preauction", "afterclose")
            if res[name].get("ok") is not True
        }
        raise RuntimeError(f"replay_chain 本次未形成有效盘后快照: {day} {failures}")
    attempt_id = UUID(hex=str(res["attempt_id"])).hex
    if source == APPROXIMATE_REPLAY_SOURCE and not allow_approximate:
        raise RuntimeError(
            f"replay_chain 本次仅有近似结果: {day} {attempt_id} {res['approximate_reasons']}"
        )
    replay_db = replay_root / day.strftime("%Y%m%d") / attempt_id / "intel.sqlite"
    if not replay_db.exists():
        raise FileNotFoundError(f"回放库缺失: {replay_db}")
    payloads = read_pool_snapshot_payloads(replay_db, day, as_of=BATCH_EFFECTIVE["afterclose"])
    if len(payloads) != res["pool_n"]:
        raise RuntimeError(f"replay_chain 本次快照行数不匹配: {day} {attempt_id}")
    layers_by_code = _admitted_layers_by_code(read_admission_rows(replay_db, day))
    rows: list[dict[str, Any]] = []
    layer_fallback_n = 0
    for p in payloads:
        code = str(p.get("code") or "")
        layers = sorted(layers_by_code.get(code) or set())
        if layers:
            for layer in layers:
                rows.append(payload_to_row(p, layer))
        else:
            # 无准入留痕层 → pool_tag 兜底 (未经准入闸的宽集合, 计数留痕)
            rows.append(payload_to_row(p, str(p.get("pool_tag") or "active")))
            layer_fallback_n += 1
    if not rows:
        # 空集覆盖会把已有更优序列清成 0 行; 抛错让 auto 回落下一级 (fail-visible)
        raise RuntimeError(f"replay_chain 当日无快照载荷: {day}")
    store = PoolSeriesStore(series_db)
    try:
        n = store.replace_date(
            rows,
            trade_date=day,
            source=source,
            universe_ok=bool(res.get("universe_gate")),
            force=force,
        )
    finally:
        store.close()
    return {
        "method": "replay_chain",
        "source": source,
        "attempt_id": attempt_id,
        "theme_inputs": res["theme_inputs"],
        "predecessor_pool": res["predecessor_pool"],
        "approximate_reasons": res["approximate_reasons"],
        "pool_n": len(payloads),
        "rows": n,
        "universe_ok": bool(res.get("universe_gate")),
        "layer_fallback_n": layer_fallback_n,
    }


def rebuild_admission(
    day: _dt.date, *, prod_db: Path, series_db: Path, force: bool = True
) -> dict[str, Any]:
    """准入留痕回放: 生产库当日 admitted 记录 → 池序列."""
    from my_trader_pkg.intel.pool_series import PoolSeriesStore
    from my_trader_pkg.intel.store import (
        read_admission_rows,
        read_pool_snapshot_payloads,
        read_universe_rows,
    )

    if not prod_db.is_file():
        raise FileNotFoundError(f"生产决策库缺失: {prod_db}")
    layers_by_code = _admitted_layers_by_code(read_admission_rows(prod_db, day))
    universe_ok = bool(read_universe_rows(prod_db, day))
    theme_by_code: dict[str, str] = {}
    for p in read_pool_snapshot_payloads(prod_db, day, as_of="15:45"):
        code = str(p.get("code") or "").split(".")[0]
        theme = str(p.get("theme_id") or "")
        if code and theme:
            theme_by_code[code] = theme
    rows = [
        {
            "code": code,
            "layer": layer,
            "grade": "",
            "theme_ids": [theme_by_code[code]] if code in theme_by_code else [],
            "position_cap": "",
        }
        for code, layers in sorted(layers_by_code.items())
        for layer in sorted(layers)
    ]
    if not rows:
        # 空集覆盖会把已有更优序列清成 0 行; 抛错让 auto 回落下一级 (fail-visible)
        raise RuntimeError(f"admission_replay 当日无 admitted 记录: {day}")
    store = PoolSeriesStore(series_db)
    try:
        n = store.replace_date(
            rows, trade_date=day, source="admission_replay", universe_ok=universe_ok, force=force
        )
    finally:
        store.close()
    return {
        "method": "admission_replay",
        "pool_n": len(layers_by_code),
        "rows": n,
        "universe_ok": universe_ok,
        "theme_fill_n": sum(1 for code in layers_by_code if code in theme_by_code),
    }


def rebuild_universe(
    day: _dt.date, *, prod_db: Path, series_db: Path, force: bool = True
) -> dict[str, Any]:
    """可投域回补: 生产库当日 in_investable=1 → 池序列 (L1 域, 不等价于池)."""
    from my_trader_pkg.intel.pool_series import PoolSeriesStore
    from my_trader_pkg.intel.store import read_universe_rows

    if not prod_db.is_file():
        raise FileNotFoundError(f"生产决策库缺失: {prod_db}")
    rows_in = [r for r in read_universe_rows(prod_db, day) if r.get("in_investable")]
    universe_ok = bool(rows_in)
    rows = [
        {
            "code": str(r["code"]),
            "layer": "universe",
            "grade": "",
            # theme_ids 恒 [] 即真值 (Z-5 字段 a): universe 层是可投域快照,
            # 无题材概念, [] 是如实空而非未填充。
            "theme_ids": [],
            "position_cap": "",
        }
        for r in rows_in
    ]
    if not rows:
        raise RuntimeError(f"universe_backfill 当日无 in_investable 行: {day}")
    store = PoolSeriesStore(series_db)
    try:
        n = store.replace_date(
            rows, trade_date=day, source="universe_backfill", universe_ok=universe_ok, force=force
        )
    finally:
        store.close()
    return {
        "method": "universe_backfill",
        "pool_n": len(rows_in),
        "rows": n,
        "universe_ok": universe_ok,
    }


def rebuild(
    day: _dt.date,
    *,
    method: str = "auto",
    replay_root: Path = _DEFAULT_REPLAY_ROOT,
    prod_db: Path = _DEFAULT_PROD_DB,
    series_db: Path = _DEFAULT_SERIES_DB,
    force: bool = False,
    skip_replay: bool = False,
) -> dict[str, Any]:
    """重建单日池序列 (auto = replay_chain → admission_replay → universe_backfill).

    源优先级护栏: 当日已有更高优先级 source 时低级重建被跳过 (skipped 留痕,
    非失败 —— 继续降级只会同样被拒); force=True 显式越过护栏覆盖。
    auto 仅发布合格回放，近似结果让位于准入留痕或可投域回补；显式选择
    replay_chain 可读取近似回放。auto 回落原因随 degraded_from 带回。

    ``skip_replay`` 只用于 ``auto``：xtquant 服务确证不可达时跳过需要活连接的回放级，
    仍执行只读 ``prod_db`` 的 ``admission_replay`` / ``universe_backfill``（2026-12-01
    现场：16:35 瞬时断连不应连带丢掉当日可回补的池序列）。
    """
    from my_trader_pkg.intel.pool_series import SourceDowngradeError

    attempts: list[str]
    if method == "auto":
        attempts = ["replay_chain", "admission_replay", "universe_backfill"]
        if skip_replay:
            attempts = attempts[1:]
    elif method in ("replay_chain", "admission_replay", "universe_backfill"):
        attempts = [method]
    else:
        raise ValueError(f"未知 method: {method!r}")
    errors: list[str] = []
    if skip_replay and method == "auto":
        errors.append("replay_chain: 跳过（xtquant 服务不可达）")
    # 显式准入/可投域重建保持覆盖契约；近似回放覆盖较优来源须另外指定 --force。
    effective_force = force or method != "auto"
    for m in attempts:
        try:
            if m == "replay_chain":
                res = rebuild_replay_chain(
                    day,
                    replay_root=replay_root,
                    series_db=series_db,
                    prod_db=prod_db,
                    force=force,
                    allow_approximate=method != "auto",
                )
            elif m == "admission_replay":
                res = rebuild_admission(
                    day, prod_db=prod_db, series_db=series_db, force=effective_force
                )
            else:
                res = rebuild_universe(
                    day, prod_db=prod_db, series_db=series_db, force=effective_force
                )
        except SourceDowngradeError as e:
            # 已有更优序列: 跳过而非失败 (降级链继续走只会同样被拒)
            return {
                "method": m,
                "skipped": "higher_source_present",
                "detail": str(e),
                "degraded_from": errors,
            }
        except Exception as e:  # 逐级回落 (fail-visible: 错误随结果带回)
            errors.append(f"{m}: {type(e).__name__} {e}")
            continue
        if errors:
            res["degraded_from"] = errors
        return res
    raise RuntimeError("三级重建全部失败: " + "; ".join(errors))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="池序列重建 (SPEC 20260825 §7.3)")
    parser.add_argument("--day", required=True, help="YYYYMMDD 交易日")
    parser.add_argument(
        "--method",
        default="auto",
        choices=("auto", "replay_chain", "admission_replay", "universe_backfill"),
        help="重建路径 (默认 auto 逐级回落)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="越过源优先级护栏强制覆盖 (当日已有更优 source 时默认拒绝)",
    )
    parser.add_argument("--series-db", type=Path, default=_DEFAULT_SERIES_DB)
    parser.add_argument("--replay-root", type=Path, default=_DEFAULT_REPLAY_ROOT)
    parser.add_argument("--prod-db", type=Path, default=_DEFAULT_PROD_DB)
    args = parser.parse_args(argv)
    day = _dt.datetime.strptime(args.day, "%Y%m%d").date()
    # 独立入口必须自行修补 xtquant 连接配置：父进程的 ensure_xtdata_ini 只作用于父进程，
    # 子进程不修补时安装路径含中文会让 xtdata 一直连不上（2026-11-25/26/12-01 池序列批
    # 各耗满 2850s；同型修复见竞价 / 温度计 / 历史回补等独立入口）。
    prepare_xtquant_entry()
    unreachable = _xtdata_unreachable_reason()
    if unreachable is not None and args.method == "replay_chain":
        # 显式要求回放链时无法降级：快速失败并留下可被父批识别的标记。
        print(f"池序列重建前置探针失败：{unreachable}", file=sys.stderr)
        print(POOL_SERIES_XTDATA_UNREACHABLE, file=sys.stderr)
        return 2
    if unreachable is not None:
        # auto / 只读回退级：只跳过需要活连接的 replay_chain，保留读 prod_db 的两级回退，
        # 避免 16:35 瞬时断连连带丢掉当日可回补的池序列。
        print(
            f"池序列重建：xtquant 服务不可达（{unreachable}），跳过回放链，改用只读回退",
            file=sys.stderr,
        )
    if not args.prod_db.is_file():
        raise FileNotFoundError(f"生产决策库缺失: {args.prod_db}")
    args.series_db.parent.mkdir(parents=True, exist_ok=True)
    result = rebuild(
        day,
        method=args.method,
        replay_root=args.replay_root,
        prod_db=args.prod_db,
        series_db=args.series_db,
        force=args.force,
        skip_replay=unreachable is not None,
    )
    print(f"[OK] {day.isoformat()} 池序列重建: {result}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
