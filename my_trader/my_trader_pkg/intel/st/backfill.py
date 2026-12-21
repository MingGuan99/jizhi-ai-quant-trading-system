"""周期档历史回放 (SPEC 20260909 v1.1 §12 P3 验收: 2026-09 三样例日可重算).

复用 ``run_st_scan`` 幂等落库 (st_env/st_scores PIT 键覆盖, 重跑一致);
回放报告对照研究归档一 §2.2 实盘样例——涨停家数为同口径可比项, 炸板率/
晋级率为 zt_pool 近似口径 (归档一为全市场口径), 报告注明口径差不作硬判
(§12 P3 验收口径 = 「可重算一致」, 非「与复盘帖数值相等」).

回放不注册调度批。单日历史回补的**唯一显式入口**是
``my_trader_pkg.intel.st.historical_backfill``（先经
``my_trader_pkg.intel.market_data.historical_backfill`` 封存 ``purpose=backfill``
的历史行情包）；本模块保留多日批的一次性/手工工具语义，不挂调度。
``run_batch`` 的历史 ``--date`` 已 fail-closed（rc=2，不写生产规范产物）。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn

logger = logging.getLogger("intel.st.backfill")

# 归档一 §2.2 实盘样例 (复盘帖口径; 涨停家数可同比, 其余口径不同仅留痕)
_SAMPLES: dict[str, dict[str, float | int]] = {
    "2026-09-04": {"limit_up": 39, "limit_down": 9, "break_rate": 0.552},
    "2026-09-07": {"limit_up": 93, "limit_down": 2},
    "2026-09-08": {"limit_up": 70, "limit_down": 0, "break_rate": 0.346},
}
# 涨停家数对照容差 (±30%, 口径差留痕非硬判; 归档口径 vs zt_pool/1d 自算)
_LIMIT_UP_TOL = 0.30


def run_st_backfill(
    cfg: Any,
    dates: list[_dt.date],
    *,
    store: Any = None,
    market_loader: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """逐日回放 st_scan + 对照报告 (幂等: 同日期重跑覆盖 PIT 键).

    market_loader 透传 run_st_scan (测试注入点); 报告落
    ``st_dir/st_replay_report.json`` (确定性载荷, 重跑一致).

    **空日期入参拒绝** (2026-09-13 24h 审计): ``dates`` 为空曾**静默成功** ——
    循环空转 ⇒ ``report={}`` ⇒ 收尾仍无条件 ``atomic_write_json`` 覆盖既有
    对照报告为空载荷, 且 ``failed_days=0`` ⇒ 返回 ``ok=True``、退出码 0。
    手工批不带 ``--date`` 即触发。现按「无日期 = 无可回放样本」显式失败,
    **不写盘**, 保住上一次真实回放的产物。
    """
    from my_trader_pkg.intel.st.pools import run_st_scan
    from my_trader_pkg.intel.store import IntelStore

    if not dates:
        return {
            "ok": False,
            "degraded": False,
            "message": (
                "st 回放拒绝空日期入参 (需 --date YYYYMMDD 或非空 dates): "
                "空跑会以空载荷覆盖既有 st_replay_report.json"
            ),
            "report": {},
        }

    own = store is None
    st = store or IntelStore(cfg.db_path)
    report: dict[str, Any] = {}
    try:
        for d in dates:
            r = run_st_scan(cfg, today=d, store=st, market_loader=market_loader)
            env = st.st_env_latest(before=d)
            env = env if env and env.get("biz_date") == d.isoformat() else {}
            row: dict[str, Any] = {
                "ok": bool(r.get("ok")),
                "degraded": bool(r.get("degraded")),
                "stage": env.get("stage"),
                "env_coeff": env.get("env_coeff"),
                "limit_up_cnt": env.get("limit_up_cnt"),
                "limit_down_cnt": env.get("limit_down_cnt"),
                "max_board": env.get("max_board"),
                "promotion_rate": env.get("promote_rate"),
                "break_rate": env.get("break_rate"),
                "yest_board_prem": env.get("yest_board_prem"),
                "zt_source": (env.get("payload") or {}).get("zt_source"),
                "zt_prev_source": (env.get("payload") or {}).get("zt_prev_source"),
            }
            sample = _SAMPLES.get(d.isoformat())
            if sample:
                lu = env.get("limit_up_cnt")
                row["sample"] = {
                    "ref_limit_up": sample["limit_up"],
                    "limit_up_match": (
                        isinstance(lu, int)
                        and abs(lu - int(sample["limit_up"]))
                        <= int(sample["limit_up"]) * _LIMIT_UP_TOL
                    ),
                    "note": "涨停家数同口径对照 (±30% 容差); 炸板率/晋级率为 zt_pool 近似口径, 不复盘帖全市场口径, 仅留痕",
                }
            report[d.isoformat()] = row
        cfg.st_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(
            cfg.st_dir / "st_replay_report.json",
            {
                "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                "samples_note": "归档一 §2.2 复盘帖口径对照; 重跑覆盖幂等",
                "report": report,
            },
        )
        failed_days = sum(not row["ok"] for row in report.values())
        return {
            "ok": failed_days == 0,
            "degraded": any(r["degraded"] for r in report.values()),
            "message": (
                f"st 回放完成 {len(report)} 日，失败 {failed_days} 日 → "
                f"{cfg.st_dir / 'st_replay_report.json'}"
            ),
            "report": report,
        }
    finally:
        if own:
            st.close()


__all__ = ["run_st_backfill"]
