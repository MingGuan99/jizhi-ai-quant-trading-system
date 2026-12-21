"""Level2 微观结构引擎手动冒烟脚本：驱动 MicrostructureEngine 灌入 30 档模拟盘口，验证快照产出链路可跑通（非 pytest 用例，需手动执行）.

原名 test_engine_smoke.py，2026-09-22 越界测试根清偿改名（test_→probe_）；
配套登记（coverage omit / t3_accepted / 发行树 FORBIDDEN_FILES）已同步。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from my_trader_pkg.level2_processor.engine import MicrostructureEngine

engine = MicrostructureEngine(window_size=50)

for tick in range(30):
    bid_s = [500.0 + tick * 10, 300.0 - tick * 5, 200.0, 100.0, 50.0]
    ask_s = [300.0 - tick * 8, 200.0 + tick * 3, 400.0, 150.0, 100.0]
    bid_od = [10 + tick, 8, 5, 3, 2]
    ask_od = [6 + tick // 2, 4, 8, 3, 2]

    snap = engine.analyze_from_arrays(
        instrument_id="000001.SZ",
        bid_prices=[100.0, 99.9, 99.8, 99.7, 99.6],
        bid_sizes=bid_s,
        ask_prices=[100.1, 100.2, 100.3, 100.4, 100.5],
        ask_sizes=ask_s,
        ts_event=1_000_000_000 + tick * 500_000_000,
        bid_orders=bid_od,
        ask_orders=ask_od,
    )

snap = engine.get_latest()
if snap:
    print(f"=== Last tick ({len(engine.get_history())} total) ===")
    print(f"obi_top5: {snap.obi_top5}")
    print(f"spread_bps: {snap.spread_bps}")
    print(f"queue_arrival_bid: {snap.queue_arrival_bid}")
    print(f"queue_arrival_ask: {snap.queue_arrival_ask}")
    print(f"queue_cancel_bid: {snap.queue_cancel_bid}")
    print(f"queue_cancel_ask: {snap.queue_cancel_ask}")
    print(f"queue_imbalance_ratio: {snap.queue_imbalance_ratio}")
    print(f"spread_regime: {snap.spread_regime}")
    print(f"spread_percentile: {snap.spread_percentile}")
    print(f"spread_jump_detected: {snap.spread_jump_detected}")

    qd = engine._queue_dyn
    ca_bid, ca_ask = qd.get_cancel_to_add_ratio()
    print(f"cancel_to_add (bid/ask): {ca_bid} / {ca_ask}")

    sp = engine._spread_pat
    mr = sp.get_mean_reversion_signal()
    print(f"mean_reversion_signal: {mr}")
else:
    print("FAILED")
