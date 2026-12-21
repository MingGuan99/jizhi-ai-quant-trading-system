"""QMT BigQMT Bridge 策略入口（官方定时器泵）。

QMT 官方约束：策略内 Python 不支持多线程/多进程，所有策略在同一线程执行。
因此不使用后台泵线程，而是用 ContextInfo.schedule_run（新版）/ run_time（旧版）
注册每秒定时器，在 QMT 策略线程上消费数据域 RPC；执行域仅最新 bar 才消费。
"""

import datetime
import os

os.environ.setdefault("BIGQMT_REDIS_HOST", "127.0.0.1")
os.environ.setdefault("BIGQMT_REDIS_PORT", "6380")
os.environ.setdefault("BIGQMT_REDIS_DB", "8")

import bigqmt_stream_bridge_py36 as _bridge_mod  # noqa: E402

_TIMER_NAME = "bigqmt-pump"


def _pump_timer(ContextInfo=None):
    try:
        _bridge_mod.pump_all(ContextInfo)
    except Exception as exc:
        print(f"BigQMT 定时泵异常: {exc!r}")


def _qmt_account(ContextInfo):
    acct = globals().get("account")
    atype = globals().get("accountType")
    if acct:
        os.environ["BIGQMT_ACCOUNT_ID"] = str(acct)
    else:
        acct = os.environ.get("BIGQMT_ACCOUNT_ID", "")
    if atype:
        os.environ["BIGQMT_ACCOUNT_TYPE"] = str(atype)
    try:
        if acct:
            ContextInfo.set_account(acct)
    except Exception as exc:
        print(f"BigQMT set_account 失败: {exc!r}")
    return str(acct or ""), str(atype or "STOCK")


def init(ContextInfo):
    _qmt_account(ContextInfo)
    ok = _bridge_mod.init(ContextInfo)
    cst = datetime.timezone(datetime.timedelta(hours=8))
    start = datetime.datetime.now(cst) + datetime.timedelta(seconds=1)
    registered = False
    try:
        key = ContextInfo.schedule_run(
            _pump_timer,
            start.strftime("%Y%m%d%H%M%S"),
            -1,
            datetime.timedelta(seconds=1),
            _TIMER_NAME,
        )
        registered = key is not None
    except Exception as exc:
        print(f"BigQMT schedule_run 注册失败: {exc!r}")
    if not registered:
        try:
            ContextInfo.run_time("_pump_timer", "1nSecond", "2019-10-14 13:20:00")
            registered = True
        except Exception as exc:
            print(f"BigQMT run_time 注册失败: {exc!r}")
    print("BigQMT 定时泵注册: %s" % ("ok" if registered else "failed"))
    return ok


def after_init(ContextInfo):
    _pump_timer(ContextInfo)


def handlebar(ContextInfo):
    # 官方 1.2/1.4：历史 bar 逐根回调；历史回放不消费执行域，避免重复下单。
    try:
        if not ContextInfo.is_last_bar():
            return 0
    except Exception:
        return 0
    return _bridge_mod.adjust(ContextInfo)


def order_callback(ContextInfo, orderInfo):
    return _bridge_mod.order_callback(ContextInfo, orderInfo)


def deal_callback(ContextInfo, dealInfo):
    return _bridge_mod.deal_callback(ContextInfo, dealInfo)


def stop(ContextInfo=None):
    try:
        if ContextInfo is not None:
            ContextInfo.cancel_schedule_run(_TIMER_NAME)
    except Exception:
        pass
    try:
        return _bridge_mod.stop(ContextInfo)
    except Exception:
        return True
