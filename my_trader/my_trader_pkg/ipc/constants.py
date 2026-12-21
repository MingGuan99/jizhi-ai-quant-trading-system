"""IPC 共享常量唯一权威源：L2 受控事件类型（监管红线，绝不出机房）与生产环境名白名单（HMAC 握手与 peer 身份验证共用同一判定口径，防漂移）。"""

# 从 engine_server.py / kafka_tap.py 抽出的共享常量
# M-15 fix: 统一 L2_RESTRICTED 唯一权威源，消除漂移风险

# Level2 原始数据类型——绝不出机房（监管红线）
L2_RESTRICTED_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "quote_tick",
        "trade_tick",
        "order_queue",
    }
)

# 生产环境名白名单——env.name 命中其一即视为受保护(生产)环境。
# 唯一权威源（ipc_assembly 自愈舰队修复 2026-06-19）：
# HMAC 握手路径（engine_server._require_hmac_when_no_secret）与 peer 身份验证路径
# （peer_auth._is_strict_auth）必须共享此集合，消除"是否生产"判定的口径漂移
# （历史上 peer_auth 只认字面量 "production"，而 HMAC 认 5 名 → live/prod/real/trading
# 命名的生产机上 peer_auth 这层纵深防御被静默削弱）。
PRODUCTION_ENV_NAMES: frozenset[str] = frozenset(
    {
        "prod",
        "production",
        "live",
        "trading",
        "real",
    }
)
