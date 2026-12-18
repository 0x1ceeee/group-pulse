"""把信息流卡片落到本机 SQLite。

普通消息和市值异动卡只留 12 小时。CA 卡片的首发、有效基准和最新代表卡按最近一次提及
滑动保留 14 天（14 天内再提及会自动续期）；主动插入卡若正好是该 CA 的首次发现，也按
首发卡保留，其余同样 12 小时后清除。
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .calls import call_key, chain_key, token_key
from .config import display_group_ids, group_senders_by_id, harden

# 原始信息流，包括普通聊天和大部分 CA 重复提及。
KEEP_SECONDS = 12 * 3600
# CA 分析仍要跨天比较首发和当前倍数，所以每个 CA 单独留首发 / 最新代表卡。
CA_KEEP_SECONDS = 14 * 24 * 3600
# 排行榜候选物化缓存只用于后台刷新链路；短 TTL 防止时间窗口推进后计数过旧。
BOARD_CANDIDATE_CACHE_TTL = 120.0
QUERY_REJECTION_INVALID_TTL = 14 * 24 * 3600
QUERY_REJECTION_NO_PAIR_TTL = 6 * 3600
# 「同一个人连续说话」算一串：相邻两条间隔不超过这个值。跟前端堆叠用的
# STACK_GAP_SEC（web/feed.js）保持一致，不然上下文和视觉上的分簇会对不上。
RUN_GAP_SECONDS = 300
_HEAD_CA_SQL = (
    "CASE WHEN lower(substr(json_extract(payload, '$.addresses[0]'), 1, 2)) = '0x' "
    "THEN lower(json_extract(payload, '$.addresses[0]')) "
    "ELSE json_extract(payload, '$.addresses[0]') END"
)
_CARD_HAS_CA_SQL = (
    "EXISTS (SELECT 1 FROM json_each(json_extract(payload, '$.addresses')) AS ca "
    "WHERE CASE WHEN lower(substr(ca.value, 1, 2)) = '0x' "
    "THEN lower(ca.value) ELSE ca.value END = ?)"
)
_BASE_RETRY_DELAYS = (120, 600, 1800, 7200, 21600, 86400)
MANUAL_INSERT_CONVERSATION = "local:group-pulse"
MANUAL_INSERT_SENDER = "local:me"


def _as_float(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _as_pct(value: Any) -> float:
    """卡片上存的是 "50%" 这种文本，转成数字（百分比）。"""
    text = str(value or "").strip().rstrip("%")
    return _as_float(text)


def _token_has_data(token: dict[str, Any]) -> bool:
    symbol = str(token.get("symbol") or "").strip()
    return bool(
        (symbol and symbol.upper() != "TOKEN")
        or str(token.get("name") or "").strip()
        or _as_float(token.get("marketCap")) > 0
        or _as_float(token.get("priceUsd")) > 0
        or _as_float(token.get("liquidity")) > 0
    )


def _json_list(raw: Any) -> list[Any]:
    """把 SQLite json_extract 返回的数组稳定还原成列表；坏数据按空列表处理。"""
    if isinstance(raw, list):
        return raw
    if not isinstance(raw, str) or not raw:
        return []
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return value if isinstance(value, list) else []


def _token_for_address(
    raw: Any, address: str, chain: str = ""
) -> dict[str, Any]:
    """从卡片里的 tokenCards 找出对应传入 CA 的那一项。

    resolve_many 会丢掉查不到的空槽位，所以 tokenCards[0] 不一定是主合约。
    """
    raw = _json_list(raw)
    key = token_key(address, chain) if chain else call_key(address)
    for item in raw:
        if not isinstance(item, dict):
            continue
        candidate = (
            token_key(str(item.get("address") or ""), str(item.get("chain") or ""))
            if chain
            else call_key(str(item.get("address") or ""))
        )
        if candidate == key:
            return item
    return {}


def _chain_for_address(card: dict[str, Any], address: str) -> str:
    """从卡片上带回来的 tokenCards / cas 找出这个地址对应的链。"""
    key = call_key(address)
    if not key:
        return ""
    for token in card.get("tokenCards") or []:
        if not isinstance(token, dict):
            continue
        if call_key(str(token.get("address") or "")) == key and token.get("chain"):
            return chain_key(str(token["chain"]))
    for item in card.get("cas") or []:
        if not isinstance(item, dict):
            continue
        if call_key(str(item.get("address") or "")) == key and item.get("chain"):
            return chain_key(str(item["chain"]))
    return ""


class CardStore:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._dirty = 0
        self._conn = sqlite3.connect(str(path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cards (
                id TEXT PRIMARY KEY,
                conversation_id TEXT NOT NULL,
                create_time INTEGER NOT NULL,
                received_at INTEGER NOT NULL,
                payload TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS translations (
                message_id TEXT PRIMARY KEY,
                source_hash TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at INTEGER NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_translations_created "
            "ON translations(created_at)"
        )
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_cards_time ON cards(create_time)")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cards_conv_time ON cards(conversation_id, create_time)"
        )
        # 按发送人找发言（连发那一段的边界判断）以前只能顺着时间范围逐行
        # json_extract。表达式索引一次建好，之后按人查就是索引命中。
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cards_conv_sender "
            "ON cards(conversation_id, json_extract(payload, '$.senderUsername'))"
        )
        # 「只看星标」会跨群按发送人筛；没有这个单列表达式索引时，只能不断
        # 取一批再在 Python 里丢掉，星标用户很稀疏时会扫很多行。
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cards_sender "
            "ON cards(json_extract(payload, '$.senderUsername'))"
        )
        # 分页的稳定排序是 create_time + received_at；单列时间索引遇到同一秒的
        # 多条消息还要再做一次排序，补一个组合索引更贴合实际查询。
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cards_time_recv "
            "ON cards(create_time, received_at)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_cards_conv_time_recv "
            "ON cards(conversation_id, create_time, received_at)"
        )
        # 「这个合约在几个群被提到几次」按卡片上的第一个地址查（跟「首发」那行同一个
        # 合约）。EVM 不区分十六进制大小写；base58 地址保留原样。
        self._conn.execute(
            f"CREATE INDEX IF NOT EXISTS idx_cards_head_ca_v2 ON cards({_HEAD_CA_SQL})"
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS board_quote_peaks (
                address_key TEXT PRIMARY KEY,
                lifetime_mcap REAL NOT NULL,
                lifetime_at INTEGER NOT NULL,
                recent_mcap REAL NOT NULL,
                recent_at INTEGER NOT NULL
            )
            """
        )
        # 峰值 K 线已经检查到哪里。首次查完整发现后区间；以后只补
        # checked_until 附近的短区间，再与已有峰值取大，避免每轮重放全历史。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS board_kline_checkpoints (
                token_key TEXT PRIMARY KEY,
                first_at INTEGER NOT NULL DEFAULT 0,
                peak_mcap REAL NOT NULL DEFAULT 0,
                peak_at INTEGER NOT NULL DEFAULT 0,
                checked_until INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        # 发现时没行情时，用 K 线补出的基准。和聊天正文分开保存，免得普通消息
        # 过 12 小时被清掉后，每次刷新卡片都重新回补一遍。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS contract_bases (
                address_key TEXT PRIMARY KEY,
                first_at INTEGER NOT NULL,
                base_at INTEGER NOT NULL,
                base_mcap REAL NOT NULL,
                source TEXT NOT NULL,
                quote_at INTEGER NOT NULL DEFAULT 0,
                checked_at INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        base_columns = {
            str(row[1])
            for row in self._conn.execute("PRAGMA table_info(contract_bases)").fetchall()
        }
        if "quote_at" not in base_columns:
            self._conn.execute(
                "ALTER TABLE contract_bases ADD COLUMN quote_at INTEGER NOT NULL DEFAULT 0"
            )
        if "checked_at" not in base_columns:
            self._conn.execute(
                "ALTER TABLE contract_bases ADD COLUMN checked_at INTEGER NOT NULL DEFAULT 0"
            )
        # 首发时没取到价格、历史行情源又暂时失败的 CA 放在这里。
        # 和成功基准分开存，页面和后台都能据此做有限次、带退避的重试。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS contract_base_retries (
                address_key TEXT PRIMARY KEY,
                first_at INTEGER NOT NULL,
                attempts INTEGER NOT NULL,
                next_retry_at INTEGER NOT NULL,
                last_error TEXT NOT NULL,
                checked_at INTEGER NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_contract_base_retries_due "
            "ON contract_base_retries(next_retry_at)"
        )
        # 历史源明确不支持的链是链级结论。缓存后续刷新直接复用，
        # 避免同链每个 CA 都重新问一遍；随 CA 保留期一起过期。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS unsupported_chains (
                chain_key TEXT PRIMARY KEY,
                reason TEXT NOT NULL,
                checked_at INTEGER NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_unsupported_chains_checked "
            "ON unsupported_chains(checked_at)"
        )
        # 聊天正文会被 12 小时保留期清掉，但这张小表只记 CA 提及事实：
        # 地址、群和卡片 id，不保存正文，用来算 14 天累计次数与去重群数。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ca_mentions (
                address_key TEXT NOT NULL,
                card_id TEXT NOT NULL,
                conversation_id TEXT NOT NULL,
                sender TEXT NOT NULL DEFAULT '',
                create_time INTEGER NOT NULL,
                chain TEXT NOT NULL DEFAULT '',
                updated_at INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (address_key, card_id)
            )
            """
        )
        columns = {
            str(row[1])
            for row in self._conn.execute("PRAGMA table_info(ca_mentions)").fetchall()
        }
        if "chain" not in columns:
            self._conn.execute(
                "ALTER TABLE ca_mentions ADD COLUMN chain TEXT NOT NULL DEFAULT ''"
            )
        if "sender" not in columns:
            self._conn.execute(
                "ALTER TABLE ca_mentions ADD COLUMN sender TEXT NOT NULL DEFAULT ''"
            )
        if "updated_at" not in columns:
            self._conn.execute(
                "ALTER TABLE ca_mentions "
                "ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0"
            )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ca_mentions_address_time "
            "ON ca_mentions(address_key, create_time)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ca_mentions_chain_time "
            "ON ca_mentions(address_key, chain, create_time)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ca_mentions_time "
            "ON ca_mentions(create_time)"
        )
        # 每个 CA 的滑动保留窗口：最近一次被提及后重新续 14 天。
        # 卡片正文仍按 12 小时 / 代表卡清理，首发代表卡和首发信息跟着这张表保留。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ca_retention (
                address_key TEXT PRIMARY KEY,
                first_at INTEGER NOT NULL DEFAULT 0,
                last_at INTEGER NOT NULL DEFAULT 0,
                keep_until INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ca_retention_keep "
            "ON ca_retention(keep_until, last_at)"
        )
        # 清理任务算出的代表卡（首发 / 首个有效市值 / 最新聊天卡），供信息流、
        # 搜索、排行榜候选和首发快照复用；不是临时表，重启后查询也能看到。
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS ca_keep_cards (id TEXT PRIMARY KEY)"
        )
        # 排行榜后台刷新专用的候选物化缓存。消息保存和 CA 卡片查询都不读它；
        # 同一轮刷新后的补全重建、短时间重复刷新可直接复用聚合结果。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS board_candidate_cache (
                scope TEXT NOT NULL,
                position INTEGER NOT NULL,
                token_key TEXT NOT NULL,
                first_at INTEGER NOT NULL DEFAULT 0,
                last_at INTEGER NOT NULL DEFAULT 0,
                payload TEXT NOT NULL,
                PRIMARY KEY (scope, token_key)
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_board_candidate_cache_time "
            "ON board_candidate_cache(last_at)"
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS board_candidate_cache_meta (
                scope TEXT PRIMARY KEY,
                signature TEXT NOT NULL,
                revision INTEGER NOT NULL,
                cached_at REAL NOT NULL
            )
            """
        )
        # 排行榜查询负缓存：钱包/非代币/无交易对按候选地址记，明确不支持链
        # 仍由 unsupported_chains 管理。命中且未过期时，下次刷新直接过滤。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS board_query_rejections (
                token_key TEXT PRIMARY KEY,
                address TEXT NOT NULL DEFAULT '',
                chain TEXT NOT NULL DEFAULT '',
                reason TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                checked_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_board_query_rejections_expires "
            "ON board_query_rejections(expires_at)"
        )
        # CA 第一次被确认在哪条链后长期复用，后续同地址直接查该链。
        # 若直查失效，TokenIndex 会回退全链搜索并覆盖这条记录。
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ca_chains (
                address_key TEXT PRIMARY KEY,
                chain TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT '',
                checked_at INTEGER NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ca_chains_checked "
            "ON ca_chains(checked_at)"
        )
        schema_version = int(self._conn.execute("PRAGMA user_version").fetchone()[0] or 0)
        if schema_version < 1:
            # 升级到“同地址跨链分开统计”：旧索引没有链字段，从仍保留的卡片回填一次。
            self._conn.execute(
                """
                UPDATE ca_mentions AS mention
                SET chain = COALESCE(
                    (
                        SELECT lower(json_extract(token.value, '$.chain'))
                        FROM cards AS card
                        JOIN json_each(json_extract(card.payload, '$.tokenCards')) AS token
                        WHERE card.id = mention.card_id
                          AND CASE
                              WHEN lower(
                                  substr(json_extract(token.value, '$.address'), 1, 2)
                              ) = '0x'
                              THEN lower(json_extract(token.value, '$.address'))
                              ELSE json_extract(token.value, '$.address')
                          END = mention.address_key
                        LIMIT 1
                    ),
                    (
                        SELECT lower(json_extract(link.value, '$.chain'))
                        FROM cards AS card
                        JOIN json_each(json_extract(card.payload, '$.cas')) AS link
                        WHERE card.id = mention.card_id
                          AND CASE
                              WHEN lower(
                                  substr(json_extract(link.value, '$.address'), 1, 2)
                              ) = '0x'
                              THEN lower(json_extract(link.value, '$.address'))
                              ELSE json_extract(link.value, '$.address')
                          END = mention.address_key
                        LIMIT 1
                    ),
                    ''
                )
                WHERE mention.chain = ''
                """
            )
            self._conn.execute("PRAGMA user_version = 1")
        if schema_version < 2:
            # 屏蔽发言人要同时影响卡片和 14 天累计，必须在轻量索引里留下发言人。
            self._conn.execute(
                """
                UPDATE ca_mentions AS mention
                SET sender = COALESCE(
                    (
                        SELECT json_extract(card.payload, '$.senderUsername')
                        FROM cards AS card
                        WHERE card.id = mention.card_id
                    ),
                    ''
                )
                WHERE mention.sender = ''
                """
            )
            self._conn.execute("PRAGMA user_version = 2")
        self._conn.execute(
            """
            WITH ranked AS (
                SELECT
                    address_key,
                    chain,
                    create_time,
                    ROW_NUMBER() OVER (
                        PARTITION BY address_key
                        ORDER BY create_time DESC, card_id DESC
                    ) AS rank_no
                FROM ca_mentions
                WHERE chain <> ''
            )
            INSERT OR IGNORE INTO ca_chains(address_key, chain, source, checked_at)
            SELECT address_key, chain, 'history', create_time
            FROM ranked
            WHERE rank_no = 1
            """
        )
        self._conn.execute(
            """
            WITH ranked AS (
                SELECT
                    CASE
                        WHEN lower(substr(json_extract(token.value, '$.address'), 1, 2)) = '0x'
                        THEN lower(json_extract(token.value, '$.address'))
                        ELSE json_extract(token.value, '$.address')
                    END AS address_key,
                    lower(json_extract(token.value, '$.chain')) AS chain,
                    card.create_time,
                    ROW_NUMBER() OVER (
                        PARTITION BY CASE
                            WHEN lower(
                                substr(json_extract(token.value, '$.address'), 1, 2)
                            ) = '0x'
                            THEN lower(json_extract(token.value, '$.address'))
                            ELSE json_extract(token.value, '$.address')
                        END
                        ORDER BY card.create_time DESC, card.id DESC
                    ) AS rank_no
                FROM cards AS card
                JOIN json_each(json_extract(card.payload, '$.tokenCards')) AS token
                WHERE COALESCE(json_extract(token.value, '$.chain'), '') <> ''
                  AND COALESCE(json_extract(token.value, '$.address'), '') <> ''
                  AND (
                      (
                          COALESCE(json_extract(token.value, '$.symbol'), '') <> ''
                          AND upper(json_extract(token.value, '$.symbol')) <> 'TOKEN'
                      )
                      OR CAST(json_extract(token.value, '$.marketCap') AS REAL) > 0
                      OR CAST(json_extract(token.value, '$.priceUsd') AS REAL) > 0
                      OR CAST(json_extract(token.value, '$.liquidity') AS REAL) > 0
                  )
            )
            INSERT OR IGNORE INTO ca_chains(address_key, chain, source, checked_at)
            SELECT address_key, chain, 'history-card', create_time
            FROM ranked
            WHERE rank_no = 1
            """
        )
        self._conn.commit()
        # 这个库里是解密后的聊天明文：和 settings/direct 一样收紧到只有自己能读
        for suffix in ("", "-wal", "-shm"):
            candidate = Path(str(path) + suffix)
            if candidate.exists():
                harden(candidate)

    def cutoff(self) -> int:
        return int(time.time()) - KEEP_SECONDS

    def ca_cutoff(self) -> int:
        return int(time.time()) - CA_KEEP_SECONDS

    def observe_board_mcap(
        self,
        address: str,
        mcap: float,
        *,
        chain: str = "",
        window_seconds: int = 12 * 3600,
        at: int | None = None,
    ) -> dict[str, int | float]:
        """记录榜单刷新时看到的市值高点，避免当前价回落后把已刷新峰值忘掉。"""
        key = token_key(address, chain)
        value = float(mcap or 0)
        if not key or value <= 0:
            return {}
        stamp = int(at if at is not None else time.time())
        window_start = stamp - max(1, int(window_seconds))
        with self._lock:
            observed = self._observe_board_mcap_locked(
                key, value, stamp=stamp, window_start=window_start
            )
            self._conn.commit()
        return observed

    def _observe_board_mcap_locked(
        self, key: str, value: float, *, stamp: int, window_start: int
    ) -> dict[str, int | float]:
        row = self._conn.execute(
            "SELECT lifetime_mcap, lifetime_at, recent_mcap, recent_at "
            "FROM board_quote_peaks WHERE address_key = ?",
            (key,),
        ).fetchone()
        if row is None:
            lifetime_mcap = recent_mcap = value
            lifetime_at = recent_at = stamp
        else:
            lifetime_mcap, lifetime_at, recent_mcap, recent_at = row
            if value > float(lifetime_mcap or 0):
                lifetime_mcap = value
                lifetime_at = stamp
            if int(recent_at or 0) < window_start or value > float(recent_mcap or 0):
                recent_mcap = value
                recent_at = stamp
        self._conn.execute(
            "INSERT INTO board_quote_peaks "
            "(address_key, lifetime_mcap, lifetime_at, recent_mcap, recent_at) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(address_key) DO UPDATE SET "
            "lifetime_mcap=excluded.lifetime_mcap, "
            "lifetime_at=excluded.lifetime_at, "
            "recent_mcap=excluded.recent_mcap, "
            "recent_at=excluded.recent_at",
            (
                key,
                float(lifetime_mcap or 0),
                int(lifetime_at or 0),
                float(recent_mcap or 0),
                int(recent_at or 0),
            ),
        )
        return {
            "lifetimeMcap": float(lifetime_mcap or 0),
            "lifetimeAt": int(lifetime_at or 0),
            "recentMcap": float(recent_mcap or 0),
            "recentAt": int(recent_at or 0),
        }

    def board_mcap_peak(
        self,
        address: str,
        *,
        chain: str = "",
        window_seconds: int = 12 * 3600,
        now: int | None = None,
    ) -> dict[str, int | float]:
        """读取榜单观察峰值；最近记录超出窗口时，`recentMcap` 返回 0。"""
        key = token_key(address, chain)
        if not key:
            return {}
        stamp = int(now if now is not None else time.time())
        window_start = stamp - max(1, int(window_seconds))
        with self._lock:
            row = self._conn.execute(
                "SELECT lifetime_mcap, lifetime_at, recent_mcap, recent_at "
                "FROM board_quote_peaks WHERE address_key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return {}
        lifetime_mcap, lifetime_at, recent_mcap, recent_at = row
        if int(recent_at or 0) < window_start:
            recent_mcap = 0.0
        return {
            "lifetimeMcap": float(lifetime_mcap or 0),
            "lifetimeAt": int(lifetime_at or 0),
            "recentMcap": float(recent_mcap or 0),
            "recentAt": int(recent_at or 0),
        }

    def board_kline_checkpoint(
        self, address: str, *, chain: str = ""
    ) -> dict[str, int | float]:
        """读取该合约已完成的 K 线峰值检查水位。"""
        key = token_key(address, chain)
        if not key:
            return {}
        with self._lock:
            row = self._conn.execute(
                "SELECT first_at, peak_mcap, peak_at, checked_until, updated_at "
                "FROM board_kline_checkpoints WHERE token_key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return {}
        return {
            "firstAt": int(row[0] or 0),
            "peakMcap": float(row[1] or 0),
            "peakAt": int(row[2] or 0),
            "checkedUntil": int(row[3] or 0),
            "updatedAt": int(row[4] or 0),
        }

    def record_board_kline_checkpoint(
        self,
        address: str,
        *,
        chain: str = "",
        first_at: int,
        peak_mcap: float,
        peak_at: int,
        checked_until: int,
    ) -> dict[str, int | float]:
        """保存增量检查结果；首见时间提前时不能沿用旧水位。"""
        key = token_key(address, chain)
        first = int(first_at or 0)
        if not key or first <= 0:
            return {}
        stamp = int(time.time())
        value = float(peak_mcap or 0)
        value_at = int(peak_at or 0)
        checked = int(checked_until or 0)
        with self._lock:
            row = self._conn.execute(
                "SELECT first_at, peak_mcap, peak_at, checked_until "
                "FROM board_kline_checkpoints WHERE token_key = ?",
                (key,),
            ).fetchone()
            if row is not None and int(row[0] or 0) == first:
                if value < float(row[1] or 0):
                    value = float(row[1] or 0)
                    value_at = int(row[2] or 0)
                checked = max(checked, int(row[3] or 0))
            self._conn.execute(
                """
                INSERT INTO board_kline_checkpoints(
                    token_key, first_at, peak_mcap, peak_at,
                    checked_until, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(token_key) DO UPDATE SET
                    first_at=excluded.first_at,
                    peak_mcap=excluded.peak_mcap,
                    peak_at=excluded.peak_at,
                    checked_until=excluded.checked_until,
                    updated_at=excluded.updated_at
                """,
                (key, first, value, value_at, checked, stamp),
            )
            self._conn.commit()
        return {
            "firstAt": first,
            "peakMcap": value,
            "peakAt": value_at,
            "checkedUntil": checked,
            "updatedAt": stamp,
        }

    def contract_base(
        self, address: str, *, chain: str = "", first_at: int = 0
    ) -> dict[str, int | float | str]:
        """读取已回补的发现时基准；旧的第一首发时间不沿用。"""
        key = token_key(address, chain)
        if not key:
            return {}
        with self._lock:
            row = self._conn.execute(
                "SELECT first_at, base_at, base_mcap, source, quote_at, checked_at "
                "FROM contract_bases WHERE address_key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return {}
        stored_first = int(row[0] or 0)
        expected = int(first_at or 0)
        if expected and stored_first and stored_first != expected:
            return {}
        return {
            "firstAt": stored_first,
            "baseAt": int(row[1] or 0),
            "baseMcap": float(row[2] or 0),
            "source": str(row[3] or ""),
            "quoteAt": int(row[4] or 0),
            "checkedAt": int(row[5] or 0),
        }

    def contract_base_retry(
        self, address: str, *, chain: str = "", first_at: int = 0
    ) -> dict[str, int | str]:
        """读取首发基准的失败重试状态。"""
        key = token_key(address, chain)
        if not key:
            return {}
        with self._lock:
            row = self._conn.execute(
                "SELECT first_at, attempts, next_retry_at, last_error, checked_at "
                "FROM contract_base_retries WHERE address_key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return {}
        stored_first = int(row[0] or 0)
        expected = int(first_at or 0)
        if expected and stored_first != expected:
            return {}
        return {
            "firstAt": stored_first,
            "attempts": int(row[1] or 0),
            "nextRetryAt": int(row[2] or 0),
            "lastError": str(row[3] or ""),
            "checkedAt": int(row[4] or 0),
        }

    def defer_contract_base_retry(
        self,
        address: str,
        *,
        chain: str,
        first_at: int,
        error: str = "",
        now: int | None = None,
    ) -> dict[str, int | str]:
        """记录一次失败并安排下一次重试；次数耗尽后 nextRetryAt 为 0。"""
        key = token_key(address, chain)
        first = int(first_at or 0)
        if not key or first <= 0:
            return {}
        stamp = int(now if now is not None else time.time())
        with self._lock:
            row = self._conn.execute(
                "SELECT first_at, attempts FROM contract_base_retries "
                "WHERE address_key = ?",
                (key,),
            ).fetchone()
            attempts = int(row[1] or 0) + 1 if row and int(row[0] or 0) == first else 1
            delay = (
                _BASE_RETRY_DELAYS[min(attempts - 1, len(_BASE_RETRY_DELAYS) - 1)]
                if attempts <= len(_BASE_RETRY_DELAYS)
                else 0
            )
            next_retry = stamp + delay if delay else 0
            self._conn.execute(
                "INSERT INTO contract_base_retries "
                "(address_key, first_at, attempts, next_retry_at, last_error, checked_at) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(address_key) DO UPDATE SET "
                "first_at=excluded.first_at, attempts=excluded.attempts, "
                "next_retry_at=excluded.next_retry_at, "
                "last_error=excluded.last_error, checked_at=excluded.checked_at",
                (key, first, attempts, next_retry, str(error or "")[:200], stamp),
            )
            self._conn.commit()
        return {
            "firstAt": first,
            "attempts": attempts,
            "nextRetryAt": next_retry,
            "lastError": str(error or "")[:200],
            "checkedAt": stamp,
        }

    def clear_contract_base_retry(
        self,
        address: str,
        *,
        chain: str,
        first_at: int,
    ) -> bool:
        """从首发基准重试队列移除已确认不支持的目标。"""
        key = token_key(address, chain)
        first = int(first_at or 0)
        if not key or first <= 0:
            return False
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM contract_base_retries "
                "WHERE address_key = ? AND first_at = ?",
                (key, first),
            )
            self._conn.commit()
        return bool(cursor.rowcount)

    def unsupported_chains(self, *, now: int | None = None) -> set[str]:
        """读取仍在 CA 保留期内、已确认不支持的链。"""
        cutoff = int(now if now is not None else time.time()) - CA_KEEP_SECONDS
        with self._lock:
            self._conn.execute(
                "DELETE FROM unsupported_chains WHERE checked_at < ?",
                (cutoff,),
            )
            rows = self._conn.execute(
                "SELECT chain_key FROM unsupported_chains"
            ).fetchall()
            self._conn.commit()
        return {str(row[0]) for row in rows if row[0]}

    def mark_chain_unsupported(
        self,
        chain: str,
        *,
        reason: str,
        now: int | None = None,
    ) -> None:
        """持久记录明确不支持的链，后续刷新不再查询。"""
        key = chain_key(chain)
        if not key:
            return
        stamp = int(now if now is not None else time.time())
        with self._lock:
            self._conn.execute(
                "INSERT INTO unsupported_chains(chain_key, reason, checked_at) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(chain_key) DO UPDATE SET "
                "reason=excluded.reason, checked_at=excluded.checked_at",
                (key, str(reason or "")[:200], stamp),
            )
            self._conn.commit()

    def due_contract_base_retries(
        self, *, now: int | None = None, limit: int = 12
    ) -> list[dict[str, int | str]]:
        """取已到重试时间的待补首发基准，后台任务按小批量处理。"""
        stamp = int(now if now is not None else time.time())
        with self._lock:
            rows = self._conn.execute(
                "SELECT address_key, first_at, attempts, next_retry_at, "
                "last_error, checked_at FROM contract_base_retries "
                "WHERE next_retry_at > 0 AND next_retry_at <= ? "
                "ORDER BY next_retry_at ASC LIMIT ?",
                (stamp, max(1, int(limit))),
            ).fetchall()
        out: list[dict[str, int | str]] = []
        for key, first_at, attempts, next_retry_at, error, checked in rows:
            address_key = str(key or "")
            chain, separator, address = address_key.partition(":")
            if not separator:
                chain, address = "", address_key
            out.append(
                {
                    "addressKey": address_key,
                    "address": address,
                    "chain": chain,
                    "firstAt": int(first_at or 0),
                    "attempts": int(attempts or 0),
                    "nextRetryAt": int(next_retry_at or 0),
                    "lastError": str(error or ""),
                    "checkedAt": int(checked or 0),
                }
            )
        return out

    def observe_contract_base(
        self,
        address: str,
        *,
        chain: str,
        first_at: int,
        base_at: int,
        base_mcap: float,
        source: str,
        quote_at: int = 0,
        checked_at: int | None = None,
    ) -> dict[str, int | float | str]:
        """永久保存发现时基准，卡片和排行榜都直接复用。"""
        key = token_key(address, chain)
        first = int(first_at or 0)
        at = int(base_at or 0)
        mcap = float(base_mcap or 0)
        origin = str(source or "")
        quote = int(quote_at or at or 0)
        checked = int(checked_at if checked_at is not None else time.time())
        if not key or first <= 0 or at < first or mcap <= 0:
            return {}
        with self._lock:
            row = self._conn.execute(
                "SELECT first_at, base_at, base_mcap, source, quote_at, checked_at "
                "FROM contract_bases WHERE address_key = ?",
                (key,),
            ).fetchone()
            replace = row is None or int(row[0] or 0) != first
            if row is not None and int(row[0] or 0) == first:
                stored_at = int(row[1] or 0)
                stored_source = str(row[3] or "")
                priority = {
                    "verified": 4,
                    "group": 3,
                    "recorded": 2,
                    "backup-kline": 1,
                    "kline": 1,
                }
                # 旧版本可能误存过首发前一分钟的粗 K 线；这种记录必须允许修正，
                # 即使正确的第一根时间略晚。
                replace = (
                    stored_at < first
                    or at < stored_at
                    or priority.get(origin, 0) > priority.get(stored_source, 0)
                )
            if replace:
                self._conn.execute(
                    "INSERT INTO contract_bases "
                    "(address_key, first_at, base_at, base_mcap, source, quote_at, checked_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(address_key) DO UPDATE SET "
                    "first_at=excluded.first_at, base_at=excluded.base_at, "
                    "base_mcap=excluded.base_mcap, source=excluded.source, "
                    "quote_at=excluded.quote_at, checked_at=excluded.checked_at",
                    (key, first, at, mcap, origin, quote, checked),
                )
            self._conn.execute(
                "DELETE FROM contract_base_retries WHERE address_key = ?",
                (key,),
            )
            self._conn.commit()
        return {
            "firstAt": first,
            "baseAt": at,
            "baseMcap": mcap,
            "source": origin,
            "quoteAt": quote,
            "checkedAt": checked,
        }

    def save(self, card: dict[str, Any], *, replace: bool = True) -> None:
        card_id = str(card.get("id") or "")
        if not card_id:
            return
        conversation_id = str(card.get("conversationId") or "")
        create_time = int(card.get("createTime") or 0)
        received_at = int(card.get("receivedAt") or 0)
        payload = json.dumps(card, ensure_ascii=False)
        conflict = (
            "ON CONFLICT(id) DO UPDATE SET "
            "payload=excluded.payload, received_at=excluded.received_at"
            if replace
            else "ON CONFLICT(id) DO NOTHING"
        )
        with self._lock:
            self._conn.execute(
                f"""
                INSERT INTO cards(id, conversation_id, create_time, received_at, payload)
                VALUES (?, ?, ?, ?, ?)
                {conflict}
                """,
                (card_id, conversation_id, create_time, received_at, payload),
            )
            self._record_ca_mentions(card)
            self._observe_card_peaks_locked(card)
            self._dirty += 1
            if replace or self._dirty >= 40:
                self._conn.commit()
                self._dirty = 0

    def _observe_card_peaks_locked(self, card: dict[str, Any]) -> None:
        """保存对话卡里已经拿到的市值高点，避免中间卡被清理后遗失旧高。"""
        if card.get("demo"):
            return
        tokens = _json_list(card.get("tokenCards"))
        for token in tokens:
            if not isinstance(token, dict) or token.get("kind") == "wallet":
                continue
            address = str(token.get("address") or "").strip()
            chain = str(token.get("chain") or "").strip()
            mcap = _as_float(token.get("marketCap"))
            key = token_key(address, chain)
            if not key or mcap <= 0:
                continue
            stamp = int(token.get("quoteAt") or card.get("createTime") or 0)
            if stamp <= 0:
                continue
            self._observe_board_mcap_locked(
                key,
                mcap,
                stamp=stamp,
                window_start=stamp - KEEP_SECONDS,
            )

    def _record_ca_mentions(self, card: dict[str, Any]) -> None:
        """把一条聊天卡里的 CA 提及事实写入轻量索引；同一 CA / 卡片只算一次。"""
        if card.get("synthetic") or card.get("demo"):
            return
        card_id = str(card.get("id") or "")
        conversation_id = str(card.get("conversationId") or "")
        create_time = int(card.get("createTime") or 0)
        sender = str(card.get("senderUsername") or "")
        if not card_id or not conversation_id or not create_time:
            return
        addresses: set[str] = set()
        for raw in _json_list(card.get("addresses")):
            key = call_key(str(raw or ""))
            if key:
                addresses.add(key)
        updated_at = time.time_ns() // 1000
        retention_cutoff = int(time.time()) - CA_KEEP_SECONDS
        for key in addresses:
            chain = _chain_for_address(card, key)
            self._conn.execute(
                """
                INSERT INTO ca_mentions(
                    address_key, card_id, conversation_id, sender,
                    create_time, chain, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(address_key, card_id) DO UPDATE SET
                    conversation_id=excluded.conversation_id,
                    sender=excluded.sender,
                    create_time=excluded.create_time,
                    chain=excluded.chain,
                    updated_at=excluded.updated_at
                """,
                (
                    key,
                    card_id,
                    conversation_id,
                    sender,
                    create_time,
                    chain,
                    updated_at,
                ),
            )
            if create_time >= retention_cutoff:
                keep_until = create_time + CA_KEEP_SECONDS
                self._conn.execute(
                    """
                    INSERT INTO ca_retention(address_key, first_at, last_at, keep_until)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(address_key) DO UPDATE SET
                        first_at = MIN(ca_retention.first_at, excluded.first_at),
                        last_at = MAX(ca_retention.last_at, excluded.last_at),
                        keep_until = MAX(ca_retention.last_at, excluded.last_at) + ?
                    """,
                    (key, create_time, create_time, keep_until, CA_KEEP_SECONDS),
                )
            else:
                # 一张卡可能同时提到活跃 CA 和早已过期的 CA。重新记录代表卡时，
                # 旧提及只能更新仍然活跃的记录，不能把已过期的 CA 重新写回来。
                self._conn.execute(
                    """
                    UPDATE ca_retention
                    SET first_at = CASE
                            WHEN first_at <= 0 THEN ?
                            ELSE MIN(first_at, ?)
                        END,
                        last_at = MAX(last_at, ?),
                        keep_until = MAX(last_at, ?) + ?
                    WHERE address_key = ?
                    """,
                    (
                        create_time,
                        create_time,
                        create_time,
                        create_time,
                        CA_KEEP_SECONDS,
                        key,
                    ),
                )

    def flush(self) -> None:
        with self._lock:
            if self._dirty:
                self._conn.commit()
                self._dirty = 0

    def query_rejected_keys(
        self, *, now: int | None = None
    ) -> set[str]:
        stamp = int(now or time.time())
        with self._lock:
            rows = self._conn.execute(
                "SELECT token_key FROM board_query_rejections "
                "WHERE expires_at > ?",
                (stamp,),
            ).fetchall()
        return {str(row[0]) for row in rows}

    def mark_query_rejection(
        self,
        address: str,
        chain: str,
        *,
        reason: str,
        detail: str = "",
        ttl: int = QUERY_REJECTION_NO_PAIR_TTL,
    ) -> None:
        """记录排行榜候选的不可查询结论；只由排行榜后台链路调用。"""
        key = token_key(str(address or ""), str(chain or ""))
        if not key:
            return
        stamp = int(time.time())
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO board_query_rejections(
                    token_key, address, chain, reason, detail,
                    checked_at, expires_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(token_key) DO UPDATE SET
                    address=excluded.address,
                    chain=excluded.chain,
                    reason=excluded.reason,
                    detail=excluded.detail,
                    checked_at=excluded.checked_at,
                    expires_at=excluded.expires_at
                """,
                (
                    key,
                    str(address or ""),
                    chain_key(str(chain or "")),
                    reason,
                    detail,
                    stamp,
                    stamp + max(1, int(ttl)),
                ),
            )
            self._conn.commit()

    def board_candidate_cache_load(
        self,
        signature: str,
        *,
        hours: int,
        ttl: float = BOARD_CANDIDATE_CACHE_TTL,
    ) -> list[dict[str, Any]] | None:
        """读取排行榜专用候选缓存；任何消息更新或 TTL 过期都会失配。"""
        scope = f"hours:{max(1, int(hours))}"
        with self._lock:
            revision = int(
                self._conn.execute(
                    "SELECT COALESCE(MAX(updated_at), 0) FROM ca_mentions"
                ).fetchone()[0]
                or 0
            )
            meta = self._conn.execute(
                "SELECT signature, revision, cached_at "
                "FROM board_candidate_cache_meta WHERE scope = ?",
                (scope,),
            ).fetchone()
            if not meta:
                return None
            cached_signature, cached_revision, cached_at = meta
            if (
                str(cached_signature) != signature
                or int(cached_revision or 0) != revision
                or time.time() - float(cached_at or 0) > max(0.0, ttl)
            ):
                return None
            rows = self._conn.execute(
                "SELECT payload FROM board_candidate_cache "
                "WHERE scope = ? ORDER BY position ASC",
                (scope,),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for (payload,) in rows:
            try:
                item = json.loads(payload)
            except (TypeError, json.JSONDecodeError):
                return None
            if isinstance(item, dict):
                out.append(item)
        return out

    def board_candidate_cache_store(
        self,
        signature: str,
        *,
        hours: int,
        items: list[dict[str, Any]],
    ) -> None:
        """仅在排行榜后台刷新结束时替换物化候选缓存。"""
        scope = f"hours:{max(1, int(hours))}"
        cached_at = time.time()
        with self._lock:
            revision = int(
                self._conn.execute(
                    "SELECT COALESCE(MAX(updated_at), 0) FROM ca_mentions"
                ).fetchone()[0]
                or 0
            )
            self._conn.execute(
                "DELETE FROM board_candidate_cache WHERE scope = ?",
                (scope,),
            )
            self._conn.executemany(
                """
                INSERT INTO board_candidate_cache(
                    scope, position, token_key, first_at, last_at, payload
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        scope,
                        position,
                        token_key(
                            str(item.get("address") or ""),
                            str(item.get("chain") or ""),
                        ),
                        int(item.get("firstAt") or 0),
                        int(
                            item.get("lastMentionAt")
                            or item.get("lastAt")
                            or 0
                        ),
                        json.dumps(item, ensure_ascii=False),
                    )
                    for position, item in enumerate(items)
                ],
            )
            self._conn.execute(
                """
                INSERT INTO board_candidate_cache_meta(
                    scope, signature, revision, cached_at
                )
                VALUES (?, ?, ?, ?)
                ON CONFLICT(scope) DO UPDATE SET
                    signature=excluded.signature,
                    revision=excluded.revision,
                    cached_at=excluded.cached_at
                """,
                (scope, signature, revision, cached_at),
            )
            self._conn.execute(
                "DELETE FROM board_candidate_cache WHERE last_at < ?",
                (self.ca_cutoff(),),
            )
            self._conn.commit()

    def board_candidate_cache_touch(
        self,
        signature: str,
        *,
        hours: int,
    ) -> None:
        """长扫描/补全后延长当前版本缓存；消息版本已变化时绝不续期。"""
        scope = f"hours:{max(1, int(hours))}"
        with self._lock:
            revision = int(
                self._conn.execute(
                    "SELECT COALESCE(MAX(updated_at), 0) FROM ca_mentions"
                ).fetchone()[0]
                or 0
            )
            self._conn.execute(
                "UPDATE board_candidate_cache_meta SET cached_at = ? "
                "WHERE scope = ? AND signature = ? AND revision = ?",
                (time.time(), scope, signature, revision),
            )
            self._conn.commit()

    def update_fields(self, card_id: str, fields: dict[str, Any]) -> dict[str, Any] | None:
        if not card_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT payload FROM cards WHERE id = ?",
                (card_id,),
            ).fetchone()
            if not row:
                return None
            try:
                card = json.loads(row[0])
            except json.JSONDecodeError:
                return None
            if not isinstance(card, dict):
                return None
            card.update(fields)
            self._conn.execute(
                "UPDATE cards SET payload = ? WHERE id = ?",
                (json.dumps(card, ensure_ascii=False), card_id),
            )
            self._record_ca_mentions(card)
            self._conn.commit()
            self._dirty = 0
            return card

    def page(
        self,
        *,
        limit: int = 30,
        before: int | None = None,
        before_received: int | None = None,
        before_id: str | None = None,
        conversation_id: str | None = None,
        blocked: list[str] | None = None,
        allowed: list[str] | None = None,
        ca_only: bool = False,
        starred: list[str] | None = None,
        focus_starred: list[str] | None = None,
        highlight_keywords: list[str] | None = None,
        senders_by_group: dict[str, list[str]] | None = None,
        blocked_senders: list[str] | None = None,
    ) -> tuple[list[dict[str, Any]], bool]:
        # 普通模式只翻 12 小时原始信息流；“只看 CA”会进入 14 天代表卡归档。
        # 异动卡不属于 14 天归档；主动插入卡按普通 CA 卡处理，留着由清理决定是否保留首发。
        raw_cutoff = self.cutoff()
        cutoff = self.ca_cutoff() if ca_only else raw_cutoff
        size = max(1, min(int(limit), 80))
        collected: list[dict[str, Any]] = []
        has_more = False
        cursor = before
        cursor_received = before_received
        cursor_id = before_id
        guard = 0
        blocked_set = {str(item) for item in (blocked_senders or []) if item}
        restrict_starred = starred is not None
        starred_set = {str(item) for item in (starred or []) if item}
        focus_set = {str(item) for item in (focus_starred or []) if item}
        keyword_set = {
            str(item).casefold()
            for item in (highlight_keywords or [])
            if str(item or "").strip()
        }
        scanning = bool(
            ca_only or restrict_starred or senders_by_group or blocked_set
        )
        while len(collected) < size and guard < (24 if scanning else 8):
            guard += 1
            batch, more = self._fetch_newest(
                limit=120 if scanning else size - len(collected) + 1,
                before=cursor,
                before_received=cursor_received,
                before_id=cursor_id,
                conversation_id=conversation_id,
                blocked=blocked,
                allowed=allowed,
                cutoff=cutoff,
                short_cutoff=raw_cutoff if ca_only else None,
                include_kept=ca_only,
                senders=starred_set if restrict_starred else None,
            )
            if not batch:
                has_more = False
                break
            last = batch[-1]
            cursor = int(last.get("createTime") or 0) or None
            cursor_received = int(last.get("receivedAt") or 0) or None
            cursor_id = str(last.get("id") or "") or None
            for index, item in enumerate(batch):
                if ca_only and not (
                    item.get("addresses")
                    or item.get("cas")
                    or str(item.get("senderUsername") or "") in focus_set
                    or self._mentions_keyword(item, keyword_set)
                ):
                    continue
                if blocked_set and str(item.get("senderUsername") or "") in blocked_set:
                    continue
                if restrict_starred:
                    if item.get("manualInsert") or item.get("synthetic") == "surge":
                        continue
                    if str(item.get("senderUsername") or "") not in starred_set:
                        continue
                if not self._sender_allowed(item, senders_by_group):
                    continue
                collected.append(item)
                if len(collected) >= size:
                    has_more = index + 1 < len(batch) or more
                    return collected[:size], has_more
            has_more = more
            if not more:
                break
        return collected[:size], has_more

    @staticmethod
    def _sender_allowed(
        item: dict[str, Any],
        senders_by_group: dict[str, list[str]] | None,
    ) -> bool:
        if item.get("manualInsert"):
            return True
        if item.get("synthetic"):
            return True
        if not senders_by_group:
            return True
        conversation_id = str(item.get("conversationId") or "")
        if conversation_id not in senders_by_group:
            return True
        sender = str(item.get("senderUsername") or "")
        return sender in set(senders_by_group[conversation_id])

    @staticmethod
    def _mentions_keyword(item: dict[str, Any], keywords: set[str]) -> bool:
        if not keywords:
            return False
        text = "\n".join(
            str(item.get(key) or "") for key in ("text", "quoteText")
        ).casefold()
        return any(keyword in text for keyword in keywords)

    def search(
        self,
        query: str,
        *,
        limit: int = 100,
        blocked_groups: list[str] | None = None,
        allowed_groups: list[str] | None = None,
        blocked_users: list[str] | None = None,
        blocked_cas: list[str] | None = None,
        ca_only: bool = False,
        highlight_keywords: list[str] | None = None,
        starred: list[str] | None = None,
        focus_starred: list[str] | None = None,
        senders_by_group: dict[str, list[str]] | None = None,
        user_remarks: dict[str, str] | None = None,
        group_names: dict[str, str] | None = None,
        group_remarks: dict[str, str] | None = None,
    ) -> tuple[list[dict[str, Any]], bool, int]:
        """在保留期内直接搜索，避免浏览器逐页加载后再筛选。

        普通关键词只匹配正文、引用和 CA 卡片内容；`@名字` 只匹配发言人的
        当前备注或原始昵称；`#群名` 只匹配群或频道的当前备注、配置名称
        和原始名称。wxid、群 ID 不参与匹配。
        """
        raw = str(query or "").strip()
        people_only = raw.startswith("@")
        groups_only = raw.startswith("#")
        needle = (raw[1:] if people_only or groups_only else raw).strip().casefold()
        if not needle:
            return [], False, 0
        size = max(1, min(int(limit), 200))
        blocked_group_set = {str(item) for item in blocked_groups or () if item}
        allowed_group_set = {str(item) for item in allowed_groups or () if item}
        blocked_user_set = {str(item) for item in blocked_users or () if item}
        blocked_ca_set = {call_key(str(item)) for item in blocked_cas or () if item}
        keyword_set = {
            str(item).casefold()
            for item in (highlight_keywords or ())
            if str(item or "").strip()
        }
        restrict_starred = starred is not None
        starred_set = {str(item) for item in (starred or ()) if item}
        focus_set = {str(item) for item in focus_starred or () if item}
        user_remark_map = {
            str(key): str(value)
            for key, value in (user_remarks or {}).items()
            if str(value or "").strip()
        }
        sender_remarks = (
            [
                sender
                for sender, remark in user_remark_map.items()
                if needle in remark.casefold()
            ]
            if people_only
            else []
        )
        group_name_map = {
            str(key): str(value)
            for key, value in (group_names or {}).items()
            if str(value or "").strip()
        }
        group_remark_map = {
            str(key): str(value)
            for key, value in (group_remarks or {}).items()
            if str(value or "").strip()
        }
        matching_groups = (
            [
                conversation_id
                for conversation_id in {*group_name_map, *group_remark_map}
                if any(
                    needle in alias.casefold()
                    for alias in (
                        group_name_map.get(conversation_id, ""),
                        group_remark_map.get(conversation_id, ""),
                    )
                    if alias
                )
            ]
            if groups_only
            else []
        )

        sql = (
            "SELECT payload FROM cards "
            "WHERE (create_time >= ? OR id IN (SELECT id FROM ca_keep_cards)) "
            "AND (instr(lower(payload), ?) > 0"
        )
        raw_cutoff = self.cutoff()
        args: list[Any] = [self.ca_cutoff(), needle]
        if sender_remarks:
            placeholders = ",".join("?" for _ in sender_remarks)
            sql += (
                " OR json_extract(payload, '$.senderUsername') "
                f"IN ({placeholders})"
            )
            args.extend(sender_remarks)
        if matching_groups:
            placeholders = ",".join("?" for _ in matching_groups)
            sql += (
                " OR json_extract(payload, '$.conversationId') "
                f"IN ({placeholders})"
            )
            args.extend(matching_groups)
        sql += (
            ") AND (create_time >= ? OR "
            "COALESCE(json_extract(payload, '$.synthetic'), '') <> 'surge') "
            "ORDER BY create_time DESC, received_at DESC, id DESC"
        )
        args.append(raw_cutoff)
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()

        collected: list[dict[str, Any]] = []
        has_more = False
        for (payload,) in rows:
            card = self._parse_payload(payload)
            if card is None:
                continue
            conversation = str(card.get("conversationId") or "")
            sender = str(card.get("senderUsername") or "")
            synthetic = str(card.get("synthetic") or "")
            if conversation in blocked_group_set:
                continue
            if restrict_starred and (
                synthetic == "surge" or card.get("manualInsert")
            ):
                continue
            if synthetic == "surge":
                surge = card.get("surge") if isinstance(card.get("surge"), dict) else {}
                source_user = str(surge.get("fromUser") or "")
                if source_user and source_user in blocked_user_set:
                    continue
                listeners = (senders_by_group or {}).get(conversation)
                if source_user and listeners is not None and source_user not in listeners:
                    continue
            else:
                if sender in blocked_user_set:
                    continue
                if restrict_starred and sender not in starred_set:
                    continue
                if not self._sender_allowed(card, senders_by_group):
                    continue
            addresses = [str(item) for item in (card.get("addresses") or []) if item]
            if (
                not synthetic
                and allowed_group_set
                and conversation not in allowed_group_set
                and conversation != MANUAL_INSERT_CONVERSATION
            ):
                continue
            if (
                ca_only
                and not (addresses or card.get("cas"))
                and sender not in focus_set
                and not self._mentions_keyword(card, keyword_set)
            ):
                continue
            if (
                addresses
                and blocked_ca_set
                and all(call_key(item) in blocked_ca_set for item in addresses)
            ):
                continue

            if people_only:
                parts: list[Any] = [
                    user_remark_map.get(sender),
                    card.get("senderName"),
                ]
            elif groups_only:
                parts = [
                    group_remark_map.get(conversation),
                    group_name_map.get(conversation),
                    card.get("conversationName"),
                ]
            else:
                parts = [card.get("text"), card.get("quoteText"), *addresses]
                for token in card.get("tokenCards") or []:
                    if isinstance(token, dict):
                        parts.extend(
                            (
                                token.get("address"),
                                token.get("symbol"),
                                token.get("name"),
                                token.get("chain"),
                                token.get("poolQuote"),
                                token.get("poolType"),
                                token.get("launchpad"),
                            )
                        )
            if needle not in "\n".join(str(item or "") for item in parts).casefold():
                continue
            collected.append(card)
            if len(collected) > size:
                has_more = True
                break
        return collected[:size], has_more, len(rows)

    def _fetch_newest(
        self,
        *,
        limit: int,
        before: int | None,
        before_received: int | None,
        before_id: str | None,
        conversation_id: str | None,
        blocked: list[str] | None,
        allowed: list[str] | None,
        cutoff: int,
        short_cutoff: int | None = None,
        include_kept: bool = False,
        senders: set[str] | None = None,
    ) -> tuple[list[dict[str, Any]], bool]:
        blocked = blocked or []
        allowed = [item for item in (allowed or []) if item]
        want = max(1, min(int(limit), 120))
        if include_kept:
            sql = (
                "SELECT payload FROM cards WHERE (create_time >= ? "
                "OR id IN (SELECT id FROM ca_keep_cards))"
            )
        else:
            sql = "SELECT payload FROM cards WHERE create_time >= ?"
        args: list[Any] = [cutoff]
        if short_cutoff is not None:
            sql += (
                " AND (create_time >= ? OR "
                "COALESCE(json_extract(payload, '$.synthetic'), '') <> 'surge')"
            )
            args.append(int(short_cutoff))
        if before:
            if before_received and before_id:
                sql += (
                    " AND (create_time < ? OR "
                    "(create_time = ? AND received_at < ?) OR "
                    "(create_time = ? AND received_at = ? AND id < ?))"
                )
                args.extend(
                    [
                        int(before),
                        int(before),
                        int(before_received),
                        int(before),
                        int(before_received),
                        str(before_id),
                    ]
                )
            elif before_received:
                sql += " AND (create_time < ? OR (create_time = ? AND received_at < ?))"
                args.extend([int(before), int(before), int(before_received)])
            else:
                sql += " AND create_time < ?"
                args.append(int(before))
        if conversation_id:
            sql += " AND conversation_id = ?"
            args.append(conversation_id)
        elif allowed:
            placeholders = ",".join("?" for _ in allowed)
            sql += (
                f" AND (conversation_id IN ({placeholders}) "
                "OR COALESCE(json_extract(payload, '$.synthetic'), '') = 'surge' "
                "OR json_extract(payload, '$.manualInsert') = 1)"
            )
            args.extend(allowed)
        if blocked:
            placeholders = ",".join("?" for _ in blocked)
            sql += f" AND conversation_id NOT IN ({placeholders})"
            args.extend(blocked)
        if senders is not None:
            if senders:
                placeholders = ",".join("?" for _ in senders)
                sql += (
                    f" AND json_extract(payload, '$.senderUsername') IN ({placeholders})"
                )
                args.extend(sorted(senders))
            else:
                sql += " AND 0"
        sql += " ORDER BY create_time DESC, received_at DESC, id DESC LIMIT ?"
        args.append(want + 1)
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        cards: list[dict[str, Any]] = []
        for (payload,) in rows[:want]:
            try:
                item = json.loads(payload)
            except json.JSONDecodeError:
                continue
            if isinstance(item, dict):
                cards.append(item)
        return cards, len(rows) > want

    def recent(
        self,
        *,
        limit: int = 200,
        conversation_id: str | None = None,
        blocked: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        cards, _has_more = self.page(
            limit=limit,
            conversation_id=conversation_id,
            blocked=blocked,
        )
        cards.reverse()
        return cards

    def clear(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM cards")
            self._conn.execute("DELETE FROM ca_keep_cards")
            self._conn.execute("DELETE FROM ca_retention")
            self._conn.execute("DELETE FROM ca_mentions")
            self._conn.execute("DELETE FROM ca_chains")
            self._conn.execute("DELETE FROM board_candidate_cache")
            self._conn.execute("DELETE FROM board_candidate_cache_meta")
            self._conn.execute("DELETE FROM board_query_rejections")
            self._conn.execute("DELETE FROM board_kline_checkpoints")
            self._conn.execute("DELETE FROM translations")
            self._conn.commit()

    def get(self, card_id: str) -> dict[str, Any] | None:
        """按 id 取一张卡片；上下文按需加载时用。"""
        if not card_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT payload FROM cards WHERE id = ?", (str(card_id),)
            ).fetchone()
        return self._parse_payload(row[0]) if row else None

    def translations_for(
        self, card_ids: list[str]
    ) -> dict[str, tuple[str, dict[str, Any]]]:
        """一次取出当前页已有的译文，避免每张卡片单独打一次库。"""
        ids = [str(item) for item in card_ids if item]
        if not ids:
            return {}
        marks = ",".join("?" for _ in ids)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT message_id, source_hash, payload FROM translations "
                f"WHERE message_id IN ({marks})",
                ids,
            ).fetchall()
        out: dict[str, tuple[str, dict[str, Any]]] = {}
        for card_id, source_hash, raw in rows:
            payload = self._parse_payload(str(raw or ""))
            if payload is not None:
                out[str(card_id)] = (str(source_hash or ""), payload)
        return out

    def translation_for(
        self, card_id: str, source_hash: str
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT payload FROM translations "
                "WHERE message_id = ? AND source_hash = ?",
                (str(card_id), str(source_hash)),
            ).fetchone()
        return self._parse_payload(str(row[0] or "")) if row else None

    def save_translation(
        self,
        card_id: str,
        source_hash: str,
        payload: dict[str, Any],
        *,
        created_at: int,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO translations(message_id, source_hash, payload, created_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(message_id) DO UPDATE SET
                    source_hash = excluded.source_hash,
                    payload = excluded.payload,
                    created_at = excluded.created_at
                """,
                (
                    str(card_id),
                    str(source_hash),
                    json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                    int(created_at),
                ),
            )
            self._conn.commit()

    def context_for(
        self,
        card_id: str,
        *,
        limit: int = 3,
        blocked_senders: list[str] | None = None,
        allowed_senders: list[str] | None = None,
    ) -> dict[str, Any] | None:
        """一张卡片的前后 N 句 + 卡片本身，供 /api/context 按需返回。"""
        card = self.get(card_id)
        if card is None:
            return None
        before, after = self.around_sender(
            card,
            limit=limit,
            blocked_senders=blocked_senders,
            allowed_senders=allowed_senders,
        )
        return {"card": card, "before": before, "after": after}

    def prune(self, *, vacuum: bool = False) -> int:
        """按保留期清理普通消息、CA 代表卡和首发信息。

        普通消息和自动异动卡只留 12 小时；主动插入卡也按 12 小时清理，但如果它正好是
        该 CA 的首次发现，就作为首发代表卡保留。CA 的保留期是滑动窗口：最近 14 天内
        每再次被提及一次，就重新续 14 天；连续 14 天没有任何提及才连同首发卡、首发市值
        等信息一起清除。活跃 CA 只留：
        - 第一次出现的卡（包括首次就是主动插入的卡）；
        - 第一次查到有效市值的聊天卡；
        - 最新一次被提到的聊天卡。

        这样搜索历史 CA 时还能看到当时场景，倍数则继续使用独立的首发基准和峰值表，
        不依赖已经删掉的中间聊天。返回删掉的行数。VACUUM 会重写整个库，默认只在
        维护任务里、确实删了不少行的时候才做，避免每次启动都卡住。
        """
        raw_cutoff = self.cutoff()
        ca_cutoff = self.ca_cutoff()
        with self._lock:
            # 先把库里现存的 CA 提及补进轻量索引，再删旧聊天卡。这样升级后第一次
            # 清理不会把尚未写入索引的中间提及一起丢掉。
            self._conn.execute(
                """
                INSERT OR IGNORE INTO ca_mentions(
                    address_key, card_id, conversation_id, sender, create_time, chain
                )
                SELECT
                    CASE
                        WHEN lower(substr(ca.value, 1, 2)) = '0x'
                        THEN lower(ca.value)
                        ELSE ca.value
                    END,
                    c.id,
                    c.conversation_id,
                    COALESCE(json_extract(c.payload, '$.senderUsername'), ''),
                    c.create_time,
                    COALESCE(
                        (
                            SELECT lower(json_extract(token.value, '$.chain'))
                            FROM json_each(json_extract(c.payload, '$.tokenCards'))
                                AS token
                            WHERE CASE
                                WHEN lower(
                                    substr(json_extract(token.value, '$.address'), 1, 2)
                                ) = '0x'
                                THEN lower(json_extract(token.value, '$.address'))
                                ELSE json_extract(token.value, '$.address')
                            END = CASE
                                WHEN lower(substr(ca.value, 1, 2)) = '0x'
                                THEN lower(ca.value)
                                ELSE ca.value
                            END
                            LIMIT 1
                        ),
                        (
                            SELECT lower(json_extract(link.value, '$.chain'))
                            FROM json_each(json_extract(c.payload, '$.cas')) AS link
                            WHERE CASE
                                WHEN lower(
                                    substr(json_extract(link.value, '$.address'), 1, 2)
                                ) = '0x'
                                THEN lower(json_extract(link.value, '$.address'))
                                ELSE json_extract(link.value, '$.address')
                            END = CASE
                                WHEN lower(substr(ca.value, 1, 2)) = '0x'
                                THEN lower(ca.value)
                                ELSE ca.value
                            END
                            LIMIT 1
                        ),
                        ''
                    )
                FROM cards AS c
                JOIN json_each(json_extract(c.payload, '$.addresses')) AS ca
                WHERE c.create_time >= ?
                  AND json_type(c.payload, '$.addresses') = 'array'
                  AND COALESCE(json_extract(c.payload, '$.synthetic'), '') = ''
                  AND COALESCE(json_extract(c.payload, '$.demo'), 0) = 0
                  AND COALESCE(ca.value, '') <> ''
                """,
                (ca_cutoff,),
            )
            # 升级旧库时从现有卡片和提及索引补出滑动保留记录；日常保存也会实时维护。
            self._conn.execute(
                """
                INSERT INTO ca_retention(address_key, first_at, last_at, keep_until)
                SELECT
                    address_key,
                    MIN(create_time),
                    MAX(create_time),
                    MAX(create_time) + ?
                FROM (
                    SELECT
                        CASE
                            WHEN lower(substr(ca.value, 1, 2)) = '0x'
                            THEN lower(ca.value)
                            ELSE ca.value
                        END AS address_key,
                        c.create_time
                    FROM cards AS c
                    JOIN json_each(json_extract(c.payload, '$.addresses')) AS ca
                    WHERE json_type(c.payload, '$.addresses') = 'array'
                      AND COALESCE(json_extract(c.payload, '$.synthetic'), '') = ''
                      AND COALESCE(json_extract(c.payload, '$.demo'), 0) = 0
                      AND COALESCE(ca.value, '') <> ''
                    UNION ALL
                    SELECT address_key, create_time
                    FROM ca_mentions
                    WHERE address_key <> ''
                )
                WHERE address_key <> ''
                GROUP BY address_key
                ON CONFLICT(address_key) DO UPDATE SET
                    first_at = CASE
                        WHEN ca_retention.first_at <= 0 THEN excluded.first_at
                        ELSE MIN(ca_retention.first_at, excluded.first_at)
                    END,
                    last_at = MAX(ca_retention.last_at, excluded.last_at),
                    keep_until = MAX(ca_retention.last_at, excluded.last_at) + ?
                """,
                (CA_KEEP_SECONDS, CA_KEEP_SECONDS),
            )
            # 连续 14 天没有任何提及的 CA 到期；活跃 CA 的有效期从最近一次提及重新起算。
            self._conn.execute(
                "DELETE FROM ca_retention WHERE last_at < ?",
                (ca_cutoff,),
            )
            self._conn.execute("DELETE FROM ca_keep_cards")
            # 每个 CA 的首次发现：聊天卡或首次就主动插入的卡都算首发。
            # EVM 地址不区分大小写，Solana / Tron / TON 的 base58 地址必须保持原样。
            self._conn.execute(
                """
                WITH mentions AS (
                    SELECT
                        c.id,
                        c.create_time,
                        c.received_at,
                        r.address_key
                    FROM cards AS c
                    JOIN json_each(json_extract(c.payload, '$.addresses')) AS ca
                    JOIN ca_retention AS r ON r.address_key = CASE
                        WHEN lower(substr(ca.value, 1, 2)) = '0x'
                        THEN lower(ca.value)
                        ELSE ca.value
                    END
                    WHERE json_type(c.payload, '$.addresses') = 'array'
                      AND COALESCE(json_extract(c.payload, '$.synthetic'), '') = ''
                      AND COALESCE(json_extract(c.payload, '$.demo'), 0) = 0
                      AND COALESCE(ca.value, '') <> ''
                ),
                ranked AS (
                    SELECT
                        id,
                        ROW_NUMBER() OVER (
                            PARTITION BY address_key
                            ORDER BY create_time ASC, received_at ASC, id ASC
                        ) AS first_rank
                    FROM mentions
                    WHERE COALESCE(address_key, '') <> ''
                )
                INSERT OR IGNORE INTO ca_keep_cards(id)
                SELECT id FROM ranked WHERE first_rank = 1
                """,
            )
            # 最新代表卡只从聊天里选，避免后来的主动插入卡挤掉群聊记录；
            # 非首发的主动插入卡超过 12 小时会直接删掉。
            self._conn.execute(
                """
                WITH mentions AS (
                    SELECT
                        c.id,
                        c.create_time,
                        c.received_at,
                        r.address_key
                    FROM cards AS c
                    JOIN json_each(json_extract(c.payload, '$.addresses')) AS ca
                    JOIN ca_retention AS r ON r.address_key = CASE
                        WHEN lower(substr(ca.value, 1, 2)) = '0x'
                        THEN lower(ca.value)
                        ELSE ca.value
                    END
                    WHERE json_type(c.payload, '$.addresses') = 'array'
                      AND COALESCE(json_extract(c.payload, '$.synthetic'), '') = ''
                      AND COALESCE(json_extract(c.payload, '$.manualInsert'), 0) = 0
                      AND COALESCE(json_extract(c.payload, '$.demo'), 0) = 0
                      AND COALESCE(ca.value, '') <> ''
                ),
                ranked AS (
                    SELECT
                        id,
                        ROW_NUMBER() OVER (
                            PARTITION BY address_key
                            ORDER BY create_time DESC, received_at DESC, id DESC
                        ) AS last_rank
                    FROM mentions
                    WHERE COALESCE(address_key, '') <> ''
                )
                INSERT OR IGNORE INTO ca_keep_cards(id)
                SELECT id FROM ranked WHERE last_rank = 1
                """,
            )
            # 新盘第一次出现时经常还没有行情。倍数基准取第一条带有效市值的卡，
            # 这条如果夹在首发和最新之间被删掉，之后所有倍数都会失去基准。
            self._conn.execute(
                """
                WITH mentions AS (
                    SELECT
                        c.id,
                        c.create_time,
                        c.received_at,
                        r.address_key,
                        EXISTS (
                            SELECT 1
                            FROM json_each(json_extract(c.payload, '$.tokenCards')) AS token
                            WHERE CASE
                                WHEN lower(
                                    substr(json_extract(token.value, '$.address'), 1, 2)
                                ) = '0x'
                                THEN lower(json_extract(token.value, '$.address'))
                                ELSE json_extract(token.value, '$.address')
                            END = CASE
                                WHEN lower(substr(ca.value, 1, 2)) = '0x'
                                THEN lower(ca.value)
                                ELSE ca.value
                            END
                              AND CAST(json_extract(token.value, '$.marketCap') AS REAL) > 0
                        ) AS priced
                    FROM cards AS c
                    JOIN json_each(json_extract(c.payload, '$.addresses')) AS ca
                    JOIN ca_retention AS r ON r.address_key = CASE
                        WHEN lower(substr(ca.value, 1, 2)) = '0x'
                        THEN lower(ca.value)
                        ELSE ca.value
                    END
                    WHERE json_type(c.payload, '$.addresses') = 'array'
                      AND COALESCE(json_extract(c.payload, '$.synthetic'), '') = ''
                      AND COALESCE(json_extract(c.payload, '$.manualInsert'), 0) = 0
                      AND COALESCE(json_extract(c.payload, '$.demo'), 0) = 0
                      AND COALESCE(ca.value, '') <> ''
                ),
                ranked AS (
                    SELECT
                        id,
                        ROW_NUMBER() OVER (
                            PARTITION BY address_key
                            ORDER BY create_time ASC, received_at ASC, id ASC
                        ) AS priced_rank
                    FROM mentions
                    WHERE priced = 1 AND COALESCE(address_key, '') <> ''
                )
                INSERT OR IGNORE INTO ca_keep_cards(id)
                SELECT id FROM ranked WHERE priced_rank = 1
                """,
            )
            # 旧库升级时，首发代表卡可能早于 14 天，补回它的提及索引，后续统计和
            # 首发快照才能继续找到这张卡。
            for (payload,) in self._conn.execute(
                "SELECT payload FROM cards "
                "WHERE id IN (SELECT id FROM ca_keep_cards)"
            ).fetchall():
                kept = self._parse_payload(payload)
                if kept is not None:
                    self._record_ca_mentions(kept)
            cursor = self._conn.execute(
                """
                DELETE FROM cards
                WHERE create_time < ?
                  AND id NOT IN (SELECT id FROM ca_keep_cards)
                """,
                (raw_cutoff,),
            )
            deleted = max(0, int(cursor.rowcount or 0))
            self._conn.execute(
                "DELETE FROM translations "
                "WHERE message_id NOT IN (SELECT id FROM cards)"
            )
            self._conn.execute(
                "DELETE FROM board_quote_peaks WHERE lifetime_at < ?",
                (ca_cutoff,),
            )
            self._conn.execute(
                "DELETE FROM board_kline_checkpoints WHERE updated_at < ?",
                (ca_cutoff,),
            )
            self._conn.execute(
                "DELETE FROM ca_mentions "
                "WHERE create_time < ? "
                "AND card_id NOT IN (SELECT id FROM ca_keep_cards)",
                (ca_cutoff,),
            )
            self._conn.execute(
                "DELETE FROM board_candidate_cache WHERE last_at < ?",
                (ca_cutoff,),
            )
            # 旧版本写入的 30 天负缓存也要立即收紧到新的 14 天规则。
            self._conn.execute(
                "UPDATE board_query_rejections "
                "SET expires_at = MIN(expires_at, checked_at + ?) "
                "WHERE reason = 'invalid_address_or_chain'",
                (QUERY_REJECTION_INVALID_TTL,),
            )
            self._conn.execute(
                "DELETE FROM board_query_rejections WHERE expires_at <= ?",
                (int(time.time()),),
            )
            self._conn.execute(
                "DELETE FROM ca_chains WHERE checked_at < ?",
                (ca_cutoff,),
            )
            self._conn.execute(
                "DELETE FROM unsupported_chains WHERE checked_at < ?",
                (ca_cutoff,),
            )
            # 首发基准跟着 CA 的滑动窗口走：活跃 CA 即使首发已超过 14 天也保留；
            # 连续 14 天没再提及的 CA 连同旧基准一起清除。
            active_addresses = {
                str(row[0])
                for row in self._conn.execute(
                    "SELECT address_key FROM ca_retention"
                ).fetchall()
                if row[0]
            }
            for table in ("contract_base_retries", "contract_bases"):
                rows = self._conn.execute(
                    f"SELECT address_key, first_at FROM {table}"
                ).fetchall()
                stale = []
                for address_key, first_at in rows:
                    key_text = str(address_key or "")
                    address = (
                        key_text.rsplit(":", 1)[-1]
                        if ":" in key_text
                        else key_text
                    )
                    if address in active_addresses:
                        continue
                    if int(first_at or 0) >= ca_cutoff:
                        continue
                    stale.append((address_key,))
                if stale:
                    self._conn.executemany(
                        f"DELETE FROM {table} WHERE address_key = ?",
                        stale,
                    )
            self._conn.commit()
            if vacuum and deleted >= 1000:
                self._conn.execute("VACUUM")
        return deleted

    def images_without_media(self) -> list[str]:
        """直读模式早期存下的图片卡片没有图片地址。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM cards WHERE create_time >= ? "
                "AND json_extract(payload, '$.renderType') = 'image' "
                "AND COALESCE(json_extract(payload, '$.mediaUrl'), '') = ''",
                (self.cutoff(),),
            ).fetchall()
        return [str(row[0]) for row in rows]

    def emoji_without_media(self) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM cards WHERE create_time >= ? "
                "AND json_extract(payload, '$.renderType') = 'emoji' "
                "AND COALESCE(json_extract(payload, '$.mediaUrl'), '') = ''",
                (self.cutoff(),),
            ).fetchall()
        return [str(row[0]) for row in rows]

    def latest_time(self, conversation_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(create_time) FROM cards WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
        return int(row[0] or 0) if row else 0

    def latest_telegram_id(self, conversation_id: str) -> int:
        """该 Telegram 会话在本机库里见到的最大消息 ID，用于重连时只补缺口。"""
        if not str(conversation_id).startswith("tg:"):
            return 0
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(CAST(json_extract(payload, '$.localId') AS INTEGER)) "
                "FROM cards WHERE conversation_id = ?",
                (str(conversation_id),),
            ).fetchone()
        return int(row[0] or 0) if row else 0

    def latest_telegram_ids(self, conversation_ids: list[str]) -> dict[str, int]:
        """批量读取断网游标；启动时 100 多个群只打一次库，不逐群切换线程。"""
        ids = [str(item) for item in conversation_ids if str(item).startswith("tg:")]
        if not ids:
            return {}
        placeholders = ",".join("?" * len(ids))
        with self._lock:
            rows = self._conn.execute(
                "SELECT conversation_id, "
                "MAX(CAST(json_extract(payload, '$.localId') AS INTEGER)) "
                f"FROM cards WHERE conversation_id IN ({placeholders}) "
                "GROUP BY conversation_id",
                ids,
            ).fetchall()
        return {str(row[0]): int(row[1] or 0) for row in rows}

    def telegram_senders(
        self, conversation_id: str, *, query: str = "", limit: int = 200
    ) -> list[dict[str, str]]:
        """本机见过、在该 Telegram 会话里发过言的成员，供成员搜索兜底。"""
        needle = str(query or "").strip().casefold()
        text_sql = (
            "lower(COALESCE(json_extract(payload, '$.senderName'), '') || ' ' || "
            "COALESCE(json_extract(payload, '$.senderUsername'), ''))"
        )
        sql = (
            "SELECT json_extract(payload, '$.senderUsername') AS sender, "
            "COALESCE(MAX(json_extract(payload, '$.senderName')), '') AS name, "
            "MAX(create_time) AS last_at FROM cards "
            "WHERE conversation_id = ? "
            "AND json_extract(payload, '$.senderUsername') LIKE 'tg:%' "
            f"AND (? = '' OR instr({text_sql}, ?) > 0) "
            "GROUP BY sender ORDER BY last_at DESC LIMIT ?"
        )
        with self._lock:
            rows = self._conn.execute(
                sql,
                (
                    str(conversation_id),
                    needle,
                    needle,
                    max(1, min(int(limit), 500)),
                ),
            ).fetchall()
        return [
            {
                "id": str(row[0] or ""),
                "name": str(row[1] or row[0] or ""),
                "handle": "",
                "source": "history",
            }
            for row in rows
            if row[0]
        ]

    def count(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM cards WHERE create_time >= ?",
                (self.ca_cutoff(),),
            ).fetchone()
        return int(row[0] if row else 0)

    @staticmethod
    def slim_context(card: dict[str, Any]) -> dict[str, Any]:
        text = str(card.get("text") or "")
        if not text:
            # 只有图 / 表情的邻居也要认得出是什么
            if card.get("renderType") == "emoji":
                text = "[表情]"
            elif card.get("mediaUrl") or card.get("renderType") == "image":
                text = "[图片]"
        return {
            "id": str(card.get("id") or ""),
            "text": text[:280],
            "createTime": int(card.get("createTime") or 0),
            "quoteText": str(card.get("quoteText") or "")[:160],
            # 前后 3 句是"聊天里的"上下文，谁发的都可能，所以每条都要带上发言人
            "senderName": str(card.get("senderName") or ""),
            "senderUsername": str(card.get("senderUsername") or ""),
        }

    def _parse_payload(self, raw: str) -> dict[str, Any] | None:
        try:
            item = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return item if isinstance(item, dict) else None

    def around_sender(
        self,
        card: dict[str, Any],
        *,
        limit: int = 3,
        blocked_senders: list[str] | None = None,
        allowed_senders: list[str] | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        conversation_id = str(card.get("conversationId") or "")
        sender = str(card.get("senderUsername") or "")
        card_id = str(card.get("id") or "")
        if not conversation_id or not sender:
            return [], []
        create_time = int(card.get("createTime") or 0)
        received_at = int(card.get("receivedAt") or 0)
        size = max(1, min(int(limit), 6))
        before = [
            self.slim_context(item)
            for item in self._scan_side(
                conversation_id=conversation_id,
                create_time=create_time,
                received_at=received_at,
                card_id=card_id,
                newer=False,
                sender=sender,
                want=size,
                blocked_senders=blocked_senders,
                allowed_senders=allowed_senders,
            )
        ]
        before.reverse()
        after = [
            self.slim_context(item)
            for item in self._scan_side(
                conversation_id=conversation_id,
                create_time=create_time,
                received_at=received_at,
                card_id=card_id,
                newer=True,
                sender=sender,
                want=size,
                blocked_senders=blocked_senders,
                allowed_senders=allowed_senders,
            )
        ]
        return before, after

    def _scan_side(
        self,
        *,
        conversation_id: str,
        create_time: int,
        received_at: int,
        card_id: str,
        newer: bool,
        sender: str,
        want: int,
        blocked_senders: list[str] | None = None,
        allowed_senders: list[str] | None = None,
        chunks: int = 8,
    ) -> list[dict[str, Any]]:
        """往一个方向走：先跳过「同一串连续发言」，再收下挨着的 want 条消息。

        收的是**聊天里**挨着的那几句，谁发的都算（abc 轮流发言时，c 这条的上下文
        就是前面 a、b 那两句）。串的定义跟前端堆叠一致：同一个人、中间没有别人插话、
        相邻两条间隔不超过 RUN_GAP_SECONDS；串里自己的句子在列表上就在眼前，
        不占「前后 3 句」的名额。
        找串这一步只查时间 / 发送人（不读整行 payload），所以扫得快。
        """
        cursor_time = int(create_time)
        cursor_received = int(received_at)
        cursor_id = str(card_id)
        collected: list[dict[str, Any]] = []
        in_run = True
        anchor = int(create_time)
        for _ in range(max(1, chunks)):
            rows = self._scan_rows(
                conversation_id=conversation_id,
                create_time=cursor_time,
                received_at=cursor_received,
                card_id=cursor_id,
                newer=newer,
                blocked_senders=blocked_senders,
                allowed_senders=allowed_senders,
            )
            if not rows:
                break
            for row in rows:
                stamp = int(row["create_time"])
                gap = stamp - anchor if newer else anchor - stamp
                if in_run and row["sender"] == sender and gap <= RUN_GAP_SECONDS:
                    anchor = stamp  # 串还在延续
                    continue
                in_run = False
                item = self._load_card(str(row["id"]))
                if item is not None:
                    collected.append(item)
                    if len(collected) >= want:
                        return collected
            last = rows[-1]
            cursor_time = int(last["create_time"])
            cursor_received = int(last["received_at"])
            cursor_id = str(last["id"])
        return collected

    def _scan_rows(
        self,
        *,
        conversation_id: str,
        create_time: int,
        received_at: int,
        card_id: str,
        newer: bool,
        blocked_senders: list[str] | None = None,
        allowed_senders: list[str] | None = None,
        batch: int = 120,
    ) -> list[dict[str, Any]]:
        """只要时间 / 发送人 / id，不解析整行 payload。"""
        cutoff = self.cutoff()
        if newer:
            sql = (
                "SELECT id, create_time, received_at, "
                "json_extract(payload, '$.senderUsername') FROM cards "
                "WHERE conversation_id = ? AND create_time >= ? "
                "AND COALESCE(json_extract(payload, '$.synthetic'), '') = '' "
                "AND (create_time > ? OR (create_time = ? AND received_at > ?) "
                "OR (create_time = ? AND received_at = ? AND id > ?)) "
                "ORDER BY create_time ASC, received_at ASC, id ASC LIMIT ?"
            )
        else:
            sql = (
                "SELECT id, create_time, received_at, "
                "json_extract(payload, '$.senderUsername') FROM cards "
                "WHERE conversation_id = ? AND create_time >= ? "
                "AND COALESCE(json_extract(payload, '$.synthetic'), '') = '' "
                "AND (create_time < ? OR (create_time = ? AND received_at < ?) "
                "OR (create_time = ? AND received_at = ? AND id < ?)) "
                "ORDER BY create_time DESC, received_at DESC, id DESC LIMIT ?"
            )
        blocked = sorted(
            {str(item) for item in (blocked_senders or []) if str(item)}
        )
        if blocked:
            placeholders = ",".join("?" for _ in blocked)
            sql = sql.replace(
                "ORDER BY",
                f"AND COALESCE(json_extract(payload, '$.senderUsername'), '') "
                f"NOT IN ({placeholders}) ORDER BY",
            )
        if allowed_senders is not None:
            allowed = sorted({str(item) for item in allowed_senders if str(item)})
            if not allowed:
                return []
            placeholders = ",".join("?" for _ in allowed)
            sql = sql.replace(
                "ORDER BY",
                f"AND json_extract(payload, '$.senderUsername') "
                f"IN ({placeholders}) ORDER BY",
            )
        args: list[Any] = [
            conversation_id,
            cutoff,
            int(create_time),
            int(create_time),
            int(received_at),
            int(create_time),
            int(received_at),
            str(card_id),
        ]
        args.extend(blocked)
        if allowed_senders is not None:
            args.extend(sorted({str(item) for item in allowed_senders if str(item)}))
        args.append(max(1, min(int(batch), 200)))
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        return [
            {
                "id": row[0],
                "create_time": int(row[1] or 0),
                "received_at": int(row[2] or 0),
                "sender": str(row[3] or ""),
            }
            for row in rows
        ]

    def _load_card(self, card_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT payload FROM cards WHERE id = ?", (str(card_id),)
            ).fetchone()
        return self._parse_payload(row[0]) if row else None

    def mention_stats(
        self,
        address: str,
        *,
        chain: str = "",
        settings: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """返回 CA 的最近 12 小时和 14 天累计提及次数 / 去重群数。

        传入当前设置时，卡片统计与讨论榜使用同一套可见性规则：屏蔽的群和发言人、
        当前选中的群，以及“只听部分人”的群成员筛选都在计数前生效。
        """
        head = call_key(address)
        if not head:
            return {}
        net = chain_key(chain)
        recent_cutoff = self.cutoff()
        total_cutoff = self.ca_cutoff()
        current = settings or {}
        blocked_groups = sorted(
            {str(item) for item in (current.get("blocked_groups") or []) if item}
        )
        blocked_senders = sorted(
            {str(item) for item in (current.get("blocked_users") or []) if item}
        )
        allowed_groups = sorted(
            set(display_group_ids(current, ca_only=True))
        )
        senders_by_group = group_senders_by_id(current)
        include_unscoped = False

        def scope(
            cutoff: int | None, prefix: str = ""
        ) -> tuple[str, list[Any]]:
            clauses = [f"{prefix}address_key = ?"]
            params: list[Any] = [head]
            if cutoff is not None:
                clauses.append(f"{prefix}create_time >= ?")
                params.append(cutoff)
            if include_unscoped:
                clauses.append(
                    f"({prefix}chain = ? OR {prefix}chain = '')"
                )
                params.append(net)
            elif net:
                clauses.append(f"{prefix}chain = ?")
                params.append(net)
            if blocked_groups:
                marks = ", ".join("?" for _ in blocked_groups)
                clauses.append(
                    f"{prefix}conversation_id NOT IN ({marks})"
                )
                params.extend(blocked_groups)
            if allowed_groups:
                marks = ", ".join("?" for _ in allowed_groups)
                clauses.append(
                    f"({prefix}conversation_id IN ({marks}) "
                    f"OR {prefix}conversation_id = ?)"
                )
                params.extend(allowed_groups)
                params.append(MANUAL_INSERT_CONVERSATION)
            if blocked_senders:
                marks = ", ".join("?" for _ in blocked_senders)
                clauses.append(f"{prefix}sender NOT IN ({marks})")
                params.extend(blocked_senders)
            for group_id, listeners in sorted(senders_by_group.items()):
                users = sorted({str(item) for item in listeners if item})
                if users:
                    marks = ", ".join("?" for _ in users)
                    clauses.append(
                        f"({prefix}conversation_id <> ? "
                        f"OR {prefix}sender IN ({marks}))"
                    )
                    params.append(group_id)
                    params.extend(users)
                else:
                    clauses.append(f"{prefix}conversation_id <> ?")
                    params.append(group_id)
            return " AND ".join(clauses), params

        with self._lock:
            known_chains = {
                chain_key(str(row[0]))
                for row in self._conn.execute(
                    "SELECT DISTINCT chain FROM ca_mentions "
                    "WHERE address_key = ? AND chain <> '' AND create_time >= ?",
                    (head, total_cutoff),
                ).fetchall()
                if row[0]
            }
            include_unscoped = bool(
                net and (not known_chains or known_chains == {net})
            )
            recent_sql, recent_params = scope(recent_cutoff)
            recent = self._conn.execute(
                "SELECT COUNT(*), COUNT(DISTINCT conversation_id) FROM ca_mentions "
                f"WHERE {recent_sql}",
                recent_params,
            ).fetchone()
            total_sql, total_params = scope(total_cutoff)
            total = self._conn.execute(
                "SELECT COUNT(*), COUNT(DISTINCT conversation_id) FROM ca_mentions "
                f"WHERE {total_sql}",
                total_params,
            ).fetchone()
            first_sql, first_params = scope(None, "m.")
            first_mention = self._conn.execute(
                "SELECT m.card_id, m.conversation_id, m.create_time "
                "FROM ca_mentions AS m "
                f"WHERE {first_sql} "
                "AND EXISTS (SELECT 1 FROM cards AS c WHERE c.id = m.card_id) "
                "ORDER BY m.create_time ASC, m.card_id ASC LIMIT 1",
                first_params,
            ).fetchone()
            first_payload = None
            if first_mention:
                payload_row = self._conn.execute(
                    "SELECT payload FROM cards WHERE id = ?",
                    (first_mention[0],),
                ).fetchone()
                if payload_row:
                    first_payload = self._parse_payload(payload_row[0])
        recent_count = int(recent[0] or 0) if recent else 0
        recent_groups = int(recent[1] or 0) if recent else 0
        total_count = int(total[0] or 0) if total else 0
        total_groups = int(total[1] or 0) if total else 0
        if not total_count:
            return {}
        stats: dict[str, Any] = {
            "count": recent_count,
            "groups": recent_groups,
            "recent": {"count": recent_count, "groups": recent_groups},
            "total": {"count": total_count, "groups": total_groups, "days": 14},
        }
        if first_mention and first_payload:
            stats["first"] = {
                "at": int(first_mention[2] or 0),
                "conversationId": str(
                    first_payload.get("conversationId")
                    or first_mention[1]
                    or ""
                ),
                "conversationName": str(
                    first_payload.get("conversationName") or ""
                ),
                "senderUsername": str(
                    first_payload.get("senderUsername") or ""
                ),
                "senderName": str(first_payload.get("senderName") or ""),
            }
        return stats

    def ca_chain(self, address: str) -> dict[str, Any]:
        """读取某个 CA 上次确认过的链。"""
        key = call_key(address)
        if not key:
            return {}
        cutoff = self.ca_cutoff()
        with self._lock:
            row = self._conn.execute(
                "SELECT chain, source, checked_at FROM ca_chains "
                "WHERE address_key = ? AND checked_at >= ?",
                (key, cutoff),
            ).fetchone()
        if row is None:
            return {}
        return {
            "chain": chain_key(str(row[0] or "")),
            "source": str(row[1] or ""),
            "checkedAt": int(row[2] or 0),
        }

    def remember_ca_chain(
        self,
        address: str,
        chain: str,
        *,
        source: str = "",
        checked_at: int | None = None,
    ) -> dict[str, Any]:
        """记住 CA 已确认的链；后续直查失效时 TokenIndex 会再次覆盖。"""
        key = call_key(address)
        net = chain_key(chain)
        if not key or not net:
            return {}
        stamp = int(checked_at if checked_at is not None else time.time())
        with self._lock:
            self._conn.execute(
                "INSERT INTO ca_chains(address_key, chain, source, checked_at) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT(address_key) DO UPDATE SET "
                "chain=excluded.chain, source=excluded.source, "
                "checked_at=excluded.checked_at",
                (key, net, str(source or "")[:80], stamp),
            )
            self._conn.commit()
        return {"chain": net, "source": str(source or ""), "checkedAt": stamp}

    def contract_snapshot(self, address: str, *, chain: str = "") -> dict[str, Any]:
        """单个合约在本机记录里的首发、基准市值和记录到的最高市值。

        给搜索框旁边的「插入」卡片用：它查的是一个具体 CA，不是整张榜，
        所以先从 ca_mentions 的地址索引取卡片 id，再按主键读正文。
        这里返回本地消息里第一条带有效市值的记录；发现时缺价的 K 线回补由
        peaks.resolve_contract_base 统一叠加，卡片和排行榜都用最终结果。
        """
        head = call_key(address)
        if not head:
            return {}
        net = chain_key(chain)
        chain_clause = ""
        params: list[Any] = [head]
        if net:
            chain_clause = " AND (mention.chain = ? OR mention.chain = '')"
            params.append(net)
        with self._lock:
            rows = self._conn.execute(
                "SELECT card.conversation_id, "
                "json_extract(card.payload, '$.conversationName'), "
                "card.create_time, "
                "json_extract(card.payload, '$.senderUsername'), "
                "json_extract(card.payload, '$.senderName'), "
                "json_extract(card.payload, '$.tokenCards'), "
                "json_extract(card.payload, '$.cas'), "
                "json_extract(card.payload, '$.addresses') "
                "FROM ca_mentions AS mention "
                "JOIN cards AS card ON card.id = mention.card_id "
                "WHERE mention.address_key = ?"
                f"{chain_clause} "
                "AND COALESCE(json_extract(card.payload, '$.synthetic'), '') = '' "
                "ORDER BY card.create_time ASC, card.received_at ASC, card.id ASC",
                params,
            ).fetchall()
        if not rows:
            # 升级后第一次运行若还没执行过 prune，ca_mentions 可能尚未回填；
            # 兼容旧库，只在这个边角情况退回原始 JSON 扫描。
            with self._lock:
                rows = self._conn.execute(
                    "SELECT conversation_id, "
                    "json_extract(payload, '$.conversationName'), create_time, "
                    "json_extract(payload, '$.senderUsername'), "
                    "json_extract(payload, '$.senderName'), "
                    "json_extract(payload, '$.tokenCards'), "
                    "json_extract(payload, '$.cas'), "
                    "json_extract(payload, '$.addresses') FROM cards "
                    f"WHERE {_CARD_HAS_CA_SQL} "
                    "AND COALESCE(json_extract(payload, '$.synthetic'), '') = '' "
                    "ORDER BY create_time ASC, received_at ASC, id ASC",
                    [head],
                ).fetchall()
        if not rows:
            return {}
        snapshot: dict[str, Any] = {
            "address": str(address).strip(),
            "chain": "",
            "symbol": "",
            "name": "",
            "mentions": 0,
            "groups": 0,
            "firstAt": 0,
            "baseAt": 0,
            "baseMcap": 0.0,
            "baseQuoteAt": 0,
            "baseSource": "",
            "peakMcap": 0.0,
            "peakAt": 0,
            "lastMcap": 0.0,
            "lastAt": 0,
            "token": {},
        }
        latest_token_at = 0
        groups: set[str] = set()
        for (
            conversation_id,
            conversation_name,
            created,
            sender,
            sender_name,
            token_raw,
            cas_raw,
            addresses_raw,
        ) in rows:
            card = {
                "tokenCards": _json_list(token_raw),
                "cas": _json_list(cas_raw),
                "addresses": _json_list(addresses_raw),
            }
            card_chain = chain_key(_chain_for_address(card, head))
            # 新 CA 第一次出现时经常还没识别出链；这条恰恰是真正的 firstAt，
            # 不能因为链为空就跳过，否则第二次带链提及时会被误当成首发。
            if net and card_chain and card_chain != net:
                continue
            at = int(created or 0)
            snapshot["mentions"] += 1
            groups.add(str(conversation_id or ""))
            if not snapshot["firstAt"]:
                snapshot["firstAt"] = at
                snapshot["first"] = {
                    "at": at,
                    "conversationId": str(conversation_id or ""),
                    "conversationName": str(conversation_name or ""),
                    "senderUsername": str(sender or ""),
                    "senderName": str(sender_name or ""),
                }
            token = _token_for_address(token_raw, head, net)
            mcap = _as_float(token.get("marketCap"))
            if token and _token_has_data(token):
                token_at = int(token.get("quoteAt") or 0) or at
                if token_at >= latest_token_at:
                    snapshot["token"] = dict(token)
                    latest_token_at = token_at
            for key in ("chain", "symbol", "name"):
                if not snapshot[key] and token.get(key):
                    snapshot[key] = str(token[key])
            call = token.get("call") if isinstance(token.get("call"), dict) else {}
            call_mcap = _as_float(call.get("baseMcap"))
            if not snapshot["baseMcap"] and call_mcap > 0:
                snapshot["baseMcap"] = call_mcap
                snapshot["baseAt"] = int(call.get("baseAt") or call.get("at") or at)
                snapshot["baseQuoteAt"] = 0
                snapshot["baseSource"] = "call"
            if mcap <= 0:
                continue
            quote_at = int(token.get("quoteAt") or 0)
            if not snapshot["baseMcap"]:
                snapshot["baseMcap"] = mcap
                snapshot["baseAt"] = at
                snapshot["baseQuoteAt"] = quote_at
                snapshot["baseSource"] = "market"
            if mcap > float(snapshot["peakMcap"]):
                snapshot["peakMcap"] = mcap
                snapshot["peakAt"] = quote_at or at
            snapshot["lastMcap"] = mcap
            snapshot["lastAt"] = quote_at or at
        snapshot["groups"] = len(groups)
        return snapshot

    def fill_mentions(
        self,
        card: dict[str, Any],
        *,
        settings: dict[str, Any] | None = None,
        cache: dict[tuple[str, str], dict[str, Any] | None] | None = None,
    ) -> dict[str, Any]:
        """给带合约的卡片补「在 N 个群提到 M 次」，按当前可见性设置过滤。"""
        addresses = card.get("addresses") or []
        if not addresses:
            card.pop("mentions", None)
            return card
        if card.get("synthetic"):
            return card
        address = str(addresses[0])
        chain = _chain_for_address(card, address)
        cache_key = (call_key(address), chain_key(chain))
        if cache is not None and cache_key in cache:
            stats = cache[cache_key] or {}
        else:
            stats = self.mention_stats(address, chain=chain, settings=settings)
            if cache is not None:
                cache[cache_key] = stats or None
        if stats:
            card["mentions"] = stats
        else:
            card.pop("mentions", None)
        return card

    def recent_ca_mentions(
        self, since: int, until: int | None = None
    ) -> list[dict[str, Any]]:
        """最近一段时间的聊天 CA 提及，供异动轮询做基准。

        跳过自动插入的异动卡、样例卡和钱包；同一个 CA 的每条聊天消息都会返回，
        轮询器自己按地址去重。只读，不写库。
        """
        start = max(int(since), self.cutoff())
        end = int(until if until is not None else time.time())
        with self._lock:
            rows = self._conn.execute(
                "SELECT create_time, received_at, payload FROM cards "
                "WHERE create_time >= ? AND create_time <= ? "
                "AND json_type(payload, '$.addresses') = 'array' "
                "AND COALESCE(json_extract(payload, '$.synthetic'), '') = '' "
                "ORDER BY create_time ASC",
                (start, end),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for created, received, payload in rows:
            card = self._parse_payload(payload)
            if not card or card.get("demo"):
                continue
            addresses = card.get("addresses") or []
            if not addresses:
                continue
            card_addresses: set[str] = set()
            for raw_address in addresses:
                address = str(raw_address or "").strip()
                if address:
                    card_addresses.add(call_key(address))
            tokens = card.get("tokenCards") or []
            for key in card_addresses:
                address = next(
                    (
                        str(item)
                        for item in addresses
                        if call_key(str(item or "")) == key
                    ),
                    key,
                )
                chain = _chain_for_address(card, address)
                token = _token_for_address(tokens, address, chain)
                if token.get("kind") == "wallet":
                    continue
                out.append(
                    {
                        "at": int(card.get("createTime") or created or received or 0),
                        "address": address,
                        "chain": chain,
                        "symbol": str(token.get("symbol") or ""),
                        "mcap": _as_float(token.get("marketCap")),
                        "price": _as_float(token.get("priceUsd")),
                        "honeypot": str(token.get("honeypot") or ""),
                        "sellTax": token.get("sellTax") or 0,
                        "conv": str(card.get("conversationId") or ""),
                        "convName": str(
                            card.get("displayGroup") or card.get("conversationName") or ""
                        ),
                        "sender": str(card.get("senderUsername") or ""),
                        "senderName": str(
                            card.get("displayName") or card.get("senderName") or ""
                        ),
                        "token": token,
                    }
                )
        return out

    def ca_candidates(
        self,
        *,
        limit: int | None = 60,
        hours: int = 24,
        blocked_cas: set[str] | None = None,
        blocked_groups: set[str] | None = None,
        blocked_senders: set[str] | None = None,
        allowed_groups: set[str] | None = None,
        senders_by_group: dict[str, list[str]] | None = None,
    ) -> list[dict[str, Any]]:
        """最近 N 小时出现过的合约，按保留期内每个 CA 的第一次喊单聚合。

        一条消息里的所有 CA 都参与，但同一个 CA 在同一条消息里只算一次提及。
        首次喊单、基准市值和首发后的峰值不随窗口重置；N 小时只用于判断最近是否
        还有讨论。当前屏蔽的 CA / 群 / 发言人和群成员筛选在遍历时排除，避免被屏蔽
        内容继续污染提及次数和群数。
        """
        now = int(time.time())
        since = self.ca_cutoff()
        recent_since = max(since, now - max(1, int(hours)) * 3600)
        blocked = {call_key(str(item)) for item in blocked_cas or ()}
        denied_groups = {str(item) for item in blocked_groups or ()}
        denied_senders = {str(item) for item in blocked_senders or ()}
        wanted_groups = {str(item) for item in allowed_groups or ()}
        selected_senders = senders_by_group or {}
        sql = (
            "SELECT conversation_id, json_extract(payload, '$.conversationName'), create_time, "
            "json_extract(payload, '$.senderUsername'), "
            "json_extract(payload, '$.senderName'), "
            "json_extract(payload, '$.addresses'), "
            "json_extract(payload, '$.tokenCards'), "
            "json_extract(payload, '$.cas') FROM cards "
            "WHERE (create_time >= ? OR id IN (SELECT id FROM ca_keep_cards)) "
            "AND json_type(payload, '$.addresses') = 'array' "
            "AND COALESCE(json_extract(payload, '$.synthetic'), '') = '' "
            "AND COALESCE(json_extract(payload, '$.demo'), 0) = 0 "
            "ORDER BY create_time ASC, received_at ASC, id ASC"
        )
        with self._lock:
            rows = self._conn.execute(sql, (since,)).fetchall()
        found: dict[str, dict[str, Any]] = {}
        seen_groups: dict[str, set[str]] = {}
        seen_senders: dict[str, set[str]] = {}
        for (
            conversation_id,
            conversation_name,
            created,
            sender,
            sender_name,
            addresses_raw,
            token_raw,
            cas_raw,
        ) in rows:
            conversation = str(conversation_id or "")
            sender_key = str(sender or "")
            if (
                conversation in denied_groups
                or sender_key in denied_senders
                or (wanted_groups and conversation not in wanted_groups)
            ):
                continue
            listeners = selected_senders.get(conversation)
            if listeners is not None and sender_key not in listeners:
                continue
            if isinstance(addresses_raw, str):
                try:
                    addresses = json.loads(addresses_raw)
                except json.JSONDecodeError:
                    addresses = []
            else:
                addresses = addresses_raw
            if not isinstance(addresses, list):
                continue
            if isinstance(cas_raw, str):
                try:
                    cas = json.loads(cas_raw)
                except json.JSONDecodeError:
                    cas = []
            else:
                cas = cas_raw
            card = {
                "addresses": addresses,
                "tokenCards": _json_list(token_raw),
                "cas": cas,
            }
            at = int(created or 0)
            recent = at >= recent_since
            card_keys: set[str] = set()
            for address in addresses:
                address_text = str(address or "").strip()
                address_key = call_key(address_text)
                chain = _chain_for_address(card, address_text)
                key = token_key(address_text, chain)
                if not key or address_key in blocked or key in card_keys:
                    continue
                card_keys.add(key)
                token = _token_for_address(token_raw, address_text, chain)
                item = found.get(key)
                if item is None:
                    item = {
                        "address": address_text,
                        "chain": chain,
                        "symbol": "",
                        "name": "",
                        "firstAt": at,
                        "lastMentionAt": at,
                        "conversationId": conversation,
                        # 卡片上带的群名（Telegram 群也一样有），客户端不用再猜
                        "conversationName": str(conversation_name or ""),
                        "sender": sender_key,
                        "senderName": str(sender_name or ""),
                        "baseMcap": 0.0,
                        "basePrice": 0.0,
                        "baseAt": 0,
                        "baseQuoteAt": 0,
                        "baseSource": "",
                        "circulatingSupply": 0.0,
                        "peakMcap": 0.0,
                        "peakAt": 0,
                        "previousPeakMcap": 0.0,
                        "recentPeakMcap": 0.0,
                        "lastMcap": 0.0,
                        "lastAt": 0,
                        "mentions": 0,
                        "groups": 0,
                        "uniqueSenders": 0,
                        # 卡片上带回来的貔貅判定（"yes"/"no"/""），排行榜据此先挡一道
                        "honeypot": "",
                        "sellTax": 0.0,
                        "securityStatus": "",
                        "securityCheckedAt": 0,
                        "launchAt": 0,
                        "launchSource": "",
                    }
                    found[key] = item
                    seen_groups[key] = set()
                    seen_senders[key] = set()
                elif at > int(item.get("lastMentionAt") or 0):
                    item["lastMentionAt"] = at
                if recent:
                    item["mentions"] += 1
                    seen_groups[key].add(conversation)
                    if sender_key:
                        seen_senders[key].add(sender_key)
                if not item["conversationName"] and conversation_name:
                    item["conversationName"] = str(conversation_name)
                if not item["chain"] and token.get("chain"):
                    item["chain"] = str(token.get("chain"))
                if not item["symbol"] and token.get("symbol"):
                    item["symbol"] = str(token.get("symbol"))
                if not item["name"] and token.get("name"):
                    item["name"] = str(token.get("name"))
                if not item["circulatingSupply"] and _as_float(
                    token.get("circulatingSupply")
                ) > 0:
                    item["circulatingSupply"] = _as_float(
                        token.get("circulatingSupply")
                    )
                verdict = str(token.get("honeypot") or "")
                if verdict:
                    item["honeypot"] = verdict
                security_checked_at = int(
                    _as_float(token.get("securityCheckedAt"))
                )
                if security_checked_at >= int(item.get("securityCheckedAt") or 0):
                    item["securityCheckedAt"] = security_checked_at
                    item["securityStatus"] = str(
                        token.get("securityStatus")
                        or (
                            "safe"
                            if verdict == "no"
                            else "danger"
                            if verdict == "yes"
                            else item.get("securityStatus") or ""
                        )
                    )
                tax = _as_pct(token.get("sellTax"))
                if tax:
                    item["sellTax"] = tax
                token_launch_at = int(_as_float(token.get("launchAt")))
                if token_launch_at >= int(item.get("launchAt") or 0):
                    item["launchAt"] = token_launch_at
                    item["launchSource"] = str(token.get("launchSource") or "")
                mcap = _as_float(token.get("marketCap"))
                price = _as_float(token.get("priceUsd"))
                call = token.get("call") if isinstance(token.get("call"), dict) else {}
                call_mcap = _as_float(call.get("baseMcap"))
                if call_mcap > 0 and not item["baseMcap"]:
                    item["baseMcap"] = call_mcap
                    item["baseAt"] = int(call.get("baseAt") or call.get("at") or at)
                    item["baseQuoteAt"] = 0
                    item["baseSource"] = "call"
                if mcap > 0:
                    quote_at = int(token.get("quoteAt") or 0)
                    if not item["baseMcap"]:
                        # 第一次查到价格的那次：基准市值 / 基准价，倍数从这里算
                        item["baseMcap"] = mcap
                        item["basePrice"] = price
                        item["baseAt"] = at
                        item["baseQuoteAt"] = quote_at
                        item["baseSource"] = "market"
                    if recent:
                        item["recentPeakMcap"] = max(item["recentPeakMcap"], mcap)
                    else:
                        item["previousPeakMcap"] = max(item["previousPeakMcap"], mcap)
                    if mcap > item["peakMcap"]:
                        item["peakMcap"] = mcap
                        item["peakAt"] = quote_at or at
                    item["lastMcap"] = mcap
                    item["lastAt"] = quote_at or at

        by_address: dict[str, list[str]] = {}
        for key, item in found.items():
            by_address.setdefault(call_key(str(item.get("address") or "")), []).append(key)

        def merge_unscoped(target_key: str, source_key: str) -> None:
            target = found[target_key]
            source = found[source_key]
            source_groups = seen_groups.get(source_key) or set()
            target_groups = seen_groups.setdefault(target_key, set())
            source_senders = seen_senders.get(source_key) or set()
            target_senders = seen_senders.setdefault(target_key, set())
            target["mentions"] += source["mentions"]
            target_groups.update(source_groups)
            target_senders.update(source_senders)
            if source["firstAt"] < target["firstAt"]:
                for field in (
                    "firstAt",
                    "conversationId",
                    "conversationName",
                    "sender",
                    "senderName",
                ):
                    target[field] = source[field]
            for field in ("symbol", "name", "chain"):
                if not target.get(field) and source.get(field):
                    target[field] = source[field]
            target["previousPeakMcap"] = max(
                target["previousPeakMcap"], source["previousPeakMcap"]
            )
            target["recentPeakMcap"] = max(
                target["recentPeakMcap"], source["recentPeakMcap"]
            )
            target["lastMentionAt"] = max(
                int(target.get("lastMentionAt") or 0),
                int(source.get("lastMentionAt") or 0),
            )
            if source["peakMcap"] > target["peakMcap"]:
                target["peakMcap"] = source["peakMcap"]
                target["peakAt"] = source["peakAt"]
            source_base = _as_float(source.get("baseMcap"))
            target_base = _as_float(target.get("baseMcap"))
            if source_base > 0 and (
                target_base <= 0
                or int(source.get("baseAt") or 0) < int(target.get("baseAt") or 0)
            ):
                for field in (
                    "baseMcap",
                    "basePrice",
                    "baseAt",
                    "baseQuoteAt",
                    "baseSource",
                ):
                    target[field] = source[field]
            if int(source.get("lastAt") or 0) > int(target.get("lastAt") or 0):
                target["lastMcap"] = source["lastMcap"]
                target["lastAt"] = source["lastAt"]
            if not target.get("honeypot") and source.get("honeypot"):
                target["honeypot"] = source["honeypot"]
            if int(source.get("securityCheckedAt") or 0) >= int(
                target.get("securityCheckedAt") or 0
            ):
                target["securityCheckedAt"] = source.get("securityCheckedAt") or 0
                if source.get("securityStatus"):
                    target["securityStatus"] = source["securityStatus"]
            if not _as_float(target.get("sellTax")) and _as_float(source.get("sellTax")):
                target["sellTax"] = source["sellTax"]
            if int(source.get("launchAt") or 0) >= int(target.get("launchAt") or 0):
                target["launchAt"] = source.get("launchAt") or 0
                if source.get("launchSource"):
                    target["launchSource"] = source["launchSource"]
            if not _as_float(target.get("circulatingSupply")) and _as_float(
                source.get("circulatingSupply")
            ):
                target["circulatingSupply"] = source["circulatingSupply"]

        for keys in by_address.values():
            unknown_keys = [key for key in keys if not found[key].get("chain")]
            known_keys = [key for key in keys if found[key].get("chain")]
            if len(known_keys) == 1:
                for unknown_key in unknown_keys:
                    merge_unscoped(known_keys[0], unknown_key)
                    found.pop(unknown_key, None)
                    seen_groups.pop(unknown_key, None)
                    seen_senders.pop(unknown_key, None)
            elif len(known_keys) > 1:
                for unknown_key in unknown_keys:
                    source = found[unknown_key]
                    for known_key in known_keys:
                        target = found[known_key]
                        target["ambiguousFirstAt"] = min(
                            int(target.get("ambiguousFirstAt") or source["firstAt"]),
                            int(source["firstAt"]),
                        )
                        target["ambiguousMentions"] = int(
                            target.get("ambiguousMentions") or 0
                        ) + int(source["mentions"] or 0)
                    found.pop(unknown_key, None)
                    seen_groups.pop(unknown_key, None)
                    seen_senders.pop(unknown_key, None)

        out: list[dict[str, Any]] = []
        for key, item in found.items():
            if not item["mentions"]:
                continue
            item["groups"] = len(seen_groups.get(key) or ())
            item["uniqueSenders"] = len(seen_senders.get(key) or ())
            if not item["symbol"]:
                item["symbol"] = item["address"][:6]
            out.append(item)
        out.sort(
            key=lambda item: (
                (item["peakMcap"] / item["baseMcap"]) if item["baseMcap"] else 0,
                item["mentions"],
            ),
            reverse=True,
        )
        if limit is None:
            return out
        return out[: max(1, min(int(limit), 200))]
