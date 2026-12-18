"""只监听本机的信息流接口和本地页面。"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import secrets
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from loguru import logger

from . import http as feed_http
from .calls import call_key, chain_key, token_key
from .config import (
    SettingsStore,
    api_token,
    data_dir,
    display_group_ids,
    group_senders_by_id,
    harden_data_dir,
    project_root,
    validate_group_id,
)
from .direct import DirectSource
from .hub import Hub
from .normalize import normalize_message_event
from .peaks import (
    annotate_token_peaks,
    contract_base_retry_loop,
    needs_peak_refresh,
    resolve_contract_base,
)
from .store import (
    MANUAL_INSERT_CONVERSATION,
    MANUAL_INSERT_SENDER,
    QUERY_REJECTION_INVALID_TTL,
    QUERY_REJECTION_NO_PAIR_TTL,
    CardStore,
)
from .telegram import telegram_loop
from .tokens import (
    TokenIndex,
    allowed_chainicon_url,
    chain_favicon,
    extract_cas,
    format_mcap,
    format_tax,
    gmgn_token_url,
    kline_supported,
    needs_security_refresh,
    needs_token_refresh,
)
from .translation import (
    SystemTranslator,
    TranslationError,
    is_translation_candidate,
    protect_translation_text,
    restore_translation_text,
    translation_source_hash,
)
from .upstream import (
    annotate_calls,
    apply_display,
    backfill_history,
    fetch_upstream_groups,
    supervise,
    surge_poll_loop,
)
from .wxemoji import (
    STICKER_MAX,
    allowed_emote_url,
    allowed_sticker_url,
    decode_query_url,
    emote_source,
    pick_mime,
    prune_cache,
    sticker_cache,
    valid_md5,
    within_limit,
)
from .wximage import load_image, parse_ref, ref_for

_AVATAR_USER = re.compile(r"^[A-Za-z0-9_@.\-]{1,80}$")
_AVATAR_TTL = 7 * 24 * 3600
# 搜索框旁的「插入」只收单个合约地址：EVM / Solana / Tron / TON。
_CA_LOOKUP = re.compile(
    r"^(?:0x[0-9a-fA-F]{40,64}"
    r"|T[1-9A-HJ-NP-Za-km-z]{33}"
    r"|(?:EQ|UQ)[A-Za-z0-9_-]{46}"
    r"|[1-9A-HJ-NP-Za-km-z]{32,44})$"
)


def _number(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _unsupported_chain_error(value: object) -> bool:
    """只有 GMGN 明确返回不支持该链时才做链级永久排除。

    dquery 不支持、但 GMGN 只是暂时 supply_unknown/no_candle 时，不能据此
    把整条链拉黑，否则会误伤 GMGN 实际支持的链。
    """
    return "gmgn:unsupported_chain" in str(value or "").lower()


async def _scan_kline_peak_incremental(
    index: Any,
    persist: Any,
    *,
    address: str,
    chain: str,
    first_at: int,
    until: int,
) -> dict[str, Any]:
    """首次查发现后全段，之后只补上次水位附近的新区间并合并峰值。"""
    method = getattr(index, "kline_mcap_peak", None)
    if not callable(method):
        return {}
    first = int(first_at or 0)
    if first <= 0:
        return {}
    checkpoint: dict[str, Any] = {}
    reader = getattr(persist, "board_kline_checkpoint", None)
    if callable(reader):
        try:
            loaded = await asyncio.to_thread(
                reader, address, chain=chain
            )
            checkpoint = loaded if isinstance(loaded, dict) else {}
        except Exception:  # noqa: BLE001 - 水位损坏时退回完整回查
            checkpoint = {}
    same_first = int(checkpoint.get("firstAt") or 0) == first
    checked_until = (
        int(checkpoint.get("checkedUntil") or 0) if same_first else 0
    )
    old_peak = float(checkpoint.get("peakMcap") or 0) if same_first else 0.0
    old_peak_at = int(checkpoint.get("peakAt") or 0) if same_first else 0
    query_since = (
        max(first, checked_until - _BOARD_KLINE_INCREMENTAL_OVERLAP)
        if checked_until > 0 and old_peak > 0
        else first
    )
    result = await method(
        address,
        chain,
        since=query_since,
        until=until,
    )
    if not isinstance(result, dict):
        result = {}
    new_peak = _number(result.get("mcap"))
    if new_peak <= 0:
        # 空结果可能是新窗口没有成交，也可能是上游暂时失败。不能盲目把
        # 水位推进到 until；已有峰值仍可安全复用。
        if old_peak > 0:
            return {
                "mcap": old_peak,
                "at": old_peak_at,
                "source": "kline-checkpoint",
                "incremental": True,
            }
        return {}
    new_at = int(result.get("at") or until)
    if old_peak > 0 and old_peak >= new_peak:
        peak_mcap = old_peak
        peak_at = old_peak_at
    else:
        peak_mcap = new_peak
        peak_at = new_at
    writer = getattr(persist, "record_board_kline_checkpoint", None)
    if callable(writer):
        try:
            await asyncio.to_thread(
                writer,
                address,
                chain=chain,
                first_at=first,
                peak_mcap=peak_mcap,
                peak_at=peak_at,
                checked_until=until,
            )
        except Exception:  # noqa: BLE001 - 水位落盘失败只影响下次增量
            pass
    return {
        "mcap": peak_mcap,
        "at": peak_at,
        "source": str(result.get("source") or "incremental-kline"),
        "incremental": checked_until > 0,
        # 合并值用于历史峰值；fresh 值用于刷新“当前窗口内的高点”，
        # 即使新高峰低于历史旧高，也不能丢掉这次真实出现的新高。
        "freshMcap": new_peak,
        "freshAt": new_at,
    }


_LISTEN_HOST = "127.0.0.1"
_LISTEN_PORT = 8765
_PAGE_SIZE = 30
_avatar_failed_logged = False
# 本机没有、WDA 又没开的时候，同一张卡片每次重绘都会再问一遍。记一笔负缓存，
# 十分钟内直接回 404，不再去翻微信库和上游。
_AVATAR_MISS_TTL = 600.0
_avatar_misses: dict[str, float] = {}
_AVATAR_MAX_BYTES = 8 * 1024 * 1024
_MEDIA_MAX_BYTES = 64 * 1024 * 1024

# 表情包缓存闲置 1 小时即清理；总量预算仍作为兜底。头像继续只按预算清理。
_STICKER_CACHE_TTL = 3600
_STICKER_CACHE_MAX = 512 * 1024 * 1024
_AVATAR_CACHE_MAX = 64 * 1024 * 1024
_MAINTENANCE_SECONDS = 3600
_BOARD_CACHE_SECONDS = 60
_BOARD_SCAN_BATCH_SIZE = 12
_BOARD_SECURITY_CHECK_TTL = 12 * 3600
_BOARD_SECURITY_UNKNOWN_TTL = 15 * 60
_BOARD_REPAIR_PAUSE_SECONDS = 10
_BOARD_REPAIR_IDLE_MIN_SECONDS = 15
_BOARD_REPAIR_IDLE_MAX_SECONDS = 60
_BOARD_BASE_TIME_BUDGET = 8.0
_BOARD_KLINE_TIME_BUDGET = 8.0
_BOARD_KLINE_INCREMENTAL_OVERLAP = 90
_BOARD_PRIORITY_POLL_SECONDS = 0.2
_BOARD_PRIORITY_QUIET_SECONDS = 1.0
# 一次补全任务里，每个缺失目标只尝试一次；失败后立即释放队列位置。
_BOARD_REPAIR_ATTEMPTS_PER_TARGET = 1
# 限频、超时和网络抖动属于可恢复失败：同一刷新任务内退避重试，不要求重刷。
_BOARD_REPAIR_TRANSIENT_ATTEMPTS = 3
try:
    _BOARD_REFRESH_TIMEOUT = max(
        1.0, float(os.environ.get("WECHAT_FEED_BOARD_REFRESH_TIMEOUT") or 1800)
    )
except ValueError:
    _BOARD_REFRESH_TIMEOUT = 1800.0
try:
    _BOARD_GMGN_BUDGET = max(
        0, int(os.environ.get("WECHAT_FEED_BOARD_GMGN_BUDGET") or 32)
    )
except ValueError:
    _BOARD_GMGN_BUDGET = 32
try:
    _BOARD_GMGN_TIME_BUDGET = max(
        0, int(os.environ.get("WECHAT_FEED_BOARD_GMGN_TIME_BUDGET") or 35)
    )
except ValueError:
    _BOARD_GMGN_TIME_BUDGET = 35
try:
    _BOARD_GMGN_RESUME_WAIT = max(
        0.5,
        float(
            os.environ.get("WECHAT_FEED_BOARD_GMGN_RESUME_WAIT") or 3.0
        ),
    )
except ValueError:
    _BOARD_GMGN_RESUME_WAIT = 3.0
try:
    _BOARD_BASE_GMGN_BUDGET = max(
        0, int(os.environ.get("WECHAT_FEED_BOARD_BASE_GMGN_BUDGET") or 6)
    )
except ValueError:
    _BOARD_BASE_GMGN_BUDGET = 6
try:
    _BOARD_BASE_RETRY_BUDGET = max(
        0, int(os.environ.get("WECHAT_FEED_BOARD_BASE_RETRY_BUDGET") or 12)
    )
except ValueError:
    _BOARD_BASE_RETRY_BUDGET = 12


def _read_file(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except OSError:
        return None


def _write_file_atomic(path: Path, blob: bytes) -> None:
    """先写同目录临时文件再替换，避免并发读取到写了一半的缓存。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(6)}.tmp")
    try:
        temporary.write_bytes(blob)
        temporary.replace(path)
    finally:
        try:
            temporary.unlink()
        except OSError:
            pass


def _read_avatar_cache(
    blob_path: Path, mime_path: Path, ttl: float
) -> tuple[bytes, str] | None:
    try:
        if time.time() - blob_path.stat().st_mtime >= ttl:
            return None
        blob = blob_path.read_bytes()
    except OSError:
        return None
    if not blob:
        return None
    media_type = pick_mime(blob) or "image/jpeg"
    try:
        stored = mime_path.read_text(encoding="utf-8").strip()
    except OSError:
        stored = ""
    if stored.startswith("image/"):
        media_type = stored
    return blob, media_type


def leaderboard_meta(
    *,
    peak_hours: int = 12,
    live_hours: int = 12,
    discuss_hours: int = 12,
    gold_hours: int = 12,
    board_min_mentions: int = 2,
    discuss_min_groups: int = 2,
    discuss_min_mentions: int = 5,
    discuss_min_senders: int = 2,
    discuss_min_mcap: float = 15_000,
    discuss_max_mcap: float = 5_000_000,
    gold_min_mentions: int = 2,
    gold_min_peak_mcap: float = 200_000,
    max_launch_age_hours: int = 24,
    peak_min_mcap: float = 40_000,
    board_min_peak_x: float = 1.5,
    small_min_mcap: float = 15_000,
    small_max_mcap: float = 400_000,
    depth: int = 15,
) -> dict[str, Any]:
    """前端展示和筛选共用的榜单口径；服务端仍是唯一判定来源。"""
    return {
        "cacheSeconds": _BOARD_CACHE_SECONDS,
        "windows": {
            "peakHours": peak_hours,
            "liveHours": live_hours,
            "discussHours": discuss_hours,
            "goldHours": gold_hours,
            "maxLaunchAgeHours": max_launch_age_hours,
            # 旧页面/旧缓存兼容一个版本；新逻辑统一读 maxLaunchAgeHours。
            "goldMaxLaunchAgeHours": max_launch_age_hours,
        },
        "thresholds": {
            "boardMinMentions": board_min_mentions,
            "peakMinMcap": peak_min_mcap,
            "minPeakMultiple": board_min_peak_x,
            "discussMinGroups": discuss_min_groups,
            "discussMinMentions": discuss_min_mentions,
            "discussMinSenders": discuss_min_senders,
            "discussMinMcap": discuss_min_mcap,
            "discussMaxMcap": discuss_max_mcap,
            "goldMinMentions": gold_min_mentions,
            "goldMinPeakMcap": gold_min_peak_mcap,
            "smallMinMcap": small_min_mcap,
            "smallMaxMcap": small_max_mcap,
        },
        "limits": {
            "peak": depth,
            "live": depth,
            "gold": depth,
            "discuss": depth,
            "mcap": depth,
        },
        "candidateScanBatch": _BOARD_SCAN_BATCH_SIZE,
    }


def leaderboard_signature(settings: dict[str, Any]) -> str:
    """榜单缓存只受可见范围和安全补位口径影响。"""
    return json.dumps(
        {
            "blocked_cas": settings.get("blocked_cas") or [],
            "blocked_groups": settings.get("blocked_groups") or [],
            "blocked_users": settings.get("blocked_users") or [],
            "all_feed_groups": settings.get("all_feed_groups") or [],
            "group_users": settings.get("group_users") or {},
            "telegram_chats": settings.get("telegram_chats") or [],
            "board_allow_unverified": bool(
                settings.get("board_allow_unverified", True)
            ),
        },
        sort_keys=True,
        ensure_ascii=False,
    )


def same_site_origin(origin: str) -> bool:
    """本地页面自己（http://127.0.0.1:8765 / http://localhost:8765）。"""
    match = re.fullmatch(r"http://(127\.0\.0\.1|localhost)(?::(\d+))?", str(origin or "").strip())
    return bool(match) and match.group(2) in (None, str(_LISTEN_PORT))


_TOKEN_COOKIE = "wf_token"


def token_cookie_header(token: str) -> str:
    """登录一次管一年：浏览器以后所有同源请求（含 SSE、图片）都自动带上。"""
    return f"{_TOKEN_COOKIE}={token}; Path=/; Max-Age=31536000; HttpOnly; SameSite=Lax"


def request_has_token(request: Request, token: str) -> bool:
    if request.cookies.get(_TOKEN_COOKIE) == token:
        return True
    if str(request.headers.get("x-wf-token") or "") == token:
        return True
    return str(request.query_params.get("t") or "") == token


def _avatar_miss(ident: str) -> bool:
    at = _avatar_misses.get(ident, 0.0)
    return bool(at) and time.time() - at < _AVATAR_MISS_TTL


def _remember_avatar_miss(ident: str) -> None:
    if len(_avatar_misses) > 5000:
        _avatar_misses.clear()
    _avatar_misses[ident] = time.time()


def public_settings(settings: dict[str, Any]) -> dict[str, Any]:
    payload = dict(settings)
    payload["has_gmgn_key"] = bool(settings.get("gmgn_api_key"))
    payload["gmgn_api_key"] = ""
    # Telegram 的凭据也不出本机：只告诉前端"有没有"，不回传内容
    payload["has_telegram_key"] = bool(settings.get("telegram_api_hash"))
    payload["telegram_api_hash"] = ""
    return payload


def demo_event() -> dict[str, Any]:
    local_id = time.time_ns()
    address = "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c"
    return {
        "type": "message",
        "username": "10001@chatroom",
        "conversationName": "样例群",
        "message": {
            "id": f"demo:{local_id}",
            "localId": local_id,
            "createTime": int(time.time()),
            "senderUsername": "wxid_demo",
            "senderDisplayName": "样例发言",
            "isSent": False,
            "renderType": "quote",
            "content": f"群里看到合约 {address} 冲不冲",
            "quoteTitle": "群友",
            "quoteUsername": "wxid_quoted",
            "quoteContent": "按键加原始输入法，甚至不用看手机也能打字",
        },
    }


def _sse(payload: dict[str, Any]) -> str:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"data: {body}\n\n"


def blocked_ca_set(store: SettingsStore) -> set[str]:
    """「不看此CA」名单：EVM 不区分大小写，base58 地址保留原样。"""
    return {call_key(str(item)) for item in (store.get().get("blocked_cas") or [])}


# 排行榜里不参与排名的：稳定币 / 主流币（它们永远是 1 倍上下，占位没意义）
_BOARD_SKIP_SYMBOLS = {
    "USDT", "USDC", "BUSD", "FDUSD", "TUSD", "DAI", "USDE",
    "ETH", "WETH", "BTC", "WBTC", "BNB", "WBNB", "SOL", "WSOL",
}


async def build_leaderboard(
    persist: CardStore,
    index: TokenIndex,
    *,
    settings: dict[str, Any] | None = None,
    fresh: bool = False,
    peak_hours: int = 12,
    live_hours: int = 12,
    discuss_hours: int = 12,
    board_min_mentions: int = 2,
    discuss_min_groups: int = 2,
    discuss_min_mentions: int = 5,
    discuss_min_senders: int = 2,
    discuss_min_mcap: float = 15_000,
    discuss_max_mcap: float = 5_000_000,
    gold_hours: int = 12,
    gold_min_mentions: int = 2,
    gold_min_peak_mcap: float = 200_000,
    max_launch_age_hours: int = 24,
    peak_min_mcap: float = 40_000,
    board_min_peak_x: float = 1.5,
    peak_deep: int = 15,
    live_deep: int = 15,
    gold_deep: int = 15,
    discuss_deep: int = 15,
    small_min_mcap: float = 15_000,
    small_max_mcap: float = 400_000,
    small_deep: int = 15,
    diagnostics: dict[str, Any] | None = None,
    repair_plan: dict[str, Any] | None = None,
    progress: dict[str, Any] | None = None,
    allow_remote: bool = True,
) -> list[dict[str, Any]]:
    """「谁最早喊到、喊得多准 / 讨论得多热」：峰值、实时、金狗、小市值
    都要求近 12 小时至少 2 次提及；讨论榜保持至少 2 群、至少 5 次，
    且至少由 2 个不同发送人参与，避免单人刷榜。

    倍数基准 = 本机保留记录里第一次在群里看到它时的有效市值；当时没价格
    就从发现时间向后找最早的有效市值 K 线回补，不会因跨过 12 小时重置。
    - 峰值：第一次查到市值之后的本地记录最高市值与当前市值取大者，不使用 ATH。
      峰值榜收录两种币：近 12 小时首次出现的 CA，或窗口前已存在但在近 12 小时刷新
      旧高点的老币；两种都要求首发后最高市值 ≥40K。峰值榜和实时榜还要求
      峰值倍数 ≥1.5×。峰值榜、实时榜和金狗榜都要求外盘发射不超过 24 小时，
      发射时间未知的不展示。
    - 现在：现价 ÷ 基准价，只有拿得到现价的才算（归零/下架的直接不显示）。
    峰值榜取最近刷新高点前 15，实时榜取 12 小时最近市值前 15，实时榜不要求
    先上峰值榜；讨论榜取 12 小时内在至少 2 个不同群出现、总讨论次数至少 5 次，
    且当前市值在 15K–5M 的合约，按总讨论次数排。金狗榜要求近 12 小时至少
    2 次提及，不限制群数，外盘发射不超过 24 小时，且发现后最高市值 ≥200K，按这个峰值
    市值绝对值从高到低排。外盘发射时间取 GMGN 的 open_timestamp，不拿代币创建
    时间代替；CA 首次解析时缓存，排行榜直接复用。DexScreener 的 pairCreatedAt
    作为外盘发射时间兜底，GMGN 只在正常 CA 查询或 Dex 未命中时补齐。
    真正查行情和安全的范围是近 12 小时可见提及里的全部去重 CA；先全量扫描，
    再按各榜规则排名，不会凑满 15 条就提前停止。
    同一个合约可能同时出现在多个榜里，首次和基准相同。
    allow_remote=False 时只复用本轮已写入的行情、安全、基准和本地峰值，
    供后台补全结束后的榜单应用使用，不再重复扫上游。
    """
    report = diagnostics if diagnostics is not None else {}
    repair = repair_plan if repair_plan is not None else {}
    base_missing_keys: set[str] = set()
    market_missing_keys: set[str] = set()
    market_failed_keys: set[str] = set()
    market_fallback_keys: set[str] = set()
    market_rejected_keys: set[str] = set()
    security_unknown_keys: set[str] = set()
    security_failed_keys: set[str] = set()
    unsupported_chain_keys: set[str] = set()
    known_unsupported_chains: set[str] = set()
    rejected_query_keys: set[str] = set()
    rejection_reader = getattr(persist, "query_rejected_keys", None)
    if callable(rejection_reader):
        try:
            rejected_query_keys = await asyncio.to_thread(rejection_reader)
        except Exception:  # noqa: BLE001 - 负缓存损坏不影响榜单
            rejected_query_keys = set()
    unsupported_reader = getattr(persist, "unsupported_chains", None)
    if callable(unsupported_reader):
        try:
            known_unsupported_chains = await asyncio.to_thread(unsupported_reader)
        except Exception:  # noqa: BLE001 - 负缓存损坏不能拖垮榜单
            known_unsupported_chains = set()
    if known_unsupported_chains:
        logger.info(
            "排行榜跳过已确认不支持链 {} 条：{}",
            len(known_unsupported_chains),
            "、".join(sorted(known_unsupported_chains)),
        )
    kline_missing_keys: set[str] = set()
    kline_failed_keys: set[str] = set()
    kline_deferred_keys: set[str] = set()
    candidate_total_keys: set[str] = set()
    candidate_selected_keys: set[str] = set()
    time_budget_exhausted = False
    kline_time_budget_exhausted = False
    rejection_reasons: dict[str, int] = {}
    inspected: set[str] = set()
    gmgn_budget_left = _BOARD_GMGN_BUDGET
    gmgn_budget_used = 0
    gmgn_budget_denied = False
    gmgn_budget_reason = ""
    gmgn_deadline = time.monotonic() + _BOARD_GMGN_TIME_BUDGET
    base_gmgn_left = _BOARD_BASE_GMGN_BUDGET
    base_gmgn_used = 0
    base_retry_left = _BOARD_BASE_RETRY_BUDGET
    base_retry_used = 0

    def publish_scan_progress(
        scanned: int,
        *,
        wait_seconds: int = 0,
        wait_until: float = 0.0,
    ) -> None:
        if progress is None or not allow_remote:
            return
        total = len(candidate_total_keys)
        progress.update(
            {
                "active": True,
                "complete": False,
                "phase": "scanning",
                "candidateSelected": total,
                "candidateTotal": total,
                "candidateScanned": max(0, scanned),
                "candidateRemaining": max(0, total - scanned),
                "waitSeconds": max(0, int(wait_seconds)),
                "waitUntil": wait_until if wait_seconds else 0.0,
                "currentTargetStartedAt": 0,
                "updatedAt": int(time.time()),
            }
        )

    def spend_gmgn_budget() -> bool:
        nonlocal gmgn_budget_left, gmgn_budget_used
        nonlocal gmgn_budget_denied, gmgn_budget_reason
        if time.monotonic() >= gmgn_deadline:
            gmgn_budget_denied = True
            gmgn_budget_reason = "time"
            return False
        if gmgn_budget_left <= 0:
            gmgn_budget_denied = True
            gmgn_budget_reason = "calls"
            return False
        gmgn_budget_left -= 1
        gmgn_budget_used += 1
        return True

    def allowed(item: dict[str, Any]) -> bool:
        key = token_key(
            str(item.get("address") or ""),
            str(item.get("chain") or ""),
        )
        return (
            key not in rejected_query_keys
            and key not in unsupported_chain_keys
            and chain_key(str(item.get("chain") or ""))
            not in known_unsupported_chains
            and str(item["symbol"]).upper() not in _BOARD_SKIP_SYMBOLS
            # 卡片上已经查到是貔貅的，连行情都不用再问了
            and str(item.get("honeypot") or "") != "yes"
            # 卖出税太高的同样别占名额
            and _number(item.get("sellTax")) < 50
        )

    def safe_enough(item: dict[str, Any]) -> bool:
        chain = str(item.get("chain") or "").lower()
        if chain in {"sol", "solana"}:
            return item.get("honeypot") != "yes"
        return item.get("honeypot") == "no"

    def clean(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [
            item
            for item in candidates
            if allowed(item)
            and item["mentions"] >= board_min_mentions
        ]

    def discuss_clean(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # 讨论榜保留原有门槛，并要求至少两个发送人，避免单人跨群刷次数。
        return [
            item
            for item in candidates
            if item["groups"] >= discuss_min_groups
            and item["mentions"] >= discuss_min_mentions
            and int(item.get("uniqueSenders") or 0) >= discuss_min_senders
            and allowed(item)
        ]

    settings = settings or {}
    allow_unverified = bool(settings.get("board_allow_unverified", True))
    blocked_cas = {
        call_key(str(item)) for item in (settings.get("blocked_cas") or [])
    }
    blocked_groups = {str(item) for item in (settings.get("blocked_groups") or [])}
    blocked_senders = {str(item) for item in (settings.get("blocked_users") or [])}
    allowed_groups = set(display_group_ids(settings, ca_only=True))
    senders_by_group = group_senders_by_id(settings)
    raw_candidates: dict[int, list[dict[str, Any]]] = {}
    cached_candidates: dict[int, list[dict[str, Any]]] = {}
    resolved_bases: dict[str, dict[str, Any]] = {}
    selected_items: dict[str, dict[str, Any]] = {}
    base_semaphore = asyncio.Semaphore(4)
    kline_semaphore = asyncio.Semaphore(4)
    base_deadline = time.monotonic() + _BOARD_BASE_TIME_BUDGET

    async def with_final_base(item: dict[str, Any]) -> dict[str, Any]:
        nonlocal base_gmgn_left, base_gmgn_used
        nonlocal base_retry_left, base_retry_used
        nonlocal time_budget_exhausted
        key = token_key(item["address"], item["chain"])
        selected_items[key] = item
        base = resolved_bases.get(key)
        if base is None:
            if _number(item.get("baseMcap")) > 0 and item.get("baseSource") == "call":
                # 正常 CA 入库阶段已经由 annotate_token_peaks 校验并持久化过。
                # 排行榜直接复用，不再逐个重复读取调用索引或补 K 线。
                return {
                    **item,
                    "baseAt": int(item.get("baseAt") or item.get("firstAt") or 0),
                    "baseStatus": "",
                    "baseRetryAt": 0,
                }
            snapshot = {
                "address": item["address"],
                "chain": item["chain"],
                "firstAt": item["firstAt"],
                "baseAt": item["baseAt"],
                "baseMcap": item["baseMcap"],
                "baseQuoteAt": item.get("baseQuoteAt", 0),
                "baseSource": item.get("baseSource", ""),
            }
            token = {
                "address": item["address"],
                "chain": item["chain"],
                "marketCap": item["lastMcap"],
                "priceUsd": str(item.get("basePrice") or ""),
                "circulatingSupply": item.get("circulatingSupply", 0),
                "kind": "token",
            }
            if not allow_remote:
                # 补全结果已经写进本地缓存；应用榜单时只允许读这些缓存。
                base = await resolve_contract_base(
                    index,
                    persist,
                    token,
                    snapshot,
                    force_retry=False,
                    allow_remote=False,
                    allow_gmgn=False,
                )
            else:
                async with base_semaphore:
                    remaining = base_deadline - time.monotonic()
                    if remaining <= 0:
                        time_budget_exhausted = True
                        base = {
                            "status": "pending",
                            "retryError": "time_budget",
                        }
                    else:
                        allow_base_gmgn = False
                        force_base_retry = False
                        if fresh and base_retry_left > 0:
                            base_retry_left -= 1
                            base_retry_used += 1
                            force_base_retry = True
                        if force_base_retry and base_gmgn_left > 0:
                            base_gmgn_left -= 1
                            base_gmgn_used += 1
                            allow_base_gmgn = True
                        try:
                            async with asyncio.timeout(remaining):
                                base = await resolve_contract_base(
                                    index,
                                    persist,
                                    token,
                                    snapshot,
                                    force_retry=force_base_retry,
                                    allow_remote=not fresh or force_base_retry,
                                    allow_gmgn=allow_base_gmgn,
                                )
                        except TimeoutError:
                            # 首发基准是增强项，不能因为它没有结果就把整榜卡在
                            # 一次远程序列里。先用本地已有数据出榜，下一轮再补。
                            time_budget_exhausted = True
                            base = {
                                "status": "pending",
                                "retryError": "time_budget",
                            }
            resolved_bases[key] = base
        if _number(base.get("baseMcap")) <= 0:
            # 首发卡片没有缓存到价格时就是未知。不能把候选聚合里后来
            # 才出现的价格继续留在 item 里冒充首发基准。
            base_error = str(base.get("retryError") or "")
            if _unsupported_chain_error(base_error):
                unsupported_chain_keys.add(key)
                net = chain_key(str(item.get("chain") or ""))
                if net:
                    known_unsupported_chains.add(net)
                marker = getattr(persist, "mark_chain_unsupported", None)
                if callable(marker) and net:
                    try:
                        await asyncio.to_thread(
                            marker,
                            net,
                            reason=base_error,
                        )
                    except Exception:  # noqa: BLE001 - 缓存失败不改变本轮排除
                        pass
                logger.info(
                    "排行榜排除不支持链 {} {}: {}",
                    str(item.get("address") or "")[:12],
                    str(item.get("chain") or ""),
                    base_error,
                )
                return {
                    **item,
                    "baseMcap": 0.0,
                    "baseAt": 0,
                    "baseSource": "",
                    "baseStatus": "unsupported",
                    "baseRetryAt": 0,
                    "baseUnsupported": True,
                    "baseError": base_error,
                }
            base_missing_keys.add(key)
            return {
                **item,
                "baseMcap": 0.0,
                "baseAt": 0,
                "baseSource": "",
                "baseStatus": str(base.get("status") or ""),
                "baseRetryAt": int(base.get("retryAt") or 0),
            }
        return {
            **item,
            "baseMcap": _number(base.get("baseMcap")),
            "baseAt": int(base.get("baseAt") or item["baseAt"] or 0),
            "baseSource": str(base.get("source") or ""),
            "baseStatus": "",
            "baseRetryAt": 0,
        }

    def cheap_multiple(item: dict[str, Any], field: str) -> float:
        mcap = _number(item.get(field))
        base = _number(item.get("baseMcap"))
        if base > 0:
            return mcap / base
        # 缺基准时仍给一次靠前机会，否则新盘首发缺价时永远排不到解析窗口。
        return mcap / max(peak_min_mcap, 1)

    def prioritize_candidates(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        stamp = int(time.time())

        def launch_priority(item: dict[str, Any]) -> int:
            launch_at = int(item.get("launchAt") or 0)
            if launch_at <= 0:
                return 1
            if (
                stamp - max_launch_age_hours * 3600
                <= launch_at
                <= stamp + 5 * 60
            ):
                return 2
            return 0

        board_lists = (
            lambda item: (
                launch_priority(item),
                cheap_multiple(item, "peakMcap"),
            ),
            lambda item: (
                launch_priority(item),
                cheap_multiple(item, "lastMcap"),
            ),
            lambda item: (
                launch_priority(item),
                max(
                    _number(item.get("peakMcap")),
                    _number(item.get("lastMcap")),
                ),
            ),
            lambda item: (
                _number(item.get("uniqueSenders")),
                _number(item.get("mentions")),
                _number(item.get("groups")),
            ),
        )
        rankings = [
            sorted(
                items,
                key=lambda item, rank_key=rank_key: (
                    safe_enough(item),
                    rank_key(item),
                ),
                reverse=True,
            )
            for rank_key in board_lists
        ]
        ordered_items: list[dict[str, Any]] = []
        seen: set[str] = set()
        for position in range(len(items)):
            for ranked in rankings:
                if position >= len(ranked):
                    continue
                item = ranked[position]
                key = token_key(item["address"], item["chain"])
                if key in seen:
                    continue
                seen.add(key)
                ordered_items.append(item)
        return ordered_items

    async def raw_candidates_for(hours: int) -> list[dict[str, Any]]:
        if hours not in raw_candidates:
            cache_signature = leaderboard_signature(settings)
            loader = getattr(persist, "board_candidate_cache_load", None)
            items = (
                await asyncio.to_thread(
                    loader,
                    cache_signature,
                    hours=hours,
                )
                if callable(loader)
                else None
            )
            if items is None:
                items = await asyncio.to_thread(
                    persist.ca_candidates,
                    limit=None,
                    hours=hours,
                    blocked_cas=blocked_cas,
                    blocked_groups=blocked_groups,
                    blocked_senders=blocked_senders,
                    allowed_groups=allowed_groups,
                    senders_by_group=senders_by_group,
                )
                writer = getattr(persist, "board_candidate_cache_store", None)
                if callable(writer):
                    await asyncio.to_thread(
                        writer,
                        cache_signature,
                        hours=hours,
                        items=items,
                    )
            raw_candidates[hours] = [item for item in items if allowed(item)]
        return raw_candidates[hours]

    async def candidates_for(hours: int) -> list[dict[str, Any]]:
        if hours not in cached_candidates:
            # ca_candidates 已按「链 + 地址」去重，并只返回近 12 小时至少提到一次
            # 的 CA；这里不再按提及次数或预估资格预筛，全部进入本次扫描。
            items = list(await raw_candidates_for(hours))
            candidate_total_keys.update(
                token_key(item["address"], item["chain"]) for item in items
            )
            selected = prioritize_candidates(items)
            candidate_selected_keys.update(
                token_key(item["address"], item["chain"]) for item in selected
            )
            publish_scan_progress(0)
            cached_candidates[hours] = list(
                await asyncio.gather(*[with_final_base(item) for item in selected])
            )
        return cached_candidates[hours]

    candidate_sets = {
        hours: await candidates_for(hours)
        for hours in sorted(
            {peak_hours, live_hours, gold_hours, discuss_hours}
        )
    }
    all_candidates: list[dict[str, Any]] = []
    seen_candidates: set[str] = set()
    for items in candidate_sets.values():
        for item in items:
            key = token_key(item["address"], item["chain"])
            if key in seen_candidates:
                continue
            seen_candidates.add(key)
            all_candidates.append(item)

    peak_candidates = clean(candidate_sets[peak_hours])
    live_candidates = clean(candidate_sets[live_hours])
    gold_candidates = [
        item
        for item in clean(candidate_sets[gold_hours])
        if item["mentions"] >= gold_min_mentions
    ]
    discuss_candidates = discuss_clean(candidate_sets[discuss_hours])

    def finalize_report() -> None:
        relevant_base_missing = (
            base_missing_keys & inspected
        ) - rejected_query_keys
        issues: list[str] = []
        if relevant_base_missing:
            issues.append("base_missing")
        if market_missing_keys or market_failed_keys:
            issues.append("market_incomplete")
        if security_unknown_keys or security_failed_keys:
            issues.append("security_incomplete")
        degraded: list[str] = []
        if kline_missing_keys or kline_failed_keys:
            degraded.append("peak_fallback")
        if market_fallback_keys:
            degraded.append("market_fallback")
        report.update(
            {
                "complete": not issues,
                "issues": issues,
                "degraded": bool(degraded),
                "degradedReasons": degraded,
                "candidateBudget": len(candidate_total_keys),
                "candidateTotal": len(candidate_total_keys),
                "candidateSelected": len(candidate_total_keys),
                "candidateScanned": len(inspected),
                "candidateExhausted": len(inspected) < len(candidate_total_keys),
                "gmgnBudget": _BOARD_GMGN_BUDGET,
                "gmgnTimeBudget": _BOARD_GMGN_TIME_BUDGET,
                "gmgnUsed": gmgn_budget_used,
                "gmgnBudgetExhausted": gmgn_budget_denied,
                "gmgnBudgetReason": gmgn_budget_reason,
                "baseGmgnBudget": _BOARD_BASE_GMGN_BUDGET,
                "baseGmgnUsed": base_gmgn_used,
                "baseRetryBudget": _BOARD_BASE_RETRY_BUDGET,
                "baseRetryUsed": base_retry_used,
                "baseMissing": len(relevant_base_missing),
                "marketMissing": len(market_missing_keys),
                "marketFailed": len(market_failed_keys),
                "marketFallback": len(market_fallback_keys),
                "marketRejected": len(market_rejected_keys),
                "securityUnknown": len(security_unknown_keys),
                "securityFailed": len(security_failed_keys),
                "unsupportedChains": len(unsupported_chain_keys),
                "unsupportedChainsKnown": len(known_unsupported_chains),
                "klineMissing": len(kline_missing_keys),
                "klineFailed": len(kline_failed_keys),
                "klineDeferred": len(kline_deferred_keys),
                "timeBudgetExhausted": (
                    time_budget_exhausted or kline_time_budget_exhausted
                ),
                "requiredTimeBudgetExhausted": time_budget_exhausted,
                "rejected": dict(rejection_reasons),
            }
        )
        if repair_plan is not None:
            def item_for(key: str) -> dict[str, Any]:
                return selected_items.get(key) or {}

            market_keys = market_missing_keys | market_failed_keys
            security_keys = security_unknown_keys | security_failed_keys
            kline_keys = kline_deferred_keys | kline_failed_keys
            repair.clear()
            repair.update(
                {
                    "market": [
                        {
                            "address": item["address"],
                            "chain": item["chain"],
                        }
                        for key in sorted(market_keys)
                        if (item := item_for(key))
                    ],
                    "security": [
                        {
                            "address": item["address"],
                            "chain": item["chain"],
                        }
                        for key in sorted(security_keys)
                        if (item := item_for(key))
                    ],
                    "kline": [
                        {
                            "snapshot": {
                                "address": item["address"],
                                "chain": item["chain"],
                                "firstAt": item["firstAt"],
                                "windowSeconds": peak_hours * 3600,
                            },
                        }
                        for key in sorted(kline_keys)
                        if (item := item_for(key))
                    ],
                    "base": [
                        {
                            "snapshot": {
                                "address": item["address"],
                                "chain": item["chain"],
                                "firstAt": item["firstAt"],
                                "baseAt": item["baseAt"],
                                "baseMcap": item["baseMcap"],
                                "baseQuoteAt": item.get("baseQuoteAt", 0),
                                "baseSource": item.get("baseSource", ""),
                            },
                            "token": {
                                "address": item["address"],
                                "chain": item["chain"],
                                "marketCap": item["lastMcap"],
                                "priceUsd": str(item.get("basePrice") or ""),
                                "circulatingSupply": item.get(
                                    "circulatingSupply", 0
                                ),
                                "kind": "token",
                            },
                        }
                        for key in sorted(relevant_base_missing)
                        if (item := item_for(key))
                    ],
                    "gmgnBudgetExhausted": gmgn_budget_denied,
                    "gmgnBudgetReason": gmgn_budget_reason,
                }
            )

    if not all_candidates:
        finalize_report()
        return []

    def ordered(
        candidates: list[dict[str, Any]], rank: Callable[[dict[str, Any]], Any]
    ) -> list[dict[str, Any]]:
        # 已确认安全的币优先，未验证的只在需要补位时再查。
        safe = sorted(
            (item for item in candidates if safe_enough(item)),
            key=rank,
            reverse=True,
        )
        unknown = sorted(
            (
                item
                for item in candidates
                if not safe_enough(item) and item.get("honeypot") != "yes"
            ),
            key=rank,
            reverse=True,
        )
        return safe + unknown

    def ranked_multiple(item: dict[str, Any], field: str) -> tuple[float, float]:
        base = _number(item.get("baseMcap"))
        mcap = _number(item.get(field))
        return (mcap / base if base > 0 else 0.0, mcap)

    boards: dict[str, list[dict[str, Any]]] = {
        "peak": ordered(
            peak_candidates,
            lambda item: ranked_multiple(
                item,
                "peakMcap" if item["peakMcap"] >= item["lastMcap"] else "lastMcap",
            ),
        ),
        "live": ordered(
            live_candidates,
            lambda item: ranked_multiple(item, "lastMcap"),
        ),
        "gold": ordered(
            gold_candidates,
            lambda item: max(item["peakMcap"], item["lastMcap"]),
        ),
        "discuss": sorted(
            discuss_candidates,
            key=lambda item: (
                int(item.get("uniqueSenders") or 0),
                int(item["mentions"]),
                int(item["groups"]),
            ),
            reverse=True,
        ),
    }
    limits = {
        "peak": peak_deep,
        "live": live_deep,
        "gold": gold_deep,
        "discuss": discuss_deep,
    }
    stat_by: dict[str, dict[str, Any]] = {}
    hp_by: dict[str, dict[str, Any]] = {}
    kline_by: dict[str, dict[str, Any]] = {}
    kline_checked: set[str] = set()

    async def inspect(items: list[dict[str, Any]]) -> None:
        fresh_items = [
            item
            for item in items
            if token_key(item["address"], item["chain"]) not in inspected
        ]
        if not fresh_items:
            return
        prime = getattr(index, "prime_quick", None)
        primed: dict[str, dict[str, Any]] = {}
        if allow_remote and callable(prime):
            try:
                primed = await prime(
                    [(item["address"], item["chain"]) for item in fresh_items],
                    fresh=fresh,
                )
            except Exception:  # noqa: BLE001 - 批量预热失败后逐个源仍可兜底
                primed = {}

        async def load_stats(item: dict[str, Any]) -> dict[str, Any]:
            key = token_key(item["address"], item["chain"])
            if not allow_remote:
                reader = getattr(index, "cached_quick", None)
                if callable(reader):
                    cached_stat = reader(item["address"], item["chain"])
                    if (
                        isinstance(cached_stat, dict)
                        and _number(cached_stat.get("mcap")) > 0
                    ):
                        return cached_stat
                return {
                    "price": _number(item.get("basePrice")),
                    "mcap": _number(item.get("lastMcap")),
                    "liquidity": _number(item.get("liquidity")),
                    "symbol": str(item.get("symbol") or ""),
                    "name": str(item.get("name") or ""),
                    "launchAt": int(item.get("launchAt") or 0),
                    "launchSource": str(item.get("launchSource") or ""),
                    "source": "local-cache",
                }
            if key in primed:
                return primed[key]
            if callable(prime):
                # Dex 批量没有覆盖这个币，明确用 GMGN 补一次。
                if not spend_gmgn_budget():
                    return {}
                extra = (
                    {"include_diagnostic": True}
                    if isinstance(index, TokenIndex)
                    else {}
                )
                return await index.quick_stats(
                    item["address"],
                    item["chain"],
                    fresh=fresh,
                    force=True,
                    **extra,
                )
            extra = (
                {"include_diagnostic": True}
                if isinstance(index, TokenIndex)
                else {}
            )
            return await index.quick_stats(
                item["address"], item["chain"], fresh=fresh, **extra
            )

        stats = await asyncio.gather(
            *[load_stats(item) for item in fresh_items],
            return_exceptions=True,
        )
        rejection_writer = getattr(persist, "mark_query_rejection", None)
        for item, stat in zip(fresh_items, stats, strict=True):
            key = token_key(item["address"], item["chain"])
            if not isinstance(stat, dict):
                market_failed_keys.add(key)
                continue
            if _number(stat.get("mcap")) > 0:
                continue
            error = str(stat.get("error") or "")
            rejection_reason = ""
            rejection_ttl = QUERY_REJECTION_NO_PAIR_TTL
            if "invalid_address_or_chain" in error:
                rejection_reason = "invalid_address_or_chain"
                rejection_ttl = QUERY_REJECTION_INVALID_TTL
            elif (
                "gmgn_token_info_missing" in error
                and "dexscreener_no_pair" in error
            ):
                rejection_reason = "wallet_or_non_token_no_pair"
            if rejection_reason and callable(rejection_writer):
                market_rejected_keys.add(key)
                rejected_query_keys.add(key)
                await asyncio.to_thread(
                    rejection_writer,
                    item["address"],
                    item["chain"],
                    reason=rejection_reason,
                    detail=error,
                    ttl=rejection_ttl,
                )
            else:
                market_missing_keys.add(key)
        stats_by_key = {
            token_key(item["address"], item["chain"]): (
                stat if isinstance(stat, dict) else {}
            )
            for item, stat in zip(fresh_items, stats, strict=True)
        }
        missing = [
            item
            for item in fresh_items
            if _number(
                (
                    stats_by_key.get(
                        token_key(item["address"], item["chain"])
                    )
                    or {}
                ).get("mcap")
            )
            <= 0
        ]
        kline_now = getattr(index, "kline_mcap_now", None)
        if allow_remote and missing and callable(kline_now):
            async def load_current(item: dict[str, Any]) -> dict[str, Any]:
                async with kline_semaphore:
                    return await kline_now(item["address"], item["chain"])

            fallback = await asyncio.gather(
                *[load_current(item) for item in missing],
                return_exceptions=True,
            )
            for item, result in zip(missing, fallback, strict=True):
                if not isinstance(result, dict) or _number(result.get("mcap")) <= 0:
                    continue
                key = token_key(item["address"], item["chain"])
                market_missing_keys.discard(key)
                market_failed_keys.discard(key)
                market_fallback_keys.add(key)
                stats_by_key[key] = {
                    **(stats_by_key.get(key) or {}),
                    "mcap": _number(result["mcap"]),
                    "price": 0.0,
                    "source": "kline-now",
                }

        async def verdict(item: dict[str, Any]) -> dict[str, Any]:
            # 卡片上已经判过"不是貔貅"、卖出税也不高的，就不用再查
            checked_at = int(_number(item.get("securityCheckedAt")))
            card_status = str(item.get("securityStatus") or "")
            card_honeypot = str(item.get("honeypot") or "")
            chain_key = str(item.get("chain") or "").lower()
            if chain_key in {"sol", "solana"}:
                # Solana 的安全接口不提供 honeypot；最终由当前底池兜底，
                # 没必要为每个 Solana CA 再消耗一次 GMGN security 权重。
                return {
                    "honeypot": "",
                    "sellTax": _number(item.get("sellTax")),
                    "status": "liquidity",
                    "checkedAt": int(time.time()),
                }
            cached_lookup = getattr(index, "cached_security_verdict", None)
            cached_verdict: dict[str, Any] | None = None
            cached_known = False
            if callable(cached_lookup):
                cached_verdict = cached_lookup(item["address"], item["chain"])
                cached_known = cached_verdict is not None and (
                    str(cached_verdict.get("honeypot") or "") in {"yes", "no"}
                    or str(cached_verdict.get("status") or "") in {"safe", "danger"}
                )
                # 补全刚写入的明确结论优先于旧卡片上的 unknown。
                if cached_known:
                    return cached_verdict
            card_ttl = (
                _BOARD_SECURITY_CHECK_TTL
                if card_honeypot in {"yes", "no"} or card_status in {"safe", "danger"}
                else _BOARD_SECURITY_UNKNOWN_TTL
            )
            card_known = (
                card_honeypot in {"yes", "no"} or card_status in {"safe", "danger"}
            )
            card_checked_unknown = (
                checked_at > 0
                and card_status == "unknown"
                and card_honeypot == ""
            )
            if (
                checked_at
                and (
                    (time.time() - checked_at <= card_ttl and card_known)
                    or card_checked_unknown
                    or not fresh
                )
            ):
                return {
                    "honeypot": card_honeypot,
                    "sellTax": _number(item.get("sellTax")),
                    "status": card_status
                    or (
                        "safe"
                        if card_honeypot == "no"
                        else "danger"
                        if card_honeypot == "yes"
                        else "unknown"
                    ),
                    "checkedAt": checked_at,
                }
            card_ok = (
                item.get("honeypot") == "no"
                and _number(item.get("sellTax")) < 50
            )
            if card_ok:
                return {
                    "honeypot": "no",
                    "sellTax": _number(item.get("sellTax")),
                }
            if not item.get("chain"):
                return {
                    "honeypot": str(item.get("honeypot") or ""),
                    "sellTax": _number(item.get("sellTax")),
                }
            stat = stats_by_key.get(
                token_key(item["address"], item["chain"])
            ) or {}
            # 连现价都没有的候选不可能进入最终榜单，别再为它多花一次
            # security 权重。行情失败往往恰好发生在限频边缘，这一步能直接减半。
            if _number(stat.get("mcap")) <= 0:
                return {"honeypot": "", "sellTax": 0.0}
            if cached_verdict is not None and (not fresh or not allow_remote):
                return cached_verdict
            if not allow_remote:
                return {"honeypot": "", "sellTax": 0.0}
            if not spend_gmgn_budget():
                return {"honeypot": "", "sellTax": 0.0}
            try:
                if isinstance(index, TokenIndex):
                    return await index.security_verdict(
                        item["address"],
                        item["chain"],
                        refresh_unknown=bool(fresh),
                    )
                return await index.security_verdict(item["address"], item["chain"])
            except Exception:  # noqa: BLE001 - 判定失败就当"不知道"，别让榜单整体挂掉
                security_failed_keys.add(
                    token_key(item["address"], item["chain"])
                )
                return {"honeypot": "", "sellTax": 0.0}

        verdicts = await asyncio.gather(*[verdict(item) for item in fresh_items])
        stamp = int(time.time())
        for item, hp in zip(fresh_items, verdicts, strict=True):
            key = token_key(item["address"], item["chain"])
            inspected.add(key)
            stat_by[key] = stats_by_key.get(key, {})
            hp_by[key] = hp if isinstance(hp, dict) else {}
            stat = stat_by[key]
            chain = str(item.get("chain") or "").lower()
            if (
                _number(stat.get("mcap")) > 0
                and chain not in {"sol", "solana"}
                and str((hp or {}).get("honeypot") or "") not in {"yes", "no"}
                and key not in security_failed_keys
            ):
                security_unknown_keys.add(key)
            mcap = _number(stat_by[key].get("mcap"))
            if allow_remote and mcap > 0:
                await asyncio.to_thread(
                    persist.observe_board_mcap,
                    item["address"],
                    mcap,
                    chain=item["chain"],
                    window_seconds=peak_hours * 3600,
                    at=stamp,
                )

    def kline_candidate_relevant(item: dict[str, Any]) -> bool:
        """只给低门槛检查后仍可能进入峰值/实时/金狗榜的候选补 K 线。"""
        if int(item.get("mentions") or 0) < board_min_mentions:
            return False
        key = token_key(item["address"], item["chain"])
        stat = stat_by.get(key) or {}
        hp = hp_by.get(key) or {}
        now = int(time.time())
        launch_at = int(stat.get("launchAt") or item.get("launchAt") or 0)
        if (
            launch_at <= 0
            or launch_at < now - max_launch_age_hours * 3600
            or launch_at > now + 5 * 60
        ):
            return False
        sell_tax = max(
            _number(hp.get("sellTax")),
            _number(item.get("sellTax")),
        )
        if hp.get("honeypot") == "yes" or sell_tax >= 50:
            return False
        chain = str(item.get("chain") or "").lower()
        liquidity = _number(stat.get("liquidity"))
        if chain in {"sol", "solana"}:
            return liquidity >= 500
        if 0 < liquidity < 500:
            return False
        return bool(allow_unverified or hp.get("honeypot") == "no")

    async def inspect_klines(items: list[dict[str, Any]]) -> None:
        nonlocal kline_time_budget_exhausted
        kline_deadline = time.monotonic() + _BOARD_KLINE_TIME_BUDGET
        fresh_items = [
            item
            for item in items
            if token_key(item["address"], item["chain"]) not in kline_checked
            and kline_supported(str(item.get("chain") or ""))
            and kline_candidate_relevant(item)
        ]
        if not fresh_items or not callable(
            getattr(index, "kline_mcap_peak", None)
        ):
            return
        stamp = int(time.time())

        async def load_peak(item: dict[str, Any]) -> dict[str, Any]:
            remaining = kline_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            async with asyncio.timeout(remaining):
                async with kline_semaphore:
                    return await _scan_kline_peak_incremental(
                        index,
                        persist,
                        address=item["address"],
                        chain=item["chain"],
                        # 老币是否“刷新旧高”必须和完整保留期比较。只查近
                        # 12 小时会把窗口前的历史高点误当成不存在。
                        first_at=int(item["firstAt"] or 0),
                        until=stamp,
                    )

        results = await asyncio.gather(
            *[load_peak(item) for item in fresh_items],
            return_exceptions=True,
        )
        for item, result in zip(fresh_items, results, strict=True):
            key = token_key(item["address"], item["chain"])
            kline_checked.add(key)
            if isinstance(result, Exception):
                if isinstance(result, TimeoutError):
                    kline_time_budget_exhausted = True
                    kline_deferred_keys.add(key)
                    kline_missing_keys.add(key)
                else:
                    kline_failed_keys.add(key)
                continue
            if not isinstance(result, dict) or _number(result.get("mcap")) <= 0:
                kline_missing_keys.add(key)
                continue
            kline_by[key] = result
            await asyncio.to_thread(
                persist.observe_board_mcap,
                item["address"],
                _number(result["mcap"]),
                chain=item["chain"],
                window_seconds=peak_hours * 3600,
                at=int(result.get("at") or stamp),
            )
            fresh_mcap = _number(result.get("freshMcap"))
            if fresh_mcap > 0:
                await asyncio.to_thread(
                    persist.observe_board_mcap,
                    item["address"],
                    fresh_mcap,
                    chain=item["chain"],
                    window_seconds=peak_hours * 3600,
                    at=int(result.get("freshAt") or stamp),
                )

    def reject(reason: str) -> None:
        rejection_reasons[reason] = rejection_reasons.get(reason, 0) + 1

    def row_for(item: dict[str, Any], board: str) -> dict[str, Any] | None:
        key = token_key(item["address"], item["chain"])
        stat = stat_by.get(key) or {}
        hp = hp_by.get(key) or {}
        # 貔貅不上榜：卡片上判过的、刚查出来的，以及卖出税 ≥ 50% 的都丢掉
        sell_tax = max(
            _number(hp.get("sellTax")), _number(item.get("sellTax"))
        )
        chain_key = str(item.get("chain") or "").lower()
        is_solana = chain_key in {"sol", "solana"}
        if (
            hp.get("honeypot") == "yes"
            or item.get("honeypot") == "yes"
            or sell_tax >= 50
        ):
            reject(f"{board}:honeypot_or_tax")
            return None
        stamp = int(time.time())
        launch_at = int(stat.get("launchAt") or item.get("launchAt") or 0)
        if board in {"peak", "live", "gold"} and (
            launch_at <= 0
            or launch_at < stamp - max_launch_age_hours * 3600
            or launch_at > stamp + 5 * 60
        ):
            reject(f"{board}:launch_time")
            return None
        live_liquidity = _number(stat.get("liquidity"))
        if is_solana:
            # Solana 的安全接口不给 honeypot，就用当前底池兜底；拿不到底池也不放行
            if live_liquidity < 500:
                reject(f"{board}:sol_liquidity")
                return None
        elif 0 < live_liquidity < 500:
            # 池子只有几十刀，基本是空池/貔貅，别让它占榜
            reject(f"{board}:evm_liquidity")
            return None
        base = _number(item["baseMcap"])
        live_mcap = _number(stat.get("mcap"))
        if board == "discuss" and not (
            discuss_min_mcap <= live_mcap <= discuss_max_mcap
        ):
            reject(f"{board}:mcap_range")
            return None
        if board == "live" and (
            live_mcap <= 0
            or (base > 0 and live_mcap < base)
        ):
            reject(f"{board}:live_below_base")
            return None
        observed = persist.board_mcap_peak(
            item["address"],
            chain=item["chain"],
            window_seconds=peak_hours * 3600,
            now=stamp,
        )
        quote_lifetime = _number(observed.get("lifetimeMcap"))
        quote_recent = _number(observed.get("recentMcap"))
        kline_mcap = _number((kline_by.get(key) or {}).get("mcap"))
        first_at = int(item["firstAt"] or 0)
        quote_lifetime_at = int(observed.get("lifetimeAt") or 0)
        quote_recent_at = int(observed.get("recentAt") or 0)
        kline_mcap_at = int((kline_by.get(key) or {}).get("at") or 0)
        # 峰值只能来自首次发现之后。持久化表可能保留更早的旧观察值，
        # 例如地址复现或旧版本数据，这里必须按 firstAt 再过滤一次。
        if first_at and quote_lifetime_at < first_at:
            quote_lifetime = 0.0
        if first_at and quote_recent_at < first_at:
            quote_recent = 0.0
        recorded_mcap = max(_number(item["peakMcap"]), quote_lifetime)
        observed_recent = max(_number(item["recentPeakMcap"]), quote_recent)
        # 首发基准本身就是发现后已经发生过的有效市值，峰值不能低于它。
        peak_mcap = max(
            base,
            recorded_mcap,
            observed_recent,
            live_mcap,
            kline_mcap,
        )
        previous_mcap = _number(item["previousPeakMcap"])
        window_start = stamp - peak_hours * 3600
        first_seen_recent = first_at >= window_start
        if first_at <= quote_lifetime_at < window_start:
            previous_mcap = max(previous_mcap, quote_lifetime)
        if 0 < kline_mcap_at < window_start:
            previous_mcap = max(previous_mcap, kline_mcap)
        if board == "peak" and (
            peak_mcap < peak_min_mcap
            or (not first_seen_recent and peak_mcap <= previous_mcap)
        ):
            reject(f"{board}:threshold")
            return None
        if board == "gold" and peak_mcap < gold_min_peak_mcap:
            reject(f"{board}:threshold")
            return None
        if (
            board == "live"
            and base <= 0
            and max(live_mcap, peak_mcap) < peak_min_mcap
        ):
            reject(f"{board}:threshold")
            return None
        peak_x = (peak_mcap / base) if base else 0.0
        live_x = (live_mcap / base) if base and live_mcap else 0.0
        if (
            base > 0
            and board in {"peak", "live"}
            and peak_x < board_min_peak_x
        ):
            reject(f"{board}:multiple")
            return None
        if kline_mcap and kline_mcap >= max(recorded_mcap, live_mcap):
            peak_source = "kline"
        elif live_mcap >= recorded_mcap and live_mcap:
            peak_source = "live"
        else:
            peak_source = "recorded"
        security_verified = bool(
            (is_solana and live_liquidity >= 500)
            or (not is_solana and hp.get("honeypot") == "no")
        )
        if not allow_unverified and not security_verified:
            reject(f"{board}:security")
            return None
        return {
            **{key: value for key, value in item.items() if key != "basePrice"},
            "board": board,
            "symbol": str(stat.get("symbol") or item["symbol"]),
            "name": str(stat.get("name") or item["name"]),
            "liveMcap": live_mcap,
            "livePrice": _number(stat.get("price")),
            "quoteMissing": live_mcap <= 0,
            "liveSource": str(stat.get("source") or ""),
            "launchAt": launch_at,
            "launchSource": str(
                stat.get("launchSource") or item.get("launchSource") or ""
            ),
            "peakMcap": round(peak_mcap, 2),
            "peakX": round(peak_x, 2),
            "liveX": round(live_x, 2),
            "peakSource": peak_source,
            "honeypot": str(hp.get("honeypot") or ""),
            "securityVerified": security_verified,
            "sellTax": sell_tax,
        }

    # 先扫描近 12 小时提到过的全部去重 CA（行情加安全）；K 线按批只给
    # 通过低门槛检查的候选增量补峰，随后再按各榜规则筛选前 15。
    publish_scan_progress(0)
    for offset in range(0, len(all_candidates), _BOARD_SCAN_BATCH_SIZE):
        batch = all_candidates[offset : offset + _BOARD_SCAN_BATCH_SIZE]
        if allow_remote:
            cooling = getattr(index, "cooling", None)
            cooldown = int(cooling()) if callable(cooling) else 0
            budget_hit = bool(
                gmgn_budget_denied
                or time.monotonic() >= gmgn_deadline
            )
            if cooldown > 0 or (offset > 0 and budget_hit):
                delay = (
                    float(cooldown + 1)
                    if cooldown > 0
                    else _BOARD_GMGN_RESUME_WAIT
                )
                publish_scan_progress(
                    len(inspected),
                    wait_seconds=max(1, int(delay + 0.999)),
                    wait_until=time.time() + delay,
                )
                logger.info(
                    "排行榜全量扫描等待 {:.1f} 秒后继续：已查 {}/{}",
                    delay,
                    len(inspected),
                    len(all_candidates),
                )
                await asyncio.sleep(delay)
            # 每个候选批次都有独立的短预算；达到上限只等待，不把剩余批次判失败。
            gmgn_budget_left = _BOARD_GMGN_BUDGET
            gmgn_deadline = time.monotonic() + _BOARD_GMGN_TIME_BUDGET
            gmgn_budget_denied = False
            gmgn_budget_reason = ""
        await inspect(batch)
        if allow_remote:
            await inspect_klines(batch)
        publish_scan_progress(len(inspected))
    touch_cache = getattr(persist, "board_candidate_cache_touch", None)
    if callable(touch_cache):
        for hours in candidate_sets:
            await asyncio.to_thread(
                touch_cache,
                leaderboard_signature(settings),
                hours=hours,
            )

    selected: dict[str, list[dict[str, Any]]] = {
        board: [] for board in boards
    }
    for board, candidates in boards.items():
        for item in candidates:
            row = row_for(item, board)
            if row is not None:
                selected[board].append(row)

    def final_rows(board: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if board == "peak":
            rows.sort(
                key=lambda row: (
                    bool(row.get("securityVerified")),
                    (row["peakMcap"] / row["baseMcap"]) if row["baseMcap"] else 0,
                    row["mentions"],
                    row["groups"],
                    -row["firstAt"],
                ),
                reverse=True,
            )
        elif board == "live":
            rows.sort(
                key=lambda row: (
                    bool(row.get("securityVerified")),
                    (row["liveMcap"] / row["baseMcap"]) if row["baseMcap"] else 0,
                    (row["peakMcap"] / row["baseMcap"]) if row["baseMcap"] else 0,
                    row["mentions"],
                    row["groups"],
                    -row["firstAt"],
                ),
                reverse=True,
            )
        elif board == "gold":
            rows.sort(
                key=lambda row: (
                    bool(row.get("securityVerified")),
                    row["peakMcap"],
                    row["mentions"],
                    row["groups"],
                    -row["firstAt"],
                ),
                reverse=True,
            )
        elif board == "discuss":
            rows.sort(
                key=lambda row: (
                    row["uniqueSenders"],
                    row["mentions"],
                    row["groups"],
                ),
                reverse=True,
            )
        else:
            rows.sort(
                key=lambda row: (
                    bool(row.get("securityVerified")),
                    row["mentions"],
                    row["groups"],
                    (row["peakMcap"] / row["baseMcap"]) if row["baseMcap"] else 0,
                    -row["firstAt"],
                ),
                reverse=True,
            )
        return rows[: limits[board]]

    peak_rows = final_rows("peak", selected["peak"])
    live_rows = final_rows("live", selected["live"])
    gold_rows = final_rows("gold", selected["gold"])
    discuss_rows = final_rows("discuss", selected["discuss"])

    # 小市值榜严格从其他四个榜最终展示的 15 条里取，不暴露候选缓冲区。
    small_by_key: dict[str, dict[str, Any]] = {}
    priority = {"live": 0, "peak": 1, "gold": 2, "discuss": 3}
    for row in peak_rows + live_rows + gold_rows + discuss_rows:
        key = token_key(row["address"], row["chain"])
        previous = small_by_key.get(key)
        if previous is None or priority[row["board"]] < priority[previous["board"]]:
            small_by_key[key] = row
    stamp = int(time.time())
    min_launch_at = stamp - max_launch_age_hours * 3600
    small_rows = [
        row
        for row in small_by_key.values()
        if small_min_mcap <= _number(row["liveMcap"]) <= small_max_mcap
        and min_launch_at <= int(row.get("launchAt") or 0) <= stamp + 5 * 60
    ]
    small_rows.sort(
        key=lambda row: (
            row["liveMcap"],
            row["liveX"],
            row["mentions"],
            -row["firstAt"],
        ),
        reverse=True,
    )
    small_rows = [
        {**row, "board": "mcap"} for row in small_rows[:small_deep]
    ]
    finalize_report()
    return peak_rows + live_rows + gold_rows + discuss_rows + small_rows


async def repair_leaderboard_data(
    index: TokenIndex,
    persist: CardStore,
    repair_plan: dict[str, Any],
    *,
    progress: dict[str, Any] | None = None,
    pause_when: Callable[[], bool] | None = None,
) -> None:
    """后台轮转补全榜单缺失，不触碰已经展示的榜单缓存。

    每轮最多使用和榜单构建相同长度的 GMGN 时间预算。达到本轮上限或上游
    进入冷却后，先等待冷却，再从队尾继续；失败项会轮转到队尾，避免总是
    重复查询最前面的同几个合约。行情、安全和首发基准分别调用正式缓存路径，
    下一轮榜单构建直接复用，不会一边补一边改当前展示。
    """
    state = progress if progress is not None else {}

    def dedupe(category: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        for target in repair_plan.get(category) or []:
            snapshot = target.get("snapshot") if isinstance(target, dict) else None
            source = snapshot if isinstance(snapshot, dict) else target
            if not isinstance(source, dict):
                continue
            key = token_key(
                str(source.get("address") or ""),
                str(source.get("chain") or ""),
            )
            if not key or key in seen:
                continue
            seen.add(key)
            out.append(target)
        return out

    queues = {
        "market": dedupe("market"),
        "security": dedupe("security"),
        "base": dedupe("base"),
        "kline": dedupe("kline"),
    }
    unsupported_reader = getattr(persist, "unsupported_chains", None)
    if callable(unsupported_reader):
        try:
            known_unsupported = await asyncio.to_thread(unsupported_reader)
        except Exception:  # noqa: BLE001 - 负缓存损坏时仍可正常补全
            known_unsupported = set()
        if known_unsupported:
            for name, items in queues.items():
                queues[name] = [
                    target
                    for target in items
                    if chain_key(
                        str(
                            (
                                target.get("snapshot")
                                if name in {"base", "kline"}
                                else target
                            ).get("chain")
                            or ""
                        )
                    )
                    not in known_unsupported
                ]
    initial = {name: len(items) for name, items in queues.items()}
    completed = {name: 0 for name in queues}
    attempts = {name: 0 for name in queues}
    failed_attempts: dict[str, dict[str, int]] = {
        name: {} for name in queues
    }
    abandoned = {name: 0 for name in queues}
    abandoned_reasons: dict[str, int] = {}
    failure_detail_counts: dict[tuple[str, str, str], int] = {}
    failure_examples: list[dict[str, Any]] = []
    cycles = 0
    limit_hits = 0
    started_at = int(time.time())

    def publish(
        phase: str,
        *,
        wait_seconds: int = 0,
        cycle: int | None = None,
        target_started_at: int = 0,
    ) -> None:
        stamp = int(time.time())
        if cycle is not None:
            state["cycle"] = cycle
        state.update(
            {
                "active": True,
                "complete": False,
                "phase": phase,
                "waitSeconds": max(0, int(wait_seconds)),
                "initial": dict(initial),
                "remaining": {
                    name: len(items) for name, items in queues.items()
                },
                "completed": dict(completed),
                "attempts": dict(attempts),
                "failedAttempts": {
                    name: sum(values.values())
                    for name, values in failed_attempts.items()
                },
                "abandoned": dict(abandoned),
                "abandonedReasons": dict(abandoned_reasons),
                "failureDetails": [
                    {
                        "category": category,
                        "reason": reason,
                        "detail": detail,
                        "count": count,
                    }
                    for (category, reason, detail), count in sorted(
                        failure_detail_counts.items(),
                        key=lambda item: (-item[1], item[0]),
                    )
                ],
                "failureExamples": list(failure_examples[-5:]),
                "limitHits": limit_hits,
                "startedAt": started_at,
                "waitUntil": stamp + max(0, int(wait_seconds))
                if wait_seconds
                else 0,
                "currentTargetStartedAt": target_started_at,
                "updatedAt": stamp,
            }
        )

    publish("waiting")
    if not any(queues.values()):
        state.update(
            {
                "active": False,
                "complete": True,
                "phase": "done",
                "waitSeconds": 0,
                "waitUntil": 0,
                "currentTargetStartedAt": 0,
                "updatedAt": int(time.time()),
                "finishedAt": int(time.time()),
            }
        )
        return

    logger.info(
        "排行榜后台补全开始：行情 {}、安全 {}、首发基准 {}、峰值 K 线 {}",
        initial["market"],
        initial["security"],
        initial["base"],
        initial["kline"],
    )
    idle_streak = 0

    def target_key(category: str, target: dict[str, Any]) -> str:
        source = (
            target.get("snapshot")
            if category in {"base", "kline"}
            else target
        )
        source = source if isinstance(source, dict) else {}
        return token_key(
            str(source.get("address") or ""),
            str(source.get("chain") or ""),
        )

    async def repair_one(
        category: str, target: dict[str, Any]
    ) -> tuple[bool, str, str]:
        attempts[category] += 1
        if category == "market":
            error = ""
            try:
                cancellable: dict[str, Any] = {}
                if isinstance(index, TokenIndex):
                    cancellable["cancel_on_abandon"] = True
                    try:
                        parameters = inspect.signature(
                            index.quick_stats
                        ).parameters
                    except (TypeError, ValueError):
                        parameters = {}
                    if "include_diagnostic" in parameters:
                        cancellable["include_diagnostic"] = True
                stats = await index.quick_stats(
                    str(target.get("address") or ""),
                    str(target.get("chain") or ""),
                    fresh=True,
                    force=True,
                    **cancellable,
                )
            except Exception as exc:  # noqa: BLE001 - 记录失败后释放目标
                error = f"exception:{type(exc).__name__}"
                stats = {}
            if _number((stats or {}).get("mcap")) > 0:
                return True, "", ""
            detail = str((stats or {}).get("error") or error or "no_market_cap")
            writer = getattr(persist, "mark_query_rejection", None)
            if callable(writer):
                if "invalid_address_or_chain" in detail:
                    await asyncio.to_thread(
                        writer,
                        str(target.get("address") or ""),
                        str(target.get("chain") or ""),
                        reason="invalid_address_or_chain",
                        detail=detail,
                        ttl=QUERY_REJECTION_INVALID_TTL,
                    )
                elif (
                    "gmgn_token_info_missing" in detail
                    and "dexscreener_no_pair" in detail
                ):
                    await asyncio.to_thread(
                        writer,
                        str(target.get("address") or ""),
                        str(target.get("chain") or ""),
                        reason="wallet_or_non_token_no_pair",
                        detail=detail,
                        ttl=QUERY_REJECTION_NO_PAIR_TTL,
                    )
            return (
                False,
                "gmgn_cooldown" if index.cooling() else "market_unavailable",
                detail,
            )
        if category == "security":
            try:
                cancellable = (
                    {"cancel_on_abandon": True}
                    if isinstance(index, TokenIndex)
                    else {}
                )
                verdict = await index.security_verdict(
                    str(target.get("address") or ""),
                    str(target.get("chain") or ""),
                    refresh_unknown=True,
                    **cancellable,
                )
            except Exception:  # noqa: BLE001 - 失败项留到下一轮继续
                verdict = {}
            # checkedAt 只表示“查过一次”，不表示查出了结论。unknown 也是
            # 带 checkedAt 的结果，不能据此把目标标成补全成功。
            known = str((verdict or {}).get("honeypot") or "") in {
                "yes",
                "no",
            } or str((verdict or {}).get("status") or "") in {
                "safe",
                "danger",
            }
            if known:
                return True, "", ""
            return (
                False,
                "gmgn_cooldown" if index.cooling() else "security_unknown",
                "provider_returned_unknown",
            )
        snapshot = target.get("snapshot") or {}
        if category == "kline":
            if not callable(getattr(index, "kline_mcap_peak", None)):
                return False, "kline_unavailable", "provider_unavailable"
            try:
                result = await _scan_kline_peak_incremental(
                    index,
                    persist,
                    address=str(snapshot.get("address") or ""),
                    chain=str(snapshot.get("chain") or ""),
                    first_at=int(snapshot.get("firstAt") or 0),
                    until=int(time.time()),
                )
            except Exception as exc:  # noqa: BLE001 - 网络失败留待下一轮
                return False, "kline_unavailable", f"exception:{type(exc).__name__}"
            peak_mcap = _number((result or {}).get("mcap"))
            if peak_mcap <= 0:
                return False, "kline_unavailable", "no_peak_mcap"
            writer = getattr(persist, "observe_board_mcap", None)
            if callable(writer):
                await asyncio.to_thread(
                    writer,
                    str(snapshot.get("address") or ""),
                    peak_mcap,
                    chain=str(snapshot.get("chain") or ""),
                    window_seconds=int(snapshot.get("windowSeconds") or 3600),
                    at=int((result or {}).get("at") or time.time()),
                )
                fresh_mcap = _number((result or {}).get("freshMcap"))
                if fresh_mcap > 0:
                    await asyncio.to_thread(
                        writer,
                        str(snapshot.get("address") or ""),
                        fresh_mcap,
                        chain=str(snapshot.get("chain") or ""),
                        window_seconds=int(
                            snapshot.get("windowSeconds") or 3600
                        ),
                        at=int(
                            (result or {}).get("freshAt") or time.time()
                        ),
                    )
            return True, "", ""
        token = target.get("token") or {}
        try:
            base = await resolve_contract_base(
                index,
                persist,
                token,
                snapshot,
                force_retry=True,
                allow_remote=True,
                allow_gmgn=True,
            )
        except Exception:  # noqa: BLE001 - 失败项留到下一轮继续
            base = {}
        if _number((base or {}).get("baseMcap")) > 0:
            return True, "", ""
        detail = str(
            (base or {}).get("retryError")
            or (snapshot or {}).get("retryError")
            or "dquery/gmgn_no_candle"
        )
        if _unsupported_chain_error(detail):
            reason = "unsupported_chain"
        else:
            reason = "gmgn_cooldown" if index.cooling() else "base_unavailable"
        return (
            False,
            reason,
            detail,
        )

    def transient_failure(reason: str, detail: str) -> bool:
        text = f"{reason} {detail}".lower()
        return any(
            marker in text
            for marker in (
                "gmgn_cooldown",
                "timeout",
                "time_budget",
                "time budget",
                "rate_limit",
                "rate limit",
                "temporar",
                "network",
                " 429",
            )
        )

    async def repair_with_priority_check(
        category: str, target: dict[str, Any]
    ) -> tuple[bool, str, str, bool]:
        """高优先级卡片出现时取消当前请求，并告诉调用方放回队首。"""
        task = asyncio.create_task(repair_one(category, target))
        try:
            while True:
                done, _ = await asyncio.wait(
                    {task}, timeout=_BOARD_PRIORITY_POLL_SECONDS
                )
                if done:
                    repaired, reason, detail = task.result()
                    return (
                        bool(repaired),
                        str(reason or ""),
                        str(detail or ""),
                        False,
                    )
                if pause_when is not None and pause_when():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    return False, "", "", True
        except asyncio.CancelledError:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise

    try:
        while any(queues.values()):
            pause_seen = False
            while pause_when is not None and pause_when():
                pause_seen = True
                publish("card_priority", wait_seconds=1)
                await asyncio.sleep(0.5)
            if pause_seen:
                await asyncio.sleep(_BOARD_PRIORITY_QUIET_SECONDS)
            cooldown = max(0, int(index.cooling()))
            if cooldown:
                publish("cooling", wait_seconds=cooldown + 1)
                await asyncio.sleep(cooldown + 1)
                continue

            cycles += 1
            cycle_started = time.monotonic()
            cycle_deadline = cycle_started + max(
                1.0, float(_BOARD_GMGN_TIME_BUDGET)
            )
            made_progress = 0
            cycle_limited = False
            priority_interrupted = False
            attempted_this_cycle: set[tuple[str, str]] = set()

            while any(queues.values()) and time.monotonic() < cycle_deadline:
                if index.cooling():
                    cycle_limited = True
                    break
                categories = ["market", "security", "kline", "base"]
                offset = cycles % len(categories)
                categories = categories[offset:] + categories[:offset]
                for category in categories:
                    if not queues[category]:
                        continue
                    if pause_when is not None and pause_when():
                        cycle_limited = True
                        break
                    if time.monotonic() >= cycle_deadline:
                        break
                    target = None
                    target_key_value = ""
                    for position, candidate in enumerate(queues[category]):
                        key = target_key(category, candidate)
                        if (category, key) not in attempted_this_cycle:
                            target = candidate
                            target_key_value = key
                            del queues[category][position]
                            break
                    if target is None:
                        continue
                    attempted_this_cycle.add((category, target_key_value))
                    publish(
                        category,
                        cycle=cycles,
                        target_started_at=int(time.time()),
                    )
                    repaired, reason, detail, interrupted = (
                        await repair_with_priority_check(
                            category, target
                        )
                    )
                    if interrupted:
                        queues[category].insert(0, target)
                        attempted_this_cycle.discard((category, target_key_value))
                        cycle_limited = True
                        priority_interrupted = True
                        break
                    if repaired:
                        failed_attempts[category].pop(
                            target_key_value, None
                        )
                        completed[category] += 1
                        made_progress += 1
                    else:
                        key = target_key_value
                        if reason == "gmgn_cooldown":
                            # 冷却等待本身不是目标失败，不计入重试次数。
                            queues[category].append(target)
                            cycle_limited = True
                            publish(category, cycle=cycles)
                            continue
                        failure_count = failed_attempts[category].get(key, 0) + 1
                        failed_attempts[category][key] = failure_count
                        transient = transient_failure(reason, detail)
                        retry_limit = (
                            _BOARD_REPAIR_TRANSIENT_ATTEMPTS
                            if transient
                            else _BOARD_REPAIR_ATTEMPTS_PER_TARGET
                        )
                        if failure_count >= retry_limit:
                            source = (
                                target.get("snapshot")
                                if category == "base"
                                else target
                            ) or {}
                            recovered = False
                            if category == "base" and persist is not None:
                                snapshot_reader = getattr(
                                    persist, "contract_snapshot", None
                                )
                                if callable(snapshot_reader):
                                    try:
                                        fallback = await asyncio.to_thread(
                                            snapshot_reader,
                                            str(source.get("address") or ""),
                                            chain=str(source.get("chain") or ""),
                                        )
                                    except Exception:  # noqa: BLE001 - 本地兜底失败继续标记无数据
                                        fallback = {}
                                    first_at = int(source.get("firstAt") or 0)
                                    fallback_mcap = _number(
                                        (fallback or {}).get("baseMcap")
                                    )
                                    fallback_at = int(
                                        (fallback or {}).get("baseAt") or first_at
                                    )
                                    if (
                                        first_at > 0
                                        and fallback_mcap > 0
                                        and fallback_at >= first_at
                                    ):
                                        writer = getattr(
                                            persist, "observe_contract_base", None
                                        )
                                        if callable(writer):
                                            await asyncio.to_thread(
                                                writer,
                                                str(source.get("address") or ""),
                                                chain=str(source.get("chain") or ""),
                                                first_at=first_at,
                                                base_at=fallback_at,
                                                base_mcap=fallback_mcap,
                                                source="first-known",
                                                quote_at=int(
                                                    (fallback or {}).get(
                                                        "baseQuoteAt"
                                                    )
                                                    or fallback_at
                                                ),
                                            )
                                        recovered = True
                            if recovered:
                                failed_attempts[category].pop(key, None)
                                completed[category] += 1
                                made_progress += 1
                            else:
                                abandoned[category] += 1
                                abandoned_reasons[reason] = (
                                    abandoned_reasons.get(reason, 0) + 1
                                )
                                detail_key = (
                                    category,
                                    reason,
                                    detail or "unknown",
                                )
                                failure_detail_counts[detail_key] = (
                                    failure_detail_counts.get(detail_key, 0) + 1
                                )
                                failure_examples.append(
                                    {
                                        "category": category,
                                        "address": str(source.get("address") or "")[:12],
                                        "fullAddress": str(
                                            source.get("address") or ""
                                        ),
                                        "chain": str(source.get("chain") or ""),
                                        "reason": reason,
                                        "detail": detail,
                                        "attempts": failure_count,
                                    }
                                )
                                logger.info(
                                    "排行榜补全放弃 {} {} {}: {} · {}（{} 次）",
                                    category,
                                    str(source.get("address") or "")[:12],
                                    str(source.get("chain") or ""),
                                    reason,
                                    detail or "unknown",
                                    failure_count,
                                )
                        else:
                            queues[category].append(target)
                            if transient:
                                cycle_limited = True
                    publish(category, cycle=cycles)
                if priority_interrupted:
                    break
                if cycle_limited:
                    break
                if not any(
                    (name, target_key(name, target))
                    not in attempted_this_cycle
                    for name, items in queues.items()
                    for target in items
                ):
                    break

            publish("working", cycle=cycles)
            logger.info(
                "排行榜后台补全第 {} 轮：剩余 行情 {}、安全 {}、首发基准 {}、峰值 K 线 {}；"
                "已尝试 {} 次，完成 {} 条",
                cycles,
                len(queues["market"]),
                len(queues["security"]),
                len(queues["base"]),
                len(queues["kline"]),
                sum(attempts.values()),
                sum(completed.values()),
            )
            if not any(queues.values()):
                break

            if priority_interrupted:
                await asyncio.sleep(_BOARD_PRIORITY_QUIET_SECONDS)
                continue
            if pause_when is not None and pause_when():
                continue
            cooldown = max(0, int(index.cooling()))
            exhausted_cycle = time.monotonic() >= cycle_deadline
            if cooldown:
                publish("cooling", wait_seconds=cooldown + 1, cycle=cycles)
                await asyncio.sleep(cooldown + 1)
                continue

            if cycle_limited or exhausted_cycle:
                limit_hits += 1
                idle_streak = 0 if made_progress else idle_streak + 1
                pause = _BOARD_REPAIR_PAUSE_SECONDS
            elif made_progress:
                idle_streak = 0
                pause = 1
            else:
                idle_streak += 1
                pause = min(
                    _BOARD_REPAIR_IDLE_MAX_SECONDS,
                    _BOARD_REPAIR_IDLE_MIN_SECONDS * (2 ** min(idle_streak - 1, 2)),
                )
            publish("cooldown", wait_seconds=pause, cycle=cycles)
            await asyncio.sleep(pause)

        state.update(
            {
                "active": False,
                "complete": True,
                "phase": "done",
                "remaining": {name: 0 for name in queues},
                "waitSeconds": 0,
                "waitUntil": 0,
                "currentTargetStartedAt": 0,
                "cycle": cycles,
                "finishedAt": int(time.time()),
                "updatedAt": int(time.time()),
            }
        )
        logger.info(
            "排行榜后台补全完成：行情 {}、安全 {}、首发基准 {}、峰值 K 线 {}，"
            "放弃 {} 条，共 {} 轮",
            completed["market"],
            completed["security"],
            completed["base"],
            completed["kline"],
            sum(abandoned.values()),
            cycles,
        )
    except asyncio.CancelledError:
        state.update(
            {
                "active": False,
                "complete": False,
                "phase": "cancelled",
                "waitSeconds": 0,
                "waitUntil": 0,
                "currentTargetStartedAt": 0,
                "updatedAt": int(time.time()),
            }
        )
        raise


def create_app() -> FastAPI:
    # data/ 里是聊天明文和各种密钥，先收紧权限，再取访问令牌
    harden_data_dir()
    api_access_token = api_token()
    store = SettingsStore(data_dir() / "settings.json")
    persist = CardStore(data_dir() / "feed.db")
    hub = Hub(persist=persist, settings_provider=store.get)
    translator = SystemTranslator(data_dir() / "translation")
    token_index = TokenIndex(
        lambda: str(store.get().get("gmgn_api_key") or ""),
        data_dir() / "calls.json",
        lambda: blocked_ca_set(store),
        data_dir() / "board_security.json",
        data_dir() / "surge.json",
        chain_reader=persist.ca_chain,
        chain_writer=lambda address, chain, source: persist.remember_ca_chain(
            address,
            chain,
            source=source,
        ),
    )
    direct = DirectSource(data_dir() / "direct.json")
    root = project_root()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.store = store
        app.state.hub = hub
        app.state.persist = persist
        app.state.tokens = token_index
        app.state.translator = translator
        feed_http.set_proxy(str(store.get().get("proxy_url") or ""))
        persist.prune()
        await asyncio.to_thread(
            prune_cache,
            data_dir() / "stickers",
            _STICKER_CACHE_MAX,
            max_age_seconds=_STICKER_CACHE_TTL,
        )
        await asyncio.to_thread(prune_cache, data_dir() / "avatars", _AVATAR_CACHE_MAX)
        stop = asyncio.Event()
        tasks: list[asyncio.Task[None]] = []
        tasks.append(asyncio.create_task(maintenance_loop(persist, token_index, stop)))
        tasks.append(
            asyncio.create_task(contract_base_retry_loop(token_index, persist, stop))
        )
        if os.environ.get("WECHAT_FEED_DISABLE_UPSTREAM") != "1":
            tasks.append(
                asyncio.create_task(
                    backfill_history(store, hub, stop, direct, token_index)
                )
            )
            tasks.append(asyncio.create_task(supervise(store, hub, stop, token_index, direct)))
            tasks.append(asyncio.create_task(telegram_loop(store, hub, token_index, stop)))
            tasks.append(
                asyncio.create_task(
                    surge_poll_loop(
                        hub,
                        token_index,
                        stop,
                        lambda: store.get(),
                    )
                )
            )
        yield
        stop.set()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if board_refresh_task and not board_refresh_task.done():
            board_refresh_task.cancel()
            await asyncio.gather(board_refresh_task, return_exceptions=True)
        await token_index.close_enrichment_tasks()
        await hub.close_async()
        # 退出前把攒着的东西落盘：卡片缓存和"合约首发"记录都是攒批写的。
        persist.flush()
        token_index.calls.flush()
        token_index.surge.flush()
        token_index.flush()
        await feed_http.aclose()

    async def maintenance_loop(
        persist: CardStore, token_index: TokenIndex, stop: asyncio.Event
    ) -> None:
        """周期清理过期消息和超预算的图片缓存；不打断服务运行。"""
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=_MAINTENANCE_SECONDS)
                return
            except TimeoutError:
                pass
            try:
                # VACUUM 会锁住整库，不能放在每小时维护里做；SQLite 会复用空闲页，
                # 日常保持增量清理即可，需要重写库时再手动执行。
                deleted = await asyncio.to_thread(persist.prune)
                if deleted:
                    logger.info("按分层保留期清理了 {} 条消息", deleted)
                await asyncio.to_thread(
                    prune_cache,
                    data_dir() / "stickers",
                    _STICKER_CACHE_MAX,
                    max_age_seconds=_STICKER_CACHE_TTL,
                )
                await asyncio.to_thread(
                    prune_cache, data_dir() / "avatars", _AVATAR_CACHE_MAX
                )
                token_index.prune()
                await asyncio.to_thread(token_index.calls.prune)
                await asyncio.to_thread(token_index.surge.prune)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - 维护失败不该拖垮消息流
                logger.info("维护任务失败: {}", type(exc).__name__)

    app = FastAPI(title="群脉", lifespan=lifespan)
    # 没有任何跨源放行了：页面是同源，浏览器扩展那套已经删掉。
    # 别的网页即使打得进来也读不到内容（不带 CORS 头）。

    @app.middleware("http")
    async def require_token(request: Request, call_next):
        """接口要带访问令牌。

        loopback 是整台机器共享的，同机其它用户账号也连得上来 ——
        令牌只存在 data/api_token（0600）里，他们读不到，也拿不到。
        你用 `./group-pulse.sh open` 打开一次带 ?t= 的链接，之后靠 cookie 走。
        """
        typed = str(request.query_params.get("t") or "")
        login = bool(typed) and secrets.compare_digest(typed, api_access_token)
        if request.url.path.startswith("/api/") and not request_has_token(
            request, api_access_token
        ):
            return JSONResponse(
                {
                    "detail": (
                        "没有访问令牌。在终端跑一次 ./group-pulse.sh open 打开带令牌的链接，"
                        "或者在地址后面加上 ?t=<data/api_token 里的那串>"
                    )
                },
                status_code=401,
            )
        response = await call_next(request)
        if login and request.cookies.get(_TOKEN_COOKIE) != api_access_token:
            response.headers.append("set-cookie", token_cookie_header(api_access_token))
        return response

    app.state.store = store
    app.state.hub = hub
    app.state.persist = persist

    def _token_needs_gmgn(card: dict[str, Any]) -> bool:
        # 手上有 GMGN 数据、而且是带底池字段那一版，才算齐活；
        # DexScreener 那版没有税率/貔貅，unresolved 是当时查不到，都值得再试一次。
        return needs_token_refresh(card)

    def _surge_needs_origin(card: dict[str, Any]) -> bool:
        """旧异动卡没有摘要首发行时，刷新页面后补一次。"""
        surge = card.get("surge")
        return bool(
            card.get("synthetic") == "surge"
            and isinstance(surge, dict)
            and not int(surge.get("firstAt") or 0)
        )

    def _fill_contexts(
        cards: list[dict[str, Any]], settings: dict[str, Any]
    ) -> None:
        mention_cache: dict[tuple[str, str], dict[str, Any] | None] = {}
        translations = persist.translations_for([str(card.get("id") or "") for card in cards])
        for card in cards:
            # 「在 N 个群提到 M 次」要查一次库（走表达式索引）；上下文不在这里补。
            persist.fill_mentions(card, settings=settings, cache=mention_cache)
            first = (card.get("mentions") or {}).get("first")
            if first:
                shown_first = apply_display(dict(first), settings)
                first["displayName"] = shown_first["displayName"]
                first["displayGroup"] = shown_first["displayGroup"]
            # 「前后 3 句」在用户展开时由 /api/context 按需查；这里不再逐张扫邻居。
            cached = translations.get(str(card.get("id") or ""))
            if cached is None:
                continue
            source_hash, payload = cached
            if source_hash == translation_source_hash(
                str(card.get("text") or ""),
                str(card.get("quoteText") or ""),
            ):
                card["translation"] = payload

    def card_visible(
        card: dict[str, Any],
        settings: dict[str, Any],
        *,
        ca_only: bool = False,
    ) -> bool:
        """卡片是否仍在当前来源、屏蔽和成员监听范围内。"""
        if not isinstance(card, dict) or not card:
            return False
        conversation_id = str(card.get("conversationId") or "")
        blocked_groups = {
            str(item) for item in (settings.get("blocked_groups") or []) if item
        }
        if conversation_id in blocked_groups:
            return False

        if card.get("synthetic") == "surge":
            surge = card.get("surge") if isinstance(card.get("surge"), dict) else {}
            from_conv = str(surge.get("fromConv") or conversation_id)
            from_user = str(surge.get("fromUser") or "")
            if from_conv in blocked_groups:
                return False
            if from_user and from_user in {
                str(item) for item in (settings.get("blocked_users") or []) if item
            }:
                return False
            listeners = group_senders_by_id(settings).get(from_conv)
            return not (from_user and listeners is not None and from_user not in listeners)

        sender = str(card.get("senderUsername") or "")
        if sender and sender in {
            str(item) for item in (settings.get("blocked_users") or []) if item
        }:
            return False
        listeners = group_senders_by_id(settings).get(conversation_id)
        if sender and listeners is not None and sender not in listeners:
            return False

        if card.get("manualInsert") or conversation_id.startswith("tg:"):
            return True
        allowed = display_group_ids(settings, ca_only=ca_only)
        return not allowed or conversation_id in set(allowed)

    def schedule_missing(cards: list[dict[str, Any]], *, limit: int = 12) -> None:
        pending = 0
        for card in cards:
            if pending >= limit:
                break
            if (
                _token_needs_gmgn(card)
                or needs_peak_refresh(card)
                or _surge_needs_origin(card)
            ):
                token_index.schedule_enrichment(
                    enrich_missing(card),
                    priority="backfill",
                    key=f"card:{card['id']}",
                )
                pending += 1

    # 正在补数据的卡片 id。反复刷新页面时同一个地址只打一次接口，别把配额烧掉。
    enriching: set[str] = set()
    card_enrichments = 0

    async def enrich_missing(card: dict[str, Any]) -> None:
        nonlocal card_enrichments
        need_tokens = _token_needs_gmgn(card)
        need_peak = needs_peak_refresh(card)
        need_security = needs_security_refresh(card)
        need_origin = _surge_needs_origin(card)
        if not need_tokens and not need_peak and not need_security and not need_origin:
            return
        card_id = str(card["id"])
        if card_id in enriching:
            return
        enriching.add(card_id)
        card_enrichments += 1

        async def patch_security(
            tokens: list[dict[str, Any]],
        ) -> list[dict[str, Any]]:
            if not any(
                int(_number(item.get("securityCheckedAt"))) <= 0
                for item in tokens
                if isinstance(item, dict)
                and item.get("kind") != "wallet"
                and item.get("address")
                and item.get("chain")
                and str(item.get("source") or "").startswith("gmgn")
            ):
                return tokens
            out = list(tokens)
            changed = False
            for position, item in enumerate(out):
                if (
                    not isinstance(item, dict)
                    or item.get("kind") == "wallet"
                    or not item.get("address")
                    or not item.get("chain")
                    or not str(item.get("source") or "").startswith("gmgn")
                    or int(_number(item.get("securityCheckedAt"))) > 0
                ):
                    continue
                async with token_index.prioritized():
                    verdict = await token_index.security_verdict(
                        str(item["address"]),
                        str(item["chain"]),
                    )
                if not isinstance(verdict, dict) or not verdict:
                    continue
                tax = _number(verdict.get("sellTax"))
                out[position] = {
                    **item,
                    "honeypot": str(verdict.get("honeypot") or ""),
                    "sellTax": format_tax(tax) if tax else "",
                    "securityStatus": str(
                        verdict.get("status")
                        or (
                            "safe"
                            if verdict.get("honeypot") == "no"
                            else "danger"
                            if verdict.get("honeypot") == "yes"
                            else "unknown"
                        )
                    ),
                    "securityCheckedAt": int(time.time()),
                }
                changed = True
            if changed:
                await hub.patch_async(card_id, {"tokenCards": out})
            return out

        try:
            addresses = card.get("addresses") or []
            head_address = str(addresses[0] if addresses else "")
            snapshot: dict[str, Any] = {}
            if head_address and (need_origin or need_tokens):
                snapshot = await asyncio.to_thread(
                    persist.contract_snapshot, head_address
                )

            def annotated(tokens: list[dict[str, Any]]) -> list[dict[str, Any]]:
                if not tokens:
                    return tokens
                return annotate_calls(
                    token_index,
                    card_id,
                    tokens,
                    head_address,
                    snapshot=snapshot,
                    card_at=int(card.get("createTime") or 0),
                )

            def push(tokens: list[dict[str, Any]]) -> None:
                """基础行情一到就先上屏，首发行和实时倍数不再等补峰。"""
                ready = annotated(tokens)
                if ready:
                    hub.patch(card_id, {"tokenCards": ready})

            cached_token = (
                snapshot.get("token")
                if isinstance(snapshot, dict)
                else None
            )
            existing_tokens = card.get("tokenCards") or []
            existing_has_data = any(
                isinstance(item, dict)
                and call_key(str(item.get("address") or ""))
                == call_key(head_address)
                and (
                    item.get("symbol")
                    or _number(item.get("marketCap")) > 0
                )
                for item in existing_tokens
            )
            if (
                need_tokens
                and isinstance(cached_token, dict)
                and cached_token
                and not existing_has_data
            ):
                seeded = dict(cached_token)
                if seeded.get("kind") != "wallet":
                    seeded["localCached"] = True
                await hub.patch_async(
                    card_id, {"tokenCards": annotated([seeded])}
                )

            if need_origin and snapshot:
                alert = dict(card.get("surge") or {})
                token_cards = card.get("tokenCards") or []
                head_token = (
                    dict(token_cards[0])
                    if token_cards and isinstance(token_cards[0], dict)
                    else {}
                )
                async with token_index.prioritized():
                    base = await resolve_contract_base(
                        token_index,
                        persist,
                        head_token,
                        snapshot,
                    )
                first_at = int(base.get("firstAt") or snapshot.get("firstAt") or 0)
                first_mcap = _number(base.get("baseMcap"))
                if first_at:
                    alert.update(
                        {
                            "firstAt": first_at,
                            "firstMcap": round(first_mcap, 2) if first_mcap > 0 else 0,
                            "baseStatus": str(base.get("status") or ""),
                        }
                    )
                    card["surge"] = alert
                    await hub.patch_async(card_id, {"surge": alert})
            tokens = list(card.get("tokenCards") or [])
            if need_security:
                tokens = await patch_security(tokens)
            if not need_tokens and not need_peak:
                return
            if need_tokens:
                async with token_index.prioritized(), token_index.gmgn_only():
                    tokens = await token_index.resolve_many(
                        list(card["cas"]), on_partial=push
                    )
                if need_security:
                    tokens = await patch_security(tokens)
            if tokens:
                if not snapshot:
                    snapshot = await asyncio.to_thread(
                        persist.contract_snapshot, head_address
                    )
                # 第二段：完整基础行情回来后，再次推送首发基准与实时倍数。
                # 这里必须先落一次卡片，后面的市值 K 线再慢也不能把它们扣住。
                tokens = annotated(tokens)
                await hub.patch_async(card_id, {"tokenCards": tokens})
                # 第三段：只修正峰值；补峰失败时保留上一段已经上屏的数据。
                async with token_index.prioritized():
                    tokens = await annotate_token_peaks(
                        token_index, persist, tokens
                    )
                await hub.patch_async(card_id, {"tokenCards": tokens})
        except Exception as exc:
            logger.info("代币信息或峰值补全失败: {}", type(exc).__name__)
            return
        finally:
            card_enrichments = max(0, card_enrichments - 1)
            enriching.discard(card_id)

    @app.get("/api/telegram/chats")
    async def telegram_chats() -> dict[str, Any]:
        """列出你所有的 Telegram 群和频道，给网页上的勾选面板用。"""
        from .telegram import is_connected, list_dialogs

        if not is_connected():
            raise HTTPException(
                status_code=503,
                detail="Telegram 还没连上。确认代理开着，并且日志里有「Telegram 已连上」。",
            )
        try:
            chats = await list_dialogs()
        except Exception as exc:  # noqa: BLE001 - 网络类异常一律报成人话
            raise HTTPException(status_code=502, detail=f"拉取失败：{type(exc).__name__}") from exc
        followed = {str(item) for item in (store.get().get("telegram_chats") or [])}
        for item in chats:
            item["followed"] = item["id"] in followed
        return {"ok": True, "chats": chats}

    @app.get("/api/telegram/chats/{chat_id}/members")
    async def telegram_members(
        chat_id: str,
        q: str = Query(default="", max_length=80),
        limit: int = Query(default=200, ge=20, le=500),
    ) -> dict[str, Any]:
        """按名称搜索 Telegram 成员；群成员不可见时用本机发言记录兜底。"""
        from .telegram import TelegramMembersError, is_connected, list_members

        raw_id = str(chat_id or "").strip()
        if not re.fullmatch(r"-?\d{1,20}", raw_id):
            raise HTTPException(status_code=400, detail="Telegram 群/频道 id 不合法")
        query = str(q or "").strip()
        conversation_id = f"tg:{raw_id}"
        known = await asyncio.to_thread(
            persist.telegram_senders,
            conversation_id,
            query=query,
            limit=limit,
        )
        live: list[dict[str, str]] = []
        warning = ""
        if is_connected():
            try:
                live = await list_members(raw_id, query=query, limit=limit)
            except TelegramMembersError as exc:
                warning = str(exc)
        else:
            warning = "Telegram 还没连上，只能搜到本机保留期内的群发言记录"

        merged = {item["id"]: item for item in known if item.get("id")}
        for item in live:
            ident = str(item.get("id") or "")
            if ident:
                merged[ident] = item
        members = list(merged.values())[:limit]
        return {
            "ok": True,
            "chatId": raw_id,
            "query": query,
            "members": members,
            "telegramCount": len(live),
            "historyCount": len(known),
            "warning": warning,
        }

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        return {
            "ok": True,
            "host": _LISTEN_HOST,
            "port": _LISTEN_PORT,
            "runtime": hub.status(),
            "source": "direct" if direct.active else "wda",
            "sourceDetail": direct.detail,
            "stored": persist.count(),
        }

    # 排行榜：榜单本身缓存 60 秒（刷新按钮会强制重算，前端另有 60 秒冷却），
    # 免得每次展开面板都打一遍 GMGN。
    board_cache: dict[str, Any] = {
        "at": 0.0,
        "rows": [],
        "signature": None,
        "complete": False,
        "diagnostics": {},
        "meta": leaderboard_meta(),
    }
    board_lock = asyncio.Lock()
    board_refresh_task: asyncio.Task[None] | None = None
    board_refresh_started_at = 0.0
    board_refresh_finished_at = 0.0
    board_refresh_error = ""
    board_refresh_progress: dict[str, Any] = {}
    board_last_refresh_diagnostics: dict[str, Any] = {}

    def cached(
        signature: str, *, ignore_age: bool = False
    ) -> dict[str, Any] | None:
        if not board_cache["at"]:
            return None
        invalidated = board_cache["signature"] != signature
        if (
            not invalidated
            and not ignore_age
            and time.time() - board_cache["at"] >= _BOARD_CACHE_SECONDS
        ):
            return None
        return {
            "rows": board_cache["rows"],
            "at": int(board_cache["at"]),
            "stale": bool(ignore_age),
            "complete": bool(board_cache["complete"]),
            "invalidated": invalidated,
            "degraded": bool(
                board_cache["diagnostics"].get("degraded")
            ),
            "diagnostics": board_cache["diagnostics"],
            "meta": board_cache["meta"],
        }

    def refresh_running() -> bool:
        return bool(board_refresh_task and not board_refresh_task.done())

    def with_refresh_state(payload: dict[str, Any]) -> dict[str, Any]:
        """给页面附带后台任务状态；旧同步接口也能安全复用这份载荷。"""
        response = dict(payload)
        response.pop("_signatureChanged", None)
        response["refreshing"] = refresh_running()
        response["refreshStartedAt"] = int(board_refresh_started_at or 0)
        response["refreshFinishedAt"] = int(board_refresh_finished_at or 0)
        response["refreshError"] = board_refresh_error
        response["repairProgress"] = dict(board_refresh_progress)
        if (
            not refresh_running()
            and not response.get("refreshIncomplete")
            and board_last_refresh_diagnostics
        ):
            response["stale"] = True
            response["diagnostics"] = dict(board_last_refresh_diagnostics)
            response["degraded"] = bool(
                board_last_refresh_diagnostics.get("degraded")
            )
        return response

    async def build_board_snapshot(
        *,
        settings: dict[str, Any],
        signature: str,
        refresh: bool,
        diagnostics: dict[str, Any] | None = None,
        repair_plan: dict[str, Any] | None = None,
        replace_on_incomplete: bool = False,
        fresh_override: bool | None = None,
        progress: dict[str, Any] | None = None,
        allow_remote: bool = True,
    ) -> dict[str, Any]:
        """在榜单锁内完成一次构建，并把结果写回内存缓存。"""
        build_diagnostics = diagnostics if diagnostics is not None else {}
        async with board_lock:
            if not refresh:
                hit = cached(signature)
                if hit is not None:
                    hit["limited"] = 0
                    return hit
            rows = await build_leaderboard(
                persist,
                token_index,
                settings=settings,
                fresh=refresh if fresh_override is None else fresh_override,
                diagnostics=build_diagnostics,
                repair_plan=repair_plan,
                progress=progress,
                allow_remote=allow_remote,
            )
            limited_after = token_index.cooling()
            current_signature = leaderboard_signature(store.get())
            if current_signature != signature:
                # 构建期间口径已变化：丢弃旧口径结果，保留当前可见旧榜。
                hit = cached(current_signature, ignore_age=True)
                if hit is None:
                    hit = {
                        "rows": [],
                        "at": 0,
                        "limited": limited_after,
                        "stale": True,
                        "complete": False,
                        "degraded": bool(build_diagnostics.get("degraded")),
                        "diagnostics": {
                            **build_diagnostics,
                            "complete": False,
                            "issues": [
                                *(build_diagnostics.get("issues") or []),
                                "settings_changed",
                            ],
                            "refreshIncomplete": True,
                        },
                        "meta": board_cache["meta"],
                    }
                else:
                    hit["limited"] = limited_after
                    hit["stale"] = True
                    hit["diagnostics"] = {
                        **build_diagnostics,
                        "complete": False,
                        "issues": [
                            *(build_diagnostics.get("issues") or []),
                            "settings_changed",
                        ],
                        "refreshIncomplete": True,
                    }
                hit["_signatureChanged"] = True
                return hit
            build_complete = bool(build_diagnostics.get("complete", True))
            complete = not limited_after and build_complete
            incomplete_empty_snapshot = (
                not complete
                and not rows
                and bool(limited_after)
            )
            # 本轮构建已经真正跑完（哪怕当前为空、仍有后续补全项），它就是
            # 当前新榜；只有 GMGN 限频直接拦住、没有新结果时才保留旧快照。
            refresh_blocked = bool(limited_after)
            if (
                complete
                or replace_on_incomplete
                or not refresh_blocked
                or not board_cache["rows"]
            ) and not incomplete_empty_snapshot:
                board_cache["rows"] = rows
                board_cache["at"] = time.time()
                board_cache["signature"] = signature
                board_cache["complete"] = complete
                board_cache["diagnostics"] = build_diagnostics
            else:
                build_diagnostics.update(
                    {
                        "refreshIncomplete": True,
                        "cachedComplete": bool(board_cache["complete"]),
                    }
                )
            return {
                "rows": board_cache["rows"],
                "at": int(board_cache["at"]),
                "limited": limited_after,
                "stale": not complete,
                "complete": bool(board_cache["complete"]),
                "invalidated": bool(
                    board_cache["at"]
                    and board_cache["signature"] != signature
                ),
                "degraded": bool(build_diagnostics.get("degraded")),
                "diagnostics": build_diagnostics,
                "meta": board_cache["meta"],
            }

    async def apply_repaired_board(
        settings: dict[str, Any],
        signature: str,
        *,
        interrupted: bool = False,
    ) -> None:
        """补全停止后只用本地缓存重新筛选并应用榜单，不再请求上游。"""
        board_refresh_progress.update(
            {
                "active": True,
                "complete": False,
                "phase": "applying",
                "waitSeconds": 0,
                "waitUntil": 0,
                "currentTargetStartedAt": 0,
                "interrupted": interrupted,
                "updatedAt": int(time.time()),
            }
        )
        diagnostics: dict[str, Any] = {}
        logger.info("排行榜补全结果开始本地应用")
        snapshot = await build_board_snapshot(
            settings=settings,
            signature=signature,
            refresh=True,
            diagnostics=diagnostics,
            replace_on_incomplete=True,
            # 补全刚结束，严格只读已落下的缓存重新筛选；行情、安全和
            # 峰值都不能因为重建榜单再发一轮远程请求。
            fresh_override=False,
            allow_remote=False,
        )
        applied = not snapshot.get("_signatureChanged")
        logger.info(
            "排行榜补全结果本地应用{}：{} 条",
            "完成" if applied else "取消",
            len(snapshot.get("rows") or []),
        )
        board_refresh_progress.update(
            {
                "active": False,
                "complete": applied,
                "phase": "done" if applied else "cancelled",
                "waitSeconds": 0,
                "waitUntil": 0,
                "currentTargetStartedAt": 0,
                "interrupted": interrupted,
                "applied": applied,
                "finishedAt": int(time.time()),
                "updatedAt": int(time.time()),
            }
        )

    async def run_background_refresh(
        settings: dict[str, Any], signature: str
    ) -> None:
        nonlocal board_refresh_finished_at, board_refresh_error
        nonlocal board_last_refresh_diagnostics
        repair_running = False
        try:
            repair_plan: dict[str, Any] = {}
            build_diagnostics: dict[str, Any] = {}
            snapshot = await build_board_snapshot(
                settings=settings,
                signature=signature,
                refresh=True,
                diagnostics=build_diagnostics,
                repair_plan=repair_plan,
                progress=board_refresh_progress,
            )
            if snapshot.get("_signatureChanged"):
                logger.info("排行榜口径已变化，丢弃本轮旧口径构建结果")
                board_last_refresh_diagnostics = {}
                board_refresh_progress.update(
                    {
                        "active": False,
                        "complete": False,
                        "phase": "cancelled",
                        "waitSeconds": 0,
                        "waitUntil": 0,
                        "currentTargetStartedAt": 0,
                        "updatedAt": int(time.time()),
                    }
                )
                return
            board_last_refresh_diagnostics = (
                dict(build_diagnostics)
                if build_diagnostics.get("refreshIncomplete")
                else {}
            )
            logger.info(
                "排行榜后台刷新结束：{} 条，{}；候选已查 {}/{}；"
                "行情缺 {}、安全缺 {}、基准缺 {}、可选查询达时限 {}；剔除 {}",
                len(snapshot.get("rows") or []),
                (
                    "本次不完整，保留旧快照"
                    if build_diagnostics.get("refreshIncomplete")
                    else "完整"
                    if snapshot.get("complete")
                    else "部分结果"
                ),
                build_diagnostics.get("candidateScanned", 0),
                build_diagnostics.get("candidateTotal", 0),
                build_diagnostics.get("marketMissing", 0)
                + build_diagnostics.get("marketFailed", 0),
                build_diagnostics.get("securityUnknown", 0)
                + build_diagnostics.get("securityFailed", 0),
                build_diagnostics.get("baseMissing", 0),
                bool(build_diagnostics.get("timeBudgetExhausted")),
                build_diagnostics.get("rejected") or {},
            )
            if any(
                repair_plan.get(name)
                for name in ("market", "security", "base", "kline")
            ):
                board_refresh_progress.clear()
                repair_running = True
                await repair_leaderboard_data(
                    token_index,
                    persist,
                    repair_plan,
                    progress=board_refresh_progress,
                    pause_when=lambda: (
                        card_enrichments > 0 or token_index.priority_active
                    ),
                )
                repair_running = False
                touch_cache = getattr(
                    persist, "board_candidate_cache_touch", None
                )
                if callable(touch_cache):
                    await asyncio.to_thread(
                        touch_cache,
                        leaderboard_signature(settings),
                        hours=12,
                    )
                await apply_repaired_board(
                    settings,
                    signature,
                )
            else:
                board_refresh_progress.clear()
        except TimeoutError:
            board_refresh_error = (
                "排行榜后台刷新遇到上游超时，已停止本轮；"
                "已有结果会继续保留，下次刷新会复用已取得的缓存"
            )
            board_refresh_progress.update(
                {
                    "active": False,
                    "complete": False,
                    "phase": "error",
                    "waitSeconds": 0,
                    "waitUntil": 0,
                    "currentTargetStartedAt": 0,
                    "updatedAt": int(time.time()),
                }
            )
            logger.warning(board_refresh_error)
        except asyncio.CancelledError:
            # 中断补全后用缓存立即重建一次，把已经补到的数据呈现在榜上，
            # 且不再发远程请求；中断扫描或首次构建时直接保留当前快照。
            if repair_running:
                try:
                    await apply_repaired_board(
                        settings,
                        signature,
                        interrupted=True,
                    )
                except Exception as exc:  # noqa: BLE001 - 取消失败不能卡死页面
                    logger.warning(
                        "排行榜中断后应用缓存失败: {}",
                        type(exc).__name__,
                    )
            if not board_refresh_progress.get("applied"):
                board_refresh_progress.update(
                    {
                        "active": False,
                        "complete": False,
                        "phase": "cancelled",
                        "waitSeconds": 0,
                        "waitUntil": 0,
                        "currentTargetStartedAt": 0,
                        "updatedAt": int(time.time()),
                        "finishedAt": int(time.time()),
                    }
                )
            raise
        except Exception as exc:  # noqa: BLE001 - 后台失败要回到页面
            board_refresh_error = "排行榜后台刷新失败，请稍后重试"
            board_refresh_progress.update(
                {
                    "active": False,
                    "complete": False,
                    "phase": "error",
                    "waitSeconds": 0,
                    "waitUntil": 0,
                    "currentTargetStartedAt": 0,
                    "updatedAt": int(time.time()),
                }
            )
            logger.warning("排行榜后台刷新失败: {}", type(exc).__name__)
        finally:
            board_refresh_finished_at = time.time()

    @app.get("/api/leaderboard")
    async def leaderboard(
        refresh: bool = False, background: bool = False
    ) -> dict[str, Any]:
        nonlocal board_refresh_task, board_refresh_started_at
        nonlocal board_refresh_finished_at, board_refresh_error
        nonlocal board_last_refresh_diagnostics
        settings = store.get()
        signature = leaderboard_signature(settings)

        limited = token_index.cooling()
        if background:
            hit = cached(signature, ignore_age=True)
            running = refresh_running()
            started_now = False
            # 首次点击只负责启动后台任务；随后页面轮询同一份缓存。这样即使
            # 上游查询很慢，浏览器请求也不会挂到超时后变成一个错误。
            if (
                (refresh or (hit is None and not board_refresh_error))
                and not running
                and not limited
            ):
                board_refresh_error = ""
                board_refresh_finished_at = 0.0
                board_refresh_started_at = time.time()
                board_refresh_progress.clear()
                board_last_refresh_diagnostics = {}
                board_refresh_task = asyncio.create_task(
                    run_background_refresh(settings, signature),
                    name="leaderboard-refresh",
                )
                logger.info("排行榜后台刷新开始")
                running = True
                started_now = True
            if hit is None:
                hit = {
                    "rows": [],
                    "at": 0,
                    "limited": limited,
                    "stale": True,
                    "complete": False,
                    "degraded": False,
                    "diagnostics": {
                        "complete": False,
                        "issues": ["refreshing"] if running else [],
                        "refreshing": running,
                    },
                    "meta": board_cache["meta"],
                }
            else:
                hit["limited"] = limited
                if running:
                    hit["stale"] = True
            payload = with_refresh_state(hit)
            if started_now:
                # 极快的构建可能在响应生成前已经结束；本次仍让页面继续
                # 轮询一次，避免空快照被误认为最终结果。
                payload["refreshing"] = True
            return payload

        # 冷却期间强制刷新也没有意义，直接沿用上一次成功榜单，别让几十个
        # 候选继续排队做无效查询。
        if limited:
            hit = cached(signature, ignore_age=True)
            if hit is not None:
                hit["limited"] = limited
                return with_refresh_state(hit)
        if not refresh:
            hit = cached(signature)
            if hit is not None:
                hit["limited"] = limited
                return with_refresh_state(hit)
        build_diagnostics: dict[str, Any] = {}
        try:
            # 单次构建会并发查行情、安全和 K 线；上游慢时不能把浏览器请求
            # 无限挂着。超时先返回上一份完整缓存，下一次再重试。
            async with asyncio.timeout(_BOARD_REFRESH_TIMEOUT):
                payload = await build_board_snapshot(
                    settings=settings,
                    signature=signature,
                    refresh=refresh,
                    diagnostics=build_diagnostics,
                )
                if limited:
                    payload["complete"] = False
                    payload["stale"] = True
                return with_refresh_state(payload)
        except TimeoutError:
            limited_after = token_index.cooling()
            timeout_diagnostics = {
                **build_diagnostics,
                "complete": False,
                "issues": [
                    *(build_diagnostics.get("issues") or []),
                    "timeout",
                ],
                "degraded": bool(build_diagnostics.get("degraded")),
                "refreshTimeout": True,
                "refreshIncomplete": True,
                "cachedComplete": bool(board_cache["complete"]),
            }
            hit = cached(signature, ignore_age=True)
            if hit is not None:
                hit.update(
                    {
                        "limited": limited_after,
                        "stale": True,
                        "degraded": bool(timeout_diagnostics["degraded"]),
                        "diagnostics": timeout_diagnostics,
                    }
                )
                return with_refresh_state(hit)
            raise HTTPException(
                status_code=504,
                detail=(
                    f"排行榜刷新超过 {int(_BOARD_REFRESH_TIMEOUT)} 秒，"
                    "已停止本次请求；稍后再试"
                ),
            ) from None

    @app.post("/api/leaderboard/cancel")
    async def cancel_leaderboard_refresh() -> dict[str, Any]:
        """立即中断榜单刷新或后台补全，保留当前榜单和已写入缓存。"""
        nonlocal board_refresh_finished_at, board_refresh_error
        settings = store.get()
        signature = leaderboard_signature(settings)
        task = board_refresh_task
        cancelled = bool(task and not task.done())
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            board_refresh_finished_at = time.time()
            if not board_refresh_progress.get("applied"):
                board_refresh_progress.update(
                    {
                        "active": False,
                        "complete": False,
                        "phase": "cancelled",
                        "waitSeconds": 0,
                        "waitUntil": 0,
                        "currentTargetStartedAt": 0,
                        "updatedAt": int(time.time()),
                        "finishedAt": int(time.time()),
                    }
                )
            logger.info("排行榜后台刷新已立即中断；当前榜单保持不变")

        hit = cached(signature, ignore_age=True)
        if hit is None:
            hit = {
                "rows": [],
                "at": 0,
                "limited": token_index.cooling(),
                "stale": True,
                "complete": False,
                "degraded": False,
                "diagnostics": {
                    "complete": False,
                    "issues": ["cancelled"] if cancelled else [],
                },
                "meta": board_cache["meta"],
            }
        payload = with_refresh_state(hit)
        payload["cancelled"] = cancelled
        return payload

    @app.get("/api/token")
    async def token_lookup(
        address: str, chain: str = "", refresh: bool = False
    ) -> dict[str, Any]:
        """单个合约查成行情数据；写信息流由 /api/token/insert 负责。

        token 本身跟消息卡片用同一份代币信息；倍数沿用排行榜的基准：
        本机记录里第一次发现 CA 时的有效市值，缺价时用发现后的最早 K 线回补。
        群聊里没出现过这个 CA 时，以本次查询到的市值做基准，并在卡片上说明。
        """
        addr = str(address or "").strip()
        if not _CA_LOOKUP.fullmatch(addr):
            raise HTTPException(
                status_code=400,
                detail="这里要填一个合约地址：0x 开头的 EVM 地址、Solana 或 Tron 地址",
            )
        async def resolve_interactive(force: bool) -> dict[str, Any] | None:
            async with token_index.interactive():
                return await token_index.resolve_one(
                    {"address": addr, "chain": chain, "resolved": bool(chain)},
                    force=force,
                )

        resolve_task = asyncio.create_task(resolve_interactive(refresh))
        snapshot = await asyncio.to_thread(persist.contract_snapshot, addr, chain=chain)
        try:
            token = await resolve_task
        except Exception as exc:  # noqa: BLE001 - 单个 CA 查询失败要给页面一句人话
            logger.info("单合约查询失败 {}: {}", addr[:10], type(exc).__name__)
            token = None
        if not isinstance(token, dict):
            token = {}
        if (
            not refresh
            and token
            and str(token.get("source") or "").startswith("gmgn")
            and _number(token.get("liquidity")) > 0
            and not str(token.get("poolQuote") or "").strip()
        ):
            # 旧缓存缺 poolQuote / poolType 时补查一次，避免卡片丢失底池币种。
            retried = await resolve_interactive(True)
            if isinstance(retried, dict):
                token = retried
        # 行情接口没回来时，至少把本地卡片上存着的那部分信息列出来。
        if not token.get("symbol"):
            token["symbol"] = snapshot.get("symbol") or addr[:6]
        if not token.get("name"):
            token["name"] = snapshot.get("name") or "本地记录里还没有代币信息"
        if not token.get("chain"):
            token["chain"] = snapshot.get("chain") or chain
        if not token.get("address"):
            token["address"] = addr
        if not token.get("marketCap"):
            token["marketCap"] = snapshot.get("lastMcap") or 0
        if not token.get("url"):
            token_chain_for_url = str(
                token.get("chain") or snapshot.get("chain") or ""
            ).strip()
            token["url"] = (
                gmgn_token_url(token_chain_for_url, addr)
                if token_chain_for_url
                else ""
            )
        token["marketCapText"] = (
            format_mcap(_number(token.get("marketCap")))
            if _number(token.get("marketCap"))
            else "—"
        )

        token_chain = str(token.get("chain") or "")
        if token_chain and chain_key(token_chain) != chain_key(chain):
            snapshot = await asyncio.to_thread(
                persist.contract_snapshot, addr, chain=token_chain
            )
        live_mcap = _number(token.get("marketCap"))
        if not live_mcap:
            live_mcap = _number(snapshot.get("lastMcap"))
        if live_mcap:
            token["marketCap"] = live_mcap
            token["marketCapText"] = format_mcap(live_mcap)
        # 本地消息快照只覆盖「刚好有人发 CA」的时点；人工查询还要把首次发现后的
        # K 线高点补进来，并持久化，避免冲高后刷新一次就把峰值忘掉。
        async with token_index.interactive():
            annotated = await annotate_token_peaks(
                token_index,
                persist,
                [token],
                include_kline=False,
            )
        token = annotated[0]
        peak = token.get("peak") if isinstance(token.get("peak"), dict) else {}
        base_info = token.get("baseInfo") if isinstance(token.get("baseInfo"), dict) else {}
        base_mcap = _number(base_info.get("baseMcap"))
        base_source = str(base_info.get("source") or "")
        if not base_mcap:
            base_mcap = _number(snapshot.get("baseMcap"))
            base_source = "group" if base_mcap > 0 else ""
        if not base_mcap and live_mcap > 0:
            base_mcap = live_mcap
            base_source = "query"
        live_x = (live_mcap / base_mcap) if (base_mcap and live_mcap) else 0.0
        peak_mcap = _number(peak.get("mcap"))
        peak_x = (peak_mcap / base_mcap) if (base_mcap and peak_mcap) else 0.0
        peak_source = str(peak.get("source") or "")
        if snapshot.get("baseAt"):
            token["call"] = {
                "at": int(snapshot.get("firstAt") or snapshot["baseAt"]),
                "baseAt": int(base_info.get("baseAt") or snapshot["baseAt"]),
                "baseMcap": round(base_mcap, 2),
                "mcapText": format_mcap(base_mcap) if base_mcap else "—",
                "nowText": format_mcap(live_mcap) if live_mcap else "",
                "multiple": round(live_x, 2) if live_x else 0,
                "baseSource": base_source,
            }

        settings = store.get()
        mentions = await asyncio.to_thread(
            persist.mention_stats,
            addr,
            chain=token_chain or chain,
            settings=settings,
        )
        first = mentions.get("first")
        if isinstance(first, dict):
            shown_first = apply_display(dict(first), settings)
            first["displayName"] = shown_first["displayName"]
            first["displayGroup"] = shown_first["displayGroup"]
        return {
            "ok": True,
            "address": addr,
            "token": token,
            "mentions": mentions,
            "snapshot": snapshot,
            "baseMcap": round(base_mcap, 2),
            "baseAt": int(base_info.get("baseAt") or 0),
            "peakMcap": round(peak_mcap, 2),
            "peakAt": int(peak.get("at") or 0),
            "liveMcap": round(live_mcap, 2),
            "peakX": round(peak_x, 2),
            "liveX": round(live_x, 2),
            "peakSource": peak_source,
            "peakPending": bool(
                token_chain
                and kline_supported(token_chain)
                and int(snapshot.get("firstAt") or 0) > 0
            ),
            "baseSource": base_source,
            "limited": token_index.cooling(),
            "refreshedAt": int(time.time()),
        }

    def manual_lookup_fields(payload: dict[str, Any]) -> dict[str, Any]:
        """主动插入卡外层两格需要的行情口径，随卡片一起持久化。"""
        return {
            "baseMcap": round(_number(payload.get("baseMcap")), 2),
            "baseAt": int(payload.get("baseAt") or 0),
            "baseSource": str(payload.get("baseSource") or ""),
            "liveMcap": round(_number(payload.get("liveMcap")), 2),
            "peakMcap": round(_number(payload.get("peakMcap")), 2),
            "peakAt": int(payload.get("peakAt") or 0),
            "peakSource": str(payload.get("peakSource") or ""),
            "liveX": round(_number(payload.get("liveX")), 2),
            "peakX": round(_number(payload.get("peakX")), 2),
            "limited": bool(payload.get("limited")),
            "refreshedAt": int(payload.get("refreshedAt") or time.time()),
        }

    @app.post("/api/token/insert")
    async def insert_token_card(address: str) -> dict[str, Any]:
        """先秒插一张持久占位卡，行情、安全和峰值交给后台补全。"""
        addr = str(address or "").strip()
        if not _CA_LOOKUP.fullmatch(addr):
            raise HTTPException(
                status_code=400,
                detail="这里要填一个合约地址：0x 开头的 EVM 地址、Solana 或 Tron 地址",
            )
        now = int(time.time())
        parsed = extract_cas(addr)
        ca = (
            {**parsed[0], "address": addr}
            if parsed and call_key(str(parsed[0].get("address") or "")) == call_key(addr)
            else {"address": addr}
        )
        card = {
            "id": f"manual:{call_key(addr)}:{time.time_ns()}",
            "conversationId": MANUAL_INSERT_CONVERSATION,
            "conversationName": "group-pulse",
            "createTime": now,
            "receivedAt": int(time.time() * 1000),
            "senderUsername": MANUAL_INSERT_SENDER,
            "senderName": "我",
            "text": "主动查了这个 CA",
            "addresses": [addr],
            "cas": [ca],
            "tokenCards": [],
            "manualInsert": True,
            "manualLookup": manual_lookup_fields({}),
            "isSent": True,
        }
        await hub.publish_async(card, notify=True)
        stored = await asyncio.to_thread(persist.get, str(card["id"]))
        ready = dict(stored or card)
        token_index.schedule_enrichment(
            enrich_missing(ready),
            priority="live",
            key=f"manual:{card['id']}",
        )
        shown = apply_display(dict(ready), store.get())
        return {
            "ok": True,
            "address": addr,
            "card": shown,
            "mentions": shown.get("mentions") or {},
        }

    @app.post("/api/token/insert/{card_id}/refresh")
    async def refresh_inserted_token_card(card_id: str) -> dict[str, Any]:
        """刷新主动插入卡，但保留原卡片 id、时间和首发记录。"""
        current = await asyncio.to_thread(persist.get, card_id)
        if not current or not current.get("manualInsert"):
            raise HTTPException(status_code=404, detail="主动插入卡不存在或已过期")
        addresses = current.get("addresses") or []
        addr = str(addresses[0] if addresses else "").strip()
        if not addr:
            raise HTTPException(status_code=400, detail="这张卡没有可刷新的合约地址")
        tokens = current.get("tokenCards") or []
        token_chain = ""
        if tokens and isinstance(tokens[0], dict):
            token_chain = str(tokens[0].get("chain") or "")
        payload = await token_lookup(addr, chain=token_chain, refresh=True)
        token = payload.get("token") if isinstance(payload.get("token"), dict) else {}
        token_chain = str(token.get("chain") or token_chain)
        fields = {
            "addresses": [addr],
            "cas": [{"address": addr, "chain": token_chain}],
            "tokenCards": [token],
            "manualLookup": manual_lookup_fields(payload),
        }
        await hub.patch_async(card_id, fields)
        stored = await asyncio.to_thread(persist.get, card_id)
        shown = apply_display(dict(stored or {**current, **fields}), store.get())
        return {"ok": True, "card": shown}

    @app.get("/api/token/peak")
    async def token_peak(
        address: str,
        chain: str = "",
        current_mcap: float = Query(default=0.0, ge=0),
    ) -> dict[str, Any]:
        """第二阶段补峰：先让行情卡出现，再单独等较慢的市值 K 线。"""
        addr = str(address or "").strip()
        if not _CA_LOOKUP.fullmatch(addr):
            raise HTTPException(status_code=400, detail="这里要填一个合约地址")
        snapshot = await asyncio.to_thread(
            persist.contract_snapshot, addr, chain=chain
        )
        token_chain = str(chain or snapshot.get("chain") or "")
        token = {
            "address": addr,
            "chain": token_chain,
            "marketCap": _number(current_mcap),
            "kind": "token",
        }
        annotated = await annotate_token_peaks(
            token_index,
            persist,
            [token],
            force=True,
            include_kline=bool(token_chain),
        )
        peak = annotated[0].get("peak")
        peak = peak if isinstance(peak, dict) else {}
        base_mcap = _number(snapshot.get("baseMcap"))
        peak_mcap = _number(peak.get("mcap"))
        peak_x = _number(peak.get("multiple"))
        if not peak_x and base_mcap and peak_mcap:
            peak_x = peak_mcap / base_mcap
        return {
            "ok": True,
            "peak": peak,
            "peakMcap": round(peak_mcap, 2),
            "peakAt": int(peak.get("at") or 0),
            "peakX": round(peak_x, 2),
            "peakSource": str(peak.get("source") or ""),
            "peakPending": False,
            "limited": token_index.cooling(),
        }

    @app.get("/api/settings")
    def get_settings() -> JSONResponse:
        return JSONResponse(
            public_settings(store.get()),
            headers={"Cache-Control": "no-store"},
        )

    @app.put("/api/settings")
    async def put_settings(request: Request) -> dict[str, Any]:
        try:
            patch = await request.json()
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail="配置不是合法 JSON") from exc
        if not isinstance(patch, dict):
            raise HTTPException(status_code=400, detail="配置必须是对象")
        try:
            settings = store.replace(patch)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        feed_http.set_proxy(str(settings.get("proxy_url") or ""))
        public = public_settings(settings)
        hub.notify_settings(public)
        return public

    @app.get("/api/messages")
    async def get_messages(
        limit: int = _PAGE_SIZE,
        before: int | None = Query(default=None),
        before_received: int | None = Query(default=None),
        before_id: str = Query(default="", max_length=300),
        conversation_id: str = Query(default=""),
        ca_only: bool = Query(default=False),
        star_only: bool = Query(default=False),
        focus_ca_only: bool = Query(default=False),
        include_all_groups: bool = Query(default=False),
    ) -> dict[str, Any]:
        settings = store.get()
        blocked = list(settings.get("blocked_groups") or [])
        blocked_senders = [str(item) for item in (settings.get("blocked_users") or []) if item]
        starred = [str(item) for item in (settings.get("starred_users") or []) if item]
        focus_starred = [
            str(item) for item in (settings.get("focus_starred_users") or []) if item
        ]
        # 「只看星标」按星标 + 重点关注的并集筛；「只看 CA」额外放行重点关注发言和
        # 关键词命中。「重点 CA」只留重点关注用户发出的 CA；旧版 ca_only+star_only
        # 请求也按「重点 CA」的新口径处理。
        focus_ca = focus_ca_only or (ca_only and star_only)
        starred_filter: list[str] | None = None
        focus_filter: list[str] | None = None
        keyword_filter: list[str] | None = None
        if focus_ca:
            ca_only = True
            starred_filter = focus_starred
        elif star_only:
            starred_filter = list(dict.fromkeys([*starred, *focus_starred]))
        elif ca_only:
            focus_filter = focus_starred
            keyword_filter = [
                str(item)
                for item in (settings.get("highlight_keywords") or [])
                if item
            ]
        senders = group_senders_by_id(settings)
        allowed = None
        if not conversation_id and not include_all_groups:
            allowed = display_group_ids(settings, ca_only=ca_only) or None
        # 这几件事都是同步 SQLite：扫表 + 逐张卡片补上下文 + COUNT。
        # 直接写在这里会把事件循环钉住（SSE、入库、其它请求全排队），所以都丢到线程里。
        count_task = asyncio.create_task(asyncio.to_thread(persist.count))
        cards, has_more = await asyncio.to_thread(
            persist.page,
            limit=limit,
            before=before,
            before_received=before_received,
            before_id=before_id or None,
            conversation_id=conversation_id or None,
            blocked=blocked,
            allowed=allowed,
            ca_only=ca_only,
            starred=starred_filter,
            focus_starred=focus_filter,
            highlight_keywords=keyword_filter,
            senders_by_group=senders or None,
            blocked_senders=blocked_senders or None,
        )
        shown = [apply_display(dict(card), settings) for card in cards]
        await asyncio.to_thread(_fill_contexts, shown, settings)
        schedule_missing(shown)
        return {
            "messages": shown,
            "has_more": has_more,
            "stored": await count_task,
        }

    @app.get("/api/search")
    async def search_messages(
        q: str = Query(min_length=1, max_length=120),
        mode: str = Query(default="all"),
        limit: int = Query(default=100, ge=1, le=200),
    ) -> dict[str, Any]:
        """服务端搜索正文 / CA；q 以 @ 搜发言人，以 # 搜群或频道。"""
        if mode == "starCa":
            # 旧版「星标 CA」入口兼容到新版「重点 CA」。
            mode = "focusCa"
        if mode not in {"all", "ca", "star", "focusCa"}:
            raise HTTPException(status_code=400, detail="搜索分组不合法")
        settings = store.get()
        ca_only = mode in {"ca", "focusCa"}
        starred = [
            str(item) for item in (settings.get("starred_users") or []) if item
        ]
        focus_starred = [
            str(item)
            for item in (settings.get("focus_starred_users") or [])
            if item
        ]
        starred_filter: list[str] | None = None
        focus_filter: list[str] | None = None
        keyword_filter: list[str] | None = None
        if mode == "focusCa":
            starred_filter = focus_starred
        elif mode == "star":
            starred_filter = list(dict.fromkeys([*starred, *focus_starred]))
        elif mode == "ca":
            focus_filter = focus_starred
            keyword_filter = [
                str(item)
                for item in (settings.get("highlight_keywords") or [])
                if item
            ]
        allowed = display_group_ids(settings, ca_only=ca_only) or None
        cards, has_more, examined = await asyncio.to_thread(
            persist.search,
            q,
            limit=limit,
            blocked_groups=[str(item) for item in (settings.get("blocked_groups") or [])],
            allowed_groups=allowed,
            blocked_users=[
                str(item) for item in (settings.get("blocked_users") or []) if item
            ],
            blocked_cas=[
                str(item) for item in (settings.get("blocked_cas") or []) if item
            ],
            ca_only=ca_only,
            starred=starred_filter,
            focus_starred=focus_filter,
            highlight_keywords=keyword_filter,
            senders_by_group=group_senders_by_id(settings) or None,
            user_remarks=settings.get("user_remarks") or {},
            group_names={
                str(item.get("id")): str(item.get("name"))
                for item in (settings.get("groups") or [])
                if item.get("id") and item.get("name")
            },
            group_remarks=settings.get("group_remarks") or {},
        )
        shown = [apply_display(dict(card), settings) for card in cards]
        await asyncio.to_thread(_fill_contexts, shown, settings)
        schedule_missing(shown)
        return {
            "messages": shown,
            "has_more": has_more,
            "examined": examined,
        }

    @app.get("/api/translation/status")
    async def translation_status() -> dict[str, Any]:
        """只检查系统翻译语言包，不翻译任何消息。"""

        return await app.state.translator.status()

    @app.post("/api/translation/prepare")
    async def prepare_translation() -> dict[str, Any]:
        """按用户操作准备系统语言包；实际下载由 macOS 系统弹窗确认。"""

        try:
            return await app.state.translator.prepare()
        except TranslationError as exc:
            status_code = {
                "supported": 409,
                "timeout": 504,
                "unavailable": 503,
                "unsupported": 503,
            }.get(exc.status, 502)
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc

    @app.post("/api/translate")
    async def translate_card(payload: dict[str, Any]) -> dict[str, Any]:
        """只翻译用户主动点开的一条消息；不参与消息入库和 CA 补行情。"""

        card_id = str(payload.get("cardId") or "").strip()
        if not card_id:
            raise HTTPException(status_code=400, detail="缺少卡片 id")
        card = await asyncio.to_thread(persist.get, card_id)
        if card is None:
            raise HTTPException(status_code=404, detail="消息不存在或已过期")
        settings = store.get()
        if not card_visible(apply_display(dict(card), settings), settings):
            raise HTTPException(status_code=404, detail="消息不存在或已过期")
        text = str(card.get("text") or "")
        quote_text = str(card.get("quoteText") or "")
        translate_text = is_translation_candidate(text)
        translate_quote = is_translation_candidate(quote_text)
        if not translate_text and not translate_quote:
            raise HTTPException(status_code=400, detail="这条消息没有可翻译的英文内容")
        source_hash = translation_source_hash(text, quote_text)
        cached = await asyncio.to_thread(
            persist.translation_for, card_id, source_hash
        )
        need_text = translate_text and not (cached and cached.get("text"))
        need_quote = translate_quote and not (cached and cached.get("quoteText"))
        if cached is not None and not need_text and not need_quote:
            return {
                "ok": True,
                "cardId": card_id,
                "translation": cached,
                "cached": True,
            }
        # CA 卡片补行情优先；最多让翻译等两秒，不阻塞事件循环。
        for _ in range(10):
            if not token_index.priority_active and card_id not in enriching:
                break
            await asyncio.sleep(0.2)
        addresses = [str(item) for item in (card.get("addresses") or [])]
        tickers = [str(item) for item in (card.get("tickers") or [])]
        protected_parts: list[tuple[str, Any]] = []
        if need_text:
            protected_parts.append(
                (
                    "text",
                    protect_translation_text(
                        text,
                        addresses=addresses,
                        tickers=tickers,
                    ),
                )
            )
        if need_quote:
            protected_parts.append(
                (
                    "quoteText",
                    protect_translation_text(
                        quote_text,
                        addresses=addresses,
                        tickers=tickers,
                    ),
                )
            )
        request_texts = [
            text
            for _, protected in protected_parts
            for text in protected.request_texts
        ]
        try:
            translated = await app.state.translator.translate(request_texts)
            result = dict(cached or {})
            result.update({"engine": "macos", "createdAt": int(time.time())})
            offset = 0
            for field, protected in protected_parts:
                count = len(protected.request_texts)
                result[field] = restore_translation_text(
                    translated[offset : offset + count],
                    protected,
                )
                offset += count
        except TranslationError as exc:
            status_code = {
                "supported": 409,
                "timeout": 504,
                "invalid": 422,
                "unavailable": 503,
                "unsupported": 503,
            }.get(exc.status, 502)
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc
        await asyncio.to_thread(
            persist.save_translation,
            card_id,
            source_hash,
            result,
            created_at=int(time.time()),
        )
        return {
            "ok": True,
            "cardId": card_id,
            "translation": result,
            "cached": False,
        }

    @app.get("/api/context")
    async def get_context(id: str = Query(default="")) -> dict[str, Any]:
        """按需返回一张卡片的前后 3 句，避免翻页时逐张扫邻居。"""
        card_id = str(id or "").strip()
        if not card_id:
            raise HTTPException(status_code=400, detail="缺少卡片 id")
        settings = store.get()
        original = await asyncio.to_thread(persist.get, card_id)
        if original is None:
            raise HTTPException(status_code=404, detail="卡片不存在或已过期")
        if not card_visible(apply_display(dict(original), settings), settings):
            raise HTTPException(status_code=404, detail="卡片不存在或已过期")
        conversation_id = str(original.get("conversationId") or "")
        data = await asyncio.to_thread(
            persist.context_for,
            card_id,
            blocked_senders=[
                str(item) for item in (settings.get("blocked_users") or []) if item
            ],
            allowed_senders=group_senders_by_id(settings).get(conversation_id),
        )
        if data is None:
            raise HTTPException(status_code=404, detail="卡片不存在或已过期")
        card = apply_display(dict(data["card"]), settings)
        await asyncio.to_thread(persist.fill_mentions, card, settings=settings)
        remarks = settings.get("user_remarks") or {}

        def show(item: dict[str, Any]) -> dict[str, Any]:
            out = dict(item)
            out["displayName"] = str(
                remarks.get(out.get("senderUsername") or "")
                or out.get("senderName")
                or "群友"
            )
            return out

        return {
            "ok": True,
            "card": card,
            "before": [show(item) for item in data["before"]],
            "after": [show(item) for item in data["after"]],
        }

    def _avatar_files(ident: str) -> tuple[Path, Path]:
        folder = data_dir() / "avatars"
        safe = ident.replace("/", "_").replace("\\", "_")
        return folder / f"{safe}.bin", folder / f"{safe}.mime"

    @app.get("/api/avatar")
    async def avatar(username: str) -> Response:
        ident = str(username or "").strip()
        if not _AVATAR_USER.match(ident):
            raise HTTPException(status_code=400, detail="用户名不合法")
        blob_path, mime_path = _avatar_files(ident)
        cached = await asyncio.to_thread(
            _read_avatar_cache,
            blob_path,
            mime_path,
            _AVATAR_TTL,
        )
        if cached is not None:
            blob, media_type = cached
            return Response(
                content=blob,
                media_type=media_type,
                headers={"Cache-Control": "private, max-age=604800, immutable"},
            )
        if _avatar_miss(ident):
            raise HTTPException(
                status_code=404, detail="头像暂时读不到", headers={"Cache-Control": "no-store"}
            )
        settings = store.get()
        reader = await direct.reader(str(settings["upstream_base"]))
        if reader is not None:
            try:
                blob = await asyncio.to_thread(reader.avatar, ident)
            except Exception as exc:
                logger.info("直读头像失败: {}", type(exc).__name__)
                blob = None
            media_type = pick_mime(blob) if blob else None
            if blob and media_type:
                await asyncio.to_thread(
                    _write_file_atomic,
                    blob_path,
                    blob,
                )
                await asyncio.to_thread(
                    _write_file_atomic,
                    mime_path,
                    media_type.encode("utf-8"),
                )
                return Response(
                    content=blob,
                    media_type=media_type,
                    headers={"Cache-Control": "private, max-age=604800, immutable"},
                )
        url = f"{settings['upstream_base']}/api/chat/avatar"
        try:
            response = await feed_http.client().get(
                url, params={"username": ident, "source": "auto"}, timeout=8.0
            )
        except Exception as exc:
            # 本机库里没有、WDA 又没开的时候，每张卡片都会走到这里。
            # 只在第一次记一行，免得把日志刷满、把真正有用的信息埋掉。
            global _avatar_failed_logged
            if not _avatar_failed_logged:
                _avatar_failed_logged = True
                logger.info(
                    "头像读取失败: {}（本机没有 + WDA 没开，之后不再重复记）",
                    type(exc).__name__,
                )
            _remember_avatar_miss(ident)
            raise HTTPException(status_code=502, detail="头像读不到") from exc
        _avatar_failed_logged = False
        content_type = str(response.headers.get("content-type") or "")
        if response.status_code != 200 or not content_type.startswith("image/"):
            _remember_avatar_miss(ident)
            raise HTTPException(status_code=404, detail="没有头像")
        if not response.content or len(response.content) > _AVATAR_MAX_BYTES:
            _remember_avatar_miss(ident)
            raise HTTPException(status_code=404, detail="头像大小异常")
        media_type = pick_mime(response.content)
        if media_type is None:
            _remember_avatar_miss(ident)
            raise HTTPException(status_code=404, detail="不是头像图片")
        await asyncio.to_thread(_write_file_atomic, blob_path, response.content)
        await asyncio.to_thread(
            _write_file_atomic,
            mime_path,
            media_type.encode("utf-8"),
        )
        return Response(
            content=response.content,
            media_type=media_type,
            headers={"Cache-Control": "private, max-age=604800, immutable"},
        )

    async def local_media(query: str) -> Response | None:
        """WDA 关掉后，旧卡片里的 WDA 图片地址改从本机直接解。"""
        from urllib.parse import parse_qs

        params = parse_qs(query)
        name = (params.get("md5") or [""])[0]
        room = (params.get("username") or [""])[0]
        reader = await direct.reader(str(store.get()["upstream_base"]))
        if reader is None or not room.endswith("@chatroom"):
            return None
        ref = await asyncio.to_thread(ref_for, reader.wx_dir, room, name)
        if not ref:
            return None
        keys = direct.image_keys()
        aes_key, xor_key = keys if keys else (None, None)
        found = await asyncio.to_thread(load_image, reader.wx_dir, ref, aes_key, xor_key)
        if found is None:
            return None
        blob, media_type, _kind = found
        return Response(
            content=blob,
            media_type=media_type,
            headers={"Cache-Control": "private, max-age=604800, immutable"},
        )

    @app.get("/api/media")
    async def media(u: str) -> Response:
        from urllib.parse import unquote

        raw = unquote(str(u or ""))
        parsed = urlsplit(raw)
        host = (parsed.hostname or "").lower()
        base = urlsplit(str(store.get().get("upstream_base") or ""))
        if parsed.scheme != "http" or host not in {"127.0.0.1", "localhost"}:
            raise HTTPException(status_code=400, detail="只允许读取本机媒体")
        # 上游端口允许在设置里改，不能把 10392 写死；只要求跟当前上游一致。
        if parsed.port != base.port:
            raise HTTPException(status_code=400, detail="媒体端口不正确")
        try:
            async with feed_http.client().stream("GET", raw, timeout=10.0) as response:
                declared = str(response.headers.get("content-length") or "").strip()
                if declared.isdigit() and int(declared) > _MEDIA_MAX_BYTES:
                    raise HTTPException(status_code=413, detail="媒体文件太大")
                content = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(content) + len(chunk) > _MEDIA_MAX_BYTES:
                        raise HTTPException(status_code=413, detail="媒体文件太大")
                    content.extend(chunk)
                content_type = str(
                    response.headers.get("content-type") or "application/octet-stream"
                )
                status_code = response.status_code
        except Exception as exc:
            if isinstance(exc, HTTPException):
                raise
            fallback = await local_media(parsed.query)
            if fallback is not None:
                return fallback
            logger.info("媒体读取失败: {}", type(exc).__name__)
            raise HTTPException(status_code=502, detail="媒体读不到") from exc
        if status_code != 200:
            raise HTTPException(status_code=404, detail="没有这张图")
        return Response(
            content=bytes(content),
            media_type=content_type,
            headers={"Cache-Control": "private, max-age=86400"},
        )

    @app.get("/api/wximg")
    async def wx_image(ref: str, hd: bool = False) -> Response:
        if parse_ref(ref) is None:
            raise HTTPException(status_code=400, detail="图片引用不合法")
        reader = await direct.reader(str(store.get()["upstream_base"]))
        if reader is None:
            raise HTTPException(status_code=503, detail="直读模式没有打开")
        keys = direct.image_keys()
        aes_key, xor_key = keys if keys else (None, None)
        found = await asyncio.to_thread(load_image, reader.wx_dir, ref, aes_key, xor_key, hd=hd)
        if found is None:
            # 微信可能还没下载完缩略图，不能让浏览器缓存这次失败。
            raise HTTPException(
                status_code=404,
                detail="图片还没下载或解不开",
                headers={"Cache-Control": "no-store"},
            )
        blob, media_type, kind = found
        # 高清位要的是 _h / 原图。若微信还没下，这里只能拿出缩略图，不能当高清缓存一周。
        cache = (
            "no-store"
            if hd and kind == "t"
            else "private, max-age=604800, immutable"
        )
        return Response(
            content=blob,
            media_type=media_type,
            headers={"Cache-Control": cache, "X-Wx-Image": kind},
        )

    async def _cached_image(
        url: str,
        cache: Path,
        ceiling: int,
        allow: Callable[[str], bool],
        *,
        cache_header: str = "private, max-age=604800, immutable",
        timeout: float = 8.0,
        touch_cache_on_hit: bool = False,
    ) -> Response:
        if await asyncio.to_thread(cache.is_file):
            blob = await asyncio.to_thread(_read_file, cache)
            blob = blob or b""
            mime = pick_mime(blob)
            if mime:
                if touch_cache_on_hit:
                    try:
                        await asyncio.to_thread(cache.touch)
                    except OSError:
                        pass
                return Response(
                    content=blob,
                    media_type=mime,
                    headers={"Cache-Control": cache_header},
                )
        try:
            remote = await feed_http.get_hops(
                url,
                allow,
                timeout=timeout,
                headers={"User-Agent": "Mozilla/5.0"},
                max_bytes=ceiling,
            )
        except feed_http.BodyTooLarge:
            logger.info("远程图片超过上限 bytes={}", ceiling)
            raise HTTPException(status_code=404, detail="图片太大") from None
        except feed_http.HopDenied as exc:
            logger.info("远程图片跳转被拒: {}", exc.url)
            raise HTTPException(status_code=400, detail="图片地址不合法") from exc
        except Exception as exc:
            logger.info("远程图片下载失败: {}", type(exc).__name__)
            raise HTTPException(status_code=502, detail="图片读不到") from exc
        if remote.status_code != 200 or not within_limit(remote.content, ceiling):
            logger.info(
                "远程图片不合格 status={} bytes={} ceiling={}",
                remote.status_code,
                len(remote.content),
                ceiling,
            )
            raise HTTPException(status_code=404, detail="图片读不到")
        mime = pick_mime(remote.content)
        if not mime:
            raise HTTPException(status_code=404, detail="不是图片")
        await asyncio.to_thread(_write_file_atomic, cache, remote.content)
        return Response(
            content=remote.content,
            media_type=mime,
            headers={"Cache-Control": cache_header},
        )

    @app.get("/api/wxemoji")
    async def wx_sticker(md5: str, u: str = "") -> Response:
        if not valid_md5(md5):
            raise HTTPException(status_code=400, detail="表情引用不合法")
        url = decode_query_url(u)
        if not allowed_sticker_url(url):
            raise HTTPException(status_code=400, detail="表情地址不合法")
        return await _cached_image(
            url,
            sticker_cache(data_dir() / "stickers", md5),
            STICKER_MAX,
            allowed_sticker_url,
            timeout=20.0,
            touch_cache_on_hit=True,
        )

    @app.get("/api/wxemote")
    async def wx_emote(n: str = "") -> Response:
        source = emote_source(n)
        if source is None:
            raise HTTPException(status_code=404, detail="没有这个表情")
        url, filename = source
        return await _cached_image(
            url, data_dir() / "emotes" / filename, 80_000, allowed_emote_url
        )

    @app.get("/api/chainicon")
    async def chain_icon(n: str = "") -> Response:
        source = chain_favicon(n)
        if source is None:
            raise HTTPException(status_code=404, detail="没有这个链图标")
        url, filename = source
        return await _cached_image(
            url,
            data_dir() / "chainicons" / filename,
            80_000,
            allowed_chainicon_url,
            cache_header="private, max-age=31536000, immutable",
        )

    @app.delete("/api/messages")
    async def delete_messages() -> dict[str, bool]:
        nonlocal board_refresh_task, board_refresh_started_at
        nonlocal board_refresh_finished_at, board_refresh_error
        if board_refresh_task is not None and not board_refresh_task.done():
            board_refresh_task.cancel()
            await asyncio.gather(board_refresh_task, return_exceptions=True)
        board_refresh_task = None
        board_cache.update(
            {
                "at": 0.0,
                "rows": [],
                "signature": None,
                "complete": False,
                "diagnostics": {},
            }
        )
        board_refresh_progress.clear()
        board_refresh_started_at = 0.0
        board_refresh_finished_at = time.time()
        board_refresh_error = ""
        await hub.clear_all_async()
        return {"ok": True}

    @app.get("/api/groups")
    async def get_groups() -> dict[str, Any]:
        settings = store.get()
        started = time.perf_counter()
        try:
            reader = await direct.reader(str(settings["upstream_base"]))
            if reader is not None:
                groups = await asyncio.to_thread(reader.groups)
                source = "direct"
            else:
                groups = await fetch_upstream_groups(str(settings["upstream_base"]))
                source = "wda"
        except Exception as exc:
            logger.info("读取群列表失败: {}", type(exc).__name__)
            raise HTTPException(
                status_code=502,
                detail="读不到本机微信会话。请确认 WeChatDataAnalysis 已启动并完成解密。",
            ) from exc
        logger.info(
            "读取群列表 {} 个（{}）{:.0f}ms",
            len(groups),
            source,
            (time.perf_counter() - started) * 1000,
        )
        return {"groups": groups}

    @app.get("/api/groups/{group_id}/members")
    async def get_members(group_id: str) -> dict[str, Any]:
        try:
            room = validate_group_id(group_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        settings = store.get()
        started = time.perf_counter()
        reader = await direct.reader(str(settings["upstream_base"]))
        if reader is None:
            raise HTTPException(status_code=503, detail="直读模式没有打开，暂时读不到群成员")
        try:
            members = await asyncio.to_thread(reader.members, room)
        except Exception as exc:
            logger.info("读取群成员失败: {}", type(exc).__name__)
            raise HTTPException(status_code=502, detail="读不到这个群的成员") from exc
        logger.info(
            "读取群成员 {} 个（{}）{:.0f}ms",
            len(members),
            room,
            (time.perf_counter() - started) * 1000,
        )
        return {"groupId": room, "members": members}

    @app.post("/api/demo")
    async def post_demo(request: Request) -> dict[str, Any]:
        # 这个接口会往消息流里写东西，而且是 POST 里唯一不需要 JSON 体的。
        # 随便一个网页都能用表单/无头 fetch 打它，于是要求带 JSON 头（跨源时会先走预检，
        # 被 CORS 挡掉），并且只接受本地页和那个扩展自己的来源。
        if "application/json" not in str(request.headers.get("content-type") or "").lower():
            raise HTTPException(status_code=400, detail="样例消息需要 application/json")
        origin = str(request.headers.get("origin") or "").strip()
        if origin and not same_site_origin(origin):
            raise HTTPException(status_code=403, detail="这个来源不能写样例消息")
        card = normalize_message_event(demo_event(), demo=True)
        if card is None:
            raise HTTPException(status_code=500, detail="样例消息没有写入")
        apply_display(card, store.get())
        if not await hub.publish_async(card):
            raise HTTPException(status_code=500, detail="样例消息没有写入")
        if card.get("cas"):
            tokens = await token_index.resolve_many(list(card["cas"]))
            if tokens:
                await hub.patch_async(
                    str(card["id"]), {"tokenCards": tokens}
                )
                card["tokenCards"] = tokens
        return {"ok": True, "card": card}

    @app.get("/api/events")
    async def events() -> StreamingResponse:
        queue = hub.subscribe()

        async def generate():
            try:
                yield _sse(
                    {
                        "type": "hello",
                        "status": hub.status(),
                        "settings": public_settings(store.get()),
                    }
                )
                while True:
                    try:
                        item = await asyncio.wait_for(queue.get(), timeout=15)
                    except TimeoutError:
                        yield ": ping\n\n"
                        continue
                    yield _sse(item)
            finally:
                hub.unsubscribe(queue)

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/")
    def index() -> FileResponse:
        return FileResponse(
            root / "web" / "index.html",
            headers={"Cache-Control": "no-store, max-age=0"},
        )

    # 卡片渲染器（feed.js）跟页面一起放在 web/ 下，由 /assets 挂载直接发出去
    app.mount("/assets", StaticFiles(directory=root / "web"), name="assets")
    return app


def serve() -> None:
    import uvicorn

    logger.info("本地页面 http://{}:{}/", _LISTEN_HOST, _LISTEN_PORT)
    uvicorn.run(
        create_app(),
        host=_LISTEN_HOST,
        port=_LISTEN_PORT,
        log_config=None,
        access_log=False,
    )
