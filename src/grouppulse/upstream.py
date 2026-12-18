"""连接本机 WeChatDataAnalysis 的实时消息流。"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Callable
from typing import Any
from urllib.parse import quote, urlencode

import httpx
from loguru import logger

from .calls import chain_key
from .config import SettingsStore
from .direct import DirectSource, direct_backfill, direct_disabled, direct_stream
from .http import client as http_client
from .hub import Hub
from .normalize import extract_groups, normalize_message_event
from .peaks import annotate_token_peaks, reconcile_live_peak, resolve_contract_base
from .store import KEEP_SECONDS
from .surge import WINDOW_SECONDS, surge_key
from .tokens import TokenIndex, format_mcap, needs_token_refresh
from .wechatdb import WeChatDB

_SESSION_TIMEOUT = httpx.Timeout(8.0, connect=3.0)
_POLL_MS = 300
# WDA 每轮拉取约 1.8 CPU 秒，库写入密集时不限频会持续占满一个多核。
_PULL_MIN_GAP = 1.5
_DIRECT_RETRY = 30.0


def parse_sse_block(block: str) -> dict[str, Any] | None:
    data_lines: list[str] = []
    for line in block.splitlines():
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if not data_lines:
        return None
    try:
        payload = json.loads("\n".join(data_lines))
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    return payload


def _message_stream_url(settings: dict[str, Any]) -> str:
    base = str(settings["upstream_base"]).rstrip("/")
    query = {"include_sent": "false", "interval_ms": str(_POLL_MS)}
    return f"{base}/api/chat/realtime/messages?{urlencode(query)}"


def _change_stream_url(settings: dict[str, Any]) -> str:
    base = str(settings["upstream_base"]).rstrip("/")
    query = {"interval_ms": str(_POLL_MS), "scope": "chat"}
    return f"{base}/api/chat/realtime/stream?{urlencode(query)}"


def _stream_urls(settings: dict[str, Any]) -> list[str]:
    return [_message_stream_url(settings)]


def _describe_failure(exc: BaseException) -> str:
    if isinstance(exc, httpx.ConnectError):
        return "本机 10392 端口没有服务。请确认 WeChatDataAnalysis 窗口还开着。"
    if isinstance(exc, httpx.HTTPStatusError):
        status = int(exc.response.status_code)
        if status == 404:
            return "账号已检测到，密钥还没提取。请点当前账号旁边的「解密提取」。"
        return f"微信数据服务返回 {status}，正在重试。"
    return "微信数据服务暂时连不上，正在重试。"


def _allowed(settings: dict[str, Any], conversation_id: str) -> bool:
    # Telegram 的群是登录时单独勾的（见 telegram_setup），不走微信群那套来源筛选
    if str(conversation_id).startswith("tg:"):
        return True
    groups = list(settings.get("groups") or [])
    if not groups:
        return conversation_id.endswith("@chatroom")
    return conversation_id in {str(item["id"]) for item in groups}


def apply_display(card: dict[str, Any], settings: dict[str, Any]) -> dict[str, Any]:
    conversation_id = str(card.get("conversationId") or "")
    sender = str(card.get("senderUsername") or "")
    original_name = str(card.get("senderName") or "群成员")
    original_group = str(card.get("conversationName") or "")
    if original_group.endswith("@chatroom"):
        original_group = ""
    remark_name = str((settings.get("user_remarks") or {}).get(sender) or "")
    remark_group = str((settings.get("group_remarks") or {}).get(conversation_id) or "")
    watched_name = ""
    for item in settings.get("groups") or []:
        if item["id"] == conversation_id and item.get("name"):
            watched_name = str(item["name"])
            break
    display_group = remark_group or watched_name or original_group or "未命名群"
    card["displayName"] = remark_name or original_name
    card["displayGroup"] = display_group
    card["nameRemarked"] = bool(remark_name)
    card["groupRemarked"] = bool(remark_group)
    card["originalName"] = original_name if remark_name and remark_name != original_name else ""
    card["originalGroup"] = (
        original_group if remark_group and remark_group != original_group else ""
    )
    card["starred"] = sender in {str(item) for item in settings.get("starred_users") or []}
    if sender:
        card["avatarUrl"] = f"/api/avatar?username={quote(sender)}"
    else:
        card["avatarUrl"] = ""
    quote_user = str(card.get("quoteUsername") or "")
    if quote_user:
        card["quoteAvatarUrl"] = f"/api/avatar?username={quote(quote_user)}"
    else:
        card["quoteAvatarUrl"] = ""
    return card


async def fetch_upstream_groups(upstream_base: str) -> list[dict[str, str]]:
    url = f"{upstream_base.rstrip('/')}/api/chat/sessions"
    response = await http_client().get(
        url, params={"source": "realtime"}, timeout=_SESSION_TIMEOUT
    )
    response.raise_for_status()
    return extract_groups(response.json())


def _head_token(
    tokens: list[dict[str, Any]], head_address: str = ""
) -> dict[str, Any] | None:
    """`resolve_many` 会丢掉查不到的空槽位，所以 tokens[0] 不一定是卡片第一个 CA。"""
    key = _address_key(head_address)
    if not key:
        return tokens[0] if tokens else None
    for token in tokens:
        if _address_key(str(token.get("address") or "")) == key:
            return token
    return None


def annotate_calls(
    index: TokenIndex,
    card_id: str,
    tokens: list[dict[str, Any]],
    head_address: str = "",
    *,
    snapshot: dict[str, Any] | None = None,
    card_at: int = 0,
) -> list[dict[str, Any]]:
    """给卡片上的主合约标上「首发时间 / 基准市值 / 现在几倍」。

    只有主合约（卡片第一个地址）带这个信息，一张卡片只挂一行，免得刷屏。
    基准市值取第一次发现 CA 时的有效市值；缺价时由后续补峰阶段回补，
    调用索引只作为没有本地快照时的兼容退路。
    """
    calls = getattr(index, "calls", None)
    if calls is None or not tokens:
        return tokens
    head = _head_token(tokens, head_address)
    if head is None:
        return tokens
    if head.get("kind") == "wallet":
        return tokens
    address = str(head.get("address") or "")
    chain = str(head.get("chain") or "")
    mcap = _number(head.get("marketCap"))
    if address and card_at:
        mark_seen = getattr(calls, "mark_seen", None)
        if callable(mark_seen):
            mark_seen(address, card_at, chain=chain)
    snapshot = snapshot or {}
    snapshot_mcap = _number(snapshot.get("baseMcap"))
    if snapshot_mcap > 0:
        first_at = int(snapshot.get("firstAt") or 0)
        base_at = int(snapshot.get("baseAt") or first_at)
        baseline = snapshot_mcap
        is_first = bool(
            first_at
            and card_at
            and abs(int(card_at) - first_at) <= 2
        )
        call = {
            "at": first_at,
            "baseAt": base_at,
            "baseMcap": round(baseline, 2),
            "mcapText": format_mcap(baseline),
            "nowText": format_mcap(mcap) if mcap else "",
            "multiple": (
                round(mcap / baseline, 2)
                if mcap and baseline and not is_first
                else 0.0
            ),
            "first": is_first,
            "baseSource": (
                "group"
                if first_at and base_at <= first_at
                else "first_local"
            ),
        }
        out = list(tokens)
        for position, token in enumerate(out):
            if token is head:
                out[position] = {**head, "call": call}
                break
        return out
    # 首发已有记录但当时没拿到市值：先保留真正的 firstAt。补峰阶段随后会用
    # 发现后最早的市值 K 线补齐基准，不能退回 calls.json 把第二次提及当首发。
    snapshot_first = int(snapshot.get("firstAt") or 0)
    if snapshot_first:
        is_first = bool(
            card_at and abs(int(card_at) - snapshot_first) <= 2
        )
        out = list(tokens)
        for position, token in enumerate(out):
            if token is head:
                out[position] = {
                    **head,
                    "call": {
                        "at": snapshot_first,
                        "baseAt": 0,
                        "mcapText": "",
                        "nowText": format_mcap(mcap) if mcap else "",
                        "multiple": 0.0,
                        "first": is_first,
                        "baseSource": "pending",
                    },
                }
                break
        return out
    # 第一次查到是"未知代币"的不算数：连记录都不建，等真查到行情的那次才起算。
    # 否则基准会是一个空值，后面的倍数全废。
    if not address or not mcap:
        return tokens
    record = calls.touch(
        address,
        card_id,
        now=float(card_at or time.time()),
        chain=chain,
    )
    if not record:
        return tokens
    baseline = _number(record.get("mcap"))
    if not baseline:
        calls.set_mcap(
            address,
            mcap,
            chain=chain,
            quote_at=int(head.get("quoteAt") or 0),
        )
        baseline = mcap
    is_first = str(record.get("card") or "") == str(card_id)
    multiple = mcap / baseline if (mcap and baseline and not is_first) else 0.0
    out = list(tokens)
    for position, token in enumerate(out):
        if token is head:
            out[position] = {
                **head,
                "call": {
                    "at": int(record.get("at") or 0),
                    "baseAt": int(record.get("at") or 0),
                    "mcapText": format_mcap(baseline) if baseline else "",
                    "nowText": format_mcap(mcap) if mcap else "",
                    "multiple": round(multiple, 2),
                    "first": is_first,
                    "baseSource": "group",
                },
            }
            break
    return out


def _richer(
    previous: list[dict[str, Any]] | None,
    fresh: list[dict[str, Any]],
    *,
    keep_missing: bool = False,
) -> list[dict[str, Any]]:
    """新结果不如旧的时，保留旧的。

    这条是必须的：行情接口会限频（429），一次并发太多就会查不到，然后把
    "未知代币"这种空结果写回去，把之前查好的代币名和市值冲掉——刷新页面
    就再也看不到了。宁可留着旧数据，也不能用空的覆盖。
    """
    if not previous:
        return fresh
    def identity(item: dict[str, Any]) -> tuple[str, str]:
        return (
            chain_key(str(item.get("chain") or "")),
            _address_key(str(item.get("address") or "")),
        )

    def merge(old: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
        fresh_ok = bool(item.get("symbol")) or _number(item.get("marketCap")) > 0
        old_ok = bool(old.get("symbol")) or _number(old.get("marketCap")) > 0
        if old_ok and not fresh_ok:
            return old
        merged = dict(item)
        # 行情失败或降级到 Dex 时，别把已经查好的底池信息和峰值冲掉。
        for field in (
            "peak",
            "call",
            "poolQuote",
            "poolType",
            "launchpad",
            "initialLiquidity",
            "initialLiquidityText",
            "securityStatus",
            "securityCheckedAt",
        ):
            if old.get(field) and not merged.get(field):
                merged[field] = old[field]
        return merged

    remaining = [item for item in fresh if isinstance(item, dict)]
    used: set[int] = set()
    out: list[dict[str, Any]] = []
    for old in previous:
        if not isinstance(old, dict):
            continue
        old_key = identity(old)
        match = next(
            (
                (position, item)
                for position, item in enumerate(remaining)
                if position not in used and identity(item) == old_key
            ),
            None,
        )
        if match is None and old_key[1]:
            same_address = [
                (position, item)
                for position, item in enumerate(remaining)
                if position not in used
                and identity(item)[1] == old_key[1]
                and (
                    not old_key[0]
                    or not identity(item)[0]
                )
            ]
            if len(same_address) == 1:
                match = same_address[0]
        if match is None:
            if keep_missing:
                out.append(old)
            continue
        position, item = match
        used.add(position)
        out.append(merge(old, item))
    out.extend(item for position, item in enumerate(remaining) if position not in used)
    return out


def _number(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _address_key(address: str) -> str:
    text = str(address or "").strip()
    return text.lower() if text[:2].lower() == "0x" else text


async def _enrich_card(
    index: TokenIndex,
    hub: Hub,
    card_id: str,
    cas: list[dict[str, Any]],
    previous: list[dict[str, Any]] | None = None,
    *,
    card: dict[str, Any] | None = None,
) -> None:
    head_address = ""
    card_at = 0
    if card is not None:
        addresses = card.get("addresses") or []
        head_address = str(addresses[0] if addresses else "")
        card_at = int(card.get("createTime") or 0)
    snapshot: dict[str, Any] = {}
    if head_address and card is not None:
        try:
            snapshot = await asyncio.to_thread(
                hub.persist.contract_snapshot, head_address
            )
        except Exception:  # noqa: BLE001 - 本地快照失败时退回旧调用索引
            snapshot = {}

    cached_token = snapshot.get("token") if isinstance(snapshot, dict) else None
    previous_has_data = any(
        isinstance(item, dict)
        and _address_key(str(item.get("address") or "")) == _address_key(head_address)
        and (item.get("symbol") or _number(item.get("marketCap")) > 0)
        for item in (previous or [])
    )
    if (
        isinstance(cached_token, dict)
        and cached_token
        and not previous_has_data
    ):
        seeded = dict(cached_token)
        if seeded.get("kind") != "wallet":
            seeded["localCached"] = True
        await hub.patch_async(
            card_id,
            {
                "tokenCards": annotate_calls(
                    index,
                    card_id,
                    [seeded],
                    head_address,
                    snapshot=snapshot,
                    card_at=card_at,
                )
            },
        )

    def push_partial(tokens: list[dict[str, Any]]) -> None:
        if tokens:
            merged = _richer(previous, tokens, keep_missing=True)
            hub.patch(
                card_id,
                {
                    "tokenCards": annotate_calls(
                        index,
                        card_id,
                        merged,
                        head_address,
                        snapshot=snapshot,
                        card_at=card_at,
                    )
                },
            )

    try:
        async with index.prioritized(), index.gmgn_only():
            tokens = await index.resolve_many(cas, on_partial=push_partial)
            if not tokens:
                return
            merged = _richer(previous, tokens)
            annotated = annotate_calls(
                index,
                card_id,
                merged,
                head_address,
                snapshot=snapshot,
                card_at=card_at,
            )
            annotated = await annotate_token_peaks(index, hub.persist, annotated)
            await hub.patch_async(card_id, {"tokenCards": annotated})
    except Exception as exc:
        logger.info("代币信息补全失败: {}", type(exc).__name__)


_POLL_INTERVAL = 15.0
_MAX_WATCHLIST = 60
_SURGE_CHECK_CONCURRENCY = 4
_MAX_SURGE_QUOTE_FALLBACKS = 8
_SURGE_MIN_SOL_LIQUIDITY = 500.0
_SURGE_MAX_SELL_TAX = 50.0


def _percent(value: Any) -> float:
    return _number(str(value or "").strip().rstrip("%"))


def _surge_security_allows(
    *,
    chain: str,
    stats: dict[str, Any],
    security: dict[str, Any] | None,
    card_honeypot: Any = "",
    card_sell_tax: Any = 0,
) -> bool:
    """异动播报沿用排行榜的安全门槛：EVM 必须明确不是貔貅，Solana 用底池兜底。"""
    security = security or {}
    verdict = str(security.get("honeypot") or "").lower()
    if verdict == "yes" or str(card_honeypot or "").lower() == "yes":
        return False
    sell_tax = max(
        _number(security.get("sellTax")),
        _percent(card_sell_tax),
    )
    if sell_tax >= _SURGE_MAX_SELL_TAX:
        return False
    is_solana = str(chain or "").lower() in {"sol", "solana"}
    if not is_solana and verdict != "no":
        # null / 空 / 查询失败都算未知；EVM 不能把“没查出来”当成安全。
        return False
    liquidity = _number(stats.get("liquidity"))
    if is_solana:
        # Solana 没有 EVM 的 honeypot 字段，按排行榜规则用当前底池兜底。
        return liquidity >= _SURGE_MIN_SOL_LIQUIDITY
    return not (0 < liquidity < _SURGE_MIN_SOL_LIQUIDITY)


def _group_recent_mentions(
    mentions: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for row in mentions:
        key = surge_key(str(row.get("address") or ""), str(row.get("chain") or ""))
        if key:
            groups.setdefault(key, []).append(row)
    # 同一 CA 可能先以“未定链”出现、随后又带链出现；只有唯一一条链时合并两者，
    # 多链同名地址仍保持分开，避免把别的链误并进来。
    for key in list(groups):
        if ":" in key:
            continue
        related = [candidate for candidate in groups if candidate.endswith(f":{key}")]
        if len(related) == 1:
            target = related[0]
            groups[target] = groups[target] + groups.pop(key)
            groups[target].sort(key=lambda row: int(row.get("at") or 0))
    return groups


async def _surge_fallback_stats(
    token_index: TokenIndex,
    address: str,
    chain: str,
) -> dict[str, Any]:
    """K 线不可用时用 GMGN/Dex 兜底，但沿用短期缓存保护 CA 查询配额。"""
    stats = await token_index.quick_stats(address, chain, fresh=True)
    return stats if isinstance(stats, dict) else {}


async def _surge_confirm_stats(
    token_index: TokenIndex,
    address: str,
    chain: str,
) -> dict[str, Any]:
    """异动命中后的发布确认绕过排行榜的 60 秒旧缓存。"""
    confirm = getattr(token_index, "surge_confirm_stats", None)
    if callable(confirm):
        stats = await confirm(address, chain)
    else:
        stats = await token_index.quick_stats(address, chain, fresh=True)
    return stats if isinstance(stats, dict) else {}


async def _refresh_surge_origin(
    hub: Hub,
    token_index: TokenIndex,
    persist: Any,
    *,
    card_id: str,
    token: dict[str, Any],
    snapshot: dict[str, Any],
    alert: dict[str, Any],
) -> None:
    """后台补历史首发价；异动卡先发布，不再让慢行情拖住提示。"""
    try:
        base = await resolve_contract_base(
            token_index,
            persist,
            token,
            snapshot,
        )
        first_at = int(base.get("firstAt") or snapshot.get("firstAt") or 0)
        if not first_at:
            return
        updated = dict(alert)
        first_mcap = _number(base.get("baseMcap"))
        updated.update(
            {
                "firstAt": first_at,
                "firstMcap": round(first_mcap, 2) if first_mcap > 0 else 0,
                "baseStatus": str(base.get("status") or ""),
            }
        )
        await hub.patch_async(card_id, {"surge": updated})
    except Exception as exc:  # noqa: BLE001 - 首发补充失败不影响已经发布的异动
        logger.info("异动首发基准补全失败: {}", type(exc).__name__)


async def _evaluate_surge_candidate(
    hub: Hub,
    token_index: TokenIndex,
    persist: Any,
    candidate: tuple[
        str,
        list[dict[str, Any]],
        dict[str, Any],
        dict[str, Any],
        str,
        str,
    ],
    *,
    fallback_lock: asyncio.Lock,
    fallback_budget: list[int],
) -> tuple[int, int, int]:
    """检查一个 CA，返回 (已检查, 已插入, 二次确认拦截) 计数。"""
    key, rows, latest, card_row, address, chain = candidate
    current = getattr(token_index, "kline_mcap_now", None)
    stats = await current(address, chain) if callable(current) else {}
    if not isinstance(stats, dict) or _number(stats.get("mcap")) <= 0:
        async with fallback_lock:
            if fallback_budget[0] >= _MAX_SURGE_QUOTE_FALLBACKS:
                return (0, 0, 0)
            fallback_budget[0] += 1
        stats = await _surge_fallback_stats(token_index, address, chain)
    if not stats or _number(stats.get("mcap")) <= 0:
        return (0, 0, 0)

    checked_at = int(time.time())
    token = dict(card_row.get("token") or {})
    honeypot = str(
        card_row.get("honeypot") or latest.get("honeypot") or token.get("honeypot") or ""
    )
    alert = token_index.surge.check(
        key=key,
        address=address,
        chain=chain,
        symbol=str(stats.get("symbol") or token.get("symbol") or ""),
        at=checked_at,
        mcap=_number(stats.get("mcap")),
        price=_number(stats.get("price")),
        mentions=rows,
        honeypot=honeypot,
        sell_tax=card_row.get("sellTax") or latest.get("sellTax") or token.get("sellTax") or 0,
    )
    if alert is None:
        return (1, 0, 0)

    # 分钟 K 线只负责发现候选；发布前必须用新的 token info 再确认一次。
    # 命中阈值本来就少见，不能因为排行榜 quick_stats 的 60 秒缓存而继续等待。
    detail = await _surge_confirm_stats(token_index, address, chain)
    if not detail or _number(detail.get("mcap")) <= 0:
        return (1, 0, 1)
    stats = {**stats, **detail}
    confirmed_at = int(time.time())
    confirmed = token_index.surge.check(
        key=key,
        address=address,
        chain=chain,
        symbol=str(stats.get("symbol") or token.get("symbol") or ""),
        at=confirmed_at,
        mcap=_number(stats.get("mcap")),
        price=_number(stats.get("price")),
        mentions=rows,
        honeypot=honeypot,
        sell_tax=card_row.get("sellTax") or latest.get("sellTax") or token.get("sellTax") or 0,
    )
    if confirmed is None:
        return (1, 0, 1)
    alert = confirmed
    try:
        security = await token_index.security_verdict(address, chain)
    except Exception:  # noqa: BLE001 - 单币安全查询失败不能拖垮整轮轮询
        security = {}
    if not _surge_security_allows(
        chain=chain,
        stats=stats,
        security=security,
        card_honeypot=honeypot,
        card_sell_tax=card_row.get("sellTax")
        or latest.get("sellTax")
        or token.get("sellTax")
        or 0,
    ):
        return (1, 0, 0)

    token.update(
        {
            "address": address,
            "chain": chain,
            "symbol": stats.get("symbol") or token.get("symbol") or "TOKEN",
            "name": stats.get("name") or token.get("name") or "",
            "marketCap": _number(stats.get("mcap")),
            "marketCapText": format_mcap(_number(stats.get("mcap"))),
            "priceUsd": str(stats.get("price") or ""),
            "poolQuote": str(
                stats.get("poolQuote") or token.get("poolQuote") or ""
            ),
            "poolType": str(stats.get("poolType") or token.get("poolType") or ""),
            "launchpad": str(
                stats.get("launchpad") or token.get("launchpad") or ""
            ),
        }
    )
    snapshot: dict[str, Any] = {}
    snapshot_reader = getattr(persist, "contract_snapshot", None)
    if callable(snapshot_reader):
        try:
            snapshot = await asyncio.to_thread(snapshot_reader, address, chain=chain)
        except Exception:  # noqa: BLE001 - 首发行缺失不影响异动主信息
            snapshot = {}
    first_at = 0
    first_mcap = 0.0
    base_status = ""
    if snapshot:
        try:
            base = await resolve_contract_base(
                token_index,
                persist,
                token,
                snapshot,
                now=confirmed_at,
                allow_remote=False,
                allow_gmgn=False,
            )
        except Exception:  # noqa: BLE001 - 首发基准查询失败仍可发异动卡
            base = {}
        first_at = int(base.get("firstAt") or snapshot.get("firstAt") or 0)
        first_mcap = _number(base.get("baseMcap"))
        base_status = str(base.get("status") or "")
    alert.update(
        {
            "firstAt": first_at,
            "firstMcap": round(first_mcap, 2) if first_mcap > 0 else 0,
            "baseStatus": base_status,
        }
    )
    token.pop("call", None)
    published_at = int(time.time())
    token = reconcile_live_peak(token, now=published_at)
    card = {
        "id": f"surge-auto:{uuid.uuid4().hex}",
        "conversationId": str(latest.get("conv") or "system:surge"),
        "conversationName": str(latest.get("convName") or "市值异动"),
        "senderUsername": "system:surge",
        "senderName": "群脉异动",
        "displayName": "群脉异动",
        "displayGroup": str(latest.get("convName") or "市值异动"),
        "createTime": published_at,
        "receivedAt": int(time.time() * 1000),
        "text": "",
        "addresses": [address],
        "cas": [{"address": address, "chain": chain, "kind": "token"}],
        "tokenCards": [token],
        "surge": alert,
        "synthetic": "surge",
    }
    publish_async = getattr(hub, "publish_async", None)
    published = (
        await publish_async(card)
        if callable(publish_async)
        else hub.publish(card)
    )
    if not published:
        return (1, 0, 0)
    if first_at and first_mcap <= 0:
        schedule = getattr(token_index, "schedule_enrichment", None)
        if callable(schedule):
            schedule(
                _refresh_surge_origin(
                    hub,
                    token_index,
                    persist,
                    card_id=str(card["id"]),
                    token=dict(token),
                    snapshot=snapshot,
                    alert=dict(alert),
                ),
                priority="backfill",
                key=f"surge-origin:{card['id']}",
            )
    token_index.surge.mark_alert(
        key,
        published_at,
        mcap=float(alert.get("toMcap") or 0),
        price=_number(alert.get("toPrice")),
        from_user=str(alert.get("fromUser") or ""),
        from_conv=str(alert.get("fromConv") or ""),
    )
    return (1, 1, 0)


async def surge_poll_once(
    hub: Hub,
    token_index: TokenIndex,
    settings_provider: Callable[[], dict[str, Any]] | None = None,
) -> int:
    """扫一遍最近 10 分钟的聊天提及，给所有命中的 CA 各插一张独立卡。"""
    persist = getattr(hub, "persist", None)
    if persist is None:
        return 0
    now = int(time.time())
    mentions = await asyncio.to_thread(
        persist.recent_ca_mentions, now - WINDOW_SECONDS, now
    )
    settings = settings_provider() if settings_provider else {}
    blocked_groups = {str(item) for item in settings.get("blocked_groups") or []}
    blocked_users = {str(item) for item in settings.get("blocked_users") or []}
    blocked_cas = {_address_key(str(item)) for item in settings.get("blocked_cas") or []}
    group_users = settings.get("group_users") or {}

    def allowed(row: dict[str, Any]) -> bool:
        if str(row.get("conv") or "") in blocked_groups:
            return False
        sender = str(row.get("sender") or "")
        if sender in blocked_users:
            return False
        listeners = group_users.get(str(row.get("conv") or ""))
        if listeners is not None and sender not in listeners:
            return False
        return _address_key(str(row.get("address") or "")) not in blocked_cas

    mentions = [row for row in mentions if allowed(row)]
    groups = _group_recent_mentions(mentions)
    if not groups:
        return 0
    candidates = []
    for key, rows in sorted(
        groups.items(),
        key=lambda kv: max(int(item.get("at") or 0) for item in kv[1]),
        reverse=True,
    ):
        latest = rows[-1]
        card_row = next(
            (
                row
                for row in reversed(rows)
                if (row.get("token") or {}).get("address")
            ),
            latest,
        )
        address = str(latest.get("address") or "")
        if not address:
            continue
        if not any(_number(item.get("mcap")) > 0 for item in rows):
            continue
        chain = str(latest.get("chain") or card_row.get("chain") or "")
        if not chain:
            continue
        candidates.append((key, rows, latest, card_row, address, chain))
    dropped = max(0, len(candidates) - _MAX_WATCHLIST)
    if dropped:
        logger.info("异动 watchlist 超过上限，丢弃 {} 个较旧 CA", dropped)
    fallback_lock = asyncio.Lock()
    fallback_budget = [0]
    semaphore = asyncio.Semaphore(_SURGE_CHECK_CONCURRENCY)

    async def run(candidate: tuple[Any, ...]) -> tuple[int, int, int]:
        try:
            async with semaphore:
                return await _evaluate_surge_candidate(
                    hub,
                    token_index,
                    persist,
                    candidate,
                    fallback_lock=fallback_lock,
                    fallback_budget=fallback_budget,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - 单个 CA 失败不能中断整轮
            logger.info(
                "异动检查失败 {}: {}",
                str(candidate[0]).split(":", 1)[-1][:10],
                type(exc).__name__,
            )
            return (0, 0, 0)

    results = await asyncio.gather(
        *(run(candidate) for candidate in candidates[:_MAX_WATCHLIST])
    )
    checked = sum(item[0] for item in results)
    inserted = sum(item[1] for item in results)
    confirmation_rejected = sum(item[2] for item in results)
    if inserted or confirmation_rejected:
        logger.info(
            "市值异动自动检测: 检查 {} 个 CA，插入 {} 张卡，二次确认拦截 {} 个",
            checked,
            inserted,
            confirmation_rejected,
        )
    return inserted


async def surge_poll_loop(
    hub: Hub,
    token_index: TokenIndex,
    stop: asyncio.Event,
    settings_provider: Callable[[], dict[str, Any]] | None = None,
) -> None:
    """按固定起点节拍轮询；扫描耗时不会累积到下一轮。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time()
    while not stop.is_set():
        try:
            await surge_poll_once(hub, token_index, settings_provider)
        except Exception as exc:
            logger.info("市值异动轮询失败: {}", type(exc).__name__)
        deadline += _POLL_INTERVAL
        delay = max(0.0, deadline - loop.time())
        if delay <= 0:
            # 一轮已经超时，不连补已经错过的多个节拍。
            deadline = loop.time()
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            pass


def _prepare_ingest_card(
    card: dict[str, Any] | None,
    settings_store: SettingsStore,
    *,
    settings_snapshot: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if card is None:
        return None
    # 历史回填会一次处理很多条消息，由调用方复用同一份设置，避免逐条深拷贝。
    settings = settings_snapshot if settings_snapshot is not None else settings_store.get()
    if not _allowed(settings, str(card["conversationId"])):
        return None
    known = {item["id"]: item.get("name") or "" for item in settings.get("groups") or []}
    custom_name = known.get(str(card["conversationId"]))
    if custom_name:
        card["conversationName"] = custom_name
    apply_display(card, settings)
    return card


def _schedule_card_enrichment(
    card: dict[str, Any],
    hub: Hub,
    token_index: TokenIndex,
    *,
    enrich: bool,
    notify: bool,
) -> None:
    if card.get("cas") and enrich:
        token_index.schedule_enrichment(
            _enrich_card(
                token_index,
                hub,
                str(card["id"]),
                list(card["cas"]),
                card=card,
            ),
            priority="live" if notify else "backfill",
            key=f"card:{card['id']}",
        )


async def _ingest_card_async(
    card: dict[str, Any] | None,
    settings_store: SettingsStore,
    hub: Hub,
    token_index: TokenIndex,
    *,
    notify: bool = True,
    enrich: bool = True,
    defer_mentions: bool = False,
    settings_snapshot: dict[str, Any] | None = None,
) -> bool:
    card = _prepare_ingest_card(
        card,
        settings_store,
        settings_snapshot=settings_snapshot,
    )
    if card is None:
        return False
    published = await hub.publish_async(
        card,
        notify=notify,
        defer_mentions=defer_mentions,
    )
    if published:
        _schedule_card_enrichment(
            card,
            hub,
            token_index,
            enrich=enrich,
            notify=notify,
        )
    return published


async def _ingest_raw_message_async(
    message: dict[str, Any],
    username: str,
    conversation_name: str,
    settings_store: SettingsStore,
    hub: Hub,
    token_index: TokenIndex,
) -> None:
    card = normalize_message_event(
        {
            "type": "message",
            "username": username,
            "conversationName": conversation_name,
            "message": message,
        }
    )
    await _ingest_card_async(
        card,
        settings_store,
        hub,
        token_index,
        defer_mentions=True,
    )


async def _pull_watched_groups(
    client: httpx.AsyncClient,
    settings: dict[str, Any],
    settings_store: SettingsStore,
    hub: Hub,
    token_index: TokenIndex,
) -> None:
    groups = list(settings.get("groups") or [])
    if not groups:
        return
    base = str(settings["upstream_base"]).rstrip("/")
    for group in groups:
        username = str(group.get("id") or "")
        if not username.endswith("@chatroom"):
            continue
        try:
            # 以前固定只取最近 20 条，群里一爆发就会漏消息；现在从库里
            # 最新一条接着往回翻，直到补上缺口或碰到 12 小时边界。
            since = max(
                int(time.time()) - KEEP_SECONDS,
                hub.stored_latest(username) - 1,
            )
            payload_messages = await fetch_group_history(base, username, since)
        except Exception as exc:
            logger.info("增量拉取失败: {}", type(exc).__name__)
            continue
        name = str(group.get("name") or "")
        # fetch_group_history 返回“新到旧”，入库要按“旧到新”，否则前端
        # unshift 之后同一批消息的视觉顺序会反过来。
        for item in reversed(payload_messages):
            if isinstance(item, dict):
                await _ingest_raw_message_async(
                    item,
                    username,
                    name,
                    settings_store,
                    hub,
                    token_index,
                )


async def _read_sse(
    client: httpx.AsyncClient,
    url: str,
    stop: asyncio.Event,
    on_payload,
) -> None:
    async with client.stream("GET", url) as response:
        if response.status_code >= 400:
            await response.aread()
        response.raise_for_status()
        buffer = ""
        async for chunk in response.aiter_text():
            if stop.is_set():
                return
            buffer += chunk
            while "\n\n" in buffer:
                block, buffer = buffer.split("\n\n", 1)
                payload = parse_sse_block(block)
                if payload is None:
                    continue
                await on_payload(payload)


async def _consume_stream(
    client: httpx.AsyncClient,
    url: str,
    hub: Hub,
    settings_store: SettingsStore,
    stop: asyncio.Event,
    token_index: TokenIndex,
) -> None:
    hub.set_status("live", "已订阅本机微信消息（SSE），300ms 扫描会话游标")

    async def on_payload(payload: dict[str, Any]) -> None:
        if payload.get("type") != "message":
            return
        await _ingest_card_async(
            normalize_message_event(payload),
            settings_store,
            hub,
            token_index,
            defer_mentions=True,
        )

    await _read_sse(client, url, stop, on_payload)


async def fetch_group_history(
    upstream_base: str,
    username: str,
    cutoff: int,
    limit_total: int | None = None,
) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    offset = 0
    timeout = httpx.Timeout(20.0, connect=5.0)
    client = http_client()
    # 没有硬编码的 1500 条上限：按 offset 一直翻到 12 小时边界。
    # 给一个很大的安全阀，防止上游 hasMore 异常时无限循环。
    hard_limit = 100_000
    while (limit_total is None or len(collected) < limit_total) and len(collected) < hard_limit:
        response = await client.get(
            f"{upstream_base.rstrip('/')}/api/chat/messages",
            params={
                "username": username,
                "limit": 200,
                "offset": offset,
                "order": "desc",
                "source": "realtime",
            },
            timeout=timeout,
        )
        response.raise_for_status()
        payload = response.json()
        batch = [item for item in (payload.get("messages") or []) if isinstance(item, dict)]
        if not batch:
            break
        stop_page = False
        for item in batch:
            try:
                created = int(item.get("createTime") or 0)
            except (TypeError, ValueError):
                created = 0
            if created and created < cutoff:
                stop_page = True
                break
            collected.append(item)
        if stop_page or not payload.get("hasMore"):
            break
        offset += len(batch)
    return collected


# 启动后重补的合约卡片张数。回拉的起点是"库里最新一条"，所以已经在库里的卡片
# 不会被回拉经过，也就永远拿不到代币信息、"首发"和倍数——必须主动扫一次库。
_REENRICH_CARDS = 80
# 两张之间等这么久再发下一个请求。一张卡要打 search + info + security 三次，
# 限频贴着跑会把 IP 打到被封 5 分钟（0.4 秒和 1.0 秒都实测被封过），放慢一点。
# 实测 1.5 秒一张（每张 info+security 两次请求）还是会把 IP 打到封 5 分钟：
# 启动补数据本来就是最容易触发限频的动作，干脆放到 3 秒一张。
_REENRICH_INTERVAL = 3.0


def _recent_ca_cards(persist: Any, want: int) -> list[dict[str, Any]]:
    """从库里取最近的带合约卡片，新的在前。"""
    out: list[dict[str, Any]] = []
    before: int | None = None
    before_received: int | None = None
    before_id: str | None = None
    while len(out) < want:
        page, more = persist.page(
            limit=80,
            before=before,
            before_received=before_received,
            before_id=before_id,
            ca_only=True,
        )
        if not page:
            break
        out.extend(page)
        if not more:
            break
        last = page[-1]
        before = int(last.get("createTime") or 0)
        before_received = int(last.get("receivedAt") or 0)
        before_id = str(last.get("id") or "")
    return out[:want]


def _needs_reenrich(card: dict[str, Any], *, gmgn_ready: bool) -> bool:
    """启动重补只补"真的缺东西"的卡片。

    以前每次启动都把这 160 张挨个重查一遍（每张隔 0.4 秒），没配 GMGN Key 时
    等于白打 160 次 DexScreener，还是重启后那几分钟变慢的主因。
    规则：没代币信息的要补；GMGN 可用时，手上不是 GMGN 数据的都补（DexScreener 那版
    没有税率/貔貅，unresolved 是当时查不到）；已经是 GMGN 数据的跳过。
    """
    if not (card.get("cas") or []):
        return False
    tokens = card.get("tokenCards") or []
    if not tokens:
        return True
    if not gmgn_ready:
        return False
    return needs_token_refresh(card)


async def reenrich_recent(hub: Hub, token_index: TokenIndex | None) -> None:
    """启动后把库里最近的合约卡片重新富化一遍。

    不这么做的话：老卡片没代币信息、没"首发/倍数"；而且这个空结果已经写进库里了，
    刷新页面只会把空的再读出来一次——实时推送里看到过，一刷新就没了，就是这个原因。
    """
    persist = hub.persist
    if persist is None or token_index is None:
        return
    try:
        cards = await asyncio.to_thread(_recent_ca_cards, persist, _REENRICH_CARDS)
    except Exception as exc:
        logger.info("取最近合约卡片失败: {}", type(exc).__name__)
        return
    gmgn_ready = await token_index.ready()
    cards = [card for card in cards if _needs_reenrich(card, gmgn_ready=gmgn_ready)]
    # 一次启动最多补前几张：剩下的等它们再出现在页面上时按需补。
    # 2026-10 起 GMGN 的限频非常紧，一次 20 多张（每张 info+security）就会吃到
    # 5 分钟封禁，顺带把排行榜和卡片都拖成"未知代币"。
    cards = cards[:8]
    logger.info("启动后重补 {} 张合约卡片的代币信息", len(cards))
    for card in cards:
        card_id = str(card.get("id") or "")
        cas = card.get("cas") or []
        if not card_id or not cas:
            continue
        token_index.schedule_enrichment(
            _enrich_card(
                token_index,
                hub,
                card_id,
                list(cas),
                card.get("tokenCards") or [],
            ),
            priority="backfill",
            key=f"card:{card_id}",
        )
        # 放慢节奏：一次把 160 个请求并发打出去会被行情接口限频，
        # 限频之后查不到 → 空结果覆盖好数据，刷新页面代币信息就没了。
        await asyncio.sleep(_REENRICH_INTERVAL)


async def _backfill_card_async(
    message: dict[str, Any],
    username: str,
    name: str,
    settings: dict[str, Any],
    hub: Hub,
) -> None:
    card = normalize_message_event(
        {
            "type": "message",
            "username": username,
            "conversationName": name,
            "message": message,
        }
    )
    if card is None or not _allowed(settings, username):
        return
    known = {item["id"]: item.get("name") or "" for item in settings.get("groups") or []}
    if known.get(username):
        card["conversationName"] = known[username]
    apply_display(card, settings)
    await hub.publish_async(card, notify=False)


def _backfill_cutoff(hub: Hub, username: str) -> int:
    # 同一秒可能有多条，往回多留 1 秒，重复的由 id 去重。
    return max(int(time.time()) - KEEP_SECONDS, hub.stored_latest(username) - 1)


async def _repair_images(reader: WeChatDB, hub: Hub) -> None:
    persist = hub.persist
    if persist is None:
        return
    fixed = 0
    for card_id in await asyncio.to_thread(persist.images_without_media):
        ref = await asyncio.to_thread(reader.image_ref, card_id)
        if not ref:
            continue
        media = "/api/wximg?ref=" + quote(ref, safe="")
        await hub.patch_async(
            card_id,
            {"mediaUrl": media, "mediaFullUrl": media + "&hd=1"},
            notify=False,
        )
        fixed += 1
        if fixed % 50 == 0:
            await asyncio.sleep(0)
    if fixed:
        logger.info("已给 {} 张旧图片卡片补上图片地址", fixed)
    stickers = 0
    for card_id in await asyncio.to_thread(persist.emoji_without_media):
        md5, url = await asyncio.to_thread(reader.emoji_media, card_id)
        if not md5 or not url:
            continue
        media = "/api/wxemoji?md5=" + quote(md5, safe="") + "&u=" + quote(url, safe="")
        await hub.patch_async(card_id, {"mediaUrl": media}, notify=False)
        stickers += 1
        if stickers % 50 == 0:
            await asyncio.sleep(0)
    if stickers:
        logger.info("已给 {} 条旧表情卡片补上贴纸地址", stickers)


async def backfill_history(
    settings_store: SettingsStore,
    hub: Hub,
    stop: asyncio.Event,
    direct: DirectSource | None = None,
    token_index: TokenIndex | None = None,
) -> None:
    settings = settings_store.get()
    groups = list(settings.get("groups") or [])
    reader = await direct.reader(str(settings["upstream_base"])) if direct else None
    if not groups:
        try:
            if reader is not None:
                groups = await asyncio.to_thread(reader.groups)
            else:
                groups = await fetch_upstream_groups(str(settings["upstream_base"]))
        except Exception as exc:
            logger.info("回拉会话列表失败: {}", type(exc).__name__)
            return
    rooms = [str(item.get("id") or "") for item in groups]
    rooms = [room for room in rooms if room.endswith("@chatroom")]
    if reader is not None:
        hub.set_status("connecting", "正在从本机微信库回拉近 12 小时记录")
        # 先把实时游标固定到当前尾部，再开始可能持续几十秒的历史回拉。
        # 否则某个群已经回拉完、实时游标尚未建立时的新消息会被 MAX(local_id) 跳过。
        try:
            await asyncio.to_thread(reader.prime_cursors)
        except Exception as exc:  # noqa: BLE001 - 固定失败仍继续回拉，实时流自己会建游标
            logger.info("固定直读实时游标失败: {}", type(exc).__name__)
        # 分阶段计时：重启后那几十秒到底花在哪儿，看日志才知道，别靠猜。
        started = time.perf_counter()
        try:
            await direct_backfill(
                reader,
                rooms,
                lambda room: _backfill_cutoff(hub, room),
                lambda message, room, name: _backfill_card_async(
                    message, room, name, settings, hub
                ),
                stop,
            )
        except Exception as exc:
            logger.info("直读回拉失败: {}", type(exc).__name__)
        logger.info(
            "历史回拉 {} 个群用时 {:.1f} 秒", len(rooms), time.perf_counter() - started
        )
        started = time.perf_counter()
        try:
            await _repair_images(reader, hub)
        except Exception as exc:
            logger.info("补图片地址失败: {}", type(exc).__name__)
        logger.info("补图片地址用时 {:.1f} 秒", time.perf_counter() - started)
        started = time.perf_counter()
        try:
            await reenrich_recent(hub, token_index)
        except Exception as exc:
            logger.info("重补代币信息失败: {}", type(exc).__name__)
        logger.info("重补代币信息用时 {:.1f} 秒", time.perf_counter() - started)
        hub.flush()
        logger.info("历史回拉完成（直读）")
        return
    hub.set_status("connecting", "正在从微信数据服务回拉近 12 小时记录")
    names = {str(item.get("id") or ""): str(item.get("name") or "") for item in groups}
    for username in rooms:
        if stop.is_set():
            return
        try:
            raw_messages = await fetch_group_history(
                str(settings["upstream_base"]), username, _backfill_cutoff(hub, username)
            )
        except Exception as exc:
            logger.info("回拉群历史失败: {}", type(exc).__name__)
            continue
        for index, message in enumerate(reversed(raw_messages)):
            await _backfill_card_async(
                message,
                username,
                names.get(username, ""),
                settings,
                hub,
            )
            if index % 20 == 0:
                await asyncio.sleep(0)
        hub.flush()
    logger.info("历史回拉完成")


async def _keep_loop(
    name: str,
    hub: Hub,
    stop: asyncio.Event,
    live: set[str],
    worker,
) -> None:
    delay = 1.0
    timeout = httpx.Timeout(None, connect=5.0)
    while not stop.is_set():
        try:
            async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
                live.add(name)
                hub.set_status("live", "已订阅微信库文件变更，有写入才拉最新群消息")
                await worker(client)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("实时通道中断 {}: {}", name, type(exc).__name__)
            live.discard(name)
            if not live:
                hub.set_status("error", _describe_failure(exc))
        finally:
            live.discard(name)
        if stop.is_set():
            return
        await _pause(delay, stop)
        delay = min(delay * 2, 15.0)


async def _stream_round(
    hub: Hub,
    settings_store: SettingsStore,
    stop: asyncio.Event,
    token_index: TokenIndex,
) -> None:
    live: set[str] = set()
    pull_event = asyncio.Event()
    pull_event.set()

    async def messages_worker(client: httpx.AsyncClient) -> None:
        settings = settings_store.get()
        await _consume_stream(
            client,
            _message_stream_url(settings),
            hub,
            settings_store,
            stop,
            token_index,
        )

    async def changes_worker(client: httpx.AsyncClient) -> None:
        settings = settings_store.get()

        async def on_payload(payload: dict[str, Any]) -> None:
            if payload.get("type") in {"ready", "change"}:
                pull_event.set()

        await _read_sse(client, _change_stream_url(settings), stop, on_payload)

    async def pull_worker() -> None:
        last = 0.0
        client = http_client()
        while not stop.is_set():
            try:
                await asyncio.wait_for(pull_event.wait(), timeout=1.0)
            except TimeoutError:
                continue
            except asyncio.CancelledError:
                raise
            wait = last + _PULL_MIN_GAP - time.time()
            if wait > 0:
                await _pause(wait, stop)
            pull_event.clear()
            last = time.time()
            settings = settings_store.get()
            if not settings.get("groups"):
                continue
            try:
                await _pull_watched_groups(client, settings, settings_store, hub, token_index)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.info("变更拉取失败: {}", type(exc).__name__)

    settings = settings_store.get()
    tasks = [
        asyncio.create_task(_keep_loop("changes", hub, stop, live, changes_worker)),
        asyncio.create_task(pull_worker()),
    ]
    if not settings.get("groups"):
        tasks.append(asyncio.create_task(_keep_loop("messages", hub, stop, live, messages_worker)))
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _pause(seconds: float, stop: asyncio.Event) -> None:
    wake_at = time.time() + seconds
    while time.time() < wake_at and not stop.is_set():
        await asyncio.sleep(min(0.4, wake_at - time.time()))


def _watched_rooms(settings: dict[str, Any]) -> set[str] | None:
    groups = settings.get("groups") or []
    if not groups:
        return None
    return {str(item["id"]) for item in groups if str(item.get("id") or "").endswith("@chatroom")}


async def _direct_round(
    reader: WeChatDB,
    hub: Hub,
    settings_store: SettingsStore,
    stop: asyncio.Event,
    token_index: TokenIndex,
) -> None:
    hub.set_status("live", "直读本机微信库（不经过 WDA），库文件有写入就读新消息")
    await direct_stream(
        reader,
        lambda: _watched_rooms(settings_store.get()),
        lambda message, room, name: _ingest_raw_message_async(
            message, room, name, settings_store, hub, token_index
        ),
        stop,
    )


async def _wda_until_direct(
    hub: Hub,
    settings_store: SettingsStore,
    stop: asyncio.Event,
    token_index: TokenIndex,
    direct: DirectSource | None,
) -> bool:
    """跑 WDA 通道；直读可用时提前结束并返回 True。"""
    round_task = asyncio.create_task(_stream_round(hub, settings_store, stop, token_index))
    if direct is None or direct_disabled():
        await round_task
        return False

    async def wait_direct() -> None:
        while not stop.is_set():
            await _pause(_DIRECT_RETRY, stop)
            if await direct.reader(str(settings_store.get()["upstream_base"])) is not None:
                return

    watch = asyncio.create_task(wait_direct())
    try:
        done, _pending = await asyncio.wait(
            {round_task, watch}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        for task in (round_task, watch):
            if not task.done():
                task.cancel()
        await asyncio.gather(round_task, watch, return_exceptions=True)
    if round_task in done:
        round_task.result()
        return False
    logger.info("直读可用，WDA 通道停用")
    return True


async def stream_until_stopped(
    settings_store: SettingsStore,
    hub: Hub,
    stop: asyncio.Event,
    token_index: TokenIndex,
    direct: DirectSource | None = None,
) -> None:
    delay = 1.0
    while not stop.is_set():
        settings = settings_store.get()
        urls = _stream_urls(settings)
        if not urls:
            hub.set_status("error", "当前没有可监控的群。把屏蔽去掉或添加群后再看。")
            await _pause(2.0, stop)
            continue
        reader = await direct.reader(str(settings["upstream_base"])) if direct else None
        if reader is not None:
            try:
                await _direct_round(reader, hub, settings_store, stop, token_index)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("直读中断，改走 WDA: {}", type(exc).__name__)
                direct.drop(f"直读中断（{type(exc).__name__}），暂时改走 WDA")
            continue
        hub.set_status("connecting", "正在连接本机微信数据服务")
        try:
            if await _wda_until_direct(hub, settings_store, stop, token_index, direct):
                continue
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("微信数据服务连接中断: {}", type(exc).__name__)
            hub.set_status("error", _describe_failure(exc))
        if stop.is_set():
            return
        await _pause(delay, stop)
        delay = min(delay * 2, 30.0)


async def supervise(
    settings_store: SettingsStore,
    hub: Hub,
    stop: asyncio.Event,
    token_index: TokenIndex,
    direct: DirectSource | None = None,
) -> None:
    def start() -> asyncio.Task[None]:
        return asyncio.create_task(
            stream_until_stopped(settings_store, hub, stop, token_index, direct)
        )

    task: asyncio.Task[None] | None = None
    signature: tuple[Any, ...] | None = None
    while not stop.is_set():
        settings = settings_store.get()
        current = (
            settings["upstream_base"],
            tuple(item["id"] for item in settings["groups"]),
        )
        if current != signature:
            signature = current
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            task = start()
        elif task is not None and task.done():
            task = start()
        try:
            await asyncio.wait_for(stop.wait(), timeout=1.0)
        except TimeoutError:
            continue
    if task is not None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
