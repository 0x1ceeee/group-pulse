"""统一计算「首次发现之后」的最高市值。"""

from __future__ import annotations

import asyncio
import time
from typing import Any

from loguru import logger

from .tokens import format_mcap, kline_supported

PEAK_WINDOW_SECONDS = 30 * 24 * 3600
PEAK_REFRESH_SECONDS = 5 * 60
BASE_LOOKBACK_SECONDS = 15 * 60
BASE_RETRY_POLL_SECONDS = 5 * 60
BASE_RETRY_BATCH = 12
# 行情抓取和消息入库之间有网络与队列延迟；只有在这个窗口内，
# 行情抓取时间才足以证明它来自首发那次卡片查询。
BASE_QUOTE_GRACE_SECONDS = 120


def _num(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _unsupported_chain_error(value: object) -> bool:
    """任一历史源明确给出 unsupported_chain 时，统一按不支持链处理。"""
    return "unsupported_chain" in str(value or "").lower()


def _quote_matches_first(snapshot: dict[str, Any], first_at: int) -> bool:
    """判断本地行情是否真的在首发消息附近取得。

    手工构造的旧快照没有 `baseQuoteAt`，仍按旧逻辑兼容；生产快照都会带这个
    键。值为 0 或明显晚于首发，说明价格是后来补全时写进旧卡片的，不能拿来
    当首发基准。
    """
    if "baseQuoteAt" not in snapshot:
        return True
    if first_at <= 0:
        return False
    quote_at = int(snapshot.get("baseQuoteAt") or 0)
    return first_at - 5 <= quote_at <= first_at + BASE_QUOTE_GRACE_SECONDS


def _valid_first_candle(found: Any, first_at: int) -> dict[str, Any]:
    """只接受首发后 15 分钟内的历史点，晚到行情不能冒充首发。"""
    if not isinstance(found, dict):
        return {}
    at = int(found.get("at") or 0)
    mcap = _num(found.get("mcap"))
    if mcap <= 0 or at < first_at or at - first_at > BASE_LOOKBACK_SECONDS:
        return {}
    return {"mcap": mcap, "at": at, "source": str(found.get("source") or "")}


async def _backup_first_candle(
    token_index: Any, address: str, chain: str, first_at: int
) -> dict[str, Any]:
    """GMGN 历史线失败后的备用源：dquery 的 1 分钟市值 K 线。"""
    reader = getattr(token_index, "kline_mcap_first", None)
    if not callable(reader):
        return {}
    try:
        found = await reader(
            address,
            chain,
            since=first_at,
            until=first_at + BASE_LOOKBACK_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001 - 备用源失败只进入重试队列
        return {"error": type(exc).__name__}
    if isinstance(found, dict) and found.get("error"):
        return {"error": str(found["error"])}
    return _valid_first_candle(found, first_at)


async def _retry_first_candle(
    token_index: Any, address: str, chain: str, first_at: int
) -> tuple[dict[str, Any], str, str]:
    """按 dquery、GMGN 的顺序重试，并保留可写入队列的失败原因。"""
    reasons: list[str] = []
    backup = await _backup_first_candle(token_index, address, chain, first_at)
    if backup.get("error"):
        reasons.append(f"dquery:{backup['error']}")
    else:
        verified = _valid_first_candle(backup, first_at)
        if verified:
            return verified, "backup-kline", ""
        reasons.append("dquery:no_candle")

    gmgn = getattr(token_index, "gmgn_kline_first", None)
    if callable(gmgn):
        try:
            found = await gmgn(
                address,
                chain,
                since=first_at,
                until=first_at + BASE_LOOKBACK_SECONDS,
            )
        except Exception as exc:  # noqa: BLE001 - 继续保留下一次重试机会
            reasons.append(f"gmgn:{type(exc).__name__}")
        else:
            verified = _valid_first_candle(found, first_at)
            if verified:
                return verified, "verified", ""
            reasons.append(
                f"gmgn:{found.get('error')}"
                if isinstance(found, dict) and found.get("error")
                else "gmgn:no_candle"
            )
    else:
        reasons.append("gmgn:unavailable")
    return {}, "", "；".join(reasons) or "no historical candle"


def peak_is_fresh(token: dict[str, Any], *, now: int | None = None) -> bool:
    peak = token.get("peak")
    if not isinstance(peak, dict):
        return False
    stamp = int(now if now is not None else time.time())
    return int(peak.get("checkedAt") or 0) >= stamp - PEAK_REFRESH_SECONDS


def reconcile_live_peak(
    token: dict[str, Any], *, now: int | None = None
) -> dict[str, Any]:
    """让峰值至少覆盖当前市值。

    峰值有独立的 5 分钟刷新周期，但实时市值可能在这段时间继续上涨。峰值是
    「发现后最高」，因此只要当前市值创新高，即使旧峰值仍然「新鲜」也必须抬到
    当前市值；否则会出现峰值倍数小于实时倍数的矛盾。
    """
    if not isinstance(token, dict) or token.get("kind") == "wallet":
        return token
    peak = token.get("peak")
    if not isinstance(peak, dict):
        return token
    stamp = int(now if now is not None else time.time())
    live_mcap = _num(token.get("marketCap"))
    peak_mcap = _num(peak.get("mcap"))
    if live_mcap <= peak_mcap:
        return token

    call = token.get("call") if isinstance(token.get("call"), dict) else {}
    base_mcap = _num(peak.get("baseMcap")) or _num(call.get("baseMcap"))
    multiple = (
        round(live_mcap / base_mcap, 2)
        if base_mcap
        else _num(peak.get("multiple"))
    )
    synced_peak = {
        **peak,
        "mcap": round(live_mcap, 2),
        "at": stamp,
        "multiple": multiple,
        "source": "live",
        "checkedAt": stamp,
    }
    if base_mcap and not synced_peak.get("baseMcap"):
        synced_peak["baseMcap"] = round(base_mcap, 2)

    out = {**token, "peak": synced_peak}
    if call:
        out["call"] = {
            **call,
            "nowText": format_mcap(live_mcap),
            "multiple": multiple,
            "checkedAt": stamp,
        }
    return out


def needs_peak_refresh(
    card: dict[str, Any], *, now: int | None = None
) -> bool:
    """卡片里是否还有需要补峰的非钱包 CA。"""
    stamp = int(now if now is not None else time.time())
    mentions = card.get("mentions") if isinstance(card.get("mentions"), dict) else {}
    first_mention = (
        mentions.get("first") if isinstance(mentions.get("first"), dict) else {}
    )
    actual_first = int(first_mention.get("at") or 0)
    for token in card.get("tokenCards") or []:
        if not isinstance(token, dict):
            continue
        if token.get("kind") == "wallet":
            continue
        if not token.get("address") or _num(token.get("marketCap")) <= 0:
            continue
        peak = token.get("peak") if isinstance(token.get("peak"), dict) else {}
        if _num(token.get("marketCap")) > _num(peak.get("mcap")):
            return True
        call = token.get("call") if isinstance(token.get("call"), dict) else {}
        call_first = int(call.get("at") or 0)
        if actual_first and call_first and call_first != actual_first:
            return True
        call_fresh = (
            int(call.get("checkedAt") or 0) >= stamp - PEAK_REFRESH_SECONDS
            if call
            else True
        )
        if not peak_is_fresh(token, now=stamp) or not call_fresh:
            return True
    return False


async def resolve_contract_base(
    token_index: Any,
    persist: Any,
    token: dict[str, Any],
    snapshot: dict[str, Any],
    *,
    now: int | None = None,
    force_retry: bool = False,
    allow_remote: bool = True,
    allow_gmgn: bool = True,
) -> dict[str, Any]:
    """统一解析「第一次发现 CA 时」的市值。

    第一条消息已有有效市值时直接采用；当时没有行情时，回查发现后最早的
    1 分钟市值 K 线并持久化。K 线不可用才退回首个本地价格，并保留真实时间。
    """
    stamp = int(now if now is not None else time.time())
    first_at = int(
        snapshot.get("firstAt")
        or (
            (token.get("call") or {}).get("at")
            if isinstance(token.get("call"), dict)
            else 0
        )
        or 0
    )
    address = str(token.get("address") or snapshot.get("address") or "").strip()
    chain = str(token.get("chain") or snapshot.get("chain") or "").strip()
    local_mcap = _num(snapshot.get("baseMcap"))
    local_at = int(snapshot.get("baseAt") or 0)
    quote_is_first = _quote_matches_first(snapshot, first_at)
    retry_reader = getattr(persist, "contract_base_retry", None)
    retry_state: dict[str, Any] = {}
    if first_at and callable(retry_reader):
        try:
            retry_state = await asyncio.to_thread(
                retry_reader, address, chain=chain, first_at=first_at
            )
        except Exception:  # noqa: BLE001 - 重试状态损坏时仍允许本次正常回查
            retry_state = {}

    async def seed_peak(base: dict[str, Any]) -> None:
        """把已验证的首发市值写进发现后峰值缓存。"""
        observer = getattr(persist, "observe_board_mcap", None) if persist is not None else None
        base_mcap = _num(base.get("baseMcap"))
        if not callable(observer) or base_mcap <= 0:
            return
        try:
            await asyncio.to_thread(
                observer,
                address,
                base_mcap,
                chain=chain,
                window_seconds=PEAK_WINDOW_SECONDS,
                at=int(base.get("baseAt") or first_at or stamp),
            )
        except Exception:  # noqa: BLE001 - 峰值缓存失败不影响基准展示
            pass

    async def remember(base: dict[str, Any], *, quote_at: int = 0) -> dict[str, Any]:
        """把已经验证过的首发基准写入持久缓存，卡片和榜单共用。"""
        writer = getattr(persist, "observe_contract_base", None) if persist is not None else None
        if callable(writer):
            try:
                await asyncio.to_thread(
                    writer,
                    address,
                    chain=chain,
                    first_at=first_at,
                    base_at=int(base.get("baseAt") or 0),
                    base_mcap=_num(base.get("baseMcap")),
                    source=str(base.get("source") or ""),
                    quote_at=int(
                        quote_at
                        or snapshot.get("baseQuoteAt")
                        or base.get("baseAt")
                        or 0
                    ),
                    checked_at=stamp,
                )
            except Exception:  # noqa: BLE001 - 展示不依赖缓存写成功
                pass
        await seed_peak(base)
        return base

    async def defer(error: str) -> dict[str, Any]:
        unsupported = _unsupported_chain_error(error)
        marker = getattr(persist, "mark_chain_unsupported", None)
        if unsupported and callable(marker):
            try:
                await asyncio.to_thread(
                    marker,
                    chain,
                    reason=error,
                )
            except Exception:  # noqa: BLE001 - 缓存失败不改变本轮判定
                pass
        remover = getattr(persist, "clear_contract_base_retry", None)
        if unsupported and callable(remover):
            try:
                await asyncio.to_thread(
                    remover,
                    address,
                    chain=chain,
                    first_at=first_at,
                )
            except Exception:  # noqa: BLE001 - 清理失败不能影响本轮判定
                pass
            return {
                "firstAt": first_at,
                "baseAt": 0,
                "baseMcap": 0.0,
                "source": "",
                "status": "unsupported",
                "retryAt": 0,
                "retryError": error,
            }
        writer = getattr(persist, "defer_contract_base_retry", None)
        state = retry_state
        if callable(writer):
            try:
                state = await asyncio.to_thread(
                    writer,
                    address,
                    chain=chain,
                    first_at=first_at,
                    error=error,
                    now=stamp,
                )
            except Exception:  # noqa: BLE001 - 队列失败也不能用后来的价格冒充首发
                state = {}
        exhausted = int((state or {}).get("attempts") or 0) >= 6
        return {
            "firstAt": first_at,
            "baseAt": 0,
            "baseMcap": 0.0,
            "source": "",
            "status": "unavailable" if exhausted else "pending",
            "retryAt": int((state or {}).get("nextRetryAt") or 0),
            "retryError": str(error or ""),
        }

    # calls.json 记录的是本机第一次见到该 CA 后取得的第一个有效价格。
    # 内盘代币在迁移到 Dex 前没有可回查的 K 线，这条记录比外盘 K 线更接近
    # 真实首发，因此必须排在旧 contract_bases 缓存和 K 线之前。
    has_first_record = False
    fallback_recorded: dict[str, Any] = {}
    calls = getattr(token_index, "calls", None)
    lookup = getattr(calls, "lookup", None)
    if first_at and callable(lookup):
        try:
            first_record = await asyncio.to_thread(lookup, address, chain=chain)
        except Exception:  # noqa: BLE001 - 首见记录损坏时继续走 K 线
            first_record = {}
        record_at = int((first_record or {}).get("at") or 0)
        record_mcap = _num((first_record or {}).get("mcap"))
        if record_mcap > 0:
            has_first_record = True
            quote_at = int((first_record or {}).get("quoteAt") or record_at)
            near_first = first_at - 5 <= record_at <= first_at + BASE_QUOTE_GRACE_SECONDS
            recorded = {
                "firstAt": first_at,
                "baseAt": record_at or first_at,
                "baseMcap": record_mcap,
                "source": "group" if near_first else "recorded",
            }
            if near_first:
                return await remember(recorded, quote_at=quote_at or first_at)
            fallback_recorded = {
                **recorded,
                "quoteAt": quote_at or record_at,
            }

    legacy_first_local = (
        not has_first_record
        and (
            str(snapshot.get("baseSource") or "") == "call"
            or (
                "baseQuoteAt" in snapshot
                and int(snapshot.get("baseQuoteAt") or 0) == 0
            )
        )
    )
    if (
        first_at
        and local_mcap > 0
        and (
            str(snapshot.get("baseSource") or "") == "call"
            or (
                local_at <= first_at
                and (quote_is_first or legacy_first_local)
            )
        )
    ):
        return await remember(
            {
                "firstAt": first_at,
                "baseAt": local_at or first_at,
                "baseMcap": local_mcap,
                "source": "group",
            },
            quote_at=int(snapshot.get("baseQuoteAt") or first_at),
        )

    fallback_cached: dict[str, Any] = {}
    if persist is not None and first_at:
        reader = getattr(persist, "contract_base", None)
        if callable(reader):
            try:
                cached = await asyncio.to_thread(
                    reader, address, chain=chain, first_at=first_at
                )
            except Exception:  # noqa: BLE001 - 缓存读失败不影响回补
                cached = {}
            if isinstance(cached, dict) and _num(cached.get("baseMcap")) > 0:
                cached_source = str(cached.get("source") or "")
                if cached_source not in {"kline", "gmgn-kline"}:
                    if cached_source == "group" and not int(cached.get("quoteAt") or 0):
                        # 早期缓存没有记录行情抓取时间，先用 GMGN 历史线复核；
                        # 复核失败时仍回退到旧缓存，避免整条记录消失。
                        fallback_cached = cached
                    else:
                        await seed_peak(cached)
                        return cached

    retry_due = (
        force_retry
        or not retry_state
        or int(retry_state.get("nextRetryAt") or 0) <= stamp
    )
    exhausted = not force_retry and int(retry_state.get("attempts") or 0) >= 6
    retry_reasons: list[str] = []
    gmgn_first = getattr(token_index, "gmgn_kline_first", None)
    if first_at and retry_due and not exhausted and allow_remote:
        if force_retry:
            backup = await _backup_first_candle(
                token_index, address, chain, first_at
            )
            if backup.get("error"):
                retry_reasons.append(f"dquery:{backup['error']}")
                backup = {}
            else:
                backup = _valid_first_candle(backup, first_at)
                if not backup:
                    retry_reasons.append("dquery:no_candle")
            if backup:
                return await remember(
                    {
                        "firstAt": first_at,
                        "baseAt": backup["at"],
                        "baseMcap": backup["mcap"],
                        "source": "backup-kline",
                    },
                    quote_at=backup["at"],
                )
        if allow_gmgn and callable(gmgn_first):
            try:
                found = await gmgn_first(
                    address,
                    chain,
                    since=first_at,
                    until=first_at + BASE_LOOKBACK_SECONDS,
                    supply=_num(token.get("circulatingSupply")),
                    fallback_mcap=_num(token.get("marketCap")),
                    fallback_price=_num(token.get("priceUsd")),
                )
            except Exception as exc:  # noqa: BLE001 - 继续尝试备用历史源
                retry_reasons.append(f"gmgn:{type(exc).__name__}")
                found = {}
            else:
                verified = _valid_first_candle(found, first_at)
                if verified:
                    return await remember(
                        {
                            "firstAt": first_at,
                            "baseAt": verified["at"],
                            "baseMcap": verified["mcap"],
                            "source": "verified",
                        },
                        quote_at=verified["at"],
                    )
                if isinstance(found, dict) and found.get("error"):
                    retry_reasons.append(f"gmgn:{found['error']}")
                else:
                    retry_reasons.append("gmgn:no_candle")
        if not force_retry:
            backup = await _backup_first_candle(
                token_index, address, chain, first_at
            )
            if backup.get("error"):
                retry_reasons.append(f"dquery:{backup['error']}")
                backup = {}
            else:
                backup = _valid_first_candle(backup, first_at)
                if not backup:
                    retry_reasons.append("dquery:no_candle")
            if backup:
                return await remember(
                    {
                        "firstAt": first_at,
                        "baseAt": backup["at"],
                        "baseMcap": backup["mcap"],
                        "source": "backup-kline",
                    },
                    quote_at=backup["at"],
                )
    if fallback_recorded:
        return await remember(
            fallback_recorded,
            quote_at=int(fallback_recorded.get("quoteAt") or first_at),
        )
    if fallback_cached:
        # 这是没有行情时间、且本次 GMGN 复核未成功的旧值。宁可暂时显示
        # 未知并等待下次重试，也不能继续把它当成正确的首发价。
        fallback_cached = {}

    quote_known_late = (
        "baseQuoteAt" in snapshot
        and int(snapshot.get("baseQuoteAt") or 0) > first_at + BASE_QUOTE_GRACE_SECONDS
    )
    if (
        local_mcap > 0
        and local_at > 0
        and local_at <= first_at
        and not quote_known_late
    ):
        # 这里仍保留兼容退路：旧数据没有 quoteAt 且 K 线也不可用时，至少
        # 显示“首个本地价格”，并明确它的真实时间，不能再冒充首发价。
        return {
            "firstAt": first_at,
            "baseAt": local_at,
            "baseMcap": local_mcap,
            "source": "first_local",
        }
    live_mcap = _num(token.get("marketCap"))
    if live_mcap > 0 and not first_at:
        return {
            "firstAt": first_at,
            "baseAt": stamp,
            "baseMcap": live_mcap,
            "source": "query",
        }
    if first_at and callable(retry_reader):
        if not allow_remote:
            return {
                "firstAt": first_at,
                "baseAt": 0,
                "baseMcap": 0.0,
                "source": "",
                "status": "pending",
                "retryAt": int(retry_state.get("nextRetryAt") or 0),
                "retryError": str(retry_state.get("lastError") or ""),
            }
        if not retry_due or exhausted:
            return {
                "firstAt": first_at,
                "baseAt": 0,
                "baseMcap": 0.0,
                "source": "",
                "status": "unavailable" if exhausted else "pending",
                "retryAt": int(retry_state.get("nextRetryAt") or 0),
                "retryError": str(retry_state.get("lastError") or ""),
            }
        return await defer("；".join(retry_reasons) or "no historical candle")
    return {"firstAt": first_at, "baseAt": 0, "baseMcap": 0.0, "source": ""}


async def contract_base_retry_loop(
    token_index: Any,
    persist: Any,
    stop: asyncio.Event,
) -> None:
    """后台补缺失的首发基准；两路历史源都失败时记录具体原因。"""
    await asyncio.sleep(20)
    while not stop.is_set():
        retry_counts: dict[str, int] = {}
        repaired = 0
        unsupported = 0
        try:
            rows = await asyncio.to_thread(
                persist.due_contract_base_retries,
                limit=BASE_RETRY_BATCH,
            )
            for row in rows:
                if stop.is_set():
                    return
                address = str(row.get("address") or "")
                chain = str(row.get("chain") or "")
                first_at = int(row.get("firstAt") or 0)
                if _unsupported_chain_error(row.get("lastError")):
                    marker = getattr(
                        persist, "mark_chain_unsupported", None
                    )
                    if callable(marker):
                        await asyncio.to_thread(
                            marker,
                            chain,
                            reason=str(row.get("lastError") or ""),
                        )
                    remover = getattr(
                        persist, "clear_contract_base_retry", None
                    )
                    if callable(remover):
                        await asyncio.to_thread(
                            remover,
                            address,
                            chain=chain,
                            first_at=first_at,
                        )
                    unsupported += 1
                    continue
                try:
                    found, source, reason = await _retry_first_candle(
                        token_index, address, chain, first_at
                    )
                    if found:
                        await asyncio.to_thread(
                            persist.observe_contract_base,
                            address,
                            chain=chain,
                            first_at=first_at,
                            base_at=int(found["at"]),
                            base_mcap=float(found["mcap"]),
                            source=source,
                            quote_at=int(found["at"]),
                        )
                        repaired += 1
                    else:
                        if _unsupported_chain_error(reason):
                            marker = getattr(
                                persist, "mark_chain_unsupported", None
                            )
                            if callable(marker):
                                await asyncio.to_thread(
                                    marker,
                                    chain,
                                    reason=reason,
                                )
                            remover = getattr(
                                persist, "clear_contract_base_retry", None
                            )
                            if callable(remover):
                                await asyncio.to_thread(
                                    remover,
                                    address,
                                    chain=chain,
                                    first_at=first_at,
                                )
                            unsupported += 1
                        else:
                            retry_counts[reason] = (
                                retry_counts.get(reason, 0) + 1
                            )
                            await asyncio.to_thread(
                                persist.defer_contract_base_retry,
                                address,
                                chain=chain,
                                first_at=first_at,
                                error=reason,
                            )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - 单条失败不能中断整批
                    reason = f"internal:{type(exc).__name__}"
                    retry_counts[reason] = retry_counts.get(reason, 0) + 1
                    await asyncio.to_thread(
                        persist.defer_contract_base_retry,
                        address,
                        chain=chain,
                        first_at=first_at,
                        error=reason,
                    )
                await asyncio.sleep(0.15)
            if rows:
                detail = "；".join(
                    f"{reason} {count}"
                    for reason, count in sorted(retry_counts.items())
                )
                logger.info(
                    "首发基准后台重试：命中 {}、不支持 {}、未命中 {}{}",
                    repaired,
                    unsupported,
                    sum(retry_counts.values()),
                    f"（{detail}）" if detail else "",
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - 后台失败不能影响主信息流
            logger.info("首发基准后台重试循环异常: {}", type(exc).__name__)
        try:
            await asyncio.wait_for(stop.wait(), timeout=BASE_RETRY_POLL_SECONDS)
        except TimeoutError:
            pass


async def annotate_token_peaks(
    token_index: Any,
    persist: Any,
    tokens: list[dict[str, Any]],
    *,
    now: int | None = None,
    include_kline: bool = True,
    force: bool = False,
) -> list[dict[str, Any]]:
    """给每个 CA 补上本地快照和 K 线合并后的发现后高点。"""
    stamp = int(now if now is not None else time.time())
    semaphore = asyncio.Semaphore(4)

    async def one(token: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(token, dict) or token.get("kind") == "wallet":
            return token
        token = reconcile_live_peak(token, now=stamp)
        if not force and peak_is_fresh(token, now=stamp):
            observer = (
                getattr(persist, "observe_board_mcap", None)
                if persist is not None
                else None
            )
            live_mcap = _num(token.get("marketCap"))
            if callable(observer) and live_mcap > 0:
                try:
                    await asyncio.to_thread(
                        observer,
                        str(token.get("address") or ""),
                        live_mcap,
                        chain=str(token.get("chain") or ""),
                        window_seconds=PEAK_WINDOW_SECONDS,
                        at=stamp,
                    )
                except Exception:  # noqa: BLE001 - 卡片展示不依赖峰值缓存写成功
                    pass
            return token
        address = str(token.get("address") or "").strip()
        chain = str(token.get("chain") or "").strip()
        if not address:
            return token
        async with semaphore:
            snapshot: dict[str, Any] = {}
            observed: dict[str, Any] = {}
            if persist is not None:
                snapshot = await asyncio.to_thread(
                    persist.contract_snapshot, address, chain=chain
                )
                observed = await asyncio.to_thread(
                    persist.board_mcap_peak,
                    address,
                    chain=chain,
                    window_seconds=PEAK_WINDOW_SECONDS,
                    now=stamp,
                )

            base = await resolve_contract_base(
                token_index,
                persist,
                token,
                snapshot,
                now=stamp,
            )
            first_at = int(base.get("firstAt") or 0)
            kline: dict[str, Any] = {}
            if include_kline and first_at > 0 and chain and kline_supported(chain):
                try:
                    kline = await token_index.kline_mcap_peak(
                        address,
                        chain,
                        since=max(first_at, stamp - PEAK_WINDOW_SECONDS),
                        until=stamp,
                    )
                except Exception:  # noqa: BLE001 - 补峰失败不能把已有卡片弄坏
                    kline = {}

            snapshot_peak = _num(snapshot.get("peakMcap"))
            snapshot_peak_at = int(snapshot.get("peakAt") or 0)
            if first_at and snapshot_peak_at < first_at:
                snapshot_peak = 0.0
            observed_lifetime = _num(observed.get("lifetimeMcap"))
            observed_lifetime_at = int(observed.get("lifetimeAt") or 0)
            if first_at and observed_lifetime_at < first_at:
                observed_lifetime = 0.0
            candidates = [
                (recorded["value"], recorded["at"], recorded["source"])
                for recorded in (
                    {
                        "value": _num(base.get("baseMcap")),
                        "at": int(base.get("baseAt") or 0),
                        "source": "recorded",
                    },
                    {
                        "value": snapshot_peak,
                        "at": snapshot_peak_at,
                        "source": "recorded",
                    },
                    {
                        "value": observed_lifetime,
                        "at": observed_lifetime_at,
                        "source": "recorded",
                    },
                    {
                        "value": _num(kline.get("mcap")),
                        "at": int(kline.get("at") or 0),
                        "source": "kline",
                    },
                    {
                        "value": _num(token.get("marketCap")),
                        "at": stamp,
                        "source": "live",
                    },
                )
                if recorded["value"] > 0
            ]
            if not candidates:
                return token
            peak_mcap, peak_at, source = max(
                candidates,
                key=lambda item: (
                    item[0],
                    {"kline": 2, "recorded": 1, "live": 0}.get(item[2], 0),
                ),
            )
            base_mcap = _num(base.get("baseMcap"))
            live_mcap = _num(token.get("marketCap"))
            peak = {
                "mcap": round(peak_mcap, 2),
                "at": int(peak_at or stamp),
                "multiple": round(peak_mcap / base_mcap, 2) if base_mcap else 0,
                "source": source,
                "checkedAt": stamp,
                "baseMcap": round(base_mcap, 2) if base_mcap else 0,
                "baseAt": int(base.get("baseAt") or 0),
                "baseSource": str(base.get("source") or ""),
            }
            if persist is not None:
                await asyncio.to_thread(
                    persist.observe_board_mcap,
                    address,
                    peak_mcap,
                    chain=chain,
                    window_seconds=PEAK_WINDOW_SECONDS,
                    at=int(peak_at or stamp),
                )
            old_call = token.get("call") if isinstance(token.get("call"), dict) else {}
            call = {
                "at": first_at,
                "baseAt": int(base.get("baseAt") or 0),
                "baseMcap": round(base_mcap, 2) if base_mcap else 0,
                "mcapText": format_mcap(base_mcap) if base_mcap else "",
                "nowText": format_mcap(live_mcap) if live_mcap else "",
                "multiple": (
                    round(live_mcap / base_mcap, 2)
                    if base_mcap and live_mcap
                    else 0
                ),
                "first": bool(old_call.get("first")),
                "baseSource": str(base.get("source") or ""),
                "baseStatus": str(base.get("status") or ""),
                "checkedAt": stamp,
            }
            out = {**token, "baseInfo": base, "peak": peak}
            if old_call:
                out["call"] = call
            return out

    return list(await asyncio.gather(*(one(token) for token in tokens)))
