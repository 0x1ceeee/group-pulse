"""Telegram 数据源：把你选的群/频道的新消息变成和微信一样的卡片，进同一条信息流。

只读——不发送、不撤回、不点任何东西。
Telegram 在有些网络里被墙，所以必须走代理（用设置里那个 proxy_url）。
登录和选群在 telegram_setup.py 里做，这个模块只管收消息。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any
from urllib.parse import quote, urlsplit

from loguru import logger

from .config import SettingsStore, data_dir
from .hub import Hub
from .normalize import normalize_message_event
from .store import KEEP_SECONDS
from .tokens import TokenIndex
from .upstream import _ingest_card_async, _pause

SESSION = "telegram.session"
_RETRY_SECONDS = 15.0
_RECONNECT_POLL_SECONDS = 0.5
_INITIAL_HISTORY_DELAY_SECONDS = 8.0
_RECONNECT_HISTORY_DELAY_SECONDS = 0.25
# Telegram 的 GetHistoryRequest 有独立限频；单群一次最多补这么多，避免一个
# 高流量群在刚开代理时长时间占住启动流程。正常群远达不到这个数。
_BACKFILL_LIMIT = 5000
# 当前连着的客户端。网页上"列出所有群"要借它用——Telethon 的 session
# 是独占的，不能同时开第二个客户端去读。
_live_client: Any = None


class TelegramMembersError(RuntimeError):
    """读成员失败时给网页看的、可解释的错误。"""


def chat_kind(chat: Any) -> str:
    """群 / 频道 / 私聊。私聊返回空字符串，信息流不收。"""
    from telethon.tl.types import Channel, Chat

    if getattr(chat, "broadcast", False):
        return "频道"
    if isinstance(chat, (Channel, Chat)):
        return "群"
    return ""


def is_connected() -> bool:
    return _live_client is not None


async def list_dialogs() -> list[dict[str, Any]]:
    """列出所有群和频道，给网页上的勾选面板用。没连上就返回空列表。"""
    client = _live_client
    if client is None:
        return []
    rows: list[dict[str, Any]] = []
    async for dialog in client.iter_dialogs():
        kind = chat_kind(dialog.entity)
        if not kind:
            continue
        title = str(getattr(dialog.entity, "title", "") or "") or "（无名）"
        rows.append({"id": str(dialog.id), "title": title, "kind": kind})
    rows.sort(key=lambda item: (item["kind"], item["title"]))
    return rows


def _chat_id(value: str) -> int:
    text = str(value or "").strip()
    if not text or len(text) > 32:
        raise TelegramMembersError("Telegram 群/频道 id 不合法")
    try:
        return int(text)
    except ValueError as exc:
        raise TelegramMembersError("Telegram 群/频道 id 不合法") from exc


async def list_members(
    chat_id: str, *, query: str = "", limit: int = 200
) -> list[dict[str, str]]:
    """按姓名搜索群/频道成员。成员列表被隐藏时抛出可读错误。"""
    client = _live_client
    if client is None:
        raise TelegramMembersError("Telegram 还没连上，暂时读不到成员列表")
    needle = str(query or "").strip().lstrip("@")
    if len(needle) > 80:
        raise TelegramMembersError("成员搜索词最多 80 个字")
    try:
        entity = await client.get_entity(_chat_id(chat_id))
        users = await client.get_participants(
            entity,
            search=needle,
            limit=max(1, min(int(limit), 500)),
        )
    except TelegramMembersError:
        raise
    except Exception as exc:  # noqa: BLE001 - Telethon 的权限错误类型很多
        wait = int(getattr(exc, "seconds", 0) or 0)
        if wait:
            message = f"Telegram 限频了，约 {wait} 秒后再搜"
        else:
            message = "读不到完整成员列表；群/频道可能隐藏成员，或当前账号没有权限"
        raise TelegramMembersError(message) from exc

    rows: list[dict[str, str]] = []
    seen: set[str] = set()
    for user in users:
        user_id = getattr(user, "id", None)
        if user_id is None:
            continue
        ident = f"tg:{user_id}"
        if ident in seen:
            continue
        seen.add(ident)
        username = str(getattr(user, "username", "") or "").strip()
        name = _sender_name(user) or username or f"用户 {user_id}"
        rows.append(
            {
                "id": ident,
                "name": name,
                "handle": f"@{username}" if username else "",
                "source": "telegram",
            }
        )
    if needle:
        folded = needle.casefold()
        rows = [
            row
            for row in rows
            if folded
            in " ".join(
                (
                    row["name"],
                    row["handle"],
                    row["id"],
                )
            ).casefold()
        ]
    rows.sort(key=lambda item: (item["name"].casefold(), item["id"]))
    return rows


def _proxy_tuple(url: str):
    text = str(url or "").strip()
    if not text:
        return None
    from python_socks import ProxyType

    parsed = urlsplit(text)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 7897
    kind = ProxyType.SOCKS5 if parsed.scheme.startswith("socks") else ProxyType.HTTP
    return (kind, host, port, True)


def _connection_signature(settings: dict[str, Any]) -> tuple[Any, ...]:
    """影响现有 Telegram 连接的全部设置；任一变化都必须重建客户端。"""
    return (
        bool(settings.get("telegram_enabled")),
        tuple(sorted(str(item) for item in (settings.get("telegram_chats") or []))),
        str(settings.get("telegram_api_id") or "").strip(),
        str(settings.get("telegram_api_hash") or "").strip(),
        str(settings.get("proxy_url") or "").strip(),
    )


def _sender_name(sender: Any) -> str:
    if sender is None:
        return ""
    parts = [
        str(getattr(sender, "first_name", "") or ""),
        str(getattr(sender, "last_name", "") or ""),
    ]
    name = " ".join(part for part in parts if part).strip()
    return (
        name
        or str(getattr(sender, "title", "") or "")
        or str(getattr(sender, "username", "") or "")
    )


def _placeholder(message: Any) -> str:
    """没有文字的消息（图片、视频、文件…）给个占位符，让人知道发生了一件事。"""
    if getattr(message, "photo", None):
        return "[图片]"
    if getattr(message, "video", None):
        return "[视频]"
    if getattr(message, "voice", None):
        return "[语音]"
    if getattr(message, "sticker", None):
        return "[贴纸]"
    if getattr(message, "document", None):
        return "[文件]"
    return ""


def _message_timestamp(message: Any) -> int:
    date = getattr(message, "date", None)
    if date is None:
        return 0
    try:
        return int(date.timestamp())
    except (AttributeError, OSError, OverflowError, ValueError):
        return 0


def _message_card(
    message: Any,
    reply: Any = None,
    *,
    chat_id: Any = None,
    chat: Any = None,
    sender_id: Any = None,
    sender: Any = None,
) -> dict[str, Any] | None:
    """把实时更新或历史记录里的 Telegram Message 收成普通消息卡。"""
    chat_id = chat_id if chat_id is not None else getattr(message, "chat_id", None)
    if chat_id is None:
        return None
    text = str(getattr(message, "message", "") or "").strip() or _placeholder(message)
    if not text:
        return None
    sender_id = sender_id if sender_id is not None else getattr(message, "sender_id", None)
    name = ""
    if chat is not None:
        try:
            name = str(getattr(chat, "title", "") or "")
        except Exception:  # noqa: BLE001 - 拿不到标题就算了，不影响消息本身
            name = ""
    created = _message_timestamp(message)
    quote: dict[str, str] = {}
    if reply is not None:
        quote_text = str(getattr(reply, "message", "") or "").strip() or _placeholder(reply)
        reply_sender = getattr(reply, "sender_id", None)
        quote = {
            "quoteTitle": _sender_name(getattr(reply, "sender", None)) or "[未知]",
            "quoteContent": quote_text,
        }
        if reply_sender:
            quote["quoteUsername"] = f"tg:{reply_sender}"
    return normalize_message_event(
        {
            "type": "message",
            "username": f"tg:{chat_id}",
            "conversationName": name,
            "message": {
                "id": f"tg:{chat_id}:{getattr(message, 'id', 0)}",
                "localId": int(getattr(message, "id", 0) or 0),
                "createTime": created,
                "senderUsername": f"tg:{sender_id}" if sender_id else "",
                "senderDisplayName": _sender_name(sender) or "[未知]",
                "isSent": bool(getattr(message, "out", False)),
                "renderType": "text",
                "content": text,
                **quote,
            },
        }
    )


def _card(event: Any, reply: Any = None) -> dict[str, Any] | None:
    message = getattr(event, "message", None)
    if message is None:
        return None
    return _message_card(
        message,
        reply,
        chat_id=getattr(event, "chat_id", None),
        chat=getattr(event, "chat", None),
        sender_id=getattr(event, "sender_id", None),
        sender=getattr(event, "sender", None),
    )


def _reply_fields(reply: Any) -> dict[str, str]:
    """把引用内容整理成可直接 patch 到已发布卡片的字段。"""
    quote_text = str(getattr(reply, "message", "") or "").strip() or _placeholder(reply)
    quote_sender = getattr(reply, "sender_id", None)
    quote_username = f"tg:{quote_sender}" if quote_sender else ""
    return {
        "quoteName": _sender_name(getattr(reply, "sender", None)) or "[未知]",
        "quoteText": quote_text,
        "quoteUsername": quote_username,
        "quoteAvatarUrl": (
            f"/api/avatar?username={quote(quote_username)}" if quote_username else ""
        ),
    }


async def _patch_live_reply(
    event: Any,
    card_id: str,
    hub: Hub,
) -> None:
    """后台补引用；当前消息已经先通过 SSE 发布，不再等这次 Telegram 请求。"""
    try:
        reply = await event.message.get_reply_message()
        if reply is not None:
            await hub.patch_async(card_id, _reply_fields(reply))
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - 原消息删除或网络抖动都不影响当前消息
        logger.debug("Telegram 引用补全失败: {}", type(exc).__name__)


async def _ingest_live_event(
    event: Any,
    store: SettingsStore,
    hub: Hub,
    token_index: TokenIndex,
    quote_tasks: set[asyncio.Task[None]],
) -> bool:
    """实时消息先入流，引用原消息作为低优先级补丁随后到达。"""
    card = _card(event)
    if card is None:
        return False
    created = int(card.get("createTime") or 0)
    if created:
        logger.debug("Telegram 实时消息入流 {:.2f} 秒", max(0.0, time.time() - created))
    published = await _ingest_card_async(
        card,
        store,
        hub,
        token_index,
        defer_mentions=True,
    )
    if not published or not getattr(event.message, "reply_to_msg_id", None):
        return published

    task = asyncio.create_task(
        _patch_live_reply(event, str(card["id"]), hub),
        name=f"telegram-reply:{card['id']}",
    )
    quote_tasks.add(task)
    task.add_done_callback(quote_tasks.discard)
    return published


async def _history_card(message: Any, chat: Any, chat_id: int) -> dict[str, Any] | None:
    """历史 Message 不在 NewMessage 事件里；只读取随页返回的数据。"""
    # Telethon 的 iter_messages 会把同页 users/chats 一起填到 message.sender。
    # 不为每条历史消息再发 get_sender / get_reply_message，避免几百个群回填时
    # 形成 N+1 请求，和页面刷新、实时消息抢 Telegram 的限频额度。
    sender = getattr(message, "sender", None)
    sender_id = getattr(message, "sender_id", None)
    if sender_id is None and bool(getattr(chat, "broadcast", False)):
        # 频道广播没有 from_id，发送人就是频道本身，和实时卡保持一致。
        sender_id = chat_id
        sender = chat
    return _message_card(
        message,
        None,
        chat_id=chat_id,
        chat=chat,
        sender_id=sender_id,
        sender=sender,
    )


async def _backfill_telegram_history(
    client: Any,
    store: SettingsStore,
    hub: Hub,
    token_index: TokenIndex,
    chats: list[int],
    stop: asyncio.Event,
    *,
    now: int | None = None,
    last_ids: dict[str, int] | None = None,
    cursor_out: dict[str, int] | None = None,
) -> int:
    """把启动或重连前漏掉的 Telegram 消息按旧到新补进同一条信息流。"""
    inserted = 0
    current = int(now if now is not None else time.time())
    persist = hub.persist
    settings_snapshot = store.get()
    for chat_id in chats:
        if stop.is_set():
            break
        conversation_id = f"tg:{chat_id}"
        try:
            chat = await client.get_entity(chat_id)
        except Exception as exc:  # noqa: BLE001 - 单个群没权限不该拖住其它群
            logger.info("Telegram 历史补齐跳过 {}: {}", chat_id, type(exc).__name__)
            continue
        cutoff = current - KEEP_SECONDS
        if last_ids is not None:
            last_id = int(last_ids.get(conversation_id) or 0)
        else:
            last_id = (
                await asyncio.to_thread(persist.latest_telegram_id, conversation_id)
                if persist is not None
                else 0
            )
        kwargs: dict[str, Any] = {"limit": _BACKFILL_LIMIT}
        if last_id:
            kwargs["min_id"] = last_id

        rows: list[Any] = []
        try:
            async for message in client.iter_messages(chat, **kwargs):
                message_at = _message_timestamp(message)
                # 默认从新到旧；碰到 12 小时边界就可以停，不必翻完整群历史。
                if message_at and message_at < cutoff:
                    break
                rows.append(message)
                if len(rows) >= _BACKFILL_LIMIT:
                    break
        except Exception as exc:  # noqa: BLE001 - 限频或单群历史不可读时继续下一个
            logger.info("Telegram 历史读取失败 {}: {}", chat_id, type(exc).__name__)
            rows = []

        for index, message in enumerate(reversed(rows)):
            if stop.is_set():
                break
            card = await _history_card(message, chat, chat_id)
            # 历史补齐不触发 SSE 和逐条行情任务；页面打开时会复用现有按需补价流程。
            if await _ingest_card_async(
                card,
                store,
                hub,
                token_index,
                notify=False,
                enrich=False,
                settings_snapshot=settings_snapshot,
            ):
                inserted += 1
            if index % 20 == 0:
                # 大批历史不能连续占满事件循环；留出时间窗口给页面接口和实时消息。
                await asyncio.sleep(0.02)
        if rows and cursor_out is not None and not stop.is_set():
            newest_id = int(getattr(rows[0], "id", 0) or 0)
            cursor_out[conversation_id] = max(
                int(cursor_out.get(conversation_id) or 0),
                newest_id,
            )

        if len(rows) >= _BACKFILL_LIMIT:
            oldest_at = _message_timestamp(rows[-1])
            if oldest_at >= cutoff:
                logger.info(
                    "Telegram 群 {} 的缺口超过单次上限 {} 条，已先补最新部分",
                    chat_id,
                    _BACKFILL_LIMIT,
                )
        await asyncio.sleep(0.05)

    if inserted:
        hub.flush()
        hub.note_telegram_history(inserted)
    logger.info("Telegram 历史补齐完成：新增 {} 条", inserted)
    return inserted


async def _last_telegram_ids(hub: Hub, chats: list[int]) -> dict[str, int]:
    """连接建立时取上次落库游标；断线后的安全游标在实时流里单独维护。"""
    persist = hub.persist
    if persist is None:
        return {}
    conversation_ids = [f"tg:{chat_id}" for chat_id in chats]
    return await asyncio.to_thread(persist.latest_telegram_ids, conversation_ids)


async def _history_sync_loop(
    client: Any,
    store: SettingsStore,
    hub: Hub,
    token_index: TokenIndex,
    chats: list[int],
    stop: asyncio.Event,
    *,
    initial_last_ids: dict[str, int],
    live_last_ids: dict[str, int] | None = None,
) -> None:
    """首次连接补一次；之后只在连接断开又恢复时补缺口。"""
    known_last_ids = live_last_ids if live_last_ids is not None else {}
    await _pause(_INITIAL_HISTORY_DELAY_SECONDS, stop)
    try:
        await _backfill_telegram_history(
            client,
            store,
            hub,
            token_index,
            chats,
            stop,
            last_ids=initial_last_ids,
            cursor_out=known_last_ids,
        )
    except Exception as exc:  # noqa: BLE001 - 历史补齐失败不能拖垮实时监听
        logger.info("Telegram 启动历史补齐失败: {}", type(exc).__name__)

    was_online = client.is_connected()
    offline_last_ids = {**initial_last_ids, **known_last_ids}
    while not stop.is_set():
        await _pause(_RECONNECT_POLL_SECONDS, stop)
        online = client.is_connected()
        if was_online and not online:
            # 用实时入库时维护的游标，不在重连边缘重新查库，避免把刚收到的新 ID
            # 当成断线前游标，从而跳过中间真正漏掉的消息。
            offline_last_ids = {**initial_last_ids, **known_last_ids}
        if online and not was_online:
            await _pause(_RECONNECT_HISTORY_DELAY_SECONDS, stop)
            try:
                await _backfill_telegram_history(
                    client,
                    store,
                    hub,
                    token_index,
                    chats,
                    stop,
                    last_ids=offline_last_ids,
                    cursor_out=known_last_ids,
                )
            except Exception as exc:  # noqa: BLE001
                logger.info("Telegram 重连历史补齐失败: {}", type(exc).__name__)
        was_online = online


async def _listen(
    store: SettingsStore, hub: Hub, token_index: TokenIndex, stop: asyncio.Event
) -> None:
    from telethon import TelegramClient, events

    settings = store.get()
    chats = [str(item) for item in (settings.get("telegram_chats") or [])]
    signature = _connection_signature(settings)
    client = TelegramClient(
        str(data_dir() / SESSION),
        int(str(settings["telegram_api_id"])),
        str(settings["telegram_api_hash"]),
        proxy=_proxy_tuple(str(settings.get("proxy_url") or "")),
    )
    await client.connect()
    if not await client.is_user_authorized():
        logger.info("Telegram 还没登录，跳过（跑 ./group-pulse.sh telegram 登录）")
        await client.disconnect()
        return

    targets = []
    for item in chats:
        try:
            targets.append(int(item))
        except ValueError:
            continue
    initial_last_ids = await _last_telegram_ids(hub, targets)
    live_last_ids = dict(initial_last_ids)

    # 必须是 async：Telethon 1.45 在派发时直接 await 回调，
    # 同步函数会让它 await 一个 None，每条消息都吐一段 "Unhandled exception on on_message"。
    quote_tasks: set[asyncio.Task[None]] = set()

    async def on_message(event: Any) -> None:
        try:
            published = await _ingest_live_event(
                event,
                store,
                hub,
                token_index,
                quote_tasks,
            )
            if published:
                chat_id = getattr(event, "chat_id", None)
                try:
                    message_id = int(getattr(event.message, "id", 0) or 0)
                except (TypeError, ValueError):
                    message_id = 0
                if chat_id is not None and message_id > 0:
                    conversation_id = f"tg:{chat_id}"
                    if message_id > int(live_last_ids.get(conversation_id) or 0):
                        live_last_ids[conversation_id] = message_id
        except Exception as exc:  # noqa: BLE001 - 单条消息出问题不该拖垮这条连接
            logger.info("Telegram 消息入库失败: {}", type(exc).__name__)

    client.add_event_handler(on_message, events.NewMessage(chats=targets))
    logger.info("Telegram 已连上，跟 {} 个群/频道", len(targets))
    global _live_client
    _live_client = client

    async def watch_settings() -> None:
        """设置一变就断开重连。

        换群、关开关、乃至换账号，都能立刻生效——不然这个连接会一直挂着旧配置，
        你在外面改了它也不知道，甚至登出之后还在收旧账号的消息。
        """
        while not stop.is_set():
            await _pause(5.0, stop)
            current = store.get()
            if _connection_signature(current) != signature:
                await client.disconnect()
                return

    watcher = asyncio.create_task(watch_settings())
    history = asyncio.create_task(
        _history_sync_loop(
            client,
            store,
            hub,
            token_index,
            targets,
            stop,
            initial_last_ids=initial_last_ids,
            live_last_ids=live_last_ids,
        )
    )
    try:
        await client.run_until_disconnected()
    finally:
        watcher.cancel()
        history.cancel()
        for task in quote_tasks:
            task.cancel()
        _live_client = None
        await asyncio.gather(watcher, history, *quote_tasks, return_exceptions=True)
        await client.disconnect()


async def telegram_loop(
    store: SettingsStore, hub: Hub, token_index: TokenIndex, stop: asyncio.Event
) -> None:
    """连上就收消息；掉线了等一会儿重连；还没配好就每 30 秒看一次，配好自动接上。

    之所以不直接退出：登录和选群是在另一个进程里做的，做完不用重启服务。
    """
    last_reason = ""
    while not stop.is_set():
        settings = store.get()
        reason = ""
        if not settings.get("telegram_enabled"):
            reason = "还没打开（跑 ./group-pulse.sh telegram 选群）"
        elif not (settings.get("telegram_chats") or []):
            reason = "还没选群（跑 ./group-pulse.sh telegram）"
        elif not settings.get("telegram_api_id") or not settings.get("telegram_api_hash"):
            reason = "还没填 api_id / api_hash（在本地页面填）"
        if reason:
            if reason != last_reason:
                logger.info("Telegram 待命：{}", reason)
                last_reason = reason
            await _pause(_RETRY_SECONDS * 2, stop)
            continue
        last_reason = ""
        try:
            await _listen(store, hub, token_index, stop)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - 掉线原因千奇百怪，记一下继续重试
            logger.info("Telegram 连接中断: {} {}", type(exc).__name__, str(exc)[:120])
        if stop.is_set():
            return
        await _pause(_RETRY_SECONDS, stop)
