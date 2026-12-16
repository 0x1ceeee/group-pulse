"""进程内的消息缓冲和订阅。不落聊天正文。"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Callable
from typing import Any

from loguru import logger

from .store import CardStore


class Hub:
    def __init__(
        self,
        persist: CardStore | None = None,
        limit: int = 400,
        settings_provider: Callable[[], dict[str, Any]] | None = None,
    ) -> None:
        self._persist = persist
        self._limit = limit
        self._settings_provider = settings_provider
        self._order: deque[str] = deque()
        self._cards: dict[str, dict[str, Any]] = {}
        self._publishing: set[str] = set()
        self._publish_lock: asyncio.Lock | None = None
        self._patch_lock: asyncio.Lock | None = None
        self._clearing = False
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._status: dict[str, Any] = {
            "upstream": "idle",
            "detail": "还没有连接微信数据服务",
            "lastEventAt": None,
        }

    @property
    def persist(self):
        return self._persist

    def status(self) -> dict[str, Any]:
        return dict(self._status)

    def set_status(self, upstream: str, detail: str) -> None:
        self._status["upstream"] = upstream
        self._status["detail"] = detail
        self._broadcast({"type": "status", "status": self.status()})

    def mark_event(self, received_at: int) -> None:
        self._status["lastEventAt"] = received_at

    def messages(self, limit: int = 200) -> list[dict[str, Any]]:
        size = max(1, min(int(limit), self._limit))
        ids = list(self._order)[-size:]
        return [self._cards[item_id] for item_id in ids if item_id in self._cards]

    def clear(self) -> None:
        self._order.clear()
        self._cards.clear()
        self._broadcast({"type": "cleared"})

    async def clear_all_async(self) -> None:
        """等正在落库的发布/patch 收尾，再同时清空内存和 SQLite。"""
        if self._publish_lock is None:
            self._publish_lock = asyncio.Lock()
        if self._patch_lock is None:
            self._patch_lock = asyncio.Lock()
        self._clearing = True
        try:
            async with self._publish_lock:
                async with self._patch_lock:
                    if self._persist is not None:
                        await asyncio.to_thread(self._persist.clear)
                    self.clear()
        finally:
            self._clearing = False

    def patch(self, card_id: str, fields: dict[str, Any], *, notify: bool = True) -> None:
        if self._clearing:
            return
        card = self._cards.get(card_id)
        if card is not None:
            if self._persist is not None:
                updated = dict(card)
                updated.update(fields)
                self._persist.save(updated)
            card.update(fields)
            if notify:
                self._broadcast({"type": "patch", "id": card_id, "card": card})
            return
        if self._persist is None:
            return
        updated = self._persist.update_fields(card_id, fields)
        if updated is not None and notify:
            self._broadcast({"type": "patch", "id": card_id, "card": updated})

    async def patch_async(
        self, card_id: str, fields: dict[str, Any], *, notify: bool = True
    ) -> None:
        """异步补卡片：SQLite 写入放线程，多个 patch 仍按到达顺序落库。"""
        if self._patch_lock is None:
            self._patch_lock = asyncio.Lock()
        async with self._patch_lock:
            card = self._cards.get(card_id)
            if card is not None:
                if self._persist is not None:
                    updated = dict(card)
                    updated.update(fields)
                    await asyncio.to_thread(self._persist.save, updated)
                card.update(fields)
                if notify:
                    self._broadcast({"type": "patch", "id": card_id, "card": card})
                return
            if self._persist is None:
                return
            updated = await asyncio.to_thread(
                self._persist.update_fields, card_id, fields
            )
            if updated is not None and notify:
                self._broadcast({"type": "patch", "id": card_id, "card": updated})

    def notify_settings(self, settings: dict[str, Any]) -> None:
        self._broadcast({"type": "settings", "settings": settings})

    def note_telegram_history(self, count: int) -> None:
        """记下本次补入条数，并给当时开着的页面发一条刷新提示。"""
        count = int(count)
        if count <= 0:
            return
        at = int(time.time())
        self._status["telegramHistoryAt"] = at
        self._status["telegramHistoryCount"] = count
        self._broadcast(
            {
                "type": "telegram_history",
                "count": count,
                "at": at,
            }
        )

    def flush(self) -> None:
        if self._persist is not None:
            self._persist.flush()

    def stored_latest(self, conversation_id: str) -> int:
        if self._persist is None:
            return 0
        return self._persist.latest_time(conversation_id)

    def publish(self, card: dict[str, Any], *, notify: bool = True) -> bool:
        card_id = str(card.get("id") or "")
        if not card_id or card_id in self._cards or card_id in self._publishing:
            return False
        self._publishing.add(card_id)
        try:
            # 先落库再放进内存；落库失败时保持可重试，不能留下“内存里有、库里没有”
            # 的幽灵卡片，否则后续同一 ID 会被 in-memory 去重永久挡住。
            if self._persist is not None:
                self._persist.save(card, replace=False)
            self._publish_ready(card, notify=notify)
        finally:
            self._publishing.discard(card_id)
        if self._persist is not None and notify and card.get("addresses"):
            try:
                self._apply_mentions(
                    card_id,
                    self._fill_mentions_worker(card_id, card),
                )
            except Exception as exc:  # noqa: BLE001 - 提及统计失败不能吞掉已发布消息
                logger.info("提及统计失败 {}: {}", card_id, type(exc).__name__)
        return True

    async def publish_async(self, card: dict[str, Any], *, notify: bool = True) -> bool:
        """实时消息异步落库；SQLite 和提及统计不再阻塞事件循环。"""
        if self._publish_lock is None:
            self._publish_lock = asyncio.Lock()
        async with self._publish_lock:
            published = await self._publish_async_locked(card, notify=notify)
        if not published:
            return False
        if self._persist is not None and notify and card.get("addresses"):
            card_id = str(card["id"])
            try:
                mentions = await asyncio.to_thread(
                    self._fill_mentions_worker,
                    card_id,
                    card,
                )
                self._apply_mentions(card_id, mentions)
            except Exception as exc:  # noqa: BLE001 - 提及统计失败不能吞掉已发布消息
                logger.info("提及统计失败 {}: {}", card_id, type(exc).__name__)
        return True

    async def _publish_async_locked(
        self, card: dict[str, Any], *, notify: bool
    ) -> bool:
        card_id = str(card.get("id") or "")
        if not card_id or card_id in self._cards or card_id in self._publishing:
            return False
        self._publishing.add(card_id)
        try:
            if self._persist is not None:
                await asyncio.to_thread(self._persist.save, card, replace=False)
            self._publish_ready(card, notify=notify)
        finally:
            self._publishing.discard(card_id)
        return True

    def _publish_ready(self, card: dict[str, Any], *, notify: bool) -> None:
        card_id = str(card["id"])
        self._cards[card_id] = card
        self._order.append(card_id)
        while len(self._order) > self._limit:
            oldest = self._order.popleft()
            self._cards.pop(oldest, None)
        self.mark_event(int(card.get("receivedAt") or 0))
        if notify:
            self._broadcast({"type": "message", "card": card})

    def _fill_mentions_worker(
        self, card_id: str, card: dict[str, Any]
    ) -> dict[str, Any] | None:
        """在线程里补提及统计，避免把 SQLite 查询放回事件循环。"""
        if self._persist is None:
            return None
        copy = dict(card)
        settings = self._settings_provider() if self._settings_provider else None
        self._persist.fill_mentions(copy, settings=settings)
        mentions = copy.get("mentions")
        if isinstance(mentions, dict) and mentions:
            self._persist.update_fields(card_id, {"mentions": mentions})
            return mentions
        return None

    def _apply_mentions(
        self, card_id: str, mentions: dict[str, Any] | None
    ) -> None:
        if mentions is None:
            return
        card = self._cards.get(card_id)
        if card is not None:
            card["mentions"] = mentions
            self._broadcast({"type": "patch", "id": card_id, "card": card})

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=800)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(queue)

    def _broadcast(self, event: dict[str, Any]) -> None:
        for queue in list(self._subscribers):
            self._offer(queue, event)

    @staticmethod
    def _offer(queue: asyncio.Queue[dict[str, Any]], event: dict[str, Any]) -> None:
        if queue.full():
            # SSE 队列积压时丢掉单独一条会让页面永久少一截消息；清空后发
            # resync，让浏览器从 SQLite 重新拉当前分组的完整首屏。
            while True:
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
            event = {"type": "resync"}
        try:
            queue.put_nowait(event)
        except asyncio.QueueFull:
            return
