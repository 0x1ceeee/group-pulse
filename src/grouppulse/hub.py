"""进程内的消息缓冲和订阅。不落聊天正文。"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Callable
from typing import Any

from loguru import logger

from .store import CardStore

_MENTION_COALESCE_SECONDS = 0.05
_TIMING_WINDOW = 512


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
        self._mention_pending: set[str] = set()
        self._mention_task: asyncio.Task[None] | None = None
        self._mention_closed = False
        self._clearing = False
        self._timings: dict[str, deque[float]] = {
            name: deque(maxlen=_TIMING_WINDOW)
            for name in (
                "publishWaitMs",
                "publishMs",
                "ingestAgeMs",
                "mentionsMs",
            )
        }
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
        status = dict(self._status)
        status["timing"] = self._timing_snapshot()
        return status

    def _record_timing(self, name: str, elapsed_ms: float) -> None:
        self._timings[name].append(max(0.0, float(elapsed_ms)))

    def _timing_snapshot(self) -> dict[str, Any]:
        """最近一批消息的阶段耗时，不保存任何聊天内容。"""
        out: dict[str, Any] = {"window": _TIMING_WINDOW}
        for name, samples in self._timings.items():
            if not samples:
                out[name] = {"count": 0}
                continue
            ordered = sorted(samples)
            last = len(ordered) - 1
            out[name] = {
                "count": len(ordered),
                "p50": round(ordered[last // 2], 2),
                "p95": round(ordered[int(last * 0.95)], 2),
                "max": round(ordered[-1], 2),
            }
        return out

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

    async def publish_async(
        self,
        card: dict[str, Any],
        *,
        notify: bool = True,
        defer_mentions: bool = False,
    ) -> bool:
        """实时消息异步落库；实时流可把附加统计留到发布后再补。"""
        started = time.perf_counter()
        if self._publish_lock is None:
            self._publish_lock = asyncio.Lock()
        async with self._publish_lock:
            locked_at = time.perf_counter()
            published = await self._publish_async_locked(card, notify=notify)
        if not published:
            return False
        finished = time.perf_counter()
        if notify:
            self._record_timing("publishWaitMs", (locked_at - started) * 1000)
            self._record_timing("publishMs", (finished - locked_at) * 1000)
            received_at = int(card.get("receivedAt") or 0)
            if received_at:
                self._record_timing(
                    "ingestAgeMs",
                    time.time() * 1000 - received_at,
                )
        if self._persist is not None and notify and card.get("addresses"):
            card_id = str(card["id"])
            if defer_mentions and self._queue_mentions(card_id):
                return True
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

    def _queue_mentions(self, card_id: str) -> bool:
        """合并短时间内的实时统计请求，避免每条消息各占一个线程。"""
        if self._persist is None or self._mention_closed:
            return False
        self._mention_pending.add(card_id)
        self._start_mention_task()
        return True

    def _start_mention_task(self) -> None:
        if self._mention_task is None or self._mention_task.done():
            self._mention_task = asyncio.create_task(
                self._drain_mentions(),
                name="hub-mentions",
            )

    async def _drain_mentions(self) -> None:
        try:
            while self._mention_pending:
                # 群里连续刷消息时先攒一小批，同一合约只查一次。
                await asyncio.sleep(_MENTION_COALESCE_SECONDS)
                card_ids = list(self._mention_pending)
                self._mention_pending.clear()
                cards = [
                    (card_id, dict(self._cards[card_id]))
                    for card_id in card_ids
                    if card_id in self._cards
                ]
                if not cards:
                    continue
                started = time.perf_counter()
                try:
                    changes = await asyncio.to_thread(
                        self._fill_mentions_batch_worker,
                        cards,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 - 附加统计不能影响消息流
                    logger.info("提及统计失败: {}", type(exc).__name__)
                    continue
                self._record_timing(
                    "mentionsMs",
                    (time.perf_counter() - started) * 1000,
                )
                for card_id, mentions in changes.items():
                    self._apply_mentions(card_id, mentions)
        finally:
            self._mention_task = None
            if self._mention_pending and not self._mention_closed:
                self._start_mention_task()

    def _fill_mentions_batch_worker(
        self,
        cards: list[tuple[str, dict[str, Any]]],
    ) -> dict[str, dict[str, Any]]:
        """在线程里批量补统计；同一合约共用一次查询结果。"""
        if self._persist is None:
            return {}
        settings = self._settings_provider() if self._settings_provider else None
        cache: dict[tuple[str, str], dict[str, Any] | None] = {}
        changes: dict[str, dict[str, Any]] = {}
        for card_id, card in cards:
            copy = dict(card)
            self._persist.fill_mentions(copy, settings=settings, cache=cache)
            mentions = copy.get("mentions")
            if isinstance(mentions, dict) and mentions:
                self._persist.update_fields(card_id, {"mentions": mentions})
                changes[card_id] = mentions
        return changes

    async def close_async(self) -> None:
        """停止接收新的延迟统计，并把已经排队的补丁落完。"""
        self._mention_closed = True
        task = self._mention_task
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)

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
