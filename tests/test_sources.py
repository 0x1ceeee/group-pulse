"""微信、Telegram、图片媒体和缓存清理。"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from grouppulse.config import SettingsStore
from grouppulse.hub import Hub
from grouppulse.normalize import normalize_message_event
from grouppulse.store import CardStore
from grouppulse.tokens import allowed_chainicon_url
from grouppulse.wechatdb import parse_row
from grouppulse.wxemoji import allowed_emote_url, allowed_sticker_url, prune_cache


def test_telegram_connection_signature_tracks_reconnect_settings() -> None:
    from grouppulse.telegram import _connection_signature

    base = {
        "telegram_enabled": True,
        "telegram_chats": ["-1002", "-1001"],
        "telegram_api_id": "1234",
        "telegram_api_hash": "a" * 32,
        "proxy_url": "http://127.0.0.1:7897",
    }
    same = {**base, "telegram_chats": ["-1001", "-1002"]}
    assert _connection_signature(base) == _connection_signature(same)
    for key, value in (
        ("telegram_enabled", False),
        ("telegram_chats", ["-1001"]),
        ("telegram_api_id", "5678"),
        ("telegram_api_hash", "b" * 32),
        ("proxy_url", "http://127.0.0.1:7898"),
    ):
        assert _connection_signature({**base, key: value}) != _connection_signature(base)


def test_wechat_xml_rejects_entity_declarations() -> None:
    from grouppulse.wechatdb import _xml

    valid = _xml("<msg><appmsg><title>hello</title></appmsg></msg>")
    assert valid is not None
    assert valid.findtext("appmsg/title") == "hello"
    bomb = '<!DOCTYPE msg [<!ENTITY x "boom">]><msg><appmsg><title>&x;</title></appmsg></msg>'
    assert _xml(bomb) is None
    assert _xml("<msg>" + "x" * 1_000_000 + "</msg>") is None


def test_direct_backfill_awaits_async_ingest() -> None:
    from grouppulse.direct import direct_backfill

    received: list[tuple[str, str, dict]] = []

    class Reader:
        def history(self, _room: str, _since: int) -> list[dict]:
            return [{"id": "old"}, {"id": "new"}]

        def group_name(self, _room: str) -> str:
            return "测试群"

    async def ingest(message: dict, room: str, name: str) -> None:
        received.append((room, name, message))

    asyncio.run(
        direct_backfill(
            Reader(),  # type: ignore[arg-type]
            ["12345678@chatroom"],
            lambda _room: 0,
            ingest,
            asyncio.Event(),
        )
    )
    assert [item[2]["id"] for item in received] == ["new", "old"]


def test_direct_stream_scans_changed_shard_and_drains_bursts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from grouppulse import direct

    first = (
        ("message_1.db", 1, 100),
        ("message_2.db", 1, 100),
    )
    changed = (
        ("message_1.db", 1, 100),
        ("message_1.db-wal", 2, 180),
        ("message_2.db", 1, 100),
    )
    signatures = [first, changed, changed, changed]
    scans: list[set[str] | None] = []
    waits: list[float] = []
    ingested: list[dict] = []

    class FakeReader:
        calls = 0

        def signature(self):
            index = min(self.calls, len(signatures) - 1)
            self.calls += 1
            return signatures[index]

        def new_messages(self, rooms, changed_shards=None):
            scans.append(changed_shards)
            if len(scans) == 1:
                return [("room@chatroom", "测试群", {"id": "new"})]
            return []

    async def fake_wait(seconds: float, _stop: asyncio.Event) -> None:
        waits.append(seconds)
        if len(waits) >= 4:
            _stop.set()

    monkeypatch.setattr(direct, "_wait_poll", fake_wait)
    monkeypatch.setattr(direct, "_FULL_RECONCILE_SECONDS", 10_000.0)

    asyncio.run(
        direct.direct_stream(
            FakeReader(),  # type: ignore[arg-type]
            lambda: None,
            lambda _message, _room, _name: ingested.append({"ok": True}),
            asyncio.Event(),
        )
    )

    assert scans == [None, {"message_1.db"}]
    assert waits == [
        direct._BURST_POLL_SECONDS,
        direct._POLL_SECONDS,
        direct._POLL_SECONDS,
        direct._POLL_SECONDS,
    ]
    assert ingested == [{"ok": True}]


def test_direct_stream_keeps_periodic_full_reconcile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from grouppulse import direct

    signature = (("message_1.db", 1, 100),)
    scans: list[set[str] | None] = []
    waits = 0

    class Reader:
        def signature(self):
            return signature

        def new_messages(self, _rooms, changed_shards=None):
            scans.append(changed_shards)
            return []

    async def fake_wait(_seconds: float, stop: asyncio.Event) -> None:
        nonlocal waits
        waits += 1
        if waits >= 2:
            stop.set()

    monkeypatch.setattr(direct, "_wait_poll", fake_wait)
    monkeypatch.setattr(direct, "_FULL_RECONCILE_SECONDS", 0.0)

    asyncio.run(
        direct.direct_stream(
            Reader(),  # type: ignore[arg-type]
            lambda: None,
            lambda _message, _room, _name: None,
            asyncio.Event(),
        )
    )

    assert scans == [None, None]


def test_wechat_new_messages_can_limit_scan_to_changed_shard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from grouppulse.wechatdb import WeChatDB

    reader = WeChatDB(Path("/not-used"), b"\0" * 32)
    opened: list[Path] = []

    class FakeConnection:
        def execute(self, *_args, **_kwargs):
            return SimpleNamespace(fetchall=lambda: [])

    def fake_open(path: Path):
        opened.append(path)
        return FakeConnection()

    monkeypatch.setattr(reader, "shards", lambda: [Path("message_1.db"), Path("message_2.db")])
    monkeypatch.setattr(reader, "_shard_tables", lambda _path: {"t": "room@chatroom"})
    monkeypatch.setattr(reader, "_open", fake_open)

    assert reader.new_messages(None, {"message_2.db"}) == []
    assert opened == [Path("message_2.db")]


def test_telegram_reconnect_backfill_uses_last_live_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from grouppulse import telegram

    stop = asyncio.Event()
    calls: list[dict[str, int]] = []
    pauses: list[float] = []

    class FakeClient:
        online = True

        def is_connected(self) -> bool:
            return self.online

    client = FakeClient()

    async def fake_pause(seconds: float, _stop: asyncio.Event) -> None:
        pauses.append(seconds)
        if seconds == telegram._RECONNECT_POLL_SECONDS:
            client.online = not client.online

    async def fake_backfill(
        _client,
        _store,
        _hub,
        _token_index,
        _chats,
        _stop,
        *,
        last_ids=None,
        cursor_out=None,
    ) -> int:
        calls.append(dict(last_ids or {}))
        if len(calls) == 2:
            stop.set()
        return 0

    monkeypatch.setattr(telegram, "_pause", fake_pause)
    monkeypatch.setattr(telegram, "_backfill_telegram_history", fake_backfill)

    asyncio.run(
        telegram._history_sync_loop(
            client,
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
            [-1001],
            stop,
            initial_last_ids={"tg:-1001": 10},
            live_last_ids={"tg:-1001": 20},
        )
    )

    assert calls == [{"tg:-1001": 10}, {"tg:-1001": 20}]
    assert pauses == [
        telegram._INITIAL_HISTORY_DELAY_SECONDS,
        telegram._RECONNECT_POLL_SECONDS,
        telegram._RECONNECT_POLL_SECONDS,
        telegram._RECONNECT_HISTORY_DELAY_SECONDS,
    ]


def test_remote_image_hosts_are_allowlisted() -> None:
    assert allowed_sticker_url("https://emoji.qpic.cn/sticker.png")
    assert allowed_sticker_url("https://szextshort.weixin.qq.com/x")
    assert not allowed_sticker_url("http://127.0.0.1:8765/secret")
    assert not allowed_sticker_url("https://evil.example/x")
    assert allowed_emote_url(
        "https://cdn.jsdelivr.net/gh/YiJio/emoji-chinese@1.1.0/wx/wx-new/default/wl.png"
    )
    assert allowed_emote_url("https://res.wx.qq.com/mpres/htmledition/images/icon/emotion/1.gif")
    assert not allowed_emote_url("http://res.wx.qq.com/x.gif")
    assert allowed_chainicon_url("https://www.google.com/s2/favicons?sz=64&domain=solana.com")
    assert allowed_chainicon_url("https://t2.gstatic.com/faviconV2")
    assert not allowed_chainicon_url("https://www.google.com/search")
    assert not allowed_chainicon_url("http://127.0.0.1:10392/x")


def test_telegram_member_search_keeps_history_when_members_are_hidden(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from grouppulse import telegram

    client.app.state.persist.save(
        {
            "id": "tg-hidden-sender",
            "conversationId": "tg:-100999",
            "senderUsername": "tg:404",
            "senderName": "可见成员",
            "createTime": int(time.time()),
            "receivedAt": 1,
            "text": "hello",
        }
    )

    async def hidden(*_args: object, **_kwargs: object) -> list[dict[str, str]]:
        raise telegram.TelegramMembersError("成员列表被隐藏")

    monkeypatch.setattr(telegram, "is_connected", lambda: True)
    monkeypatch.setattr(telegram, "list_members", hidden)
    response = client.get("/api/telegram/chats/-100999/members")
    assert response.status_code == 200
    payload = response.json()
    assert payload["warning"] == "成员列表被隐藏"
    assert payload["members"] == [
        {
            "id": "tg:404",
            "name": "可见成员",
            "handle": "",
            "source": "history",
        }
    ]


def test_telegram_channel_post_uses_channel_id_as_sender() -> None:
    from grouppulse.telegram import _card

    event = SimpleNamespace(
        chat_id=-100123,
        sender_id=-100123,
        chat=SimpleNamespace(title="测试频道"),
        sender=SimpleNamespace(title="测试频道"),
        message=SimpleNamespace(
            id=7,
            message="频道广播",
            date=None,
            reply_to_msg_id=None,
        ),
    )
    card = _card(event)
    assert card is not None
    assert card["conversationId"] == "tg:-100123"
    assert card["senderUsername"] == "tg:-100123"
    assert card["conversationName"] == "测试频道"
    assert card["senderName"] == "测试频道"


def test_telegram_live_reply_does_not_delay_message_delivery(tmp_path: Path) -> None:

    from grouppulse import telegram

    settings_store = SettingsStore(tmp_path / "settings.json")
    persist = CardStore(tmp_path / "feed.db")
    hub = Hub(persist)
    queue = hub.subscribe()
    reply_started = asyncio.Event()
    release_reply = asyncio.Event()

    message = SimpleNamespace(
        id=7,
        message="当前消息",
        date=datetime.now(tz=UTC),
        reply_to_msg_id=3,
        out=False,
    )

    async def get_reply_message() -> SimpleNamespace:
        reply_started.set()
        await release_reply.wait()
        return SimpleNamespace(
            id=3,
            message="被引用消息",
            sender_id=8,
            sender=SimpleNamespace(first_name="Bob", last_name="", title="", username="bob"),
        )

    message.get_reply_message = get_reply_message
    event = SimpleNamespace(
        chat_id=-100123,
        sender_id=7,
        chat=SimpleNamespace(title="测试群"),
        sender=SimpleNamespace(first_name="Alice", last_name="", title="", username=""),
        message=message,
    )

    async def run() -> None:
        quote_tasks: set[asyncio.Task[None]] = set()
        await telegram._ingest_live_event(
            event,
            settings_store,
            hub,
            None,  # type: ignore[arg-type]
            quote_tasks,
        )
        first = await asyncio.wait_for(queue.get(), timeout=1)
        assert first["type"] == "message"
        assert first["card"]["quoteText"] == ""
        await asyncio.wait_for(reply_started.wait(), timeout=1)
        assert first["card"]["receivedAt"] > 0

        release_reply.set()
        await asyncio.wait_for(asyncio.gather(*quote_tasks), timeout=1)
        patch = await asyncio.wait_for(queue.get(), timeout=1)
        assert patch["type"] == "patch"
        assert patch["card"]["quoteName"] == "Bob"
        assert patch["card"]["quoteText"] == "被引用消息"
        assert patch["card"]["quoteUsername"] == "tg:8"

    asyncio.run(run())


def test_telegram_history_backfills_gap_oldest_first(
    tmp_path: Path,
) -> None:
    from grouppulse import telegram

    now = 1_800_000_000
    conversation = "tg:-100123"
    settings_store = SettingsStore(tmp_path / "settings.json")
    persist = CardStore(tmp_path / "feed.db")
    persist.save(
        {
            "id": f"{conversation}:40",
            "conversationId": conversation,
            "createTime": now - 100,
            "receivedAt": now - 100,
            "localId": 40,
            "text": "already stored",
        }
    )
    hub = Hub(persist)
    calls: list[dict[str, object]] = []

    def message(message_id: int, at: int, text: str) -> SimpleNamespace:
        return SimpleNamespace(
            id=message_id,
            message=text,
            date=datetime.fromtimestamp(at, tz=UTC),
            reply_to_msg_id=None,
            out=False,
            sender_id=7,
            sender=SimpleNamespace(
                first_name="Alice",
                last_name="",
                title="",
                username="alice",
            ),
        )

    rows = [
        message(42, now - 20, "latest 0x" + "a" * 40),
        message(41, now - 30, "earlier 0x" + "b" * 40),
    ]

    class FakeClient:
        async def get_entity(self, chat_id: int) -> SimpleNamespace:
            assert chat_id == -100123
            return SimpleNamespace(
                id=chat_id,
                title="Telegram 信号群",
                broadcast=False,
            )

        def iter_messages(self, _chat: object, **kwargs: object):
            calls.append(kwargs)

            async def generate():
                for row in rows:
                    yield row

            return generate()

    cursor: dict[str, int] = {}
    inserted = asyncio.run(
        telegram._backfill_telegram_history(
            FakeClient(),
            settings_store,
            hub,
            None,  # type: ignore[arg-type]
            [-100123],
            asyncio.Event(),
            now=now,
            cursor_out=cursor,
        )
    )

    assert inserted == 2
    assert calls == [{"limit": 5000, "min_id": 40}]
    cards = hub.messages()
    assert [card["localId"] for card in cards] == [41, 42]
    assert cards[0]["conversationName"] == "Telegram 信号群"
    assert cards[0]["senderName"] == "Alice"
    assert cards[1]["addresses"] == ["0x" + "a" * 40]
    assert persist.latest_telegram_id(conversation) == 42
    assert persist.latest_telegram_ids([conversation]) == {conversation: 42}
    assert cursor == {conversation: 42}
    assert hub.status()["telegramHistoryCount"] == 2
    assert hub.status()["telegramHistoryAt"] > 0


def test_direct_quote_and_skipped_types() -> None:
    xml = (
        'wxid_me01:\n<?xml version="1.0"?><msg><appmsg><title>示例引用</title><type>57</type>'
        "<refermsg><type>1</type><chatusr>wxid_other</chatusr><displayname>群友</displayname>"
        "<content>原话</content></refermsg></appmsg></msg>"
    )
    row = parse_row(local_type=(57 << 32) | 49, sender="wxid_me01", content=xml)
    assert row["renderType"] == "quote"
    assert row["content"] == "示例引用"
    assert row["quoteTitle"] == "群友"
    assert row["quoteContent"] == "原话"
    assert row["quoteUsername"] == "wxid_other"
    card = normalize_message_event(
        {"type": "message", "username": "12345678@chatroom", "message": {"id": "x", **row}}
    )
    assert card is not None and card["quoteText"] == "原话"
    voice = 'wxid_me01:\n<msg><voicemsg voicelength="9230" /></msg>'
    assert parse_row(local_type=34, sender="wxid_me01", content=voice)["content"] == "[语音 9秒]"
    record = (
        "<msg><appmsg><title>群聊的聊天记录</title><des>大白:[图片]&#x0D;&#x0A;大白:冲</des>"
        "<type>19</type></appmsg></msg>"
    )
    row = parse_row(local_type=(19 << 32) | 49, sender="", content=record)
    assert row["renderType"] == "chatHistory"
    assert row["content"] == "大白:[图片]\n大白:冲"
    assert parse_row(local_type=10000, sender="", content="<sysmsg/>") is None
    pat = "<msg><appmsg><title>拍了拍</title><type>62</type></appmsg></msg>"
    assert parse_row(local_type=(62 << 32) | 49, sender="", content=pat) is None
    assert parse_row(local_type=3, sender="wxid_me01", content="wxid_me01:\n<msg/>") == {
        "renderType": "image",
        "content": "",
    }


def _v2_dat(plain: bytes, aes_key: bytes, xor_key: int, aes_size: int = 1024) -> bytes:
    from cryptography.hazmat.primitives import padding
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    padder = padding.PKCS7(128).padder()
    head = padder.update(plain[:aes_size]) + padder.finalize()
    encryptor = Cipher(algorithms.AES(aes_key), modes.ECB()).encryptor()
    head = encryptor.update(head) + encryptor.finalize()
    tail = bytes(value ^ xor_key for value in plain[aes_size:])
    sizes = aes_size.to_bytes(4, "little") + len(tail).to_bytes(4, "little")
    header = b"\x07\x08V2\x08\x07" + sizes + b"\x01"
    return header + head + tail


def test_decode_v2_image_and_skip_wxgf(tmp_path: Path) -> None:
    from grouppulse.wximage import decode_dat, load_image

    key = b"0123456789abcdef"
    jpeg = b"\xff\xd8\xff\xe0" + bytes(range(256)) * 12
    assert decode_dat(_v2_dat(jpeg, key, 0x5A), key, 0x5A) == jpeg

    room, name = "a" * 32, "b" * 32
    folder = tmp_path / "msg" / "attach" / room / "2026-10" / "Img"
    folder.mkdir(parents=True)
    (folder / f"{name}.dat").write_bytes(_v2_dat(b"wxgf" + bytes(2000), key, 0x5A))
    (folder / f"{name}_t.dat").write_bytes(_v2_dat(jpeg, key, 0x5A))
    ref = f"{room}/2026-10/{name}"
    assert load_image(tmp_path, ref, key, 0x5A, hd=True) == (jpeg, "image/jpeg", "t")
    assert load_image(tmp_path, "../etc/passwd", key, 0x5A) is None
    hd_jpeg = b"\xff\xd8\xff\xe0" + bytes(range(256)) * 40
    (folder / f"{name}_h.dat").write_bytes(_v2_dat(hd_jpeg, key, 0x5A))
    assert load_image(tmp_path, ref, key, 0x5A, hd=True) == (hd_jpeg, "image/jpeg", "h")
    assert load_image(tmp_path, ref, key, 0x5A, hd=False) == (jpeg, "image/jpeg", "t")


def test_prune_cache_removes_files_older_than_ttl(tmp_path: Path) -> None:
    import os

    folder = tmp_path / "stickers"
    folder.mkdir()
    now = 1_800_000_000.0
    for name, stamp in (("expired.bin", now - 3601), ("fresh.bin", now - 3600)):
        path = folder / name
        path.write_bytes(b"x" * 10)
        os.utime(path, (stamp, stamp))

    assert (
        prune_cache(
            folder,
            1024,
            max_age_seconds=3600,
            now=now,
        )
        == 1
    )
    assert [item.name for item in folder.iterdir()] == ["fresh.bin"]
