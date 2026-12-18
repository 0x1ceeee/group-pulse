"""信息流核心：消息规范化、配置、存储、查询和 Web API。"""

from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from grouppulse.config import (
    SettingsStore,
    normalize_settings,
    validate_upstream_base,
)
from grouppulse.direct import DirectSource
from grouppulse.hub import Hub
from grouppulse.normalize import extract_groups, normalize_message_event
from grouppulse.peaks import resolve_contract_base
from grouppulse.store import CardStore
from grouppulse.upstream import _stream_urls, annotate_calls, parse_sse_block
from tests.support import ROOT, StubTranslator, event


def test_private_and_system_messages_are_dropped() -> None:
    assert normalize_message_event(event("wxid_friend")) is None
    assert normalize_message_event(event(renderType="system", content="邀请加入了群聊")) is None


def test_group_message_keeps_address_quote_and_name() -> None:
    card = normalize_message_event(
        event(
            renderType="quote",
            quoteTitle="群友",
            quoteUsername="wxid_quoted",
            quoteContent="按键加原始输入法",
        )
    )
    assert card is not None
    assert card["conversationId"] == "12345678@chatroom"
    assert card["senderName"] == "示例号"
    assert card["quoteName"] == "群友"
    assert card["quoteUsername"] == "wxid_quoted"
    assert card["quoteText"] == "按键加原始输入法"
    assert len(card["addresses"]) == 1
    assert card["tickers"] == ["$BTC"]
    assert card["cas"]
    assert card["demo"] is False


def test_xml_blob_is_not_shown_raw() -> None:
    card = normalize_message_event(event(renderType="image", content="<msg><img /></msg>"))
    assert card is not None
    assert card["text"] == "[图片]"


def test_sse_block_and_stream_target() -> None:
    assert parse_sse_block('id: 1\ndata: {"type":"ready"}\n') == {"type": "ready"}
    assert parse_sse_block(": ping") is None
    urls = _stream_urls(
        {
            "upstream_base": "http://127.0.0.1:10392",
            "groups": [{"id": "12345678@chatroom", "name": ""}],
        }
    )
    assert len(urls) == 1
    assert "interval_ms=300" in urls[0]
    assert "username=" not in urls[0]
    all_groups = _stream_urls({"upstream_base": "http://127.0.0.1:10392", "groups": []})
    assert urls == all_groups


def test_extract_groups_ignores_private_chats() -> None:
    groups = extract_groups(
        {
            "sessions": [
                {"username": "wxid_me", "displayName": "私聊"},
                {"userName": "999@chatroom", "nickName": "Alpha"},
            ]
        }
    )
    assert groups == [{"id": "999@chatroom", "name": "Alpha"}]


def test_upstream_must_stay_on_loopback() -> None:
    assert validate_upstream_base("http://localhost:10392/") == "http://localhost:10392"
    with pytest.raises(ValueError):
        validate_upstream_base("https://127.0.0.1:10392")
    with pytest.raises(ValueError):
        validate_upstream_base("http://10.0.0.8:10392")
    with pytest.raises(ValueError):
        normalize_settings({"gmgn_overlay": "yes"})


def test_limited_http_read_aborts_before_loading_oversized_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx

    from grouppulse import http as http_mod

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 1024)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(http_mod, "client", lambda: client)
    try:
        with pytest.raises(http_mod.BodyTooLarge):
            asyncio.run(
                http_mod._limited_get(
                    "https://example.com/image.png",
                    timeout=2,
                    headers=None,
                    max_bytes=64,
                )
            )
    finally:
        asyncio.run(client.aclose())


def test_hub_queue_overflow_requests_frontend_resync() -> None:
    queue: asyncio.Queue[dict[str, object]] = asyncio.Queue(maxsize=2)
    queue.put_nowait({"type": "message", "id": "one"})
    queue.put_nowait({"type": "message", "id": "two"})
    Hub._offer(queue, {"type": "message", "id": "three"})
    assert queue.get_nowait() == {"type": "resync"}
    assert queue.empty()


def test_hub_does_not_keep_phantom_card_when_persist_fails() -> None:
    class FlakyStore:
        attempts = 0

        def save(self, _card: dict, *, replace: bool = True) -> None:
            assert replace is False
            self.attempts += 1
            if self.attempts == 1:
                raise OSError("disk full")

    store = FlakyStore()
    hub = Hub(persist=store)  # type: ignore[arg-type]
    card = {
        "id": "retry-after-disk-error",
        "conversationId": "12345678@chatroom",
        "createTime": 1_800_000_000,
        "receivedAt": 1_800_000_000,
    }
    with pytest.raises(OSError):
        hub.publish(card, notify=False)
    assert hub.messages() == []
    assert hub.publish(card, notify=False) is True
    assert [item["id"] for item in hub.messages()] == ["retry-after-disk-error"]


def test_translation_endpoint_caches_without_touching_original(
    client: TestClient,
) -> None:
    fake = StubTranslator()
    client.app.state.translator = fake  # type: ignore[attr-defined]
    address = "0x" + "cd" * 20
    text = (
        "The project published a long update about its community and liquidity plan. "
        f"The official contract is {address}, and the team keeps mentioning $PEPE. "
        "This final paragraph explains how the remaining roadmap will be delivered."
    )
    card = normalize_message_event(
        event(
            id="translation-cache-test",
            createTime=int(time.time()),
            content=text,
        )
    )
    assert card is not None
    client.app.state.hub.publish(card, notify=False)  # type: ignore[attr-defined]

    first = client.post("/api/translate", json={"cardId": card["id"]})
    assert first.status_code == 200
    payload = first.json()
    assert payload["cached"] is False
    assert address in payload["translation"]["text"]
    assert "$PEPE" in payload["translation"]["text"]
    assert len(fake.calls) == 1

    second = client.post("/api/translate", json={"cardId": card["id"]})
    assert second.status_code == 200
    assert second.json()["cached"] is True
    assert len(fake.calls) == 1

    messages = client.get("/api/messages").json()["messages"]
    stored = next(item for item in messages if item["id"] == card["id"])
    assert stored["text"] == text
    assert stored["translation"]["text"] == payload["translation"]["text"]


def test_translation_endpoint_respects_hidden_card_source(
    client: TestClient,
) -> None:
    fake = StubTranslator()
    client.app.state.translator = fake  # type: ignore[attr-defined]
    room = "12345678@chatroom"
    client.put("/api/settings", json={"blocked_groups": [room]})
    card = normalize_message_event(
        event(
            id="translation-blocked-group",
            createTime=int(time.time()),
            content=("The project published a long update about its community and liquidity plan."),
        )
    )
    assert card is not None
    client.app.state.hub.publish(card, notify=False)  # type: ignore[attr-defined]

    response = client.post("/api/translate", json={"cardId": card["id"]})
    assert response.status_code == 404
    assert fake.calls == []


def test_hub_async_publish_persists_and_broadcasts(tmp_path: Path) -> None:
    persist = CardStore(tmp_path / "feed.db")
    hub = Hub(persist=persist)
    card = {
        "id": "async-card",
        "conversationId": "12345678@chatroom",
        "createTime": 1_800_000_000,
        "receivedAt": 1_800_000_000,
        "senderUsername": "wxid_async",
        "text": "async ingest",
    }

    async def run() -> dict:
        queue = hub.subscribe()
        try:
            assert await hub.publish_async(card) is True
            return await asyncio.wait_for(queue.get(), timeout=1)
        finally:
            hub.unsubscribe(queue)

    event = asyncio.run(run())
    assert event["type"] == "message"
    assert event["card"]["id"] == "async-card"
    assert persist.get("async-card")["text"] == "async ingest"
    timing = hub.status()["timing"]
    assert timing["publishWaitMs"]["count"] == 1
    assert timing["publishMs"]["count"] == 1
    assert timing["ingestAgeMs"]["count"] == 1


def test_hub_deferred_mentions_do_not_delay_live_messages(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    persist = CardStore(tmp_path / "feed.db")
    hub = Hub(persist=persist)
    now = int(time.time())
    address = "0x" + "de" * 20
    started = threading.Event()
    release = threading.Event()
    stats_calls: list[str] = []
    original_stats = persist.mention_stats

    def slow_stats(*args, **kwargs):
        stats_calls.append(str(args[0]))
        started.set()
        assert release.wait(timeout=3)
        return original_stats(*args, **kwargs)

    monkeypatch.setattr(persist, "mention_stats", slow_stats)
    cards = [
        {
            "id": f"live-{index}",
            "conversationId": "12345678@chatroom",
            "createTime": now + index,
            "receivedAt": (now + index) * 1000,
            "senderUsername": f"wxid_live_{index}",
            "addresses": [address],
            "tokenCards": [{"address": address, "chain": "bsc"}],
        }
        for index in range(2)
    ]

    async def run() -> list[dict]:
        queue = hub.subscribe()
        try:
            for card in cards:
                assert await hub.publish_async(card, defer_mentions=True) is True

            messages = [
                await asyncio.wait_for(queue.get(), timeout=1),
                await asyncio.wait_for(queue.get(), timeout=1),
            ]
            assert [message["type"] for message in messages] == ["message", "message"]
            await asyncio.to_thread(started.wait, 2)

            # 提及统计还卡在后台，但两条实时消息已经送达。
            assert queue.empty()
            release.set()
            patches = [
                await asyncio.wait_for(queue.get(), timeout=2),
                await asyncio.wait_for(queue.get(), timeout=2),
            ]
            await hub.close_async()
            return patches
        finally:
            release.set()
            hub.unsubscribe(queue)

    patches = asyncio.run(run())
    assert len(stats_calls) == 1
    assert [patch["type"] for patch in patches] == ["patch", "patch"]
    assert {
        patch["card"]["mentions"]["total"]["count"] for patch in patches
    } == {2}
    assert hub.status()["timing"]["mentionsMs"]["count"] == 1


def test_hub_clear_all_async_clears_memory_and_disk(tmp_path: Path) -> None:
    persist = CardStore(tmp_path / "feed.db")
    hub = Hub(persist=persist)

    async def run() -> list[dict]:
        card = {
            "id": "clear-all",
            "conversationId": "12345678@chatroom",
            "createTime": 1_800_000_000,
            "receivedAt": 1_800_000_000,
            "text": "clear me",
        }
        await hub.publish_async(card, notify=False)
        queue = hub.subscribe()
        try:
            await hub.clear_all_async()
            first = await asyncio.wait_for(queue.get(), timeout=1)
            return [first]
        finally:
            hub.unsubscribe(queue)

    events = asyncio.run(run())
    assert events[0]["type"] == "cleared"
    assert hub.messages() == []
    assert persist.get("clear-all") is None


def test_hub_mentions_use_current_visibility_settings(tmp_path: Path) -> None:
    """实时推送补提及次数时也要排除当前屏蔽的发言人。"""
    persist = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ae" * 20
    persist.save(
        {
            "id": "visible-before-live",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_alpha",
            "createTime": now - 10,
            "receivedAt": (now - 10) * 1000,
            "addresses": [address],
            "tokenCards": [{"address": address, "chain": "bsc"}],
        }
    )
    settings = {"blocked_users": ["wxid_spam"]}
    hub = Hub(persist=persist, settings_provider=lambda: settings)
    blocked_card = {
        "id": "blocked-live",
        "conversationId": "g1@chatroom",
        "senderUsername": "wxid_spam",
        "createTime": now,
        "receivedAt": now * 1000,
        "addresses": [address],
        "tokenCards": [{"address": address, "chain": "bsc"}],
    }

    async def run() -> tuple[dict, dict]:
        queue = hub.subscribe()
        try:
            assert await hub.publish_async(blocked_card) is True
            message = await asyncio.wait_for(queue.get(), timeout=1)
            patch = await asyncio.wait_for(queue.get(), timeout=1)
            return message, patch
        finally:
            hub.unsubscribe(queue)

    message, patch = asyncio.run(run())
    assert message["type"] == "message"
    assert patch["type"] == "patch"
    assert patch["card"]["mentions"]["recent"]["count"] == 1


def test_sensitive_files_are_owner_only(tmp_path: Path) -> None:
    """data/ 里的东西默认是 0644（同一台 Mac 的其它用户账号能读）——
    聊天明文库、GMGN Key、微信库密钥、访问令牌都必须在落盘时就收紧到 0600。"""
    import stat as stat_mod
    from concurrent.futures import ThreadPoolExecutor

    from grouppulse.config import SettingsStore, api_token, harden_data_dir
    from grouppulse.store import CardStore

    SettingsStore(tmp_path / "settings.json").replace({"gmgn_api_key": "gmgn_test"})
    DirectSource(tmp_path / "direct.json")._save({"db_key": "x" * 64})
    CardStore(tmp_path / "feed.db")
    with ThreadPoolExecutor(max_workers=4) as pool:
        tokens = list(pool.map(lambda _: api_token(tmp_path), range(8)))
    assert len(set(tokens)) == 1
    token = tokens[0]
    harden_data_dir(tmp_path)

    for name in ("settings.json", "direct.json", "feed.db", "api_token"):
        mode = stat_mod.S_IMODE((tmp_path / name).stat().st_mode)
        assert mode == 0o600, f"{name} 权限是 {oct(mode)}"
    assert stat_mod.S_IMODE(tmp_path.stat().st_mode) == 0o700
    assert len(token) >= 32
    assert list(tmp_path.glob(".*.tmp")) == []


def test_blocked_ca_keeps_the_card(client: TestClient) -> None:
    """「不看此CA」不是整条隐藏：卡片照样下发，前端只把那个合约那一段盖住。"""
    persist = client.app.state.persist
    room = "12345678@chatroom"
    address = "0xAbCdEf1234567890abcdef1234567890abcdef12"
    other = "0x9999999999999999999999999999999999999999"
    for index, (card_id, sender, addrs) in enumerate(
        (("ca-a", "alice", [address]), ("ca-b", "bob", [address]), ("ca-c", "alice", [other]))
    ):
        persist.save(
            {
                "id": card_id,
                "conversationId": room,
                "createTime": 1_800_000_000 + index,
                "receivedAt": 1 + index,
                "senderUsername": sender,
                "text": "看看这个",
                "addresses": addrs,
                "cas": [],
            }
        )
    client.put("/api/settings", json={"blocked_cas": [address]})
    ids = {item["id"] for item in client.get("/api/messages?limit=10").json()["messages"]}
    assert ids == {"ca-a", "ca-b", "ca-c"}


def test_call_card_uses_first_sighting_snapshot_not_chain_split() -> None:
    """旧无链记录和新链记录分叉时，消息卡仍以首次发现时的 247K 为基准。"""
    address = "0x" + "ea" * 20
    first_at = 1_792_435_194
    snapshot = {
        "firstAt": first_at,
        "baseAt": first_at,
        "baseMcap": 247_871.66,
        "peakMcap": 2_830_000,
    }

    class FakeCalls:
        def touch(self, *args, **kwargs):
            raise AssertionError("有本地快照时不应依赖 calls.json 的链键")

    index = SimpleNamespace(calls=FakeCalls())
    token = {
        "address": address,
        "chain": "robinhood",
        "symbol": "SEASON",
        "marketCap": 2_582_155.7,
    }
    out = annotate_calls(
        index,
        "later-card",
        [token],
        address,
        snapshot=snapshot,
        card_at=first_at + 5 * 86400,
    )[0]
    assert out["call"]["at"] == first_at
    assert out["call"]["baseAt"] == first_at
    assert out["call"]["mcapText"] == "247.87K"
    assert out["call"]["multiple"] == 10.42


def test_late_enrichment_leaves_first_discovery_price_unknown() -> None:
    """旧消息后来补行情时，既不能冒充首发，也不能用后续 K 线倒推。"""
    now = int(time.time())
    first_at = now - 2 * 3600
    snapshot = {
        "firstAt": first_at,
        "baseAt": first_at,
        "baseMcap": 1_941.65,
        "baseQuoteAt": now,
    }

    class FakeIndex:
        async def kline_mcap_first(
            self,
            address: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            raise AssertionError("不能用后续 K 线补首发价")

    out = asyncio.run(
        resolve_contract_base(
            FakeIndex(),
            None,
            {"address": "bp4kiGw22njEXkpvoBjhUejXuhGMiPrfLjPSWfmpump", "chain": "sol"},
            snapshot,
            now=now,
        )
    )
    assert out["baseMcap"] == 0
    assert out["source"] == ""


def test_blocked_cas_normalised() -> None:
    """屏蔽的合约去重、EVM 转小写、TON 保留 base64url；不像地址的直接拒绝。"""
    address = "0xAbCdEf1234567890abcdef1234567890abcdef12"
    ton = "EQ" + "A" * 46
    cleaned = normalize_settings({"blocked_cas": [address, address.lower(), ton]})["blocked_cas"]
    assert cleaned == [address.lower(), ton]
    assert normalize_settings({})["blocked_cas"] == []
    with pytest.raises(ValueError):
        normalize_settings({"blocked_cas": ["不是地址"]})


def test_api_requires_access_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """接口要访问令牌：同机其它用户账号连得上 8765，但读不到东西。
    令牌落在 data/api_token（0600），带 ?t= 打开一次页面就种下 cookie。"""
    monkeypatch.setenv("WECHAT_FEED_HOME", str(tmp_path))
    monkeypatch.setenv("WECHAT_FEED_ROOT", str(ROOT))
    monkeypatch.setenv("WECHAT_FEED_DISABLE_UPSTREAM", "1")
    monkeypatch.setenv("WECHAT_FEED_DISABLE_TOKEN", "1")
    monkeypatch.setenv("WECHAT_FEED_DISABLE_DIRECT", "1")
    from grouppulse.config import api_token
    from grouppulse.server import create_app

    token = api_token(tmp_path)
    assert len(token) >= 32

    with TestClient(create_app()) as anon:
        assert anon.get("/api/health").status_code == 401
        page = anon.get(f"/?t={token}")
        assert page.status_code == 200
        assert "wf_token=" in page.headers.get("set-cookie", "")
        # 登录过一次之后，cookie 自动带着走
        assert anon.get("/api/health").status_code == 200

    with TestClient(create_app()) as other:
        assert other.get("/api/health").status_code == 401
        other.headers.update({"x-wf-token": token})
        assert other.get("/api/health").status_code == 200
        assert other.get(f"/api/messages?limit=1&t={token}").status_code == 200
        assert other.get("/assets/feed.js").status_code == 200  # 静态文件不挡


def test_api_defaults_mask_secrets_and_reject_remote_upstream(
    client: TestClient,
) -> None:
    settings = client.get("/api/settings").json()
    for key in (
        "all_feed_groups",
        "blocked_groups",
        "blocked_users",
        "starred_users",
        "focus_starred_users",
        "groups",
    ):
        assert settings[key] == []
    assert settings["star_colors"] == {}
    assert settings["group_users"] == {}
    assert settings["mcap_format"] == "en"

    page = client.get("/")
    assert page.status_code == 200
    assert "no-store" in page.headers["cache-control"]
    assert "群脉" in page.text

    rejected = client.put(
        "/api/settings",
        json={"upstream_base": "http://example.com:10392"},
    )
    assert rejected.status_code == 400
    saved = client.put("/api/settings", json={"gmgn_api_key": "gmgn_abc12345"}).json()
    assert saved["has_gmgn_key"] is True
    assert saved["gmgn_api_key"] == ""
    assert client.get("/api/settings").json()["gmgn_api_key"] == ""


def test_messages_api_respects_feed_groups(client: TestClient) -> None:
    room_a = "111111111111@chatroom"
    room_b = "222222222222@chatroom"
    saved = client.put(
        "/api/settings",
        json={"all_feed_groups": [room_a], "ca_feed_groups": [room_b]},
    )
    assert saved.status_code == 200
    persist = client.app.state.persist
    now = 1_800_000_000
    persist.save(
        {
            "id": "all-mode",
            "conversationId": room_a,
            "createTime": now,
            "receivedAt": 2,
            "text": "all",
            "addresses": [],
            "cas": [],
        }
    )
    persist.save(
        {
            "id": "ca-mode",
            "conversationId": room_a,
            "createTime": now,
            "receivedAt": 1,
            "text": "ca",
            "addresses": ["0xabc"],
            "cas": [{"address": "0xabc"}],
        }
    )
    persist.save(
        {
            "id": "legacy-ca-source",
            "conversationId": room_b,
            "createTime": now,
            "receivedAt": 0,
            "text": "旧 CA 来源不应再生效",
            "addresses": ["0xdef"],
            "cas": [{"address": "0xdef"}],
        }
    )
    first = client.get("/api/messages?limit=10").json()["messages"]
    assert [item["id"] for item in first] == ["all-mode", "ca-mode"]
    only_ca = client.get("/api/messages?limit=10&ca_only=true").json()["messages"]
    assert [item["id"] for item in only_ca] == ["ca-mode"]
    mixed = client.get("/api/messages?limit=10&include_all_groups=true").json()["messages"]
    assert {item["id"] for item in mixed} == {
        "all-mode",
        "ca-mode",
        "legacy-ca-source",
    }


def test_settings_round_trip(tmp_path: Path) -> None:
    store = SettingsStore(tmp_path / "settings.json")
    saved = store.replace(
        {"groups": [{"id": "12345678@chatroom", "name": "信号群"}], "gmgn_overlay": False}
    )
    assert saved["gmgn_overlay"] is False
    again = SettingsStore(tmp_path / "settings.json").get()
    assert again["groups"][0]["name"] == "信号群"
    blocked = store.replace(
        {
            "blocked_groups": ["12345678@chatroom"],
            "ca_only": True,
            "gmgn_api_key": "gmgn_abc12345",
        }
    )
    assert blocked["blocked_groups"] == ["12345678@chatroom"]
    assert blocked["ca_only"] is True
    assert blocked["gmgn_api_key"] == "gmgn_abc12345"
    starred = store.replace({"starred_users": ["wxid_alpha"], "float_panel": True})
    assert starred["starred_users"] == ["wxid_alpha"]
    focused = store.replace({"focus_starred_users": ["wxid_alpha", "wxid_unknown"]})
    assert focused["focus_starred_users"] == ["wxid_alpha"]
    muted = store.replace({"blocked_users": ["wxid_spam", "wxid_spam"]})
    assert muted["blocked_users"] == ["wxid_spam"]
    users = store.replace({"group_users": {"12345678@chatroom": ["wxid_alpha"]}})
    assert users["group_users"] == {"12345678@chatroom": ["wxid_alpha"]}
    assert normalize_settings({})["board_allow_unverified"] is True
    # 旧版保存下来的 false 属于旧默认值，迁移一次；带新版版本号的 false
    # 才是用户显式关闭，必须保留。
    assert normalize_settings({"board_allow_unverified": False})[
        "board_allow_unverified"
    ] is True
    assert normalize_settings(
        {"board_allow_unverified": False, "settings_revision": 3}
    )["board_allow_unverified"] is False
    strict = store.replace({"board_allow_unverified": False})
    assert strict["board_allow_unverified"] is False
    assert SettingsStore(tmp_path / "settings.json").get()[
        "board_allow_unverified"
    ] is False
    with pytest.raises(ValueError):
        normalize_settings({"board_allow_unverified": "yes"})
    colored = store.replace(
        {"starred_users": ["wxid_alpha"], "star_colors": {"wxid_alpha": "rose"}}
    )
    assert colored["star_colors"] == {"wxid_alpha": "rose"}
    assert starred["float_panel"] is True
    normal = store.replace({"starred_users": []})
    assert normal["focus_starred_users"] == []


def test_messages_with_identical_timestamps_use_id_as_pagination_tiebreaker(
    client: TestClient,
) -> None:
    """同一毫秒的多条消息不能因为游标相等而整页消失。"""
    persist = client.app.state.persist
    now = int(time.time())
    for index in range(5):
        persist.save(
            {
                "id": f"same-{index}",
                "conversationId": "12345678@chatroom",
                "createTime": now,
                "receivedAt": now * 1000,
                "text": f"same {index}",
                "addresses": [],
                "cas": [],
            }
        )
    first = client.get("/api/messages?limit=2").json()
    assert [item["id"] for item in first["messages"]] == ["same-4", "same-3"]
    last = first["messages"][-1]
    second = client.get(
        "/api/messages",
        params={
            "limit": 2,
            "before": last["createTime"],
            "before_received": last["receivedAt"],
            "before_id": last["id"],
        },
    ).json()
    assert [item["id"] for item in second["messages"]] == ["same-2", "same-1"]


def test_api_messages_filter_group_and_blocked_users(client: TestClient) -> None:
    room = "12345678@chatroom"
    saved = client.put(
        "/api/settings",
        json={
            "groups": [{"id": room, "name": ""}],
            "group_users": {room: ["wxid_alpha", "wxid_spam"]},
            "blocked_users": ["wxid_spam"],
        },
    )
    assert saved.status_code == 200
    assert saved.json()["group_users"] == {room: ["wxid_alpha", "wxid_spam"]}
    assert saved.json()["blocked_users"] == ["wxid_spam"]
    persist = client.app.state.persist
    now = 1_800_000_000
    for index, sender in enumerate(("wxid_alpha", "wxid_spam", "wxid_other")):
        persist.save(
            {
                "id": sender,
                "conversationId": room,
                "senderUsername": sender,
                "createTime": now,
                "receivedAt": 3 - index,
                "text": sender,
                "addresses": [],
                "cas": [],
            }
        )
    listed = client.get("/api/messages").json()["messages"]
    assert [item["id"] for item in listed] == ["wxid_alpha"]


def test_messages_ca_only_follows_query_not_settings(client: TestClient) -> None:
    persist = client.app.state.persist
    persist.save(
        {
            "id": "plain",
            "conversationId": "12345678@chatroom",
            "createTime": 1_800_000_100,
            "receivedAt": 1,
            "text": "hello",
            "addresses": [],
            "cas": [],
        }
    )
    persist.save(
        {
            "id": "ca",
            "conversationId": "12345678@chatroom",
            "createTime": 1_800_000_101,
            "receivedAt": 2,
            "text": "token",
            "addresses": ["0xabc"],
            "cas": [{"address": "0xabc"}],
        }
    )
    client.put(
        "/api/settings",
        json={"ca_only": True, "gmgn_ca_only": True, "float_ca_only": False},
    )
    mixed = client.get("/api/messages?limit=10").json()["messages"]
    assert {item["id"] for item in mixed} == {"plain", "ca"}
    only = client.get("/api/messages?limit=10&ca_only=true").json()["messages"]
    assert [item["id"] for item in only] == ["ca"]


def test_four_feed_modes_have_distinct_card_sets(client: TestClient) -> None:
    """四个分组各自只收该收的消息，星标闲聊不能混进只看 CA。"""
    persist = client.app.state.persist
    room = "12345678@chatroom"
    rows = (
        ("plain-star", "vip", "星标的人闲聊", []),
        ("plain-other", "bob", "普通人的闲聊", []),
        ("ca-other", "bob", "别人发的合约", ["0xabc"]),
        ("ca-star", "vip", "星标的人发的合约", ["0xdef"]),
    )
    for index, (card_id, sender, text, addrs) in enumerate(rows):
        persist.save(
            {
                "id": card_id,
                "conversationId": room,
                "createTime": 1_800_000_000 + index,
                "receivedAt": 1 + index,
                "senderUsername": sender,
                "text": text,
                "addresses": addrs,
                "cas": [],
            }
        )
    client.put("/api/settings", json={"starred_users": ["vip"]})
    all_messages = client.get("/api/messages?limit=10").json()["messages"]
    assert {item["id"] for item in all_messages} == {
        "plain-star",
        "plain-other",
        "ca-other",
        "ca-star",
    }
    only_ca = client.get("/api/messages?limit=10&ca_only=true").json()["messages"]
    assert {item["id"] for item in only_ca} == {"ca-other", "ca-star"}
    starred_talk = client.get("/api/messages?limit=10&star_only=true").json()["messages"]
    assert {item["id"] for item in starred_talk} == {"plain-star", "ca-star"}
    focus_ca = client.get("/api/messages?limit=10&ca_only=true&focus_ca_only=true").json()[
        "messages"
    ]
    assert focus_ca == []


def test_surge_and_manual_cards_only_show_in_all_and_ca_feeds(
    client: TestClient,
) -> None:
    """异动卡和主动插入卡只在全部消息 / 只看 CA 出现，不进星标和重点 CA。"""
    persist = client.app.state.persist
    room = "12345678@chatroom"
    now = int(time.time())
    rows = (
        ("star-card-talk", "normal-star", "card star talk", [], ""),
        ("star-card-ca", "normal-star", "card star ca", ["0xaaa"], ""),
        ("focus-card-talk", "focus", "card focus talk", [], ""),
        ("focus-card-ca", "focus", "card focus ca", ["0xbbb"], ""),
        ("surge-card", "system:surge", "card surge", ["0xccc"], "surge"),
        ("manual-card", "local:me", "card manual", ["0xddd"], "manual"),
    )
    for index, (card_id, sender, text, addrs, kind) in enumerate(rows):
        card = {
            "id": card_id,
            "conversationId": ("local:group-pulse" if kind == "manual" else room),
            "createTime": now + index,
            "receivedAt": (now + index) * 1000,
            "senderUsername": sender,
            "text": text,
            "addresses": addrs,
            "cas": [],
        }
        if kind == "surge":
            card["synthetic"] = "surge"
        if kind == "manual":
            card["manualInsert"] = True
        persist.save(card)
    client.put(
        "/api/settings",
        json={
            "starred_users": ["normal-star", "focus"],
            "focus_starred_users": ["focus"],
        },
    )

    def feed_ids(**params: object) -> set[str]:
        payload = client.get("/api/messages", params={"limit": 20, **params}).json()["messages"]
        return {item["id"] for item in payload}

    assert feed_ids() == {
        "star-card-talk",
        "star-card-ca",
        "focus-card-talk",
        "focus-card-ca",
        "surge-card",
        "manual-card",
    }
    assert feed_ids(ca_only=True) == {
        "star-card-ca",
        "focus-card-talk",
        "focus-card-ca",
        "surge-card",
        "manual-card",
    }
    assert feed_ids(star_only=True) == {
        "star-card-talk",
        "star-card-ca",
        "focus-card-talk",
        "focus-card-ca",
    }
    assert feed_ids(ca_only=True, focus_ca_only=True) == {"focus-card-ca"}

    def search_ids(mode: str) -> set[str]:
        payload = client.get(
            "/api/search",
            params={"q": "card", "mode": mode, "limit": 20},
        ).json()["messages"]
        return {item["id"] for item in payload}

    assert search_ids("all") == feed_ids()
    assert search_ids("ca") == feed_ids(ca_only=True)
    assert search_ids("star") == feed_ids(star_only=True)
    assert search_ids("focusCa") == feed_ids(ca_only=True, focus_ca_only=True)


def test_star_search_keeps_priority_talk_and_keywords_in_their_modes(
    client: TestClient,
) -> None:
    """重点 CA 只收重点关注的合约；关键词和重点聊天不能漏进来。"""
    persist = client.app.state.persist
    room = "12345678@chatroom"
    rows = (
        ("focus-talk", "priority", "重点关注暗号", []),
        ("focus-ca", "priority", "重点关注合约", ["0xaaa"]),
        ("star-talk", "normal-star", "正常星标暗号", []),
        ("star-ca", "normal-star", "正常星标合约", ["0xbbb"]),
        ("keyword-talk", "bob", "大家记得埋伏", []),
        ("other-talk", "bob", "普通人暗号", []),
    )
    for index, (card_id, sender, text, addrs) in enumerate(rows):
        persist.save(
            {
                "id": card_id,
                "conversationId": room,
                "createTime": 1_800_000_000 + index,
                "receivedAt": 1 + index,
                "senderUsername": sender,
                "text": text,
                "addresses": addrs,
                "cas": [],
            }
        )
    client.put(
        "/api/settings",
        json={
            "starred_users": ["normal-star", "priority"],
            "focus_starred_users": ["priority"],
            "highlight_keywords": ["埋伏"],
        },
    )

    def feed_ids(**params: object) -> set[str]:
        payload = client.get("/api/messages", params={"limit": 20, **params}).json()["messages"]
        return {item["id"] for item in payload}

    assert feed_ids(ca_only=True) == {
        "focus-talk",
        "focus-ca",
        "star-ca",
        "keyword-talk",
    }
    assert feed_ids(star_only=True) == {
        "focus-talk",
        "focus-ca",
        "star-talk",
        "star-ca",
    }
    assert feed_ids(ca_only=True, focus_ca_only=True) == {"focus-ca"}
    assert feed_ids(ca_only=True, star_only=True) == {"focus-ca"}

    def search_ids(mode: str, query: str) -> set[str]:
        payload = client.get(
            "/api/search",
            params={"q": query, "mode": mode, "limit": 20},
        ).json()["messages"]
        return {item["id"] for item in payload}

    assert search_ids("ca", "暗号") == {"focus-talk"}
    assert search_ids("star", "暗号") == {"focus-talk", "star-talk"}
    assert search_ids("focusCa", "暗号") == set()
    assert search_ids("focusCa", "合约") == {"focus-ca"}
    assert search_ids("starCa", "合约") == {"focus-ca"}
    assert search_ids("all", "暗号") == {"focus-talk", "star-talk", "other-talk"}
    assert search_ids("ca", "埋伏") == {"keyword-talk"}
    assert search_ids("star", "埋伏") == set()
    assert search_ids("focusCa", "埋伏") == set()
    assert search_ids("all", "埋伏") == {"keyword-talk"}


def test_empty_starred_or_focus_list_does_not_fall_back_to_all(
    client: TestClient,
) -> None:
    """名单为空时不能把筛选当成没传，否则重点 CA 会显示所有人的合约。"""
    persist = client.app.state.persist
    room = "12345678@chatroom"
    for card_id, sender, addresses in (
        ("vip-talk", "vip", []),
        ("vip-ca", "vip", ["0xaaa"]),
        ("other-ca", "other", ["0xbbb"]),
    ):
        persist.save(
            {
                "id": card_id,
                "conversationId": room,
                "createTime": 1_800_000_000 + len(card_id),
                "receivedAt": 1,
                "senderUsername": sender,
                "text": card_id,
                "addresses": addresses,
                "cas": [],
            }
        )

    client.put("/api/settings", json={"starred_users": ["vip"]})
    focus_ca = client.get("/api/messages?limit=10&ca_only=true&focus_ca_only=true").json()[
        "messages"
    ]
    assert focus_ca == []
    focus_search = client.get(
        "/api/search", params={"q": "ca", "mode": "focusCa", "limit": 10}
    ).json()["messages"]
    assert focus_search == []

    client.put("/api/settings", json={"starred_users": [], "focus_starred_users": []})
    star_talk = client.get("/api/messages?limit=10&star_only=true").json()["messages"]
    assert star_talk == []
    star_search = client.get(
        "/api/search", params={"q": "vip", "mode": "star", "limit": 10}
    ).json()["messages"]
    assert star_search == []


def test_web_pages_cannot_read_messages_cross_origin(client: TestClient) -> None:
    site = client.get("/api/messages", headers={"Origin": "https://gmgn.ai"})
    assert "access-control-allow-origin" not in site.headers
    # 插件删掉之后不再放行任何跨源：网页和扩展都读不到群消息
    other = "chrome-extension://" + "a" * 32
    assert (
        "access-control-allow-origin"
        not in client.get("/api/messages", headers={"Origin": other}).headers
    )


def test_demo_needs_json_and_local_origin(client: TestClient) -> None:
    """样例接口会写消息流：不带 JSON 头、或来自别的网站的，都不让写。"""
    assert client.post("/api/demo").status_code == 400
    assert (
        client.post(
            "/api/demo",
            headers={"origin": "https://evil.example", "content-type": "application/json"},
            json={},
        ).status_code
        == 403
    )
    ok = client.post(
        "/api/demo",
        headers={"origin": "http://127.0.0.1:8765", "content-type": "application/json"},
        json={},
    )
    assert ok.status_code == 200


def test_card_mentions_count_groups_and_times(tmp_path: Path) -> None:
    """「在 N 个群提到 M 次」：按第一个地址数条数和群数，并带上首次提到的人/群。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ab" * 20
    rows = [
        ("m0", "g1@chatroom", "群一", "wxid_alpha", "老王", now - 120),
        ("m1", "g1@chatroom", "群一", "wxid_beta", "小李", now - 60),
        ("m2", "g2@chatroom", "群二", "wxid_alpha", "老王", now),
    ]
    for card_id, group, group_name, sender, sender_name, created in rows:
        store.save(
            {
                "id": card_id,
                "conversationId": group,
                "conversationName": group_name,
                "senderUsername": sender,
                "senderName": sender_name,
                "createTime": created,
                "receivedAt": created * 1000,
                "text": "看这个",
                "addresses": [address],
                "cas": [{"address": address}],
            }
        )
    card = dict(store.recent(limit=1)[0])
    store.fill_mentions(card)
    expected = {
        "count": 3,
        "groups": 2,
        "recent": {"count": 3, "groups": 2},
        "total": {"count": 3, "groups": 2, "days": 14},
        "first": {
            "at": now - 120,
            "conversationId": "g1@chatroom",
            "conversationName": "群一",
            "senderUsername": "wxid_alpha",
            "senderName": "老王",
        },
    }
    assert card["mentions"] == expected
    # 大小写不同的写法算同一个合约（base58 / 大小写混写都不能漏）
    assert store.mention_stats(address.upper()) == expected
    # 没有合约的卡片不带这个字段
    plain = {"id": "p", "conversationId": "g1@chatroom", "createTime": now, "addresses": []}
    assert "mentions" not in store.fill_mentions(plain)
    assert store.mention_stats("") == {}
    assert store.mention_stats("0x" + "cd" * 20) == {}


def test_mention_stats_apply_visibility_settings_after_prune(tmp_path: Path) -> None:
    """卡片提及次数与讨论榜共用屏蔽、选群和群成员筛选，14 天累计也不漏。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ac" * 20
    blocked_only = "0x" + "ad" * 20
    rows = [
        ("visible-old", "g1@chatroom", "wxid_alpha", 2 * 86400),
        ("visible-new", "g3@chatroom", "wxid_alpha", 60),
        ("blocked-user-old", "g1@chatroom", "wxid_beta", 2 * 86400 - 10),
        ("blocked-user-new", "g1@chatroom", "wxid_beta", 30),
        ("blocked-group", "g2@chatroom", "wxid_alpha", 20),
        ("unlisted-member", "g4@chatroom", "wxid_charlie", 10),
        ("unselected-group", "g5@chatroom", "wxid_alpha", 5),
    ]
    for card_id, group, sender, age in rows:
        store.save(
            {
                "id": card_id,
                "conversationId": group,
                "conversationName": group,
                "senderUsername": sender,
                "senderName": sender,
                "createTime": now - age,
                "receivedAt": (now - age) * 1000,
                "text": "看这个",
                "addresses": [address],
                "tokenCards": [{"address": address, "chain": "bsc"}],
            }
        )
    store.save(
        {
            "id": "blocked-only",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_beta",
            "senderName": "小黑",
            "createTime": now - 20,
            "receivedAt": (now - 20) * 1000,
            "text": "看这个",
            "addresses": [blocked_only],
            "tokenCards": [{"address": blocked_only, "chain": "bsc"}],
        }
    )
    store.prune()
    settings = {
        "blocked_users": ["wxid_beta"],
        "blocked_groups": ["g2@chatroom"],
        "all_feed_groups": ["g1@chatroom", "g3@chatroom", "g4@chatroom"],
        "group_users": {"g4@chatroom": ["wxid_delta"]},
    }

    stats = store.mention_stats(address, settings=settings)
    assert stats["recent"] == {"count": 1, "groups": 1}
    assert stats["total"] == {"count": 2, "groups": 2, "days": 14}
    assert stats["first"]["conversationId"] == "g1@chatroom"
    assert stats["first"]["senderUsername"] == "wxid_alpha"
    assert store.mention_stats(blocked_only, settings=settings) == {}

    card = dict(store.recent(limit=1)[0])
    store.fill_mentions(card, settings=settings)
    assert card["mentions"]["total"]["count"] == 2


def test_package_excludes_local_data_and_dev_scripts() -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location("pack", ROOT / "scripts" / "package.py")
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    found = module.versions()
    tags = {key: value for key, value in found.items() if key.startswith("web/")}
    assert len(tags) == 3
    assert len(set(tags.values())) == 1
    assert next(iter(tags.values())).startswith(found["pyproject.toml"])

    picked = {path.relative_to(ROOT).as_posix() for path in module.files()}
    assert not any(item.startswith("data/") for item in picked)
    assert not any(Path(item).name in module.PRIVATE for item in picked)
    assert not {"scripts/direct_compare.py", "scripts/direct_e2e.py"} & picked
    assert not (ROOT / "extension").exists()


def test_context_endpoint_returns_lazy_neighbours(client: TestClient) -> None:
    persist = client.app.state.persist
    room = "12345678@chatroom"
    now = int(time.time())
    for index, text in enumerate(("前文", "中间", "后文")):
        persist.save(
            {
                "id": f"ctx-{index}",
                "conversationId": room,
                "senderUsername": f"wxid_{index}",
                "senderName": f"人{index}",
                "createTime": now - 20 + index * 10,
                "receivedAt": now * 1000 + index,
                "text": text,
            }
        )
    found = client.get("/api/context", params={"id": "ctx-1"})
    assert found.status_code == 200
    payload = found.json()
    assert payload["card"]["text"] == "中间"
    assert [item["text"] for item in payload["before"]] == ["前文"]
    assert [item["text"] for item in payload["after"]] == ["后文"]
    assert client.get("/api/context", params={"id": "missing"}).status_code == 404


def test_store_prune_removes_expired_cards(tmp_path: Path) -> None:
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    for card_id, created in (("old", now - 15 * 86400), ("new", now)):
        store.save(
            {
                "id": card_id,
                "conversationId": "12345678@chatroom",
                "createTime": created,
                "receivedAt": created * 1000,
                "text": card_id,
            }
        )
    assert store.prune() == 1
    assert store.count() == 1


def test_query_rejection_invalid_ttl_is_capped_at_14_days(tmp_path: Path) -> None:
    store = CardStore(tmp_path / "feed.db")
    store.mark_query_rejection(
        "0x" + "ef" * 20,
        "bsc",
        reason="invalid_address_or_chain",
        ttl=30 * 86400,
    )
    store.prune()
    now = int(time.time())
    assert len(store.query_rejected_keys(now=now + 13 * 86400)) == 1
    assert store.query_rejected_keys(now=now + 15 * 86400) == set()


def test_prune_does_not_revive_expired_ca_from_a_shared_kept_card(
    tmp_path: Path,
) -> None:
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    active = "0x" + "a1" * 20
    expired = "0x" + "b2" * 20
    store.save(
        {
            "id": "shared-first",
            "conversationId": "g1@chatroom",
            "createTime": now - 20 * 86400,
            "receivedAt": (now - 20 * 86400) * 1000,
            "addresses": [active, expired],
        }
    )
    store.save(
        {
            "id": "active-latest",
            "conversationId": "g1@chatroom",
            "createTime": now - 86400,
            "receivedAt": (now - 86400) * 1000,
            "addresses": [active],
        }
    )

    store.prune()
    retained = {
        row[0]
        for row in store._conn.execute(
            "SELECT address_key FROM ca_retention"
        ).fetchall()
    }

    assert active in retained
    assert expired not in retained
    assert store.get("shared-first") is not None


def test_ca_retention_slides_with_latest_mention_and_expires_after_gap(
    tmp_path: Path,
) -> None:
    """首发卡和首发基准按最近一次提及续 14 天，连续 14 天无提及才删除。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    ca = "0x" + "ab" * 20
    dead_ca = "0x" + "cd" * 20

    def save(card_id: str, age: int, address: str, mcap: float = 0) -> None:
        store.save(
            {
                "id": card_id,
                "conversationId": "12345678@chatroom",
                "conversationName": "测试群",
                "senderUsername": "wxid_alpha",
                "senderName": "老王",
                "createTime": now - age,
                "receivedAt": (now - age) * 1000,
                "text": "ca card",
                "addresses": [address],
                "cas": [{"address": address}],
                "tokenCards": (
                    [{"address": address, "chain": "bsc", "marketCap": mcap}] if mcap else []
                ),
            }
        )

    save("first-20d", 20 * 86400, ca)
    save("first-priced-19d", 19 * 86400, ca, 100_000)
    save("recent-10d", 10 * 86400, ca, 200_000)
    save("dead-15d", 15 * 86400, dead_ca, 50_000)
    store.observe_contract_base(
        ca,
        chain="bsc",
        first_at=now - 20 * 86400,
        base_at=now - 19 * 86400,
        base_mcap=100_000,
        source="verified",
    )
    store.observe_contract_base(
        dead_ca,
        chain="bsc",
        first_at=now - 15 * 86400,
        base_at=now - 15 * 86400,
        base_mcap=50_000,
        source="verified",
    )

    store.prune()

    assert store.get("first-20d") is not None
    assert store.get("first-priced-19d") is not None
    assert store.get("recent-10d") is not None
    assert store.get("dead-15d") is None
    assert store.contract_base(ca, chain="bsc", first_at=now - 20 * 86400)["baseMcap"] == 100_000
    assert store.contract_base(dead_ca, chain="bsc", first_at=now - 15 * 86400) == {}

    archived, _ = store.page(limit=80, ca_only=True)
    archived_ids = {item["id"] for item in archived}
    assert {"first-20d", "first-priced-19d", "recent-10d"} <= archived_ids
    assert "dead-15d" not in archived_ids

    snapshot = store.contract_snapshot(ca)
    assert snapshot["firstAt"] == now - 20 * 86400
    assert snapshot["baseMcap"] == 100_000
    assert snapshot["lastMcap"] == 200_000

    stats = store.mention_stats(ca)
    assert stats["recent"]["count"] == 0
    assert stats["total"]["count"] == 1
    assert stats["first"]["at"] == now - 20 * 86400

    searched = {item["id"] for item in store.search("ca card")[0]}
    assert {"first-20d", "first-priced-19d", "recent-10d"} <= searched

    candidates = {row["address"]: row for row in store.ca_candidates(limit=None, hours=12 * 24)}
    assert candidates[ca]["firstAt"] == now - 20 * 86400
    assert candidates[ca]["baseMcap"] == 100_000
    assert candidates[ca]["lastMcap"] == 200_000

    restarted = CardStore(tmp_path / "feed.db")
    after_restart, _ = restarted.page(limit=80, ca_only=True)
    assert {"first-20d", "first-priced-19d", "recent-10d"} <= {item["id"] for item in after_restart}


def test_store_search_filters_without_client_paging(tmp_path: Path) -> None:
    """服务端搜索覆盖正文、CA、发言人、群备注，并遵守分组规则。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    ca = "0x" + "dd" * 20

    def card(
        card_id: str,
        age: int,
        *,
        text: str,
        sender: str = "wxid_alpha",
        group: str = "g1@chatroom",
        address: str = "",
        symbol: str = "",
    ) -> dict:
        return {
            "id": card_id,
            "conversationId": group,
            "conversationName": "原始群名",
            "senderUsername": sender,
            "senderName": "原始人名",
            "createTime": now - age,
            "receivedAt": (now - age) * 1000,
            "text": text,
            "addresses": [address] if address else [],
            "cas": [{"address": address}] if address else [],
            "tokenCards": (
                [{"address": address, "symbol": symbol, "marketCap": 100_000}] if address else []
            ),
        }

    store.save(card("first", 2 * 86400, text="needle 第一次看到", address=ca, symbol="MOON"))
    store.save(card("old-normal", 13 * 3600, text="needle 旧闲聊"))
    store.save(card("latest", 13 * 3600, text="needle 再次看到", address=ca, symbol="MOON"))
    store.save(card("recent", 3600, text="最近的普通消息"))
    store.save(card("focus-plain", 1800, text="focusonly 普通消息"))
    store.prune()

    rows, has_more, examined = store.search(
        "needle",
        user_remarks={"wxid_alpha": "老王备注"},
    )
    assert {item["id"] for item in rows} == {"first", "latest"}
    assert not has_more
    assert examined >= 2
    assert {item["id"] for item in store.search(ca)[0]} == {"first", "latest"}
    assert store.search("MOON")[0]
    assert not store.search("原始人名")[0]
    assert not store.search("wxid_alpha")[0]
    assert store.search(
        "@老王备注",
        user_remarks={"wxid_alpha": "老王备注"},
    )[0]
    assert store.search(
        "@原始人名",
        user_remarks={"wxid_alpha": "老王备注"},
    )[0]
    assert not store.search("@wxid_alpha")[0]
    assert {item["id"] for item in store.search("#原始群名")[0]} == {
        "first",
        "latest",
        "recent",
        "focus-plain",
    }
    assert not store.search("原始群名")[0]
    assert {
        item["id"]
        for item in store.search(
            "#老王的群",
            group_remarks={"g1@chatroom": "老王的群"},
        )[0]
    } == {"first", "latest", "recent", "focus-plain"}
    assert not store.search("needle", blocked_users=["wxid_alpha"])[0]
    assert not store.search("needle", starred=["wxid_other"])[0]
    assert not store.search("focusonly", ca_only=True)[0]
    assert store.search(
        "focusonly",
        ca_only=True,
        focus_starred=["wxid_alpha"],
    )[0]


def test_search_endpoint_returns_filtered_messages(client: TestClient) -> None:
    persist = client.app.state.persist
    now = int(time.time())
    persist.save(
        {
            "id": "search-api",
            "conversationId": "12345678@chatroom",
            "conversationName": "搜索群",
            "senderUsername": "wxid_search",
            "senderName": "CZ发言人",
            "createTime": now,
            "receivedAt": now * 1000,
            "text": "服务端搜索命中",
            "addresses": [],
            "cas": [],
        }
    )
    response = client.get(
        "/api/search",
        params={"q": "服务端搜索", "mode": "all", "limit": 20},
    )
    assert response.status_code == 200
    payload = response.json()
    assert [item["id"] for item in payload["messages"]] == ["search-api"]
    assert payload["has_more"] is False
    assert payload["examined"] >= 1
    hidden = client.get(
        "/api/search",
        params={"q": "CZ发言人", "mode": "all", "limit": 20},
    )
    assert hidden.status_code == 200
    assert hidden.json()["messages"] == []
    speaker = client.get(
        "/api/search",
        params={"q": "@CZ发言人", "mode": "all", "limit": 20},
    )
    assert speaker.status_code == 200
    assert [item["id"] for item in speaker.json()["messages"]] == ["search-api"]
    group = client.get(
        "/api/search",
        params={"q": "#搜索群", "mode": "all", "limit": 20},
    )
    assert group.status_code == 200
    assert [item["id"] for item in group.json()["messages"]] == ["search-api"]
    plain_group_name = client.get(
        "/api/search",
        params={"q": "搜索群", "mode": "all", "limit": 20},
    )
    assert plain_group_name.status_code == 200
    assert plain_group_name.json()["messages"] == []
    client.put(
        "/api/settings",
        json={
            "group_remarks": {
                "12345678@chatroom": "频道备注",
            },
        },
    )
    remarked_group = client.get(
        "/api/search",
        params={"q": "#频道备注", "mode": "all", "limit": 20},
    )
    assert remarked_group.status_code == 200
    assert [item["id"] for item in remarked_group.json()["messages"]] == ["search-api"]


def test_ca_chain_cache_round_trip_and_history_backfill(tmp_path: Path) -> None:
    path = tmp_path / "feed.db"
    store = CardStore(path)
    address = "0x" + "ad" * 20
    assert store.remember_ca_chain(address, "base", source="gmgn-search") == {
        "chain": "base",
        "source": "gmgn-search",
        "checkedAt": store.ca_chain(address)["checkedAt"],
    }
    assert store.ca_chain(address)["chain"] == "base"

    store.remember_ca_chain(address, "eth", source="gmgn")
    assert store.ca_chain(address)["chain"] == "eth"

    history = "0x" + "ae" * 20
    store.save(
        {
            "id": "chain-history",
            "conversationId": "12345678@chatroom",
            "createTime": int(time.time()),
            "receivedAt": 1,
            "addresses": [history],
            "cas": [{"address": history, "chain": "polygon"}],
            "tokenCards": [{"address": history, "chain": "polygon", "symbol": "POLX"}],
        }
    )

    restarted = CardStore(path)
    assert restarted.ca_chain(history)["chain"] == "polygon"
    assert restarted.ca_chain(history)["source"] == "history"
