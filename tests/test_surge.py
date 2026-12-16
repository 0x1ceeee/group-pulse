from __future__ import annotations

import asyncio
import time

from grouppulse.hub import Hub
from grouppulse.store import CardStore
from grouppulse.surge import SurgeIndex, surge_key
from grouppulse.upstream import (
    _group_recent_mentions,
    _surge_security_allows,
    annotate_calls,
    surge_poll_once,
)

ADDRESS = "0x" + "a" * 40


def mention(
    at: int,
    mcap: float,
    *,
    address: str = ADDRESS,
    chain: str = "bsc",
    conv: str = "g1",
    sender: str = "s1",
    price: float | None = None,
    honeypot: str = "no",
    sell_tax: str = "0%",
    symbol: str = "PEPE",
) -> dict:
    unit = (mcap / 1_000_000) if price is None else price
    token = {
        "address": address,
        "chain": chain,
        "symbol": symbol,
        "name": symbol,
        "marketCap": mcap,
        "marketCapText": f"{mcap / 1000:.2f}K",
        "priceUsd": str(unit),
        "honeypot": honeypot,
        "sellTax": sell_tax,
    }
    return {
        "at": at,
        "address": address,
        "chain": chain,
        "symbol": symbol,
        "mcap": mcap,
        "price": unit,
        "honeypot": honeypot,
        "sellTax": sell_tax,
        "conv": conv,
        "convName": conv,
        "sender": sender,
        "senderName": sender,
        "token": token,
    }


def check(
    index: SurgeIndex,
    mentions: list[dict],
    *,
    at: int,
    mcap: float,
    price: float | None = None,
    honeypot: str = "",
    sell_tax: str = "0%",
    now: float | None = None,
):
    return index.check(
        key=surge_key(ADDRESS, "bsc"),
        address=ADDRESS,
        chain="bsc",
        symbol="PEPE",
        at=at,
        mcap=mcap,
        price=(mcap / 1_000_000) if price is None else price,
        mentions=mentions,
        honeypot=honeypot,
        sell_tax=sell_tax,
        now=at if now is None else now,
    )


class MentionPersist:
    def __init__(self, rows: list[dict], snapshot: dict | None = None) -> None:
        self.rows = rows
        self.snapshot = snapshot

    def recent_ca_mentions(self, since: int, until: int) -> list[dict]:
        return self.rows

    def contract_snapshot(self, address: str, *, chain: str = "") -> dict:
        if self.snapshot is None:
            return {}
        return {"address": address, "chain": chain, **self.snapshot}


class RecordingHub:
    def __init__(self, rows: list[dict], snapshot: dict | None = None) -> None:
        self.persist = MentionPersist(rows, snapshot)
        self.cards: list[dict] = []

    def publish(self, card: dict) -> bool:
        self.cards.append(card)
        return True


def test_key_keeps_base58_case_and_folds_evm() -> None:
    assert surge_key("0xAbC", "bsc") == "bsc:0xabc"
    assert surge_key("AbCdEf", "sol") == "sol:AbCdEf"


def test_one_mention_is_enough(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    alert = check(index, [mention(1000, 60_000)], at=1120, mcap=121_000)
    assert alert is not None
    assert alert["fromMcap"] == 60_000
    assert alert["toMcap"] == 121_000
    assert alert["ratio"] == 2.02
    assert alert["seconds"] == 120
    assert alert["count"] == 1
    assert alert["groups"] == 1
    assert alert["toName"] == "自动检测"
    assert alert["mode"] == "auto"


def test_ten_minute_window_is_inclusive(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [mention(1000, 60_000)]
    assert check(index, rows, at=1601, mcap=121_000) is None
    assert check(index, rows, at=1600, mcap=121_000) is not None


def test_multiple_mentions_count_and_earliest_base(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [
        mention(1000, 60_000),
        mention(1020, 40_000),
        mention(1050, 55_000),
    ]
    alert = check(index, rows, at=1100, mcap=130_000)
    assert alert is not None
    assert alert["fromMcap"] == 60_000
    assert alert["ratio"] == 2.17
    assert alert["count"] == 3
    assert alert["groups"] == 1


def test_cross_group_mentions_are_merged(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [mention(1000, 60_000, conv="a"), mention(1100, 60_000, conv="b")]
    alert = check(index, rows, at=1150, mcap=121_000)
    assert alert is not None
    assert alert["count"] == 2
    assert alert["groups"] == 2


def test_repeated_surge_within_window_can_alert_again(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [mention(1000, 100_000)]
    key = surge_key(ADDRESS, "bsc")
    first = check(index, rows, at=1300, mcap=200_000)
    assert first is not None
    index.mark_alert(
        key,
        1300,
        mcap=200_000,
        price=0.2,
        from_user="s1",
        from_conv="g1",
    )
    # 同一个 200K 不重复，涨到 300K 也还没达到相对上次提醒的 2 倍。
    assert check(index, rows, at=1350, mcap=200_000) is None
    assert check(index, rows, at=1400, mcap=300_000) is None
    second = check(index, rows, at=1420, mcap=400_000)
    assert second is not None
    assert second["fromMcap"] == 200_000
    assert second["toMcap"] == 400_000
    assert second["ratio"] == 2.0
    assert second["seconds"] == 120
    assert second["fromName"] == "上次异动"


def test_honeypot_and_high_sell_tax_are_skipped(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [mention(1000, 60_000)]
    assert check(index, rows, at=1100, mcap=121_000, honeypot="yes") is None
    index2 = SurgeIndex(tmp_path / "surge2.json")
    assert check(index2, rows, at=1100, mcap=121_000, sell_tax="80%") is None


def test_surge_security_requires_explicit_evm_verdict() -> None:
    stats = {"liquidity": 100_000}
    assert not _surge_security_allows(
        chain="bsc",
        stats=stats,
        security={"honeypot": "", "sellTax": 0},
    )
    assert not _surge_security_allows(
        chain="bsc",
        stats=stats,
        security={"honeypot": "yes", "sellTax": 0},
    )
    assert not _surge_security_allows(
        chain="bsc",
        stats=stats,
        security={"honeypot": "no", "sellTax": 50},
    )
    assert _surge_security_allows(
        chain="bsc",
        stats=stats,
        security={"honeypot": "no", "sellTax": 0},
    )


def test_surge_security_uses_solana_liquidity_floor() -> None:
    assert not _surge_security_allows(
        chain="sol",
        stats={"liquidity": 499},
        security={"honeypot": "", "sellTax": 0},
    )
    assert _surge_security_allows(
        chain="sol",
        stats={"liquidity": 500},
        security={"honeypot": "", "sellTax": 0},
    )
    assert not _surge_security_allows(
        chain="sol",
        stats={"liquidity": 10_000},
        security={"honeypot": "yes", "sellTax": 0},
    )


def test_price_cross_check_blocks_supply_jump(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [mention(1000, 60_000, price=0.001)]
    assert check(index, rows, at=1100, mcap=121_000, price=0.001) is None


def test_state_survives_reload(tmp_path) -> None:
    path = tmp_path / "surge.json"
    started = int(time.time())
    first = SurgeIndex(path)
    rows = [mention(started, 60_000)]
    assert check(first, rows, at=started + 100, mcap=121_000) is not None
    key = surge_key(ADDRESS, "bsc")
    first.mark_alert(key, started + 100, mcap=121_000, price=0.121)
    first.flush()
    second = SurgeIndex(path)
    assert check(second, rows, at=started + 150, mcap=121_000) is None
    resumed = check(second, rows, at=started + 200, mcap=242_000)
    assert resumed is not None
    assert resumed["fromMcap"] == 121_000
    assert resumed["ratio"] == 2.0


def test_alert_state_auto_flushes_after_throttle(tmp_path, monkeypatch) -> None:
    from grouppulse import surge as surge_mod

    monkeypatch.setattr(surge_mod, "_SAVE_INTERVAL", 0.02)
    path = tmp_path / "surge.json"
    index = SurgeIndex(path)
    now = int(time.time())
    index.mark_alert("first", now, mcap=100_000)
    index.mark_alert("second", now, mcap=200_000)
    reloaded = SurgeIndex(path)
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline and "second" not in reloaded._items:
        time.sleep(0.02)
        reloaded = SurgeIndex(path)
    assert {"first", "second"} <= set(reloaded._items)


def test_check_does_not_mark_alert_before_publish(tmp_path) -> None:
    index = SurgeIndex(tmp_path / "surge.json")
    rows = [mention(1000, 60_000)]
    key = surge_key(ADDRESS, "bsc")
    assert check(index, rows, at=1100, mcap=121_000) is not None
    assert key not in index._items
    index.mark_alert(key, 1100, mcap=121_000, price=0.121)
    assert check(index, rows, at=1200, mcap=121_000) is None


def test_annotate_calls_uses_the_card_head_address() -> None:
    class FakeCalls:
        def touch(self, address, card_id, *, now=None, chain=""):
            assert chain == ""
            return {"at": 1000, "mcap": 50_000, "card": "older"}

        def set_mcap(self, address, mcap, *, chain="", quote_at=0):
            assert chain == ""
            return None

    class FakeIndex:
        calls = FakeCalls()

    head = "0x" + "a" * 40
    other = "0x" + "b" * 40
    tokens = [
        {"address": other, "marketCap": 100_000, "kind": "token"},
        {"address": head, "marketCap": 120_000, "kind": "token"},
    ]
    out = annotate_calls(FakeIndex(), "card-1", tokens, head_address=head)
    assert "call" not in out[0]
    assert out[1]["call"]["multiple"] == 2.4


def test_poll_inserts_one_card_per_qualifying_ca() -> None:
    now = int(time.time())
    at = now - 120
    addresses = ["0x" + ch * 40 for ch in "abcdef"]
    rows = [
        mention(at, 60_000, address=addresses[0], price=0.00006, symbol="AAA"),
        mention(at, 50_000, address=addresses[1], price=0.00005, symbol="BBB"),
        mention(at, 40_000, address=addresses[2], price=0.00004, symbol="CCC"),
        mention(at, 80_000, address=addresses[3], price=0.00008, symbol="DDD"),
        mention(
            at,
            60_000,
            address=addresses[4],
            price=0.00006,
            symbol="EEE",
            honeypot="yes",
        ),
        mention(at, 60_000, address=addresses[5], price=0.001, symbol="FFF"),
    ]
    rows[0]["token"]["peak"] = {
        "mcap": 75_770,
        "baseMcap": 49_470,
        "multiple": 1.53,
        "checkedAt": now,
    }
    stats = {
        addresses[0]: {"mcap": 125_000, "price": 0.000125, "symbol": "AAA", "name": "A"},
        addresses[1]: {"mcap": 110_000, "price": 0.00011, "symbol": "BBB", "name": "B"},
        addresses[2]: {"mcap": 100_000, "price": 0.0001, "symbol": "CCC", "name": "C"},
        addresses[3]: {"mcap": 100_000, "price": 0.0001, "symbol": "DDD", "name": "D"},
        addresses[4]: {"mcap": 125_000, "price": 0.000125, "symbol": "EEE", "name": "E"},
        addresses[5]: {"mcap": 125_000, "price": 0.001, "symbol": "FFF", "name": "F"},
    }

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)

        def cooling(self) -> int:
            return 0

        async def quick_stats(self, address, chain, *, fresh=False):
            return {**stats[address], "liquidity": 10_000}

        async def security_verdict(self, address, chain):
            return {"honeypot": "no", "sellTax": 0}

    hub = RecordingHub(rows)
    inserted = asyncio.run(surge_poll_once(hub, FakeIndex(), lambda: {}))
    assert inserted == 3
    assert {card["addresses"][0] for card in hub.cards} == {
        addresses[0],
        addresses[1],
        addresses[2],
    }
    for card in hub.cards:
        assert card["synthetic"] == "surge"
        assert card["receivedAt"] > 1_000_000_000_000
        assert card["surge"]["count"] == 1
        assert card["surge"]["toName"] == "自动检测"
        assert card["tokenCards"][0]["marketCap"] in {100_000, 110_000, 125_000}
    first = next(
        card for card in hub.cards if card["addresses"][0] == addresses[0]
    )
    assert first["tokenCards"][0]["peak"]["mcap"] == 125_000
    assert first["tokenCards"][0]["peak"]["multiple"] == 2.53


def test_poll_skips_unknown_evm_honeypot_and_sol_dust_pool() -> None:
    now = int(time.time())
    at = now - 120
    evm = "0xbe69a5a1123fd97141ebee7a91da45e271e97777"
    sol_dust = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
    sol_safe = "8xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
    rows = [
        mention(at, 60_000, address=evm, price=0.00006, honeypot="", symbol="DUCK"),
        mention(
            at,
            60_000,
            address=sol_dust,
            chain="sol",
            price=0.00006,
            honeypot="",
            symbol="DUST",
        ),
        mention(
            at,
            60_000,
            address=sol_safe,
            chain="sol",
            price=0.00006,
            honeypot="",
            symbol="SAFE",
        ),
    ]
    stats = {
        evm: {
            "mcap": 125_000,
            "price": 0.000125,
            "symbol": "DUCK",
            "liquidity": 132_320,
        },
        sol_dust: {
            "mcap": 125_000,
            "price": 0.000125,
            "symbol": "DUST",
            "liquidity": 300,
        },
        sol_safe: {
            "mcap": 125_000,
            "price": 0.000125,
            "symbol": "SAFE",
            "liquidity": 2_000,
        },
    }
    verdicts = {
        evm: {"honeypot": "", "sellTax": 0},
        sol_dust: {"honeypot": "", "sellTax": 0},
        sol_safe: {"honeypot": "", "sellTax": 0},
    }

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)

        def cooling(self) -> int:
            return 0

        async def quick_stats(self, address, chain, *, fresh=False):
            return stats[address]

        async def security_verdict(self, address, chain):
            return verdicts[address]

    hub = RecordingHub(rows)
    assert asyncio.run(surge_poll_once(hub, FakeIndex(), lambda: {})) == 1
    assert [card["addresses"][0] for card in hub.cards] == [sol_safe]


def test_recent_ca_mentions_skips_synthetic_but_keeps_manual_cards(tmp_path) -> None:
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    manual_address = "0x" + "c" * 40
    token = {
        "address": ADDRESS,
        "chain": "bsc",
        "symbol": "PEPE",
        "marketCap": 60_000,
        "priceUsd": "0.00006",
        "honeypot": "no",
        "sellTax": "0%",
    }
    base = {
        "conversationId": "g1",
        "conversationName": "群一",
        "createTime": now,
        "receivedAt": now,
        "addresses": [ADDRESS],
        "tokenCards": [token],
        "senderUsername": "s1",
        "senderName": "张三",
    }
    store.save({"id": "normal", **base})
    store.save(
        {
            "id": "synthetic",
            **base,
            "synthetic": "surge",
            "senderUsername": "system:surge",
            "senderName": "群脉异动",
        }
    )
    store.save(
        {
            "id": "manual",
            **base,
            "addresses": [manual_address],
            "tokenCards": [{**token, "address": manual_address}],
            "manualInsert": True,
            "conversationId": "system:manual",
            "senderUsername": "system:manual",
            "senderName": "我",
        }
    )
    rows = store.recent_ca_mentions(now - 60, now + 1)
    assert len(rows) == 2
    assert {(row["address"], row["senderName"]) for row in rows} == {
        (ADDRESS, "张三"),
        (manual_address, "我"),
    }


def test_manual_insert_card_can_trigger_surge(tmp_path) -> None:
    """手动插入不仅进入候选，完整轮询后也确实能生成异动卡。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "d" * 40
    token = {
        "address": address,
        "chain": "bsc",
        "symbol": "MANUAL",
        "name": "Manual",
        "marketCap": 60_000,
        "marketCapText": "60.00K",
        "priceUsd": "0.00006",
        "honeypot": "no",
        "sellTax": "0%",
    }
    store.save(
        {
            "id": "manual-trigger",
            "conversationId": "system:manual",
            "conversationName": "group-pulse",
            "createTime": now,
            "receivedAt": now * 1000,
            "addresses": [address],
            "cas": [{"address": address, "chain": "bsc", "kind": "token"}],
            "tokenCards": [token],
            "senderUsername": "system:manual",
            "senderName": "我",
            "manualInsert": True,
            "isSent": True,
        }
    )
    stats = {
        "mcap": 125_000,
        "price": 0.000125,
        "symbol": "MANUAL",
        "name": "Manual",
        "liquidity": 30_000,
    }

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)

        async def kline_mcap_now(self, address, chain):
            return stats

        async def surge_confirm_stats(self, address, chain):
            return stats

        async def security_verdict(self, address, chain):
            return {"honeypot": "no", "sellTax": 0}

    hub = Hub(persist=store, settings_provider=lambda: {})
    assert asyncio.run(surge_poll_once(hub, FakeIndex(), lambda: {})) == 1
    surge_cards = [
        card for card in hub.messages() if card.get("synthetic") == "surge"
    ]
    assert len(surge_cards) == 1
    assert surge_cards[0]["addresses"] == [address]
    assert surge_cards[0]["surge"]["fromMcap"] == 60_000
    assert surge_cards[0]["surge"]["toMcap"] == 125_000


def test_recent_ca_mentions_keeps_unenriched_head_ca(tmp_path) -> None:
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    store.save(
        {
            "id": "pending",
            "conversationId": "g1",
            "conversationName": "群一",
            "createTime": now,
            "receivedAt": now,
            "addresses": [ADDRESS],
            "cas": [{"address": ADDRESS, "chain": "bsc"}],
            "tokenCards": [],
            "senderUsername": "s1",
            "senderName": "张三",
        }
    )
    rows = store.recent_ca_mentions(now - 60, now + 1)
    assert len(rows) == 1
    assert rows[0]["address"] == ADDRESS
    assert rows[0]["chain"] == "bsc"
    assert rows[0]["mcap"] == 0


def test_surge_merges_unresolved_chain_when_only_one_chain_is_known() -> None:
    rows = [
        mention(1000, 60_000, chain="bsc"),
        mention(1010, 70_000, chain=""),
    ]
    grouped = _group_recent_mentions(rows)
    assert list(grouped) == [surge_key(ADDRESS, "bsc")]
    assert [row["at"] for row in grouped[surge_key(ADDRESS, "bsc")]] == [1000, 1010]


def test_poll_respects_blocked_groups_and_users() -> None:
    now = int(time.time())
    at = now - 60
    a = "0x" + "a" * 40
    b = "0x" + "b" * 40
    rows = [
        mention(at, 60_000, address=a, conv="g1", sender="s1"),
        mention(at, 60_000, address=b, conv="g2", sender="s2"),
    ]

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)

        def cooling(self) -> int:
            return 0

        async def quick_stats(self, address, chain, *, fresh=False):
            return {"mcap": 121_000, "price": 0.000121, "symbol": "X", "name": "X"}

    hub = RecordingHub(rows)
    settings = {"blocked_groups": ["g1"], "blocked_users": ["s2"]}
    assert asyncio.run(surge_poll_once(hub, FakeIndex(), lambda: settings)) == 0
    assert hub.cards == []


def test_poll_uses_kline_without_gmgn_when_there_is_no_surge() -> None:
    """普通轮询不碰 GMGN；没达到 2 倍就不查 info / security。"""
    now = int(time.time())
    rows = [mention(now - 60, 60_000)]

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)
            self.kline_calls = 0

        def cooling(self) -> int:
            return 0

        async def kline_mcap_now(self, address, chain):
            self.kline_calls += 1
            return {"mcap": 100_000, "at": now}

        async def quick_stats(self, address, chain, *, fresh=False):
            raise AssertionError("没有异动时不应该调用 GMGN quick_stats")

    index = FakeIndex()
    assert asyncio.run(surge_poll_once(RecordingHub(rows), index, lambda: {})) == 0
    assert index.kline_calls == 1


def test_poll_checks_candidates_with_bounded_concurrency() -> None:
    """一个慢 CA 不能把后面的所有 CA 串行堵住，同时不能无限并发。"""
    now = int(time.time())
    addresses = [f"0x{ch * 40}" for ch in "abcdefgh"]
    rows = [
        mention(now - 60, 100_000, address=address, symbol=f"T{index}")
        for index, address in enumerate(addresses)
    ]
    active = 0
    max_active = 0

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)

        async def kline_mcap_now(self, address, chain):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0.02)
            active -= 1
            return {"mcap": 100_000, "at": now}

    hub = RecordingHub(rows)
    assert asyncio.run(surge_poll_once(hub, FakeIndex(), lambda: {})) == 0
    assert hub.cards == []
    assert max_active == 4


def test_poll_fetches_gmgn_details_only_after_surge_threshold() -> None:
    """K 线命中后还要靠 token info 确认，最终金额以二次确认值为准。"""
    now = int(time.time())
    rows = [mention(now - 60, 60_000)]

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)
            self.quick_calls = 0
            self.confirm_calls = 0
            self.security_calls = 0

        def cooling(self) -> int:
            return 0

        async def kline_mcap_now(self, address, chain):
            return {"mcap": 125_000, "at": now}

        async def quick_stats(self, address, chain, *, fresh=False):
            self.quick_calls += 1
            return {
                "mcap": 130_000,
                "price": 0.13,
                "symbol": "PEPE",
                "name": "PEPE",
                "liquidity": 30_000,
            }

        async def surge_confirm_stats(self, address, chain):
            self.confirm_calls += 1
            return await self.quick_stats(address, chain)

        async def security_verdict(self, address, chain):
            self.security_calls += 1
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    hub = RecordingHub(
        rows,
        {
            "firstAt": now - 600,
            "baseAt": now - 600,
            "baseMcap": 41_280,
            "baseQuoteAt": now - 600,
        },
    )
    assert asyncio.run(surge_poll_once(hub, index, lambda: {})) == 1
    assert index.quick_calls == 1
    assert index.confirm_calls == 1
    assert index.security_calls == 1
    assert hub.cards[0]["tokenCards"][0]["marketCap"] == 130_000
    assert hub.cards[0]["surge"]["toMcap"] == 130_000
    assert hub.cards[0]["surge"]["firstAt"] == now - 600
    assert hub.cards[0]["surge"]["firstMcap"] == 41_280


def test_poll_can_alert_again_on_a_new_jump_without_waiting() -> None:
    """同一分钟内再次跃升也能插入新卡；原地波动不会连续刷屏。"""
    now = int(time.time())
    rows = [mention(now - 60, 60_000)]

    class FakeIndex:
        def __init__(self) -> None:
            self.surge = SurgeIndex(None)
            self.mcap = 125_000

        def cooling(self) -> int:
            return 0

        async def kline_mcap_now(self, address, chain):
            return {"mcap": self.mcap, "price": self.mcap / 1_000_000, "at": now}

        async def quick_stats(self, address, chain, *, fresh=False):
            return {
                "mcap": self.mcap,
                "price": self.mcap / 1_000_000,
                "symbol": "PEPE",
                "name": "PEPE",
                "liquidity": 30_000,
            }

        async def security_verdict(self, address, chain):
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    hub = RecordingHub(rows)
    assert asyncio.run(surge_poll_once(hub, index, lambda: {})) == 1

    assert asyncio.run(surge_poll_once(hub, index, lambda: {})) == 0
    index.mcap = 240_000
    assert asyncio.run(surge_poll_once(hub, index, lambda: {})) == 0
    index.mcap = 250_000
    assert asyncio.run(surge_poll_once(hub, index, lambda: {})) == 1
    assert len(hub.cards) == 2
    assert hub.cards[1]["surge"]["fromMcap"] == 125_000
    assert hub.cards[1]["surge"]["toMcap"] == 250_000


def test_page_includes_synthetic_surge_cards_only_in_unrestricted_feeds(tmp_path) -> None:
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    token = {
        "address": ADDRESS,
        "chain": "bsc",
        "symbol": "PEPE",
        "marketCap": 60_000,
        "priceUsd": "0.00006",
    }
    base = {
        "conversationId": "g1",
        "conversationName": "群一",
        "createTime": now,
        "receivedAt": now,
        "addresses": [ADDRESS],
        "tokenCards": [token],
        "senderUsername": "s1",
        "senderName": "张三",
    }
    store.save({"id": "normal", **base})
    store.save(
        {
            "id": "synthetic",
            **base,
            "synthetic": "surge",
            "senderUsername": "system:surge",
            "senderName": "群脉异动",
        }
    )
    allowed, _ = store.page(limit=10, allowed=["g2"])
    assert [card["id"] for card in allowed] == ["synthetic"]
    starred, _ = store.page(limit=10, starred=["u1"])
    assert starred == []
