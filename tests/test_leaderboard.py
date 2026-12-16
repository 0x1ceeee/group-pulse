"""排行榜规则、刷新缓存和后台补全。"""

from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from grouppulse.store import CardStore
from tests.support import NO_SECURITY, StubIndex


def test_token_lookup_returns_peak_and_live_multiple(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """搜索框旁的「插入」：峰值只算首次发现之后的行情，不能拿发现前的 ATH 充数。"""
    address = "0xAbCdEf1234567890abcdef1234567890abcdef12"
    room = "12345678@chatroom"
    now = int(time.time())
    persist = client.app.state.persist
    for index, (card_id, mcap) in enumerate((("lookup-a", 100_000), ("lookup-b", 300_000))):
        persist.save(
            {
                "id": card_id,
                "conversationId": room,
                "conversationName": "信号群",
                "createTime": now - 3600 + index,
                "receivedAt": now - 3600 + index,
                "senderUsername": "wxid_alpha",
                "senderName": "示例号",
                "text": "看看这个",
                "addresses": [address],
                "cas": [],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": "PEPE",
                        "name": "Pepe",
                        "marketCap": mcap,
                        "priceUsd": str(mcap / 1_000_000),
                        "quoteAt": now - 3600 + index,
                    }
                ],
            }
        )

    resolve_calls: list[bool] = []

    async def fake_resolve(item, on_partial=None, *, force=False):
        resolve_calls.append(force)
        return {
            "address": item["address"],
            "chain": "bsc",
            "symbol": "PEPE",
            "name": "Pepe",
            "marketCap": 600_000,
            "priceUsd": "0.6",
            "url": "https://gmgn.ai/bsc/token/" + item["address"],
        }

    kline_calls: list[tuple[str, str]] = []

    async def fake_kline(address, chain, *, since, until=None):
        kline_calls.append((address, chain))
        assert since == now - 3600
        return {"mcap": 700_000, "at": now - 120}

    async def no_duplicate_quote(*args, **kwargs):
        raise AssertionError("插入行情卡不应重复查一次 token info")

    monkeypatch.setattr(client.app.state.tokens, "resolve_one", fake_resolve)
    monkeypatch.setattr(client.app.state.tokens, "quick_stats", no_duplicate_quote)
    monkeypatch.setattr(client.app.state.tokens, "kline_mcap_peak", fake_kline)
    payload = client.get(f"/api/token?address={address}").json()
    assert payload["baseSource"] == "group"
    assert payload["baseMcap"] == 100_000
    assert payload["liveMcap"] == 600_000
    assert payload["liveX"] == 6.0
    # 第一阶段先用本地快照秒出卡片；K 线放到第二阶段补峰。
    assert payload["peakMcap"] == 600_000
    assert payload["peakX"] == 6.0
    assert payload["peakSource"] == "live"
    assert payload["peakPending"] is True
    assert payload["snapshot"]["peakMcap"] == 300_000
    assert payload["mentions"]["count"] == 2
    assert payload["token"]["symbol"] == "PEPE"
    assert payload["token"]["marketCap"] == 600_000
    assert payload["token"]["peak"]["mcap"] == 600_000
    assert resolve_calls == [False]
    assert kline_calls == []

    peak_payload = client.get(
        "/api/token/peak",
        params={"address": address, "chain": "bsc", "current_mcap": 600_000},
    ).json()
    assert peak_payload["peakMcap"] == 700_000
    assert peak_payload["peakAt"] == now - 120
    assert peak_payload["peakX"] == 7.0
    assert peak_payload["peakSource"] == "kline"
    assert peak_payload["peakPending"] is False
    assert kline_calls == [(address, "bsc")]

    client.get(f"/api/token?address={address}&refresh=1")
    assert resolve_calls[-1] is True


def test_ca_candidates_aggregate_by_first_sighting(tmp_path: Path) -> None:
    """排行榜打底：一个合约一行，基准取第一次查到价格那次的市值。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    ca = "0x" + "ab" * 20

    def card(card_id: str, group: str, offset: int, token: dict | None) -> dict:
        return {
            "id": card_id,
            "conversationId": group,
            "senderUsername": "wxid_" + card_id,
            "senderName": "人" + card_id,
            "createTime": now - offset,
            "receivedAt": (now - offset) * 1000,
            "text": "看这个",
            "addresses": [ca],
            "cas": [{"address": ca}],
            "tokenCards": [token] if token else [],
        }

    # 第一次看到时还没有价格；第二次才查到 10 万，第三次涨到 40 万
    store.save(card("a", "g1@chatroom", 300, None))
    store.save(
        card(
            "b",
            "g2@chatroom",
            200,
            {
                "address": ca,
                "chain": "bsc",
                "symbol": "AAA",
                "marketCap": 100_000,
                "priceUsd": "0.001",
            },
        )
    )
    store.save(
        card(
            "c",
            "g1@chatroom",
            100,
            {
                "address": ca,
                "chain": "bsc",
                "symbol": "AAA",
                "marketCap": 400_000,
                "priceUsd": "0.004",
            },
        )
    )
    rows = store.ca_candidates()
    assert len(rows) == 1
    row = rows[0]
    assert row["firstAt"] == now - 300
    assert row["conversationId"] == "g1@chatroom"
    assert row["sender"] == "wxid_a"
    assert row["baseMcap"] == 100_000
    assert row["basePrice"] == 0.001
    assert row["baseAt"] == now - 200
    assert row["peakMcap"] == 400_000
    assert row["lastMcap"] == 400_000
    assert row["mentions"] == 3
    assert row["groups"] == 2
    assert row["chain"] == "bsc"


def test_ca_candidates_include_every_ca_in_one_message(tmp_path: Path) -> None:
    """一条消息里的每个 CA 都参与排行榜聚合，同卡重复只算一次。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    first = "0x" + "11" * 20
    second = "0x" + "22" * 20
    store.save(
        {
            "id": "multi-ca",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 60,
            "receivedAt": (now - 60) * 1000,
            "text": "两个都看",
            "addresses": [first, second, first],
            "tokenCards": [
                {"address": first, "chain": "bsc", "symbol": "ONE", "marketCap": 100},
                {"address": second, "chain": "bsc", "symbol": "TWO", "marketCap": 200},
            ],
        }
    )
    rows = {row["address"]: row for row in store.ca_candidates()}
    assert set(rows) == {first, second}
    assert rows[first]["symbol"] == "ONE"
    assert rows[second]["symbol"] == "TWO"
    assert {row["mentions"] for row in rows.values()} == {1}


def test_ca_candidates_keep_first_sighting_across_24h_window(tmp_path: Path) -> None:
    """首次喊单跨过 24 小时窗口也不重置，只在最近窗口内统计讨论活动。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    old_ca = "0x" + "aa" * 20
    new_ca = "0x" + "bb" * 20

    def card(card_id: str, address: str, offset: int, mcap: float, price: str) -> dict:
        return {
            "id": card_id,
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "senderName": "老王",
            "createTime": now - offset,
            "receivedAt": (now - offset) * 1000,
            "text": "看这个",
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "AAA",
                    "marketCap": mcap,
                    "priceUsd": price,
                }
            ],
        }

    # 这个币前天首次喊单，今天又被提到：首发和基准仍是前天那次，不按窗口重置。
    store.save(card("old", old_ca, 2 * 86400, 10_000, "0.001"))
    store.save(card("new", old_ca, 3600, 200_000, "0.02"))
    # 这个币只在两天前出现过：24 小时窗口里没有它
    store.save(card("gone", new_ca, 2 * 86400, 5_000, "0.0005"))

    rows = store.ca_candidates()
    assert len(rows) == 1
    row = rows[0]
    assert row["address"] == old_ca
    assert row["firstAt"] == now - 2 * 86400
    assert row["baseAt"] == now - 2 * 86400
    assert row["baseMcap"] == 10_000
    assert row["peakMcap"] == 200_000
    assert row["previousPeakMcap"] == 10_000
    assert row["recentPeakMcap"] == 200_000
    assert row["mentions"] == 1


def test_leaderboard_hides_honeypots(tmp_path: Path) -> None:
    """貔貅不上榜：卡片上判过的、现查出来的、卖出税 ≥ 50% 的，都要挡掉。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())

    def seed(card_id: str, symbol: str, honeypot: str, sell_tax: str = "0%") -> None:
        ca = "0x" + card_id.encode().hex().ljust(40, "0")[:40]
        store.save(
            {
                "id": card_id,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "senderName": "老王",
                "createTime": now - 60,
                "receivedAt": (now - 60) * 1000,
                "text": "看这个",
                "addresses": [ca],
                "cas": [{"address": ca}],
                "tokenCards": [
                    {
                        "address": ca,
                        "chain": "bsc",
                        "symbol": symbol,
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                        "honeypot": honeypot,
                        "sellTax": sell_tax,
                    }
                ],
            }
        )

    seed("aa", "OLD", "yes")  # 卡片上就写着貔貅
    seed("bb", "NOW", "")  # 卡片上没判过，现查是貔貅
    seed("cc", "OK", "no")  # 干净的
    seed("dd", "TAX", "")  # 现查卖出税 80%
    seed("ee", "TAXCARD", "no", "95%")  # 卡片上就写着卖出税 95%

    index = StubIndex(
        {
            "price": 0.002,
            "ath": 0.002,
            "mcap": 200_000,
            "symbol": "",
            "name": "",
            "launchAt": now - 3600,
        },
        security=lambda address, _chain: (
            {"honeypot": "yes", "sellTax": 0}
            if address.startswith("0x6262")
            else {"honeypot": "no", "sellTax": 80}
            if address.startswith("0x6464")
            else {"honeypot": "no", "sellTax": 5}
        ),
    )

    rows = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    assert {row["symbol"] for row in rows} == {"OK"}
    assert {row["board"] for row in rows} == {"peak", "live", "mcap"}


def test_leaderboard_applies_current_visibility_settings(tmp_path: Path) -> None:
    """屏蔽 CA / 群 / 用户、群成员筛选和当前群选择都要影响榜单聚合。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    addresses = {
        "GOOD": "0x" + "11" * 20,
        "BLOCKED": "0x" + "22" * 20,
        "USER": "0x" + "33" * 20,
        "GROUP": "0x" + "44" * 20,
        "UNLISTED_MEMBER": "0x" + "55" * 20,
        "OTHER_GROUP": "0x" + "66" * 20,
    }

    def seed(symbol: str, group: str, sender: str) -> None:
        address = addresses[symbol]
        store.save(
            {
                "id": symbol,
                "conversationId": group,
                "senderUsername": sender,
                "senderName": sender,
                "createTime": now - 60,
                "receivedAt": (now - 60) * 1000,
                "text": "看这个",
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": symbol,
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                    }
                ],
            }
        )

    seed("GOOD", "g1@chatroom", "wxid_good")
    seed("BLOCKED", "g1@chatroom", "wxid_good")
    seed("USER", "g1@chatroom", "wxid_blocked")
    seed("GROUP", "g2@chatroom", "wxid_good")
    seed("UNLISTED_MEMBER", "g1@chatroom", "wxid_other")
    seed("OTHER_GROUP", "g3@chatroom", "wxid_good")
    settings = {
        "blocked_cas": [addresses["BLOCKED"]],
        "blocked_groups": ["g2@chatroom"],
        "blocked_users": ["wxid_blocked"],
        "all_feed_groups": ["g1@chatroom"],
        "group_users": {"g1@chatroom": ["wxid_good"]},
    }

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.002,
                    "mcap": 200000,
                    "liquidity": 10000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                }
            )

    rows = asyncio.run(
        build_leaderboard(
            store,
            FakeIndex(),
            settings=settings,
            board_min_mentions=1,
        )
    )
    assert {row["symbol"] for row in rows} == {"GOOD"}


def test_leaderboard_persists_observed_peak_after_current_price_falls(
    tmp_path: Path,
) -> None:
    """刷新时看到的峰值要保存；当前价回落后，峰值榜仍保留这次窗口新高。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ab" * 20
    for card_id, offset in (("old", 18 * 3600), ("recent", 3600)):
        store.save(
            {
                "id": card_id,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "createTime": now - offset,
                "receivedAt": (now - offset) * 1000,
                "text": "看这个",
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": "PEAK",
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                    }
                ],
            }
        )

    class FakeIndex:
        def __init__(self) -> None:
            self.mcap = 200_000

        async def quick_stats(self, address: str, chain: str, *, fresh: bool = False) -> dict:
            return {
                "price": 0.001,
                "mcap": self.mcap,
                "liquidity": 10_000,
                "symbol": "",
                "name": "",
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    first = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    first_peak = next(row for row in first if row["board"] == "peak")
    assert first_peak["peakMcap"] == 200_000

    index.mcap = 80_000
    second = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    second_peak = next(row for row in second if row["board"] == "peak")
    assert second_peak["peakMcap"] == 200_000
    assert second_peak["peakX"] == 2.0


def test_small_mcap_board_uses_final_boards_and_includes_four_hundred_k(
    tmp_path: Path,
) -> None:
    """小市值榜只取三个最终榜的可见行，且 400K 上限包含等号。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    current = {
        "BELOW": 14_999,
        "AT": 400_000,
        "ABOVE": 400_001,
    }
    addresses = {symbol: "0x" + f"{index + 200:02x}" * 20 for index, symbol in enumerate(current)}
    for symbol, address in addresses.items():
        store.save(
            {
                "id": symbol,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "createTime": now - 60,
                "receivedAt": (now - 60) * 1000,
                "text": "看这个",
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": symbol,
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                    }
                ],
            }
        )
    symbol_by_address = {address: symbol for symbol, address in addresses.items()}

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.001,
                    "mcap": current[symbol_by_address[address]],
                    "liquidity": 10000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                }
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex(), board_min_mentions=1))
    small = [row for row in rows if row["board"] == "mcap"]
    assert [row["symbol"] for row in small] == ["AT"]
    visible = {row["address"] for row in rows if row["board"] != "mcap"}
    assert small[0]["address"] in visible


def test_leaderboard_keeps_solana_case_distinct(tmp_path: Path) -> None:
    """排行榜候选、行情映射和输出都不能把大小写不同的 Solana CA 合并。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    addresses = (
        "AbCdEfGhJkMnPqRsTuVwXyZ123456789abcdefghj",
        "abCdEfGhJkMnPqRsTuVwXyZ123456789abcdefghj",
    )
    for index, address in enumerate(addresses):
        store.save(
            {
                "id": f"board-sol-{index}",
                "conversationId": "sol-board@chatroom",
                "senderUsername": "wxid_sol",
                "senderName": "Sol",
                "createTime": now - 60 + index,
                "receivedAt": (now - 60 + index) * 1000,
                "text": "看这个",
                "addresses": [address],
                "cas": [{"address": address, "chain": "sol"}],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "sol",
                        "symbol": f"SOL{index}",
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                    }
                ],
            }
        )

    live_mcaps = dict(zip(addresses, (150_000, 250_000), strict=True))

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.001,
                    "mcap": live_mcaps[address],
                    "liquidity": 10000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                },
                security=NO_SECURITY,
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex(), board_min_mentions=1))
    peak = {row["address"]: row for row in rows if row["board"] == "peak"}
    assert set(peak) == set(addresses)
    assert {address: row["liveMcap"] for address, row in peak.items()} == live_mcaps


def test_same_evm_address_on_different_chains_stays_separate(tmp_path: Path) -> None:
    """同一地址可能同时部署在 BSC / ETH，首发、提及和榜单不能串链。"""

    from grouppulse.calls import CallIndex
    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    calls = CallIndex(tmp_path / "calls.json")
    now = int(time.time())
    address = "0x" + "ab" * 20
    for index, (chain, symbol, mcap) in enumerate(
        (("bsc", "BSCX", 100_000), ("eth", "ETHX", 200_000))
    ):
        store.save(
            {
                "id": f"cross-chain-{index}",
                "conversationId": f"g{index}@chatroom",
                "senderUsername": f"wxid_{index}",
                "createTime": now + index,
                "receivedAt": (now + index) * 1000,
                "text": symbol,
                "addresses": [address],
                "cas": [{"address": address, "chain": chain}],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": chain,
                        "symbol": symbol,
                        "marketCap": mcap,
                        "priceUsd": "1",
                    }
                ],
            }
        )

    rows = store.ca_candidates(limit=None, hours=1)
    assert [(row["chain"], row["symbol"], row["baseMcap"]) for row in rows] == [
        ("bsc", "BSCX", 100_000),
        ("eth", "ETHX", 200_000),
    ]
    assert store.mention_stats(address, chain="bsc")["total"]["count"] == 1
    assert store.mention_stats(address, chain="eth")["total"]["count"] == 1

    assert calls.touch(address, "bsc-card", now, chain="bsc")["at"] == now
    assert calls.touch(address, "eth-card", now + 1, chain="eth")["at"] == now + 1

    live = {"bsc": 150_000, "eth": 300_000}

    index = StubIndex(
        lambda value, chain: {
            "mcap": live[chain],
            "price": 1,
            "liquidity": 10_000,
            "launchAt": now - 3600,
        }
    )

    board = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    peak = {row["chain"]: row["liveMcap"] for row in board if row["board"] == "peak"}
    assert peak == live


def test_unscoped_first_sighting_merges_when_only_one_chain_is_known(
    tmp_path: Path,
) -> None:
    """地址先以未知链出现、后来只解析出一条链时，仍保留真正首发和累计提及。"""
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ae" * 20
    store.save(
        {
            "id": "unknown-first",
            "conversationId": "g0@chatroom",
            "senderUsername": "wxid_unknown",
            "createTime": now - 300,
            "receivedAt": (now - 300) * 1000,
            "addresses": [address],
        }
    )
    store.save(
        {
            "id": "bsc-later",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_bsc",
            "createTime": now - 180,
            "receivedAt": (now - 180) * 1000,
            "addresses": [address],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "ONE",
                    "marketCap": 100_000,
                }
            ],
        }
    )
    store.save(
        {
            "id": "unknown-latest",
            "conversationId": "g2@chatroom",
            "senderUsername": "wxid_unknown_latest",
            "createTime": now - 60,
            "receivedAt": (now - 60) * 1000,
            "addresses": [address],
        }
    )
    rows = store.ca_candidates(limit=None)
    assert len(rows) == 1
    assert rows[0]["chain"] == "bsc"
    assert rows[0]["firstAt"] == now - 300
    assert rows[0]["lastMentionAt"] == now - 60
    assert rows[0]["mentions"] == 3
    assert rows[0]["groups"] == 3
    assert store.mention_stats(address, chain="bsc")["total"]["count"] == 3


def test_leaderboard_allows_unknown_security_by_default_but_supports_opt_out(
    tmp_path: Path,
) -> None:
    """安全未确认默认补位并标记；显式关闭后只展示明确安全的币。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())

    def seed(card_id: str, address: str, symbol: str, honeypot: str) -> None:
        store.save(
            {
                "id": card_id,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "senderName": "老王",
                "createTime": now - 60,
                "receivedAt": (now - 60) * 1000,
                "text": "看这个",
                "addresses": [address],
                "cas": [{"address": address}],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": symbol,
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                        "honeypot": honeypot,
                    }
                ],
            }
        )

    unknown_ca = "0x" + "11" * 20
    dust_ca = "0x" + "22" * 20
    safe_ca = "0x" + "33" * 20
    seed("unknown", unknown_ca, "UNKNOWN", "")
    seed("dust", dust_ca, "DUST", "no")
    seed("safe", safe_ca, "SAFE", "no")

    index = StubIndex(
        lambda address, _chain: {
            "price": 0.002,
            "ath": 0.002,
            "mcap": 200_000,
            "liquidity": 67 if address.startswith("0x2222") else 10_000,
            "symbol": "",
            "name": "",
            "launchAt": now - 3600,
        },
        security=lambda address, _chain: (
            {"honeypot": "", "sellTax": 0}
            if address.startswith("0x1111")
            else {"honeypot": "no", "sellTax": 0}
        ),
    )

    diagnostics: dict = {}
    rows = asyncio.run(
        build_leaderboard(
            store,
            index,
            diagnostics=diagnostics,
            board_min_mentions=1,
        )
    )
    symbols = {row["symbol"] for row in rows}
    assert "UNKNOWN" in symbols
    assert "DUST" not in symbols
    assert "SAFE" in symbols
    assert diagnostics["complete"] is False
    assert diagnostics["securityUnknown"] == 1
    assert "security_incomplete" in diagnostics["issues"]
    unknown = next(row for row in rows if row["symbol"] == "UNKNOWN")
    assert unknown["securityVerified"] is False
    strict = asyncio.run(
        build_leaderboard(
            store,
            index,
            settings={"board_allow_unverified": False},
            board_min_mentions=1,
        )
    )
    strict_symbols = {row["symbol"] for row in strict}
    assert "UNKNOWN" not in strict_symbols
    assert "SAFE" in strict_symbols


def test_leaderboard_solana_uses_liquidity_when_honeypot_unknown(tmp_path: Path) -> None:
    """Solana 没有 honeypot 字段时不能一刀切排除，但底池太小的仍要挡住。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    safe_ca = "SoLsAfE" + "1" * 37
    dust_ca = "SoLDuSt" + "2" * 37

    def seed(card_id: str, address: str, symbol: str) -> None:
        store.save(
            {
                "id": card_id,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "senderName": "老王",
                "createTime": now - 60,
                "receivedAt": (now - 60) * 1000,
                "text": "看这个",
                "addresses": [address],
                "cas": [{"address": address}],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "sol",
                        "symbol": symbol,
                        "marketCap": 100_000,
                        "priceUsd": "0.001",
                        "honeypot": "",
                    }
                ],
            }
        )

    seed("sol-safe", safe_ca, "SOLSAFE")
    seed("sol-dust", dust_ca, "SOLDUST")

    index = StubIndex(
        lambda address, _chain: {
            "price": 0.002,
            "ath": 0.003,
            "mcap": 200_000,
            "liquidity": 10_000 if address == safe_ca else 67,
            "symbol": "",
            "name": "",
            "launchAt": now - 3600,
        },
        security=NO_SECURITY,
    )

    rows = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    symbols = {row["symbol"] for row in rows}
    assert "SOLSAFE" in symbols
    assert "SOLDUST" not in symbols


def test_leaderboard_peak_and_live_12h(tmp_path: Path) -> None:
    """榜单要求近 12 小时有提及；首次喊单和基准不随窗口重置。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())

    def card(card_id: str, address: str, symbol: str, mcap: int, offset: int) -> dict:
        return {
            "id": card_id,
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "senderName": "老王",
            "createTime": now - offset,
            "receivedAt": (now - offset) * 1000,
            "text": "看这个",
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": symbol,
                    "marketCap": mcap,
                    "priceUsd": "0.001",
                    "honeypot": "no",
                }
            ],
        }

    old_ca = "0x" + "11" * 20
    store.save(card("old-1", old_ca, "OLD", 100_000, 18 * 3600))
    store.save(card("old-2", old_ca, "OLD", 150_000, 17 * 3600))

    fresh_ca = "0x" + "22" * 20
    store.save(card("fresh-1", fresh_ca, "FRESH", 100_000, 2 * 3600))
    store.save(card("fresh-2", fresh_ca, "FRESH", 200_000, 3600))

    reset_ca = "0x" + "33" * 20
    store.save(card("reset-1", reset_ca, "RESET", 100_000, 13 * 3600))
    store.save(card("reset-2", reset_ca, "RESET", 300_000, 3600))

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.002,
                    "ath": 0.002,
                    "mcap": 320000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                }
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex(), board_min_mentions=1))
    peak = {row["symbol"] for row in rows if row["board"] == "peak"}
    live = {row["symbol"] for row in rows if row["board"] == "live"}
    assert "OLD" not in peak
    assert "OLD" not in live
    assert {"FRESH", "RESET"} <= peak
    assert {"FRESH", "RESET"} <= live

    reset_live = next(row for row in rows if row["board"] == "live" and row["symbol"] == "RESET")
    reset_peak = next(row for row in rows if row["board"] == "peak" and row["symbol"] == "RESET")
    assert reset_live["firstAt"] == now - 13 * 3600
    assert reset_live["baseMcap"] == 100_000
    assert reset_peak["peakX"] == 3.2


def test_four_leaderboards_query_single_mention_but_keep_two_mention_rule(
    tmp_path: Path,
) -> None:
    """四榜新增讨论 ≥2 次；讨论榜仍保持原口径，并覆盖五榜输出。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    single = "0x" + "91" * 20
    repeated = "0x" + "92" * 20

    def card(
        card_id: str,
        address: str,
        symbol: str,
        group: str,
        offset: int,
        mcap: int,
    ) -> dict:
        return {
            "id": card_id,
            "conversationId": group,
            "senderUsername": "wxid_a",
            "senderName": "老王",
            "createTime": now - offset,
            "receivedAt": (now - offset) * 1000,
            "text": "看这个",
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": symbol,
                    "marketCap": mcap,
                    "priceUsd": "0.001",
                    "honeypot": "no",
                    "launchAt": now - 3600,
                    "launchSource": "gmgn",
                }
            ],
        }

    store.save(card("single", single, "SINGLE", "g1@chatroom", 60, 300_000))
    for index, mcap in enumerate((100_000, 150_000, 200_000, 250_000, 300_000)):
        store.save(
            {
                **card(
                    f"repeat-{index}",
                    repeated,
                    "REPEAT",
                    f"g{index % 2}@chatroom",
                    300 - index,
                    mcap,
                ),
                "senderUsername": f"wxid_{index}",
            }
        )

    queried: list[str] = []

    def stats(address: str, _chain: str) -> dict:
        queried.append(address)
        return {
            "price": 0.002,
            "mcap": 200_000,
            "liquidity": 10_000,
            "symbol": "",
            "name": "",
            "launchAt": now - 3600,
        }

    rows = asyncio.run(build_leaderboard(store, StubIndex(stats)))
    by_board = {
        board: {row["symbol"] for row in rows if row["board"] == board}
        for board in ("peak", "live", "gold", "discuss", "mcap")
    }
    assert by_board == {
        "peak": {"REPEAT"},
        "live": {"REPEAT"},
        "gold": {"REPEAT"},
        "discuss": {"REPEAT"},
        "mcap": {"REPEAT"},
    }
    assert all(row["mentions"] >= 2 for row in rows)
    assert single in queried


def test_leaderboard_checks_full_retention_before_old_token_reenters_peak(
    tmp_path: Path,
) -> None:
    """窗口前的 K 线高点也要参与“刷新旧高”判断，不能只看最近 12 小时。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "a7" * 20
    for card_id, offset, mcap in (
        ("old-base", 18 * 3600, 100_000),
        ("recent", 3600, 150_000),
    ):
        store.save(
            {
                "id": card_id,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "createTime": now - offset,
                "receivedAt": (now - offset) * 1000,
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": "OLDHIGH",
                        "marketCap": mcap,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                        "quoteAt": now - offset,
                    }
                ],
            }
        )

    class FakeIndex:
        seen_since: list[int] = []

        async def quick_stats(self, value: str, chain: str, *, fresh: bool = False) -> dict:
            return {
                "price": 0.0015,
                "mcap": 150_000,
                "liquidity": 10_000,
                "symbol": "",
                "name": "",
                "launchAt": now - 3600,
            }

        async def kline_mcap_peak(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            self.seen_since.append(since)
            return {"mcap": 300_000, "at": now - 15 * 3600}

        async def security_verdict(self, value: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    rows = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    assert index.seen_since == [now - 18 * 3600]
    assert not [row for row in rows if row["board"] == "peak"]
    # 实时榜不要求窗口内创新高，只要求峰值曾达到 1.5× 且当前仍 ≥1×。
    assert [row for row in rows if row["board"] == "live"]


def test_peak_and_live_boards_require_1_5x_peak(tmp_path: Path) -> None:
    """峰值榜和实时榜的峰值倍数都必须至少 1.5×。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    peaks = {"BELOW": 149_999, "AT": 150_000, "ABOVE": 200_000}
    addresses = {symbol: "0x" + f"{index + 240:02x}" * 20 for index, symbol in enumerate(peaks)}
    for symbol, address in addresses.items():
        for index, mcap in enumerate((100_000, peaks[symbol])):
            store.save(
                {
                    "id": f"{symbol}-{index}",
                    "conversationId": "g1@chatroom",
                    "senderUsername": "wxid_a",
                    "createTime": now - 120 + index,
                    "receivedAt": (now - 120 + index) * 1000,
                    "text": "看这个",
                    "addresses": [address],
                    "tokenCards": [
                        {
                            "address": address,
                            "chain": "bsc",
                            "symbol": symbol,
                            "marketCap": mcap,
                            "priceUsd": "0.001",
                            "honeypot": "no",
                        }
                    ],
                }
            )

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.001,
                    "mcap": 120000,
                    "liquidity": 10000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                }
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex()))
    peak = {row["symbol"] for row in rows if row["board"] == "peak"}
    live = {row["symbol"] for row in rows if row["board"] == "live"}
    assert peak == {"AT", "ABOVE"}
    assert live == {"AT", "ABOVE"}


def test_leaderboard_discuss_requires_two_groups_and_five_mentions(
    tmp_path: Path,
) -> None:
    """讨论榜：不同群数 ≥ 2、讨论次数 ≥ 5、发送人 ≥ 2，按参与深度排。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())

    def card(card_id: str, address: str, symbol: str, group: str, offset: int) -> dict:
        return {
            "id": card_id,
            "conversationId": group,
            "senderUsername": "wxid_a",
            "senderName": "老王",
            "createTime": now - offset,
            "receivedAt": (now - offset) * 1000,
            "text": "看这个",
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": symbol,
                    "marketCap": 200_000,
                    "priceUsd": "0.001",
                    "honeypot": "no",
                }
            ],
        }

    def seed(
        symbol: str,
        groups: int,
        mentions: int,
        *,
        senders: int | None = None,
    ) -> None:
        address = "0x" + symbol.lower().encode().hex()[:40].ljust(40, "0")
        sender_count = senders if senders is not None else min(groups, 3)
        for index in range(mentions):
            item = card(
                f"{symbol}-{index}",
                address,
                symbol,
                f"{symbol}-g{index % groups}@chatroom",
                120 + index,
            )
            item["senderUsername"] = f"wxid_{symbol}_{index % max(1, sender_count)}"
            store.save(item)

    seed("HOT", groups=3, mentions=7)
    seed("WIDE", groups=3, mentions=6)
    seed("NARROW", groups=2, mentions=8)
    seed("SOLO", groups=1, mentions=9)
    seed("QUIET", groups=5, mentions=5)
    seed("FOUR", groups=2, mentions=4)
    seed("SPAM", groups=2, mentions=8, senders=1)

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.002,
                    "ath": 0.002,
                    "mcap": 300000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                }
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex()))
    discuss = [row for row in rows if row["board"] == "discuss"]
    assert [row["symbol"] for row in discuss] == ["HOT", "WIDE", "QUIET", "NARROW"]
    assert discuss[0]["uniqueSenders"] >= 2
    assert "SPAM" not in {row["symbol"] for row in discuss}


def test_leaderboard_gold_allows_single_group_and_ranks_by_peak_mcap(
    tmp_path: Path,
) -> None:
    """金狗榜：外盘发射 24h 内、至少 2 次提及、200K 峰值，不限群数。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    specs = {
        "BIG": (2, 2, (180_000, 250_000)),
        "HUGE": (2, 2, (10_000, 220_000)),
        "AT": (2, 2, (10_000, 200_000)),
        "BELOW": (2, 2, (10_000, 199_999)),
        "ONEGROUP": (1, 2, (10_000, 500_000)),
        "ONETIME": (1, 1, (10_000,)),
        "OLD": (2, 2, (10_000, 900_000)),
        "MISSING": (2, 2, (10_000, 800_000)),
        "FUTURE": (2, 2, (10_000, 700_000)),
    }
    addresses = {symbol: "0x" + f"{index + 180:02x}" * 20 for index, symbol in enumerate(specs)}
    for symbol, (groups, mentions, caps) in specs.items():
        address = addresses[symbol]
        launch_at = now - 3600
        if symbol == "OLD":
            launch_at = now - 25 * 3600
        elif symbol == "MISSING":
            launch_at = 0
        elif symbol == "FUTURE":
            launch_at = now + 3600
        for index in range(mentions):
            store.save(
                {
                    "id": f"gold-{symbol}-{index}",
                    "conversationId": f"{symbol}-g{index % groups}@chatroom",
                    "senderUsername": f"wxid_{index % 2}",
                    "senderName": "老王",
                    "createTime": now - 300 + index,
                    "receivedAt": (now - 300 + index) * 1000,
                    "text": "看这个",
                    "addresses": [address],
                    "tokenCards": [
                        {
                            "address": address,
                            "chain": "bsc",
                            "symbol": symbol,
                            "marketCap": caps[min(index, len(caps) - 1)],
                            "priceUsd": "0.001",
                            "honeypot": "no",
                            "launchAt": launch_at,
                            "launchSource": "gmgn",
                            "securityStatus": "safe",
                            "securityCheckedAt": now,
                        }
                    ],
                }
            )

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.001,
                    "mcap": 150000,
                    "liquidity": 10000,
                    "symbol": "",
                    "name": "",
                },
                security=NO_SECURITY,
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex()))
    gold = [row for row in rows if row["board"] == "gold"]
    assert [row["symbol"] for row in gold] == ["ONEGROUP", "BIG", "HUGE", "AT"]
    assert [row["peakMcap"] for row in gold] == [
        500_000,
        250_000,
        220_000,
        200_000,
    ]
    assert any(row["groups"] == 1 for row in gold)
    assert all(row["mentions"] >= 2 for row in gold)
    assert all(now - row["launchAt"] <= 24 * 3600 for row in gold)


def test_leaderboard_discuss_uses_current_mcap_range(tmp_path: Path) -> None:
    """讨论榜按当前市值保留 15K–5M，包含两端边界。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    live_mcaps = {
        "TOOLOW": 14_999,
        "ATLOW": 15_000,
        "ATHIGH": 5_000_000,
        "TOOHIGH": 5_000_001,
    }
    addresses = {symbol: "0x" + f"{index + 20:02x}" * 20 for index, symbol in enumerate(live_mcaps)}
    for symbol, address in addresses.items():
        for index in range(10):
            store.save(
                {
                    "id": f"{symbol}-{index}",
                    "conversationId": f"{symbol}-g{index % 2}@chatroom",
                    "senderUsername": f"wxid_{index % 2}",
                    "senderName": "老王",
                    "createTime": now - 200 + index,
                    "receivedAt": (now - 200 + index) * 1000,
                    "text": "看这个",
                    "addresses": [address],
                    "cas": [{"address": address}],
                    "tokenCards": [
                        {
                            "address": address,
                            "chain": "bsc",
                            "symbol": symbol,
                            "marketCap": 200_000,
                            "priceUsd": "0.001",
                            "honeypot": "no",
                        }
                    ],
                }
            )

    symbol_by_address = {address: symbol for symbol, address in addresses.items()}

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.001,
                    "mcap": live_mcaps[symbol_by_address[address]],
                    "symbol": "",
                    "name": "",
                }
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex()))
    discuss = {row["symbol"] for row in rows if row["board"] == "discuss"}
    assert discuss == {"ATLOW", "ATHIGH"}


def test_leaderboard_live_candidates_are_not_limited_to_peak_top10(tmp_path: Path) -> None:
    """实时榜按最近市值单独取候选：峰值排第 13、实时排第 13 的币也要能进榜。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())

    def card(card_id: str, address: str, symbol: str, mcap: int, offset: int) -> dict:
        return {
            "id": card_id,
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "senderName": "老王",
            "createTime": now - offset,
            "receivedAt": (now - offset) * 1000,
            "text": "看这个",
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": symbol,
                    "marketCap": mcap,
                    "priceUsd": "0.001",
                    "honeypot": "no",
                }
            ],
        }

    # 12 个峰值 10x、现在只剩 4x 的币：峰值前 10 会被它们占满
    for index in range(12):
        address = "0x" + f"{index:02x}" * 20
        for step, mcap in enumerate((100_000, 1_000_000, 400_000)):
            store.save(card(f"peak{index}-{step}", address, f"PEAK{index}", mcap, 120 - step))

    # 峰值只有 1.2x、最近市值 3.5x：按最近市值排第 13，旧逻辑会被 deep=10 截掉
    low_peak = "0x" + "ab" * 20
    for step, mcap in enumerate((100_000, 120_000, 350_000)):
        store.save(card(f"low-{step}", low_peak, "LOW", mcap, 120 - step))

    class FakeIndex:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def quick_stats(self, address: str, chain: str, *, fresh: bool = False) -> dict:
            self.calls.append(address)
            return {
                "price": 0.0035,
                "ath": 0.0042,
                "mcap": 350_000,
                "symbol": "",
                "name": "",
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    rows = asyncio.run(build_leaderboard(store, index))
    assert "LOW" in [row["symbol"] for row in rows]
    assert low_peak in index.calls


def test_leaderboard_full_scan_never_starves_new_candidates(
    tmp_path: Path,
) -> None:
    """全量扫描会查到所有新发射候选，不受高市值老币排序影响。"""

    from grouppulse import server as server_mod

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    recent_addresses = ["0x" + "aa" * 20, "0x" + "bb" * 20]

    def add_cards(
        address: str,
        symbol: str,
        *,
        launch_at: int,
        copies: int,
    ) -> None:
        for offset in range(copies):
            store.save(
                {
                    "id": f"{symbol}-{offset}",
                    "conversationId": f"g{offset}@chatroom",
                    "senderUsername": f"wxid_{symbol}_{offset}",
                    "senderName": f"User {offset}",
                    "createTime": now - 600 + offset,
                    "receivedAt": (now - 600 + offset) * 1000,
                    "addresses": [address],
                    "tokenCards": [
                        {
                            "address": address,
                            "chain": "bsc",
                            "symbol": symbol,
                            "marketCap": 50_000
                            if offset == 0
                            else (200_000 if address in recent_addresses else 10_000_000),
                            "priceUsd": "0.001",
                            "honeypot": "no",
                            "launchAt": launch_at,
                        }
                    ],
                }
            )

    for index in range(6):
        add_cards(
            "0x" + f"{index + 1:02x}" * 20,
            f"OLD{index}",
            launch_at=now - 48 * 3600,
            copies=5,
        )
    for index, address in enumerate(recent_addresses):
        add_cards(
            address,
            f"NEW{index}",
            launch_at=now - 2 * 3600,
            copies=2,
        )

    def stats(address: str, _chain: str) -> dict:
        recent = address in recent_addresses
        return {
            "price": 0.002,
            "mcap": 200_000 if recent else 10_000_000,
            "liquidity": 20_000,
            "symbol": "",
            "name": "",
            "launchAt": now - (2 if recent else 48) * 3600,
        }

    diagnostics: dict = {}
    rows = asyncio.run(
        server_mod.build_leaderboard(
            store,
            StubIndex(stats),
            diagnostics=diagnostics,
        )
    )
    peak_symbols = {row["symbol"] for row in rows if row["board"] == "peak"}

    assert {"NEW0", "NEW1"} <= peak_symbols
    assert diagnostics["candidateSelected"] == 8
    assert diagnostics["candidateScanned"] == 8
    assert diagnostics["candidateExhausted"] is False


def test_leaderboard_route_returns_rows(client: TestClient) -> None:
    """接口能通：没有行情时退回"我们记录到的最高"，实时倍数为 0。"""
    ca = "0x" + "ef" * 20
    now = int(time.time())
    persist = client.app.state.persist
    for index, mcap in enumerate([20_000, 60_000]):
        persist.save(
            {
                "id": f"lb{index}",
                "conversationId": "12345678@chatroom",
                "conversationName": "信号群",
                "senderUsername": "wxid_alpha",
                "senderName": "老王",
                "createTime": now - 60 + index,
                "receivedAt": (now - 60 + index) * 1000,
                "text": "看这个",
                "addresses": [ca],
                "cas": [{"address": ca}],
                "tokenCards": [
                    {
                        "address": ca,
                        "chain": "bsc",
                        "symbol": "AAA",
                        "marketCap": mcap,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                        "launchAt": now - 3600,
                    }
                ],
            }
        )
    payload = client.get("/api/leaderboard").json()
    rows = [row for row in payload["rows"] if row["board"] == "peak"]
    assert len(rows) == 1
    assert rows[0]["symbol"] == "AAA"
    assert rows[0]["peakX"] == 3.0
    assert rows[0]["peakSource"] == "recorded"
    assert rows[0]["liveX"] == 0
    assert rows[0]["quoteMissing"] is True
    assert rows[0]["conversationId"] == "12345678@chatroom"
    assert rows[0]["senderName"] == "老王"
    assert payload["meta"]["thresholds"]["discussMinGroups"] == 2
    assert payload["meta"]["thresholds"]["discussMinSenders"] == 2
    assert payload["meta"]["thresholds"]["boardMinMentions"] == 2
    assert payload["meta"]["windows"]["peakHours"] == 12
    assert "diagnostics" in payload


def test_leaderboard_discards_inflight_build_after_settings_change(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """开始构建后口径又变了，旧口径任务完成时也不能替换当前榜单。"""
    from grouppulse import server as server_mod

    calls = {"n": 0}
    started = threading.Event()
    release = threading.Event()
    token_index = client.app.state.tokens

    async def build(*args: object, **kwargs: object) -> list[dict[str, object]]:
        calls["n"] += 1
        token_index._gmgn_cooldown = 0
        diagnostics = kwargs.get("diagnostics")
        if isinstance(diagnostics, dict):
            diagnostics["complete"] = True
        if calls["n"] == 1:
            return [{"board": "peak", "address": "0x" + "11" * 20, "symbol": "OLD"}]
        started.set()
        await asyncio.to_thread(release.wait, 2)
        return [{"board": "peak", "address": "0x" + "33" * 20, "symbol": "WRONG_SCOPE"}]

    monkeypatch.setattr(server_mod, "build_leaderboard", build)
    client.get("/api/leaderboard", params={"refresh": 1})
    client.get("/api/leaderboard", params={"refresh": 1, "background": 1})
    try:
        assert started.wait(1)
        client.put("/api/settings", json={"board_allow_unverified": False})
    finally:
        release.set()

    payload = {}
    for _ in range(40):
        time.sleep(0.01)
        payload = client.get("/api/leaderboard", params={"background": 1}).json()
        if not payload["refreshing"]:
            break

    assert payload["refreshing"] is False
    assert payload["rows"][0]["symbol"] == "OLD"
    assert payload["invalidated"] is True


def test_leaderboard_uses_kline_current_price_when_quote_sources_fail(
    tmp_path: Path,
) -> None:
    """GMGN/Dex 当前价失败时，用现价 K 线补实时市值，不把有峰值的币显示成空。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ac" * 20
    store.save(
        {
            "id": "kline-current",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 3600,
            "receivedAt": (now - 3600) * 1000,
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "LIVE",
                    "marketCap": 100_000,
                    "quoteAt": now - 3590,
                    "honeypot": "no",
                    "launchAt": now - 3600,
                }
            ],
        }
    )

    class FakeIndex:
        async def quick_stats(self, address: str, chain: str, *, fresh: bool = False) -> dict:
            return {}

        async def kline_mcap_now(self, address: str, chain: str) -> dict:
            return {"mcap": 120_000, "at": now, "launchAt": now - 3600}

        async def kline_mcap_peak(self, *args, **kwargs) -> dict:
            return {"mcap": 200_000, "at": now - 60}

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    rows = asyncio.run(build_leaderboard(store, FakeIndex(), board_min_mentions=1))
    peak = next(row for row in rows if row["board"] == "peak")
    assert peak["liveMcap"] == 120_000
    assert peak["liveSource"] == "kline-now"
    assert peak["quoteMissing"] is False


def test_leaderboard_returns_rows_when_kline_enrichment_stalls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """K 线补峰卡住时，榜单必须先用已有行情和本地峰值出结果。"""

    from grouppulse import server as server_mod
    from grouppulse.server import build_leaderboard

    monkeypatch.setattr(server_mod, "_BOARD_KLINE_TIME_BUDGET", 0.01)
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ad" * 20
    store.save(
        {
            "id": "kline-stall",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 3600,
            "receivedAt": (now - 3600) * 1000,
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "FAST",
                    "marketCap": 100_000,
                    "quoteAt": now - 3590,
                    "honeypot": "no",
                    "launchAt": now - 3600,
                }
            ],
        }
    )

    class FakeIndex:
        async def quick_stats(self, address: str, chain: str, **kwargs: object) -> dict:
            return {
                "price": 0.002,
                "mcap": 200_000,
                "liquidity": 20_000,
                "symbol": "FAST",
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

        async def kline_mcap_peak(self, *args: object, **kwargs: object) -> dict:
            await asyncio.sleep(10)
            return {"mcap": 999_999}

    diagnostics: dict = {}
    started = time.monotonic()
    rows = asyncio.run(
        build_leaderboard(
            store,
            FakeIndex(),
            diagnostics=diagnostics,
            board_min_mentions=1,
        )
    )
    elapsed = time.monotonic() - started

    assert elapsed < 0.5
    assert next(row for row in rows if row["board"] == "peak")["liveMcap"] == 200_000
    assert diagnostics["timeBudgetExhausted"] is True
    assert diagnostics["requiredTimeBudgetExhausted"] is False
    assert diagnostics["klineDeferred"] == 1


def test_leaderboard_local_apply_never_calls_remote_sources(
    tmp_path: Path,
) -> None:
    """补全后的榜单应用只能复用本地行情、安全和峰值，不能再扫上游。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "cb" * 20
    store.save(
        {
            "id": "local-apply",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 3600,
            "receivedAt": (now - 3600) * 1000,
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "base",
                    "symbol": "LOCAL",
                    "marketCap": 10_000,
                    "priceUsd": "0.01",
                    "quoteAt": now - 3599,
                    "securityStatus": "unknown",
                    "securityCheckedAt": now - 3599,
                    "launchAt": now - 3600,
                }
            ],
        }
    )

    class FakeIndex:
        def cached_quick(self, value: str, chain: str) -> dict:
            return {
                "price": 0.25,
                "mcap": 250_000,
                "liquidity": 20_000,
                "symbol": "LOCAL",
                "launchAt": now - 3600,
            }

        def cached_security_verdict(self, value: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0, "status": "safe"}

        async def prime_quick(self, *args: object, **kwargs: object) -> dict:
            raise AssertionError("本地应用不应批量查行情")

        async def quick_stats(self, *args: object, **kwargs: object) -> dict:
            raise AssertionError("本地应用不应逐个查行情")

        async def security_verdict(self, *args: object, **kwargs: object) -> dict:
            raise AssertionError("本地应用不应查安全接口")

        async def kline_mcap_peak(self, *args: object, **kwargs: object) -> dict:
            raise AssertionError("本地应用不应查 K 线")

        async def kline_mcap_now(self, *args: object, **kwargs: object) -> dict:
            raise AssertionError("本地应用不应补查现价")

    diagnostics: dict = {}
    started = time.monotonic()
    rows = asyncio.run(
        build_leaderboard(
            store,
            FakeIndex(),
            diagnostics=diagnostics,
            board_min_mentions=1,
            allow_remote=False,
        )
    )

    assert time.monotonic() - started < 0.5
    peak = next(row for row in rows if row["board"] == "peak")
    assert peak["liveMcap"] == 250_000
    assert peak["securityVerified"] is True
    assert diagnostics["candidateScanned"] == 1


def test_leaderboard_kline_prefilter_skips_candidates_that_cannot_rank(
    tmp_path: Path,
) -> None:
    """严格模式下，确定超龄或安全未确认的币不应先占 K 线请求。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    active = "0x" + "61" * 20
    stale = "0x" + "62" * 20
    unknown = "0x" + "63" * 20
    for suffix, address in (("a", active), ("b", stale), ("c", unknown)):
        store.save(
            {
                "id": "prefilter-" + suffix,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_" + suffix,
                "createTime": now - 3600,
                "receivedAt": (now - 3600) * 1000,
                "addresses": [address],
                "cas": [{"address": address}],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "base",
                        "symbol": "T" + suffix,
                        "marketCap": 10_000,
                        "quoteAt": now - 3599,
                        "launchAt": now - 3600,
                    }
                ],
            }
        )

    kline_calls: list[str] = []

    class FakeIndex:
        async def quick_stats(
            self, address: str, chain: str, **kwargs: object
        ) -> dict:
            launch = (
                now - 25 * 3600 if address == stale else now - 3600
            )
            return {
                "mcap": 200_000,
                "price": 0.2,
                "liquidity": 20_000,
                "symbol": "T",
                "launchAt": launch,
            }

        def cached_quick(self, address: str, chain: str) -> dict:
            return {
                "mcap": 200_000,
                "price": 0.2,
                "liquidity": 20_000,
                "symbol": "T",
                "launchAt": (
                    now - 25 * 3600 if address == stale else now - 3600
                ),
            }

        def cached_security_verdict(self, address: str, chain: str) -> dict:
            if address == unknown:
                return {"honeypot": "", "status": "unknown"}
            return {"honeypot": "no", "status": "safe", "sellTax": 0}

        async def kline_mcap_peak(self, address: str, *args: object, **kwargs: object) -> dict:
            kline_calls.append(address)
            return {"mcap": 300_000, "at": now - 60}

    asyncio.run(
        build_leaderboard(
            store,
            FakeIndex(),
            settings={"board_allow_unverified": False},
            board_min_mentions=1,
        )
    )

    assert kline_calls == [active]


def test_kline_peak_uses_incremental_checkpoint(tmp_path: Path) -> None:
    """已有峰值水位后只回查重叠区间，并把新峰值继续持久化。"""

    from grouppulse.server import _scan_kline_peak_incremental

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "64" * 20
    first_at = now - 7200
    checked_until = now - 300
    store.record_board_kline_checkpoint(
        address,
        chain="base",
        first_at=first_at,
        peak_mcap=900_000,
        peak_at=first_at + 600,
        checked_until=checked_until,
    )
    calls: list[tuple[str, int, int | None]] = []

    class FakeIndex:
        async def kline_mcap_peak(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            calls.append((value, since, until))
            return {"mcap": 1_100_000, "at": now - 30}

    result = asyncio.run(
        _scan_kline_peak_incremental(
            FakeIndex(),
            store,
            address=address,
            chain="base",
            first_at=first_at,
            until=now,
        )
    )

    assert calls == [(address, checked_until - 90, now)]
    assert result["mcap"] == 1_100_000
    saved = store.board_kline_checkpoint(address, chain="base")
    assert saved["peakMcap"] == 1_100_000
    assert saved["checkedUntil"] == now


def test_leaderboard_falls_back_to_gmgn_when_dex_batch_misses(
    tmp_path: Path,
) -> None:
    """Dex 批量未覆盖的币必须明确补一次 GMGN。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ab" * 20
    store.save(
        {
            "id": "dex-miss",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 3600,
            "receivedAt": (now - 3600) * 1000,
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "FALLBACK",
                    "marketCap": 100_000,
                    "quoteAt": now - 3590,
                    "honeypot": "no",
                }
            ],
        }
    )

    class FakeIndex:
        force_calls: list[bool] = []

        async def prime_quick(self, *args, **kwargs) -> dict:
            return {}

        async def quick_stats(
            self,
            address: str,
            chain: str,
            *,
            fresh: bool = False,
            force: bool = False,
        ) -> dict:
            self.force_calls.append(force)
            return {
                "price": 0.2,
                "mcap": 120_000,
                "liquidity": 20_000,
                "symbol": "FALLBACK",
                "name": "Fallback",
                "source": "gmgn",
                "launchAt": now - 3600,
            }

        async def kline_mcap_peak(self, *args, **kwargs) -> dict:
            return {"mcap": 200_000, "at": now - 60}

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    rows = asyncio.run(build_leaderboard(store, index, board_min_mentions=1))
    peak = next(row for row in rows if row["board"] == "peak")
    assert peak["liveMcap"] == 120_000
    assert peak["liveSource"] == "gmgn"
    assert index.force_calls == [True]


def test_leaderboard_keeps_complete_cache_when_refresh_hits_limit(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """限频中的残缺构建不能覆盖上一份完整榜单。"""
    from grouppulse import server as server_mod

    calls = {"n": 0}
    token_index = client.app.state.tokens

    async def build(*args: object, **kwargs: object) -> list[dict[str, object]]:
        calls["n"] += 1
        if calls["n"] == 1:
            token_index._gmgn_cooldown = 0
            return [{"board": "peak", "address": "0x" + "11" * 20, "symbol": "GOOD"}]
        token_index._gmgn_cooldown = time.time() + 300
        return [{"board": "peak", "address": "0x" + "22" * 20, "symbol": "PARTIAL"}]

    monkeypatch.setattr(server_mod, "build_leaderboard", build)
    first = client.get("/api/leaderboard", params={"refresh": 1}).json()
    second = client.get("/api/leaderboard", params={"refresh": 1}).json()

    assert first["complete"] is True
    assert first["stale"] is False
    assert first["rows"][0]["symbol"] == "GOOD"
    assert second["complete"] is True
    assert second["stale"] is True
    assert second["limited"] >= 299
    assert second["rows"][0]["symbol"] == "GOOD"


def test_leaderboard_refresh_replaces_cache_when_result_is_partial(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """没有限频时，新得到的部分结果也要替换旧榜单，不能永久停在旧时间。"""
    from grouppulse import server as server_mod

    calls = {"n": 0}
    token_index = client.app.state.tokens

    async def build(*args: object, **kwargs: object) -> list[dict[str, object]]:
        calls["n"] += 1
        diagnostics = kwargs.get("diagnostics")
        token_index._gmgn_cooldown = 0
        if calls["n"] == 1:
            if isinstance(diagnostics, dict):
                diagnostics["complete"] = True
            return [{"board": "peak", "address": "0x" + "11" * 20, "symbol": "OLD"}]
        if isinstance(diagnostics, dict):
            diagnostics.update(
                {
                    "complete": False,
                    "issues": ["base_missing"],
                    "baseMissing": 1,
                }
            )
        return [{"board": "peak", "address": "0x" + "22" * 20, "symbol": "NEW"}]

    monkeypatch.setattr(server_mod, "build_leaderboard", build)
    first = client.get("/api/leaderboard", params={"refresh": 1}).json()
    second = client.get("/api/leaderboard", params={"refresh": 1}).json()

    assert first["rows"][0]["symbol"] == "OLD"
    assert first["complete"] is True
    assert second["rows"][0]["symbol"] == "NEW"
    assert second["complete"] is False
    assert second["stale"] is True
    assert second["limited"] == 0


def test_leaderboard_refresh_timeout_keeps_complete_cache(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """上游卡住时请求必须有上限，并保留上一份完整榜单。"""
    from grouppulse import server as server_mod

    calls = {"n": 0}
    token_index = client.app.state.tokens

    async def build(*args: object, **kwargs: object) -> list[dict[str, object]]:
        calls["n"] += 1
        diagnostics = kwargs.get("diagnostics")
        token_index._gmgn_cooldown = 0
        if calls["n"] == 1:
            if isinstance(diagnostics, dict):
                diagnostics["complete"] = True
            return [{"board": "peak", "address": "0x" + "11" * 20, "symbol": "GOOD"}]
        await asyncio.sleep(1)
        return []

    monkeypatch.setattr(server_mod, "build_leaderboard", build)
    monkeypatch.setattr(server_mod, "_BOARD_REFRESH_TIMEOUT", 0.01)

    first = client.get("/api/leaderboard", params={"refresh": 1}).json()
    second = client.get("/api/leaderboard", params={"refresh": 1}).json()

    assert first["complete"] is True
    assert second["stale"] is True
    assert second["complete"] is True
    assert second["rows"][0]["symbol"] == "GOOD"
    assert second["diagnostics"]["refreshTimeout"] is True
    assert second["diagnostics"]["refreshIncomplete"] is True
    assert "timeout" in second["diagnostics"]["issues"]


def test_full_scan_waits_when_gmgn_batch_budget_is_hit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """初始全量扫描达到 GMGN 批预算后要等待并继续，不把剩余批次判缺失。"""

    from grouppulse import server as server_mod

    monkeypatch.setattr(server_mod, "_BOARD_SCAN_BATCH_SIZE", 2)
    monkeypatch.setattr(server_mod, "_BOARD_GMGN_BUDGET", 3)
    monkeypatch.setattr(server_mod, "_BOARD_GMGN_RESUME_WAIT", 0.01)
    sleeps: list[float] = []

    async def fast_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(server_mod.asyncio, "sleep", fast_sleep)
    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    for index in range(8):
        address = "0x" + f"{index + 1:02x}" * 20
        store.save(
            {
                "id": f"wait-scan-{index}",
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "createTime": now - 60 + index,
                "receivedAt": (now - 60 + index) * 1000,
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": f"W{index}",
                    }
                ],
            }
        )

    class FakeIndex:
        def cooling(self) -> int:
            return 0

        async def prime_quick(self, items: list[tuple[str, str]], **kwargs: object) -> dict:
            return {}

        async def quick_stats(self, address: str, chain: str, **kwargs: object) -> dict:
            return {
                "mcap": 100_000,
                "price": 0.001,
                "liquidity": 20_000,
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    async def pending_base(*args: object, **kwargs: object) -> dict:
        return {"status": "pending", "retryError": "offline"}

    monkeypatch.setattr(server_mod, "resolve_contract_base", pending_base)
    diagnostics: dict = {}
    asyncio.run(
        server_mod.build_leaderboard(
            store,
            FakeIndex(),
            diagnostics=diagnostics,
        )
    )

    assert diagnostics["candidateScanned"] == 8
    assert diagnostics["marketMissing"] == 0
    assert len(sleeps) == 3
    assert all(value >= 0.01 for value in sleeps)


def test_leaderboard_background_refresh_returns_snapshot_then_rows(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """页面先拿快照，后台完成后自动接上结果，不堵浏览器请求。"""
    from grouppulse import server as server_mod

    async def build(*args: object, **kwargs: object) -> list[dict[str, object]]:
        diagnostics = kwargs.get("diagnostics")
        await asyncio.sleep(0.05)
        if isinstance(diagnostics, dict):
            diagnostics["complete"] = True
        return [{"board": "peak", "address": "0x" + "33" * 20, "symbol": "LATE"}]

    monkeypatch.setattr(server_mod, "build_leaderboard", build)

    started = client.get("/api/leaderboard", params={"refresh": 1, "background": 1}).json()
    assert started["refreshing"] is True
    assert started["rows"] == []
    assert started["refreshStartedAt"] > 0

    payload = started
    for _ in range(20):
        time.sleep(0.01)
        payload = client.get("/api/leaderboard", params={"background": 1}).json()
        if not payload["refreshing"]:
            break

    assert payload["refreshing"] is False
    assert payload["refreshError"] == ""
    assert payload["complete"] is True
    assert payload["rows"][0]["symbol"] == "LATE"


def test_background_repair_applies_using_local_cache_only(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """补全后的最终应用不得再次远程扫描。"""

    from grouppulse import server as server_mod

    remote_flags: list[bool] = []

    async def build(*args: object, **kwargs: object) -> list[dict[str, object]]:
        remote = bool(kwargs.get("allow_remote", True))
        remote_flags.append(remote)
        diagnostics = kwargs.get("diagnostics")
        repair_plan = kwargs.get("repair_plan")
        if isinstance(diagnostics, dict):
            diagnostics["complete"] = True
        if remote and isinstance(repair_plan, dict):
            repair_plan["market"] = [
                {"address": "0x" + "55" * 20, "chain": "base"}
            ]
        return [{"board": "peak", "address": "0x" + "55" * 20, "symbol": "LOCAL"}]

    async def repair(*args: object, **kwargs: object) -> None:
        progress = kwargs.get("progress")
        if isinstance(progress, dict):
            progress.update({"complete": True, "phase": "done"})

    monkeypatch.setattr(server_mod, "build_leaderboard", build)
    monkeypatch.setattr(server_mod, "repair_leaderboard_data", repair)

    client.get("/api/leaderboard", params={"refresh": 1, "background": 1})
    payload = {}
    for _ in range(30):
        time.sleep(0.01)
        payload = client.get("/api/leaderboard", params={"background": 1}).json()
        if not payload["refreshing"]:
            break

    assert payload["refreshing"] is False
    assert remote_flags == [True, False]
    assert payload["rows"][0]["symbol"] == "LOCAL"


def test_repair_leaderboard_data_waits_for_cooldown_and_fills_all_categories(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """冷却后继续，行情、安全、首发基准和峰值 K 线都补齐。"""
    from grouppulse import server as server_mod

    class FakeIndex:
        def __init__(self) -> None:
            self.cooldowns = [1, 0]
            self.calls: list[str] = []

        def cooling(self) -> int:
            return self.cooldowns.pop(0) if self.cooldowns else 0

        async def quick_stats(
            self,
            address: str,
            chain: str,
            *,
            fresh: bool = False,
            force: bool = False,
        ) -> dict[str, object]:
            self.calls.append("market")
            assert fresh is True and force is True
            return {"mcap": 200_000}

        async def security_verdict(
            self,
            address: str,
            chain: str,
            *,
            refresh_unknown: bool = False,
        ) -> dict[str, str]:
            self.calls.append("security")
            assert refresh_unknown is True
            return {"honeypot": "no"}

        async def kline_mcap_peak(
            self,
            address: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict[str, object]:
            self.calls.append("kline")
            assert since == 1
            return {"mcap": 250_000, "at": 20}

    async def resolve_base(*args: object, **kwargs: object) -> dict[str, object]:
        assert kwargs["force_retry"] is True
        assert kwargs["allow_gmgn"] is True
        return {"baseMcap": 100_000, "baseAt": 1, "source": "verified"}

    sleeps: list[float] = []

    async def fast_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(server_mod, "resolve_contract_base", resolve_base)
    monkeypatch.setattr(server_mod.asyncio, "sleep", fast_sleep)
    index = FakeIndex()
    progress: dict = {}
    plan = {
        "market": [{"address": "0x" + "11" * 20, "chain": "bsc"}],
        "security": [{"address": "0x" + "22" * 20, "chain": "bsc"}],
        "base": [
            {
                "snapshot": {
                    "address": "0x" + "33" * 20,
                    "chain": "bsc",
                    "firstAt": 1,
                    "baseAt": 0,
                    "baseMcap": 0,
                },
                "token": {
                    "address": "0x" + "33" * 20,
                    "chain": "bsc",
                },
            }
        ],
        "kline": [
            {
                "snapshot": {
                    "address": "0x" + "44" * 20,
                    "chain": "bsc",
                    "firstAt": 1,
                    "windowSeconds": 43200,
                }
            }
        ],
    }
    asyncio.run(
        server_mod.repair_leaderboard_data(
            index,
            object(),
            plan,
            progress=progress,
        )
    )
    assert set(index.calls) == {"market", "security", "kline"}
    assert 2 in sleeps
    assert progress["complete"] is True
    assert progress["remaining"] == {
        "market": 0,
        "security": 0,
        "base": 0,
        "kline": 0,
    }


def test_repair_retries_transient_cooldown_in_same_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """限频类失败应在同一次刷新任务里退避重试，不能直接放弃目标。"""

    from grouppulse import server as server_mod

    class FakeIndex:
        def __init__(self) -> None:
            self.calls = 0
            self.cool_once = False
            self.cooling_reads = 0

        def cooling(self) -> int:
            self.cooling_reads += 1
            if self.cool_once:
                self.cool_once = False
                return 60
            return 0

        async def quick_stats(
            self, address: str, chain: str, *, fresh: bool = False, force: bool = False
        ) -> dict[str, object]:
            self.calls += 1
            if self.calls == 1:
                self.cool_once = True
                return {}
            return {"mcap": 200_000, "price": 0.002}

    monkeypatch.setattr(server_mod, "_BOARD_REPAIR_PAUSE_SECONDS", 0)
    index = FakeIndex()
    progress: dict = {}
    asyncio.run(
        server_mod.repair_leaderboard_data(
            index,
            None,
            {
                "market": [{"address": "0x" + "12" * 20, "chain": "bsc"}],
                "security": [],
                "base": [],
            },
            progress=progress,
        )
    )

    assert index.calls == 2
    assert progress["completed"]["market"] == 1
    assert progress["abandoned"]["market"] == 0
    assert progress["remaining"]["market"] == 0
    assert progress["failedAttempts"]["market"] == 0


def test_repair_leaderboard_data_abandons_target_after_one_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """同一补全任务只发起一次查询，失败后立即放弃。"""

    from grouppulse import server as server_mod

    calls = {"n": 0}

    class FakeIndex:
        def cooling(self) -> int:
            return 0

        async def quick_stats(
            self,
            address: str,
            chain: str,
            *,
            fresh: bool = False,
            force: bool = False,
        ) -> dict[str, object]:
            calls["n"] += 1
            return {}

    async def fast_sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr(server_mod.asyncio, "sleep", fast_sleep)
    progress: dict = {}
    asyncio.run(
        server_mod.repair_leaderboard_data(
            FakeIndex(),
            object(),
            {"market": [{"address": "0x" + "48" * 20, "chain": "bsc"}]},
            progress=progress,
        )
    )
    assert calls["n"] == 1
    assert progress["complete"] is True
    assert progress["remaining"]["market"] == 0
    assert progress["abandoned"]["market"] == 1
    assert progress["abandonedReasons"]["market_unavailable"] == 1
    assert progress["failureExamples"][0]["attempts"] == 1


def test_repair_base_uses_first_known_mcap_after_one_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """首发基准查询一次无果时，用本机第一条有效市值兜底并算完成。"""

    from grouppulse import server as server_mod

    calls = {"resolve": 0, "observe": 0}

    class FakeIndex:
        def cooling(self) -> int:
            return 0

    class FakeStore:
        def contract_snapshot(self, address: str, *, chain: str = "") -> dict:
            return {
                "baseMcap": 88_000,
                "baseAt": 1_020,
                "baseQuoteAt": 1_020,
            }

        def observe_contract_base(self, *args: object, **kwargs: object) -> dict:
            calls["observe"] += 1
            return {}

    async def resolve(*args: object, **kwargs: object) -> dict:
        calls["resolve"] += 1
        return {}

    async def fast_sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr(server_mod, "resolve_contract_base", resolve)
    monkeypatch.setattr(server_mod.asyncio, "sleep", fast_sleep)
    progress: dict = {}
    asyncio.run(
        server_mod.repair_leaderboard_data(
            FakeIndex(),
            FakeStore(),
            {
                "base": [
                    {
                        "snapshot": {
                            "address": "0x" + "49" * 20,
                            "chain": "bsc",
                            "firstAt": 1_000,
                            "baseAt": 0,
                            "baseMcap": 0,
                        },
                        "token": {
                            "address": "0x" + "49" * 20,
                            "chain": "bsc",
                        },
                    }
                ]
            },
            progress=progress,
        )
    )
    assert calls == {"resolve": 1, "observe": 1}
    assert progress["completed"]["base"] == 1
    assert progress["abandoned"]["base"] == 0
    assert progress["remaining"]["base"] == 0


def test_repair_does_not_count_explicit_unknown_security_as_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """checkedAt 不等于有结论；EVM 返回 unknown 时必须记为放弃补全。"""

    from grouppulse import server as server_mod

    calls = {"n": 0}

    class FakeIndex:
        def cooling(self) -> int:
            return 0

        async def security_verdict(
            self,
            address: str,
            chain: str,
            *,
            refresh_unknown: bool = False,
        ) -> dict[str, object]:
            calls["n"] += 1
            return {
                "honeypot": "",
                "status": "unknown",
                "checkedAt": int(time.time()),
            }

    progress: dict = {}
    asyncio.run(
        server_mod.repair_leaderboard_data(
            FakeIndex(),
            object(),
            {"security": [{"address": "0x" + "4a" * 20, "chain": "bsc"}]},
            progress=progress,
        )
    )
    assert calls["n"] == 1
    assert progress["completed"]["security"] == 0
    assert progress["abandoned"]["security"] == 1
    assert progress["abandonedReasons"]["security_unknown"] == 1
    assert progress["remaining"]["security"] == 0


def test_repair_leaderboard_data_cancels_active_query_for_message_card() -> None:
    """卡片出现时取消正在跑的榜单查询，并把目标放回队首。"""

    from grouppulse import server as server_mod

    async def run() -> None:
        started = asyncio.Event()
        cancelled = asyncio.Event()
        resumed = {"value": False}
        calls = {"n": 0}
        progress: dict = {}

        class FakeIndex:
            def cooling(self) -> int:
                return 0

            async def quick_stats(
                self,
                address: str,
                chain: str,
                *,
                fresh: bool = False,
                force: bool = False,
            ) -> dict[str, object]:
                calls["n"] += 1
                if calls["n"] == 1:
                    started.set()
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                        raise
                return {"mcap": 200_000}

        task = asyncio.create_task(
            server_mod.repair_leaderboard_data(
                FakeIndex(),
                object(),
                {"market": [{"address": "0x" + "13" * 20, "chain": "bsc"}]},
                progress=progress,
                pause_when=lambda: resumed["value"],
            )
        )
        await started.wait()
        resumed["value"] = True
        await asyncio.wait_for(cancelled.wait(), timeout=1)
        resumed["value"] = False
        await asyncio.wait_for(task, timeout=3)
        assert calls["n"] == 2
        assert progress["complete"] is True

    asyncio.run(run())


def test_leaderboard_skips_security_when_market_query_failed(tmp_path: Path) -> None:
    """现价都没拿到的候选不该再消耗一次安全查询权重。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "ab" * 20
    store.save(
        {
            "id": "no-market",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 60,
            "receivedAt": (now - 60) * 1000,
            "text": "看这个",
            "addresses": [address],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "NOMARKET",
                    "marketCap": 100_000,
                    "priceUsd": "0.001",
                    "honeypot": "",
                }
            ],
        }
    )

    index = StubIndex({})
    diagnostics: dict = {}
    repair_plan: dict = {}
    assert (
        asyncio.run(
            build_leaderboard(
                store,
                index,
                diagnostics=diagnostics,
                repair_plan=repair_plan,
                board_min_mentions=1,
            )
        )
        == []
    )
    assert index.security_calls == 0
    assert diagnostics["complete"] is False
    assert diagnostics["marketMissing"] == 1
    assert "market_incomplete" in diagnostics["issues"]
    assert repair_plan["market"] == [{"address": address, "chain": "bsc"}]


def test_peak_board_requires_forty_thousand_peak_mcap(tmp_path: Path) -> None:
    """发现后最高市值不足 40K 不进峰值榜，40K 边界可以进入。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    peaks = {"SMALL": 20_000, "FORTY": 40_000}
    addresses = {symbol: "0x" + f"{index + 220:02x}" * 20 for index, symbol in enumerate(peaks)}
    for symbol, address in addresses.items():
        store.save(
            {
                "id": symbol,
                "conversationId": "g1@chatroom",
                "senderUsername": "wxid_a",
                "createTime": now - 60,
                "receivedAt": (now - 60) * 1000,
                "text": "看这个",
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": symbol,
                        "marketCap": 10_000,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                    }
                ],
            }
        )
    peak_by_address = dict(zip(addresses.values(), peaks.values(), strict=True))

    class FakeIndex(StubIndex):
        def __init__(self) -> None:
            super().__init__(
                stats=lambda address, _chain: {
                    "price": 0.001,
                    "mcap": peak_by_address[address],
                    "liquidity": 10000,
                    "symbol": "",
                    "name": "",
                    "launchAt": now - 3600,
                }
            )

    rows = asyncio.run(build_leaderboard(store, FakeIndex(), board_min_mentions=1))
    peak = [row["symbol"] for row in rows if row["board"] == "peak"]
    assert peak == ["FORTY"]


def test_peak_board_merges_post_call_kline_high(tmp_path: Path) -> None:
    """刷新榜单时用首次喊单后的 K 线最高市值修正四个榜的峰值列。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "d7" * 20
    for index in range(10):
        store.save(
            {
                "id": f"kline-peak-{index}",
                "conversationId": f"g{index % 2}@chatroom",
                "senderUsername": f"wxid_{index % 2}",
                "createTime": now - 3600 + index,
                "receivedAt": (now - 3600 + index) * 1000,
                "text": "看这个",
                "addresses": [address],
                "tokenCards": [
                    {
                        "address": address,
                        "chain": "bsc",
                        "symbol": "KLINE",
                        "marketCap": 20_000,
                        "priceUsd": "0.001",
                        "honeypot": "no",
                    }
                ],
            }
        )

    class FakeIndex:
        def __init__(self) -> None:
            self.kline_calls = 0

        async def quick_stats(self, address: str, chain: str, *, fresh: bool = False) -> dict:
            return {
                "price": 0.001,
                "mcap": 52_290,
                "liquidity": 10_000,
                "symbol": "",
                "name": "",
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

        async def kline_mcap_peak(
            self,
            address: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            assert since >= now - 3600
            self.kline_calls += 1
            return {"mcap": 60_730, "at": now - 600}

    index = FakeIndex()
    rows = asyncio.run(build_leaderboard(store, index))
    by_board = {row["board"]: row for row in rows}
    assert set(by_board) == {"peak", "live", "discuss", "mcap"}
    assert {row["peakMcap"] for row in by_board.values()} == {60_730}
    assert by_board["peak"]["peakX"] == 3.04
    assert index.kline_calls == 1


def test_leaderboard_excludes_unsupported_chain_and_does_not_plan_repair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """明确不支持的链直接不上榜，也不进入行情/首发基准补全计划。"""

    from grouppulse import server as server_mod

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    address = "0x" + "e1" * 32
    calls = {"resolve": 0}
    store.save(
        {
            "id": "unsupported-chain",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": now - 3600,
            "receivedAt": (now - 3600) * 1000,
            "addresses": [address],
            "cas": [{"address": address, "chain": "sui"}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "sui",
                    "symbol": "SUIUNSUP",
                    "marketCap": 300_000,
                    "priceUsd": "0.01",
                    "honeypot": "",
                }
            ],
        }
    )

    async def resolve(*args: object, **kwargs: object) -> dict:
        calls["resolve"] += 1
        return {
            "firstAt": now - 3600,
            "baseMcap": 0,
            "baseAt": 0,
            "source": "",
            "status": "unsupported",
            "retryAt": 0,
            "retryError": "dquery:no_candle；gmgn:unsupported_chain",
        }

    monkeypatch.setattr(server_mod, "resolve_contract_base", resolve)
    diagnostics: dict = {}
    repair_plan: dict = {}
    rows = asyncio.run(
        server_mod.build_leaderboard(
            store,
            object(),
            diagnostics=diagnostics,
            repair_plan=repair_plan,
            board_min_mentions=1,
        )
    )
    assert rows == []
    assert diagnostics["unsupportedChains"] == 1
    assert diagnostics["baseMissing"] == 0
    assert repair_plan["base"] == []
    assert "sui" in store.unsupported_chains(now=now)

    rows = asyncio.run(
        server_mod.build_leaderboard(
            store,
            object(),
            diagnostics={},
            repair_plan={},
        )
    )
    assert rows == []
    assert calls["resolve"] == 1


def test_leaderboard_leaves_late_enrichment_base_unknown(
    tmp_path: Path,
) -> None:
    """旧卡片后来补到的实时值不能当首发，也不会再用 K 线猜首发。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    first_at = now - 2 * 3600
    address = "bp4kiGw22njEXkpvoBjhUejXuhGMiPrfLjPSWfmpump"
    store.save(
        {
            "id": "late-enrichment",
            "conversationId": "g1@chatroom",
            "senderUsername": "wxid_a",
            "createTime": first_at,
            "receivedAt": first_at * 1000,
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "sol",
                    "symbol": "Nyx",
                    "marketCap": 1_941.65,
                    "quoteAt": now,
                    "honeypot": "",
                }
            ],
        }
    )

    class FakeIndex:
        async def kline_mcap_first(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            raise AssertionError("排行榜不能用后续 K 线补首发价")

        async def kline_mcap_peak(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            return {"mcap": 300_000, "at": first_at + 1800}

        async def quick_stats(self, address: str, chain: str, *, fresh: bool = False) -> dict:
            return {
                "price": 0.0000020015667,
                "mcap": 1_941.65,
                "liquidity": 1_000,
                "symbol": "Nyx",
                "name": "Nyx",
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "", "sellTax": 0}

    rows = asyncio.run(build_leaderboard(store, FakeIndex(), board_min_mentions=1))
    row = next(row for row in rows if row["symbol"] == "Nyx")
    assert row["baseMcap"] == 0
    assert row["baseStatus"]
    assert row["peakX"] == 0
    assert row["liveX"] == 0


def test_leaderboard_ignores_ath_before_first_call_for_peak(tmp_path: Path) -> None:
    """峰值只算首次喊单后的最高市值，首次喊单前的 ATH 不能混进来。"""

    from grouppulse.server import build_leaderboard

    store = CardStore(tmp_path / "feed.db")
    now = int(time.time())
    ca = "0x" + "cd" * 20
    caps = (100_000, 400_000) + (300_000,) * 8
    for index, mcap in enumerate(caps):
        store.save(
            {
                "id": f"card-{index}",
                "conversationId": f"g{index % 2}@chatroom",
                "senderUsername": f"wxid_{index % 2}",
                "senderName": "老王",
                "createTime": now - 60 + index,
                "receivedAt": (now - 60 + index) * 1000,
                "text": "看这个",
                "addresses": [ca],
                "cas": [{"address": ca}],
                "tokenCards": [
                    {
                        "address": ca,
                        "chain": "bsc",
                        "symbol": "AAA",
                        "marketCap": mcap,
                        "priceUsd": "0.001",
                    }
                ],
            }
        )

    class FakeIndex:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str]] = []

        async def quick_stats(self, address: str, chain: str, *, fresh: bool = False) -> dict:
            self.calls.append((address, chain, fresh))
            return {
                "price": 0.002,
                "ath": 0.005,
                "mcap": 200_000,
                "symbol": "AAA",
                "name": "AAA",
                "launchAt": now - 3600,
            }

        async def security_verdict(self, address: str, chain: str) -> dict:
            return {"honeypot": "no", "sellTax": 0}

    index = FakeIndex()
    rows = asyncio.run(build_leaderboard(store, index))
    by_board = {row["board"]: row for row in rows if row["board"] in {"peak", "live", "discuss"}}
    assert set(by_board) == {"peak", "live", "discuss"}
    assert {row["peakX"] for row in by_board.values()} == {4.0}
    assert {row["peakSource"] for row in by_board.values()} == {"recorded"}
    assert by_board["peak"]["liveX"] == 2.0
    assert by_board["peak"]["firstAt"] == now - 60
    assert index.calls == [(ca, "bsc", False)]
