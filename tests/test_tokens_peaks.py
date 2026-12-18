"""代币解析、行情限流、首发基准和峰值计算。"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from grouppulse.hub import Hub
from grouppulse.peaks import annotate_token_peaks, needs_peak_refresh, resolve_contract_base
from grouppulse.store import CardStore
from grouppulse.tokens import (
    _from_gmgn,
    _from_pair,
    _from_search,
    _search_covers_card,
    candidate_chains,
    chain_from_search,
    extract_cas,
    format_mcap,
    format_tax,
    gmgn_api_chain,
    gmgn_token_url,
    kline_supported,
    parse_search,
)
from grouppulse.translation import (
    TranslationError,
    is_translation_candidate,
    protect_translation_text,
    restore_translation_text,
)
from grouppulse.upstream import _richer


def test_translation_candidate_protects_contract_and_ticker() -> None:
    address = "0x" + "ab" * 20
    url = f"https://example.com/token/{address}"
    text = (
        "The developers burned liquidity and renounced ownership. "
        f"They published {url} and asked the community to watch $PEPE. "
        "The team says the next update will explain the remaining roadmap."
    )
    assert is_translation_candidate(text)
    assert is_translation_candidate(
        "I re-entered my SOXL short at 52.7, betting on a weak CPI print tomorrow"
    )
    assert not is_translation_candidate("看看这个 " + address + " $PEPE")
    assert not is_translation_candidate("这句话不需要翻译")
    protected = protect_translation_text(text)
    assert address in protected.text
    assert all(url not in item for item in protected.request_texts)
    assert all(address not in item for item in protected.request_texts)
    assert all("$PEPE" not in item for item in protected.request_texts)
    restored = restore_translation_text(
        ["翻译后的自然语言。" for _ in protected.request_texts],
        protected,
    )
    assert address in restored
    assert url in restored
    assert f" {url} " in restored
    assert "$PEPE" in restored
    with pytest.raises(TranslationError):
        restore_translation_text([], protected)


def test_call_index_keeps_base58_case(tmp_path: Path) -> None:
    """EVM 地址大小写等价；Solana 那种 base58 是大小写敏感的，不能统一小写 ——
    否则两个不同地址会被当成同一个，「首发」和倍数就串味了。"""
    from grouppulse.calls import CallIndex

    index = CallIndex(tmp_path / "calls.json")
    sol = "AbCdEfGhJkMnPqRsTuVwXyZ123456789abcdefghj"
    index.touch(sol, "card-A")
    index.touch(sol.lower(), "card-B")
    assert index.touch(sol, "card-C")["card"] == "card-A"  # 还是原来那条
    assert index.touch(sol.lower(), "card-D")["card"] == "card-B"

    index.touch("0xAbCdEf", "card-E")
    assert index.touch("0xabcdef", "card-F")["card"] == "card-E"  # EVM 不分大小写


def test_kline_source_opens_circuit_after_repeated_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """K 线源连续失败后短期跳过补峰，避免整榜逐条白等超时。"""
    import httpx

    from grouppulse import tokens as tokens_mod

    monkeypatch.delenv("WECHAT_FEED_DISABLE_TOKEN", raising=False)
    monkeypatch.setattr(tokens_mod, "_KLINE_CONNECT_RETRY_DELAY", 0)
    monkeypatch.setattr(tokens_mod, "_KLINE_FAIL_THRESHOLD", 3)
    monkeypatch.setattr(tokens_mod, "_KLINE_QUIET_SECONDS", 60)

    class FailingClient:
        def __init__(self) -> None:
            self.calls = 0

        async def get(self, *_args, **_kwargs):
            self.calls += 1
            raise httpx.PoolTimeout("pool exhausted")

    fake_client = FailingClient()
    monkeypatch.setattr(tokens_mod, "market_http_client", lambda: fake_client)
    index = tokens_mod.TokenIndex()
    since = 1_800_000_000

    async def run() -> None:
        for number in range(1, 5):
            await index.kline_mcap_peak(
                f"0x{number:040x}",
                "bsc",
                since=since,
                until=since + 60,
            )

    asyncio.run(run())
    assert fake_client.calls == 3
    assert index._kline_quiet_until > time.time()


def test_manual_token_insert_does_not_replace_earlier_group_first_mention(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    address = "0x" + "cd" * 20
    old_at = int(time.time()) - 3600
    client.app.state.persist.save(
        {
            "id": "old-group-card",
            "conversationId": "12345678@chatroom",
            "conversationName": "信号群",
            "createTime": old_at,
            "receivedAt": old_at,
            "senderUsername": "wxid_old",
            "senderName": "老群友",
            "text": "群里先看到",
            "addresses": [address],
            "cas": [],
            "tokenCards": [],
        }
    )

    async def fake_resolve(item, on_partial=None, *, force=False):
        return {
            "address": item["address"],
            "chain": "bsc",
            "symbol": "LATE",
            "name": "Late token",
            "marketCap": 88_000,
            "priceUsd": "0.000088",
            "source": "gmgn",
        }

    monkeypatch.setattr(client.app.state.tokens, "resolve_one", fake_resolve)
    response = client.post("/api/token/insert", params={"address": address})
    assert response.status_code == 200
    messages = client.get("/api/messages", params={"limit": 10, "ca_only": True}).json()["messages"]
    inserted = next(item for item in messages if item.get("manualInsert"))
    assert inserted["mentions"]["first"]["senderName"] == "老群友"
    assert inserted["mentions"]["first"]["conversationName"] == "信号群"


def test_peak_refresh_detects_late_discovered_first_mention() -> None:
    """历史首发卡后来才入库时，即使峰值刚查过也要重新计算基准。"""
    now = int(time.time())
    card = {
        "mentions": {"first": {"at": now - 4 * 3600}},
        "tokenCards": [
            {
                "address": "0x" + "38" * 20,
                "chain": "bsc",
                "marketCap": 256_163,
                "call": {"at": now, "checkedAt": now},
                "peak": {"mcap": 256_163, "checkedAt": now},
            }
        ],
    }
    assert needs_peak_refresh(card, now=now)


def test_fresh_peak_is_raised_when_live_market_cap_sets_a_new_high() -> None:
    """5 分钟缓存期内继续上涨时，峰值也不能低于当前市值。"""
    now = int(time.time())
    token = {
        "address": "0x" + "37" * 20,
        "chain": "bsc",
        "marketCap": 101_410,
        "call": {
            "at": now - 240,
            "baseMcap": 49_470,
            "multiple": 2.05,
            "checkedAt": now,
        },
        "peak": {
            "mcap": 75_770,
            "baseMcap": 49_470,
            "multiple": 1.53,
            "checkedAt": now,
        },
    }
    card = {"tokenCards": [token]}
    assert needs_peak_refresh(card, now=now)

    class NoLookups:
        async def kline_mcap_peak(self, *args, **kwargs):
            raise AssertionError("新鲜峰值只需与当前市值合并，不应再查 K 线")

    out = asyncio.run(annotate_token_peaks(NoLookups(), None, [token], now=now))[0]
    assert out["peak"]["mcap"] == 101_410
    assert out["peak"]["at"] == now
    assert out["peak"]["multiple"] == 2.05
    assert out["peak"]["source"] == "live"
    assert out["peak"]["checkedAt"] == now
    assert out["call"]["multiple"] == 2.05
    assert not needs_peak_refresh({"tokenCards": [out]}, now=now)


def test_missing_first_price_is_not_backfilled_from_later_kline() -> None:
    """首发卡片没取到价格时保持未知，不能用后来的 K 线补首发。"""
    now = int(time.time())
    first_at = now - 3600
    address = "0x" + "d6" * 20

    class FakeStore:
        def contract_snapshot(self, value: str, *, chain: str = "") -> dict:
            assert (value, chain) == (address, "robinhood")
            return {
                "firstAt": first_at,
                "baseAt": first_at + 600,
                "baseMcap": 100_000,
                "peakMcap": 300_000,
                "peakAt": first_at + 1200,
            }

        def contract_base(self, value: str, *, chain: str, first_at: int) -> dict:
            assert (value, chain, first_at) == (address, "robinhood", first_at)
            return {}

        def board_mcap_peak(self, value: str, **kwargs) -> dict:
            return {}

        def observe_contract_base(self, value: str, **kwargs) -> dict:
            raise AssertionError("没有首发卡片行情时不该写入首发基准")

        def observe_board_mcap(self, value: str, mcap: float, **kwargs) -> dict:
            return {}

    class FakeIndex:
        async def kline_mcap_first(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            raise AssertionError("首发基准不能从后续 K 线倒推")

        async def kline_mcap_peak(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            return {"mcap": 300_000, "at": first_at + 1200}

    token = {
        "address": address,
        "chain": "robinhood",
        "marketCap": 250_000,
        "kind": "token",
        "call": {"at": first_at, "first": False},
    }
    out = asyncio.run(annotate_token_peaks(FakeIndex(), FakeStore(), [token], now=now))[0]
    assert out["call"]["at"] == first_at
    assert out["call"]["baseMcap"] == 0
    assert out["call"]["baseSource"] == ""
    assert out["peak"]["mcap"] == 300_000
    assert out["peak"]["multiple"] == 0


def test_backup_kline_recovers_missing_first_base(tmp_path: Path) -> None:
    """GMGN 没返回时，dquery 的首发后一分钟线可以补基准并永久保存。"""
    now = int(time.time())
    first_at = now - 3600
    address = "0x" + "b7" * 20
    store = CardStore(tmp_path / "feed.db")

    class FakeIndex:
        async def gmgn_kline_first(self, *args, **kwargs) -> dict:
            return {}

        async def kline_mcap_first(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            assert (value, chain, since, until) == (
                address,
                "bsc",
                first_at,
                first_at + 15 * 60,
            )
            return {"mcap": 73_200, "at": first_at + 45}

    out = asyncio.run(
        resolve_contract_base(
            FakeIndex(),
            store,
            {"address": address, "chain": "bsc"},
            {"firstAt": first_at, "baseAt": 0, "baseMcap": 0},
            now=now,
        )
    )

    assert out == {
        "firstAt": first_at,
        "baseAt": first_at + 45,
        "baseMcap": 73_200,
        "source": "backup-kline",
    }
    cached = store.contract_base(address, chain="bsc", first_at=first_at)
    assert cached["baseMcap"] == 73_200
    assert cached["source"] == "backup-kline"
    assert store.contract_base_retry(address, chain="bsc", first_at=first_at) == {}


def test_missing_first_base_is_queued_with_backoff(tmp_path: Path) -> None:
    """两个历史源都失败时先排队，退避期内打开页面或榜单不再重复请求。"""
    now = int(time.time())
    first_at = now - 3600
    address = "0x" + "b8" * 20
    store = CardStore(tmp_path / "feed.db")
    calls = {"gmgn": 0, "backup": 0}

    class FakeIndex:
        async def gmgn_kline_first(self, *args, **kwargs) -> dict:
            calls["gmgn"] += 1
            return {}

        async def kline_mcap_first(self, *args, **kwargs) -> dict:
            calls["backup"] += 1
            return {}

    token = {"address": address, "chain": "bsc"}
    snapshot = {"firstAt": first_at, "baseAt": 0, "baseMcap": 0}
    first = asyncio.run(resolve_contract_base(FakeIndex(), store, token, snapshot, now=now))
    assert first["status"] == "pending"
    assert first["retryAt"] == now + 120
    assert first["retryError"] == "gmgn:no_candle；dquery:no_candle"
    assert calls == {"gmgn": 1, "backup": 1}

    second = asyncio.run(resolve_contract_base(FakeIndex(), store, token, snapshot, now=now + 30))
    assert second["status"] == "pending"
    assert second["retryAt"] == now + 120
    assert calls == {"gmgn": 1, "backup": 1}

    third = asyncio.run(resolve_contract_base(FakeIndex(), store, token, snapshot, now=now + 121))
    assert third["status"] == "pending"
    assert third["retryAt"] == now + 121 + 600
    assert calls == {"gmgn": 2, "backup": 2}


def test_first_discovery_record_recovers_correct_base_without_kline(
    tmp_path: Path,
) -> None:
    """旧卡片被实时价覆盖时，优先从首见记录恢复真实的 73.2K。"""
    from grouppulse.calls import CallIndex

    now = int(time.time())
    first_at = now - 7200
    address = "0x" + "ae" * 20
    store = CardStore(tmp_path / "feed.db")
    calls = CallIndex(tmp_path / "calls.json")
    calls.touch(address, "first-card", first_at, chain="bsc")
    calls.set_mcap(address, 73_200, chain="bsc", quote_at=first_at + 10)

    class NoKline:
        def __init__(self) -> None:
            self.calls = calls

        async def kline_mcap_first(self, *args, **kwargs) -> dict:
            raise AssertionError("已经有首见记录时不应重新查 K 线")

    out = asyncio.run(
        resolve_contract_base(
            NoKline(),
            store,
            {"address": address, "chain": "bsc"},
            {
                "firstAt": first_at,
                "baseAt": first_at,
                "baseMcap": 1_941.65,
                "baseQuoteAt": now,
            },
            now=now,
        )
    )
    assert out["baseMcap"] == 73_200
    assert out["baseAt"] == first_at
    assert out["source"] == "group"
    cached = store.contract_base(address, chain="bsc", first_at=first_at)
    assert cached["baseMcap"] == 73_200
    assert cached["quoteAt"] == first_at + 10


def test_gmgn_kline_first_rejects_pre_discovery_candles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """没有恰好落在首发秒上的 K 线时，只能向后取，不能取首发前一根。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")

    async def ready() -> bool:
        return True

    async def cli(weight: int, *args: str) -> dict:
        return {
            "list": [
                {"time": 1_000_000, "close": "0.000005"},
                {"time": 1_060_000, "close": "0.000020"},
            ]
        }

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", cli)
    out = asyncio.run(
        index.gmgn_kline_first(
            "0x" + "c4" * 20,
            "bsc",
            since=1030,
            until=1090,
            supply=1_000_000,
        )
    )
    assert out["mcap"] == 20
    assert out["at"] == 1060


def test_discovery_peak_cache_only_moves_up(tmp_path: Path) -> None:
    """发现后峰值初始化为首发值，之后实时价更高才更新，回落只改当前值。"""
    now = int(time.time())
    first_at = now - 3600
    address = "0x" + "af" * 20
    store = CardStore(tmp_path / "feed.db")
    store.save(
        {
            "id": "peak-cache",
            "conversationId": "g1@chatroom",
            "createTime": first_at,
            "receivedAt": first_at * 1000,
            "addresses": [address],
            "cas": [{"address": address}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "PEAK",
                    "marketCap": 73_200,
                    "quoteAt": first_at + 5,
                }
            ],
        }
    )

    class FakeIndex:
        async def kline_mcap_peak(self, *args, **kwargs) -> dict:
            return {}

    base_token = {
        "address": address,
        "chain": "bsc",
        "kind": "token",
        "marketCap": 1_941.65,
    }
    first = asyncio.run(annotate_token_peaks(FakeIndex(), store, [base_token], now=now))[0]
    assert first["peak"]["mcap"] == 73_200
    assert store.board_mcap_peak(address, chain="bsc")["lifetimeMcap"] == 73_200

    higher = {**first, "marketCap": 120_000}
    raised = asyncio.run(annotate_token_peaks(FakeIndex(), store, [higher], now=now + 301))[0]
    assert raised["peak"]["mcap"] == 120_000
    assert store.board_mcap_peak(address, chain="bsc")["lifetimeMcap"] == 120_000

    lower = {**raised, "marketCap": 50_000}
    fallen = asyncio.run(annotate_token_peaks(FakeIndex(), store, [lower], now=now + 602))[0]
    assert fallen["marketCap"] == 50_000
    assert fallen["peak"]["mcap"] == 120_000
    assert store.board_mcap_peak(address, chain="bsc")["lifetimeMcap"] == 120_000


def test_peak_ignores_persisted_high_before_discovery() -> None:
    """旧缓存里的发现前高点不能混进发现后最高市值。"""
    now = int(time.time())
    first_at = now - 3600
    address = "0x" + "b0" * 20
    writes: list[float] = []

    class FakeStore:
        def contract_snapshot(self, value: str, *, chain: str = "") -> dict:
            return {
                "firstAt": first_at,
                "baseAt": first_at,
                "baseMcap": 100_000,
                "baseQuoteAt": first_at + 10,
                "peakMcap": 0,
                "peakAt": 0,
            }

        def board_mcap_peak(self, value: str, **kwargs) -> dict:
            return {
                "lifetimeMcap": 9_000_000,
                "lifetimeAt": first_at - 600,
                "recentMcap": 9_000_000,
                "recentAt": first_at - 600,
            }

        def observe_board_mcap(
            self,
            value: str,
            mcap: float,
            *,
            chain: str,
            window_seconds: int,
            at: int,
        ) -> dict:
            writes.append(mcap)
            return {}

    class FakeIndex:
        async def kline_mcap_peak(self, *args, **kwargs) -> dict:
            return {}

    token = {
        "address": address,
        "chain": "bsc",
        "kind": "token",
        "marketCap": 200_000,
    }
    out = asyncio.run(annotate_token_peaks(FakeIndex(), FakeStore(), [token], now=now))[0]
    assert out["peak"]["mcap"] == 200_000
    assert out["peak"]["source"] == "live"
    assert 9_000_000 not in writes


def test_token_lookup_rejects_non_contract(client: TestClient) -> None:
    bad = client.get("/api/token?address=hello")
    assert bad.status_code == 400
    inserted = client.post("/api/token/insert", params={"address": "hello"})
    assert inserted.status_code == 400


def test_extract_cas_follows_flap_rules() -> None:
    flap = "0x98815a15f314395f3dc4a20abe845c668df77777"
    hits = extract_cas(f"看这个 {flap}")
    assert hits[0]["address"] == flap.lower()
    assert hits[0]["resolved"] is False
    url_hits = extract_cas(f"https://gmgn.ai/base/token/{flap}")
    assert url_hits[0]["chain"] == "base"
    assert url_hits[0]["resolved"] is True
    pump = extract_cas("9jXsou9R8LxH64Tv5636sJDtFG1kGPBpvennW2g5pump")
    assert pump[0]["chain"] == "sol"
    tron = extract_cas("看这个 TQn9Y2khEsLJW1ChVWFMSMeRDow5KcbLSE")
    assert tron[0]["kind"] == "tron"
    assert tron[0]["chain"] == "tron"
    sui = extract_cas("0x" + "ab" * 32)
    assert sui[0]["kind"] == "sui"
    sol = extract_cas("看这个 7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU")
    assert sol[0]["kind"] == "sol"
    assert sol[0]["chain"] == "sol"
    tron_url = extract_cas("https://tronscan.org/#/token20/TQn9Y2khEsLJW1ChVWFMSMeRDow5KcbLSE")
    assert tron_url[0]["chain"] == "tron"
    ton = extract_cas("EQ" + "A" * 46)
    assert ton[0]["kind"] == "ton"
    # 市值 / 流动性统一 K / M / B
    assert format_mcap(12_300) == "12.30K"
    assert format_mcap(4_500_000) == "4.50M"
    assert format_mcap(2_100_000_000) == "2.10B"
    pair = _from_pair(
        {
            "chainId": "bsc",
            "baseToken": {
                "address": "0x" + "ab" * 20,
                "symbol": "Puffs",
                "name": "Gemini Puffs",
            },
            "quoteToken": {},
            "marketCap": 7020,
            "liquidity": {"usd": 10012.09},
            "info": {},
            "pairCreatedAt": 1_791_955_000_000,
        },
        "0x" + "ab" * 20,
        "bsc",
    )
    assert pair["logo"] == ""
    assert pair["liquidityText"] == "10.01K"
    assert pair["createdAt"] == 1_791_955_000
    assert pair["launchAt"] == 1_791_955_000
    assert pair["launchSource"] == "dexscreener"
    assert format_tax(0.02) == "2%"
    assert format_tax(2) == "2%"
    assert "bsc/token" in gmgn_token_url("bsc", flap)


def test_extract_cas_keeps_chain_scope_and_lowercase_solana() -> None:
    """同一 EVM 地址的多链链接不能合并；合法全小写 Solana 地址不能漏。"""
    address = "0x" + "45" * 20
    hits = extract_cas(
        f"https://gmgn.ai/bsc/token/{address} https://gmgn.ai/eth/token/{address} {address}"
    )
    assert [(item["chain"], item["address"]) for item in hits] == [
        ("bsc", address),
        ("eth", address),
    ]

    alphabet = "abcdefghijkmnopqrstuvwxyz"
    solana = (alphabet * 2)[:44]
    assert not any(char.isdigit() for char in solana)
    lower = extract_cas(f"看这个 {solana}")
    assert lower == [
        {
            "address": solana,
            "kind": "sol",
            "chain": "sol",
            "resolved": True,
        }
    ]


def test_gmgn_separates_creation_time_from_external_launch_time() -> None:
    address = "0x" + "ab" * 20
    token = _from_gmgn(
        {
            "address": address,
            "symbol": "MIGRATED",
            "creation_timestamp": 1_700_000_000,
            "open_timestamp": 1_700_086_400,
        },
        None,
        "bsc",
        address,
    )
    assert token["createdAt"] == 1_700_000_000
    assert token["launchAt"] == 1_700_086_400

    milliseconds = _from_gmgn(
        {
            "address": address,
            "symbol": "MILLIS",
            "creation_timestamp": 1_700_000_000_000,
            "open_timestamp": 1_700_086_400_000,
        },
        None,
        "bsc",
        address,
    )
    assert milliseconds["createdAt"] == 1_700_000_000
    assert milliseconds["launchAt"] == 1_700_086_400

    missing_launch = _from_gmgn(
        {
            "address": address,
            "symbol": "UNKNOWN",
            "creation_timestamp": 1_700_000_000,
        },
        None,
        "bsc",
        address,
    )
    assert missing_launch["createdAt"] == 1_700_000_000
    assert missing_launch["launchAt"] == 0


def test_candidate_chains_prefers_dex_then_kind() -> None:
    evm = "0x" + "ab" * 20
    evm_chains = candidate_chains(evm, resolved=False)
    assert evm_chains[:3] == ["bsc", "eth", "base"]
    assert {"arbitrum", "polygon", "hyperevm", "xlayer"} <= set(evm_chains)
    assert candidate_chains(evm, "eth", resolved=True) == ["eth"]
    assert candidate_chains(evm, dex_chain="base", resolved=False)[0] == "base"
    assert gmgn_api_chain("arb") == "arbitrum"
    assert gmgn_api_chain("ethereum") == "eth"
    sol = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
    assert candidate_chains(sol) == ["sol"]
    found = chain_from_search(
        {"data": {"coins": [{"address": evm, "chain": "eth", "symbol": "X"}]}},
        evm,
    )
    assert found == "eth"
    unwrapped = chain_from_search(
        {"coins": [{"address": evm, "chain": "base", "symbol": "X"}], "wallets": []},
        evm,
    )
    assert unwrapped == "base"
    decoy = "0x" + "cd" * 20
    coins, wallets = parse_search(
        {
            "coins": [{"address": decoy, "chain": "base", "symbol": "FAKE"}],
            "wallets": [{"address": evm, "chain": "eth", "ens": "vitalik.eth"}],
        },
        evm,
    )
    assert coins == []
    assert wallets[0]["chain"] == "eth"
    assert chain_from_search({"coins": [{"address": decoy, "chain": "base"}]}, evm) == ""
    covered = _from_search(
        {
            "address": evm,
            "chain": "robinhood",
            "symbol": "MJ",
            "mcp": "27749.795",
            "liquidity": "12343",
            "holder_count": 135,
            "is_honeypot": False,
        },
        evm,
    )
    assert covered["marketCap"] == 27749.795
    assert _search_covers_card(covered)
    assert not _search_covers_card(_from_search({"chain": "bsc", "symbol": "X"}, evm))


def test_kline_peak_supports_robinhood_and_long_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Robinhood 也走 K 线；三天窗口先扫 15m，再回峰值区间用 1m 核验。"""
    from urllib.parse import parse_qs, urlsplit

    from grouppulse import tokens as tokens_mod

    now = int(time.time())
    since = now - 3 * 24 * 3600
    # 固定让首次发现落在粗 K 线中间，避免测试结果随当前秒数碰巧跨到下一根。
    coarse_at = since - 450
    refined_at = since + 30
    requests: list[dict[str, str]] = []

    class Response:
        def __init__(self, payload: dict) -> None:
            self._payload = payload

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return self._payload

    class FakeClient:
        async def get(self, url: str, *, timeout: float) -> Response:
            del timeout
            params = {key: values[0] for key, values in parse_qs(urlsplit(url).query).items()}
            requests.append(params)
            if params["interval"] == "15min":
                return Response({"data": [[0, 7_500_000, 0, 0, 0, coarse_at * 1000, 1]]})
            return Response({"data": [[0, 7_496_267, 0, 0, 0, refined_at * 1000, 1]]})

    monkeypatch.setattr(tokens_mod, "market_http_client", lambda: FakeClient())
    index = tokens_mod.TokenIndex(lambda: "")
    peak = asyncio.run(
        index.kline_mcap_peak(
            "0x" + "d7" * 20,
            "robinhood",
            since=since,
            until=now,
        )
    )
    assert [item["interval"] for item in requests] == ["15min", "1min"]
    assert {item["platform"] for item in requests} == {"robinhood"}
    assert peak == {"mcap": 7_496_267.0, "at": refined_at}
    assert kline_supported("robinhood")
    assert kline_supported("arbitrum")
    assert all(
        kline_supported(chain)
        for chain in ("bsc", "eth", "base", "sol", "hyperevm", "arc", "stable")
    )


def test_token_peak_merges_snapshot_kline_and_live_and_persists() -> None:
    """消息卡和行情卡共用一套峰值：本地快照、持久化观察值和 K 线取最大。"""
    now = int(time.time())
    address = "0x" + "d5" * 20
    first_at = now - 3 * 24 * 3600
    observed: list[tuple[str, float, int, int]] = []

    class FakeStore:
        def contract_snapshot(self, value: str, *, chain: str = "") -> dict:
            assert value == address
            assert chain == "robinhood"
            return {
                "firstAt": first_at,
                "baseAt": first_at,
                "baseMcap": 2_390_000,
                "peakMcap": 4_200_000,
                "peakAt": first_at + 60,
            }

        def board_mcap_peak(self, value: str, **kwargs) -> dict:
            assert value == address
            assert kwargs["chain"] == "robinhood"
            assert kwargs["window_seconds"] == 14 * 24 * 3600
            return {"lifetimeMcap": 4_500_000, "lifetimeAt": first_at + 120}

        def observe_board_mcap(
            self,
            value: str,
            mcap: float,
            *,
            chain: str,
            window_seconds: int,
            at: int,
        ) -> dict:
            assert chain == "robinhood"
            observed.append((value, mcap, window_seconds, at))
            return {}

    class FakeIndex:
        async def kline_mcap_peak(
            self,
            value: str,
            chain: str,
            *,
            since: int,
            until: int | None = None,
        ) -> dict:
            assert (value, chain, since) == (address, "robinhood", first_at)
            assert until == now
            return {"mcap": 7_496_267, "at": first_at + 6 * 3600}

    token = {
        "address": address,
        "chain": "robinhood",
        "marketCap": 6_890_000,
        "kind": "token",
    }
    card = {"tokenCards": [token]}
    assert needs_peak_refresh(card, now=now)
    out = asyncio.run(
        annotate_token_peaks(
            FakeIndex(),
            FakeStore(),
            [token],
            now=now,
        )
    )[0]
    assert out["peak"]["mcap"] == 7_496_267
    assert out["peak"]["multiple"] == 3.14
    assert out["peak"]["source"] == "kline"
    assert out["peak"]["checkedAt"] == now
    assert not needs_peak_refresh({"tokenCards": [out]}, now=now)
    assert observed == [
        (address, 2_390_000, 14 * 24 * 3600, first_at),
        (address, 7_496_267, 14 * 24 * 3600, first_at + 6 * 3600),
    ]


def test_gmgn_rate_window_respects_weight() -> None:

    from grouppulse.tokens import RateWindow

    async def run() -> tuple[float, float]:
        window = RateWindow(5, window=0.3)
        start = time.monotonic()
        for _ in range(5):
            await window.acquire(1)
        burst = time.monotonic() - start
        await window.acquire(5)
        return burst, time.monotonic() - start

    burst, total = asyncio.run(run())
    assert burst < 0.1
    assert total >= 0.29


def test_priority_gate_reserves_capacity_for_interactive_query() -> None:
    """后台任务不能占满全部执行位，手动查询必须有空闲位可立即进入。"""

    from grouppulse.tokens import PriorityGate

    async def run() -> list[str]:
        gate = PriorityGate(limit=2, priority_reserve=1)
        release = asyncio.Event()
        entered: list[str] = []

        async def enter(name: str, *, priority: bool = False) -> None:
            async with gate.slot(priority=priority):
                entered.append(name)
                await release.wait()

        first = asyncio.create_task(enter("background-1"))
        await asyncio.sleep(0)
        second = asyncio.create_task(enter("background-2"))
        await asyncio.sleep(0)
        assert entered == ["background-1"]

        interactive = asyncio.create_task(enter("interactive", priority=True))
        await asyncio.sleep(0)
        assert entered == ["background-1", "interactive"]

        release.set()
        await asyncio.gather(first, second, interactive)
        return entered

    assert asyncio.run(run()) == [
        "background-1",
        "interactive",
        "background-2",
    ]


def test_enrichment_task_supervisor_tracks_and_closes_tasks() -> None:
    """卡片补全任务要可追踪，服务退出时统一取消。"""

    from grouppulse.tokens import TokenIndex

    async def run() -> None:
        index = TokenIndex(lambda: "")
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def work() -> None:
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        task = index.schedule_enrichment(
            work(),
            priority="live",
            key="same-card",
        )
        assert task is not None
        duplicate = index.schedule_enrichment(
            asyncio.sleep(0),
            priority="backfill",
            key="same-card",
        )
        assert duplicate is None
        await started.wait()
        await index.close_enrichment_tasks()
        assert task.cancelled() is True
        assert cancelled.is_set() is True

    asyncio.run(run())


def test_full_token_resolve_is_singleflight_and_caches_resolved_chain() -> None:
    """同一 CA 的多张卡共用一个完整查询，并把结果缓存到解析出的链。"""

    from grouppulse.tokens import TokenIndex

    async def run() -> None:
        index = TokenIndex(lambda: "")
        address = "0x" + "47" * 20
        calls = {"n": 0}
        started = asyncio.Event()
        proceed = asyncio.Event()
        release = asyncio.Event()
        partial_hits: list[int] = []

        async def fake_fetch(value: str, hint: str, resolved: bool, on_partial=None):
            calls["n"] += 1
            started.set()
            await proceed.wait()
            if on_partial:
                on_partial({"address": value, "chain": "bsc", "symbol": "PART"})
            await release.wait()
            return {
                "address": value,
                "chain": "bsc",
                "symbol": "FULL",
                "marketCap": 100,
            }

        index._fetch = fake_fetch
        one = asyncio.create_task(
            index.resolve_one(
                {"address": address, "chain": "", "resolved": False},
                on_partial=lambda _token: partial_hits.append(1),
            )
        )
        two = asyncio.create_task(
            index.resolve_one(
                {"address": address, "chain": "", "resolved": False},
                on_partial=lambda _token: partial_hits.append(2),
            )
        )
        await started.wait()
        await asyncio.sleep(0)
        proceed.set()
        release.set()
        first, second = await asyncio.gather(one, two)
        assert first["symbol"] == second["symbol"] == "FULL"
        assert calls["n"] == 1
        assert sorted(partial_hits) == [1, 2]

        cached = await index.resolve_one({"address": address, "chain": "bsc", "resolved": True})
        assert cached["symbol"] == "FULL"
        assert calls["n"] == 1

    asyncio.run(run())


def test_plain_evm_token_uses_search_chain_before_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """普通 EVM 必须先靠 search 定链，不能把未定链地址默认成 BSC。"""

    from grouppulse.tokens import TokenIndex

    async def run() -> None:
        index = TokenIndex(lambda: "")
        index._cli_ready = True
        address = "0x" + "48" * 20
        pair_chains: list[str] = []
        partials: list[dict] = []

        async def fake_pair(chain, value, *, on_partial=None):
            pair_chains.append(chain)
            token = {
                "address": value,
                "chain": chain,
                "symbol": "ETHX",
                "marketCap": 123_000,
                "source": "gmgn",
            }
            if on_partial:
                on_partial(token)
            return token

        async def fake_search(value, chain=""):
            assert chain == ""
            return {
                "data": {
                    "coins": [
                        {
                            "address": value,
                            "chain": "eth",
                            "symbol": "ETHX",
                            "mcp": 123_000,
                        }
                    ]
                }
            }

        monkeypatch.setattr(index, "_gmgn_pair", fake_pair)
        monkeypatch.setattr(index, "_gmgn_search", fake_search)
        token = await index._fetch(
            address,
            "",
            False,
            on_partial=partials.append,
        )

        assert token is not None
        assert token["chain"] == "eth"
        assert pair_chains == ["eth"]
        assert partials and partials[-1]["symbol"] == "ETHX"

    asyncio.run(run())


def test_resolved_evm_chain_is_written_to_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    from grouppulse.tokens import TokenIndex

    async def run() -> None:
        written: list[tuple[str, str, str]] = []
        index = TokenIndex(
            lambda: "",
            chain_writer=lambda address, chain, source: written.append((address, chain, source)),
        )
        address = "0x" + "4b" * 20

        async def fake_fetch(value, hint, resolved, on_partial=None):
            return {
                "address": value,
                "chain": "arbitrum",
                "symbol": "ARBX",
                "marketCap": 100_000,
                "source": "gmgn",
            }

        monkeypatch.setattr(index, "_fetch", fake_fetch)
        token = await index.resolve_one({"address": address})

        assert token is not None
        assert token["chain"] == "arbitrum"
        assert written == [(address, "arbitrum", "gmgn")]

    asyncio.run(run())


def test_new_sol_uses_dex_before_search_when_gmgn_info_misses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GMGN 还没收录新 SOL 时，先拿 Dex 行情上屏，不再串行等 search。"""

    from grouppulse.tokens import TokenIndex

    async def run() -> None:
        index = TokenIndex(lambda: "")
        address = "8xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
        pair_chains: list[str] = []
        dex_chains: list[str] = []
        partials: list[dict] = []

        async def fake_pair(chain, value, *, on_partial=None):
            pair_chains.append(chain)
            return None

        async def fake_dex(value, chain):
            dex_chains.append(chain)
            return {
                "address": value,
                "chain": chain,
                "symbol": "DEXSOL",
                "marketCap": 456_000,
                "source": "dexscreener",
            }

        async def unexpected_search(*args, **kwargs):
            raise AssertionError("Dex 已命中时不应再打 search")

        monkeypatch.setattr(index, "_gmgn_pair", fake_pair)
        monkeypatch.setattr(index, "_dexscreener", fake_dex)
        monkeypatch.setattr(index, "_gmgn_search", unexpected_search)
        token = await index._fetch(
            address,
            "sol",
            True,
            on_partial=partials.append,
        )

        assert token is not None
        assert token["source"] == "dexscreener"
        assert pair_chains == ["sol"]
        assert dex_chains == ["sol"]
        assert partials and partials[0]["symbol"] == "DEXSOL"

    asyncio.run(run())


def test_feed_gmgn_only_does_not_fall_back_to_dex(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """信息流严格用 GMGN；GMGN 搜不到时也不能先拿 Dex 顶替。"""

    from grouppulse.tokens import TokenIndex

    async def run() -> None:
        index = TokenIndex(lambda: "")
        address = "9xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"

        async def fake_pair(chain, value, *, on_partial=None):
            return None

        async def unexpected_dex(*args, **kwargs):
            raise AssertionError("信息流 GMGN-only 模式不应回退 Dex")

        async def fake_search(value, chain=""):
            return {"data": {"coins": [], "wallets": []}}

        monkeypatch.setattr(index, "_gmgn_pair", fake_pair)
        monkeypatch.setattr(index, "_dexscreener", unexpected_dex)
        monkeypatch.setattr(index, "_gmgn_search", fake_search)

        async with index.gmgn_only():
            token = await index._fetch(address, "sol", True)

        assert token is not None
        assert token["source"] == "unresolved"

    asyncio.run(run())


def test_feed_card_shows_local_quote_before_gmgn_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """同一 CA 再次出现时，本地旧行情先上屏，GMGN 刷新可以继续慢跑。"""
    from grouppulse.tokens import TokenIndex
    from grouppulse.upstream import _enrich_card

    store = CardStore(tmp_path / "feed.db")
    hub = Hub(store)
    now = int(time.time())
    address = "0x" + "7a" * 20
    store.save(
        {
            "id": "old-quote",
            "conversationId": "g1@chatroom",
            "conversationName": "旧群",
            "createTime": now - 600,
            "receivedAt": (now - 600) * 1000,
            "text": "旧行情",
            "addresses": [address],
            "cas": [{"address": address, "chain": "bsc"}],
            "tokenCards": [
                {
                    "address": address,
                    "chain": "bsc",
                    "symbol": "OLD",
                    "name": "Old token",
                    "marketCap": 123_000,
                    "priceUsd": "0.00123",
                    "quoteAt": now - 600,
                    "source": "gmgn",
                }
            ],
        }
    )
    card = {
        "id": "new-msg",
        "conversationId": "g2@chatroom",
        "conversationName": "新群",
        "createTime": now,
        "receivedAt": now * 1000,
        "text": "又发了",
        "addresses": [address],
        "cas": [{"address": address, "chain": "bsc"}],
        "tokenCards": [],
    }
    store.save(card)

    index = TokenIndex(lambda: "")
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_refresh(cas, on_partial=None):
        started.set()
        await release.wait()
        return []

    monkeypatch.setattr(index, "resolve_many", slow_refresh)

    async def run() -> None:
        task = asyncio.create_task(
            _enrich_card(
                index,
                hub,
                card["id"],
                list(card["cas"]),
                card=card,
            )
        )
        await started.wait()
        shown = store.get(card["id"])
        assert shown is not None
        assert shown["tokenCards"][0]["symbol"] == "OLD"
        assert shown["tokenCards"][0]["localCached"] is True
        assert not task.done()
        release.set()
        await task

    asyncio.run(run())


def test_richer_merges_by_contract_identity_not_list_position() -> None:
    """局部结果缺一个槽位时，不能把 A 的数据错配给 B 或把 B 丢掉。"""
    first = "0x" + "11" * 20
    second = "0x" + "22" * 20
    previous = [
        {
            "address": first,
            "chain": "bsc",
            "symbol": "AAA",
            "marketCap": 100,
            "poolQuote": "BNB",
        },
        {
            "address": second,
            "chain": "bsc",
            "symbol": "BBB",
            "marketCap": 200,
            "poolQuote": "USDT",
        },
    ]
    partial = [{"address": second, "chain": "bsc", "symbol": "", "marketCap": 0}]
    out = _richer(previous, partial, keep_missing=True)
    assert [item["address"] for item in out] == [first, second]
    assert out[0]["symbol"] == "AAA"
    assert out[1]["symbol"] == "BBB"
    assert out[1]["poolQuote"] == "USDT"

    final = _richer(previous, partial)
    assert [item["address"] for item in final] == [second]
    assert final[0]["symbol"] == "BBB"


def test_gmgn_prefers_local_cli_over_http(monkeypatch: pytest.MonkeyPatch) -> None:
    """GMGN 前面挂着 Cloudflare，会拦 Python 的 TLS 指纹（实测 httpx 403、node 能过），
    所以本机有 gmgn-cli 就走它，一条 httpx 都不该发。"""
    import json

    from grouppulse import tokens as tokens_mod

    calls: list[tuple[str, ...]] = []

    async def fake_capture(*args: str):
        calls.append(args)
        if args == ("--version",):
            return 0, "1.6.7", ""
        if args[:2] == ("token", "info"):
            info = {
                "address": "0xabc",
                "symbol": "CLI",
                "price": {"price": "1"},
                "circulating_supply": "100",
                "pool": {"exchange": "pancake_v2", "initial_liquidity": "50"},
            }
            return 0, json.dumps(info), ""
        if args[:2] == ("token", "security"):
            return 0, json.dumps({"is_honeypot": False, "buy_tax": "0", "renounced": 1}), ""
        return 0, "{}", ""

    async def no_http(*args, **kwargs):
        raise AssertionError("有 gmgn-cli 时不该再走 httpx")

    monkeypatch.setattr(tokens_mod, "_cli_capture", fake_capture)
    index = tokens_mod.TokenIndex(lambda: "gmgn_test")
    monkeypatch.setattr(index, "_gmgn_get", no_http)
    monkeypatch.setattr(index, "_gmgn_call", no_http)

    token = asyncio.run(index._gmgn_pair("bsc", "0xabc"))
    assert token is not None
    assert token["symbol"] == "CLI"
    assert token["marketCap"] == 100
    assert ("token", "security", "--chain", "bsc", "--address", "0xabc") in calls


def test_gmgn_card_emits_basic_info_before_security(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """名称、市值和底池先上屏，安全信息随后补。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")
    security_started = asyncio.Event()
    release_security = asyncio.Event()
    partials: list[dict] = []

    async def ready() -> bool:
        return True

    async def cli(weight: int, *args: str) -> dict:
        if "info" in args:
            return {
                "address": "0xabc",
                "symbol": "FAST",
                "price": {"price": "0.001"},
                "circulating_supply": "1000000",
                "liquidity": "20000",
                "pool": {"quote_symbol": "FXIon", "exchange": "pancake_v2"},
            }
        security_started.set()
        await release_security.wait()
        return {"is_honeypot": False, "sell_tax": 0}

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", cli)

    async def run() -> dict:
        task = asyncio.create_task(index._gmgn_pair("bsc", "0xabc", on_partial=partials.append))
        await security_started.wait()
        assert partials
        assert partials[0]["symbol"] == "FAST"
        assert partials[0]["marketCap"] == 1000
        assert partials[0]["poolQuote"] == "FXIon"
        assert partials[0]["honeypot"] == ""
        assert not task.done()
        release_security.set()
        return await task

    token = asyncio.run(run())
    assert token["honeypot"] == "no"
    assert token["securityStatus"] == "safe"
    assert token["securityCheckedAt"] > 0
    cached = index.cached_security_verdict("0xabc", "bsc")
    assert cached is not None
    assert cached["honeypot"] == "no"


def test_gmgn_rejects_address_only_placeholder_from_wrong_chain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """错误链的 GMGN 详情会回只有 address 的空对象，不能标成 BSC。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")
    calls: list[str] = []

    async def ready() -> bool:
        return True

    async def cli(weight: int, *args: str) -> dict:
        kind = "security" if "security" in args else "info"
        calls.append(kind)
        return {
            "address": "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            "symbol": "",
            "name": "",
            "liquidity": "0",
        }

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", cli)
    token = asyncio.run(
        index._gmgn_pair(
            "bsc",
            "0xA0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            on_partial=lambda _token: None,
        )
    )

    assert token is None
    assert calls == ["info"]


def test_gmgn_security_flags_accept_both_shapes() -> None:
    """安全字段的写法两边不一样：REST 给 "yes"/"no"，CLI 给 true/false 或 1/0，
    都要归一成 yes/no，不然卡片上貔貅/弃权那几项是空的。"""
    from grouppulse.tokens import _from_gmgn

    info = {"symbol": "A"}
    rest = _from_gmgn(
        info,
        {"is_honeypot": "no", "owner_renounced": "yes", "open_source": "yes"},
        "bsc",
        "0x1",
    )
    cli = _from_gmgn(
        info,
        {"is_honeypot": False, "is_renounced": True, "open_source": 1},
        "bsc",
        "0x2",
    )
    assert (rest["honeypot"], rest["renounced"], rest["openSource"]) == ("no", "yes", "yes")
    assert (cli["honeypot"], cli["renounced"], cli["openSource"]) == ("no", "yes", "yes")


def test_gmgn_without_security_does_not_claim_zero_tax() -> None:
    """安全请求失败时卡片应显示待补，不能伪装成 0% 税。"""
    from grouppulse.tokens import _from_gmgn, needs_security_refresh, needs_token_refresh

    token = _from_gmgn(
        {
            "symbol": "PENDING",
            "price": {"price": "1"},
            "circulating_supply": "100",
            "pool": {"quote_symbol": "BNB"},
        },
        None,
        "bsc",
        "0x1",
    )
    assert token["buyTax"] == ""
    assert token["sellTax"] == ""
    assert token["securityStatus"] == "pending"
    assert token["securityCheckedAt"] == 0
    card = {"cas": [{"address": "0x1"}], "tokenCards": [token]}
    assert needs_token_refresh(card) is False
    assert needs_security_refresh(card) is True
    assert needs_token_refresh(
        {
            "cas": [{"address": "0x1"}],
            "tokenCards": [{**token, "localCached": True}],
        }
    )
    assert needs_token_refresh(
        {
            "cas": [{"address": "0x1"}],
            "tokenCards": [
                {
                    "address": "0x1",
                    "chain": "bsc",
                    "symbol": "TOKEN",
                    "marketCap": 0,
                    "priceUsd": "0",
                    "liquidity": 0,
                    "poolQuote": "",
                    "source": "gmgn",
                }
            ],
        }
    )


def test_gmgn_unknown_security_is_completed_but_not_called_safe() -> None:
    """EVM 安全接口成功返回空字段时，标记未知且不再反复重查整张卡。"""
    from grouppulse.tokens import _from_gmgn, needs_security_refresh

    token = _from_gmgn(
        {
            "symbol": "UNKNOWN",
            "price": {"price": "1"},
            "circulating_supply": "100",
            "pool": {"quote_symbol": "BNB"},
        },
        {},
        "bsc",
        "0x1",
    )
    assert token["buyTax"] == ""
    assert token["sellTax"] == ""
    assert token["securityStatus"] == "unknown"
    assert token["securityCheckedAt"] > 0
    assert needs_security_refresh({"cas": [{"address": "0x1"}], "tokenCards": [token]}) is False


def test_gmgn_pool_fields_reach_the_card() -> None:
    """底池：池子里现在多少钱、哪个池子、开盘时多大 —— info.pool 里都有，卡片也要显示。"""
    from grouppulse.tokens import _from_gmgn

    token = _from_gmgn(
        {
            "symbol": "A",
            "liquidity": "118810.5",
            "pool": {
                "exchange": "pancake_v2",
                "quote_symbol": "WSOL",
                "initial_liquidity": "18646.32",
            },
        },
        {},
        "bsc",
        "0x1",
    )
    assert token["liquidity"] == 118810.5
    assert token["poolType"] == "pancake_v2"
    assert token["poolQuote"] == "SOL"  # WBNB/WSOL 这类包装币统一成原生币名
    assert token["initialLiquidity"] == 18646.32


def test_cli_call_stops_after_rate_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """gmgn-cli 每次调用都是新进程，限速器没有记忆 —— 限频得我们这边管。
    被封时更要停手：封禁期间每发一次请求都会把封禁续 5 分钟。"""

    from grouppulse import tokens as tokens_mod

    calls = {"n": 0}

    async def banned(*args: str):
        calls["n"] += 1
        return 1, "", "429 RATE_LIMIT_BANNED_MAX ip is banned for the maximum 5 minutes"

    monkeypatch.setattr(tokens_mod, "_cli_capture", banned)
    index = tokens_mod.TokenIndex(lambda: "")
    first = asyncio.run(index._cli_call(1, "token", "info"))
    assert first is None
    assert calls["n"] == 1
    # 第二次调用应该被冷却挡住，连命令都不再跑
    second = asyncio.run(index._cli_call(1, "token", "info"))
    assert second is None
    assert calls["n"] == 1
    assert index._gmgn_cooldown > time.time()


def test_cli_call_serializes_processes_and_backs_off_one_minute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """gmgn-cli 只能单并发；第一次限频先停一分钟，别继续把封禁续长。"""

    from grouppulse import tokens as tokens_mod

    active = {"now": 0, "max": 0}
    index = tokens_mod.TokenIndex(lambda: "")
    index._rate = tokens_mod.RateWindow(10)

    async def slow_success(*args: str) -> tuple[int, str, str]:
        active["now"] += 1
        active["max"] = max(active["max"], active["now"])
        await asyncio.sleep(0.01)
        active["now"] -= 1
        return 0, '{"ok":true}', ""

    monkeypatch.setattr(tokens_mod, "_cli_capture", slow_success)

    async def burst() -> None:
        await asyncio.gather(*[index._cli_call(1, "token", "info") for _ in range(4)])

    asyncio.run(burst())
    assert active["max"] == 1

    async def warning(*args: str) -> tuple[int, str, str]:
        return 1, "", "429 RATE_LIMIT"

    monkeypatch.setattr(tokens_mod, "_cli_capture", warning)
    index._gmgn_cooldown = 0
    assert asyncio.run(index._cli_call(1, "token", "info")) is None
    assert index._gmgn_cooldown - time.time() >= 55


def test_quick_stats_backs_off_failed_lookup(monkeypatch: pytest.MonkeyPatch) -> None:
    """一次行情失败后短时间不要重打，避免整榜反复把限频续上。"""

    from grouppulse import tokens as tokens_mod

    calls = {"n": 0}
    index = tokens_mod.TokenIndex(lambda: "")

    async def ready() -> bool:
        return True

    async def failed(*args: str) -> None:
        calls["n"] += 1
        return None

    async def no_dex(address: str, hint: str) -> None:
        return None

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", failed)
    monkeypatch.setattr(index, "_dexscreener", no_dex)

    address = "0x" + "ab" * 20
    assert asyncio.run(index.quick_stats(address, "bsc")) == {}
    assert asyncio.run(index.quick_stats(address, "bsc")) == {}
    assert calls["n"] == 1


def test_quick_stats_keeps_gmgn_launch_time_when_dex_supplies_mcap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GMGN 缺市值时用 Dex 补，但金狗榜的外盘发射时间不能被 Dex 交易对时间覆盖。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")
    address = "0x" + "ac" * 20
    launch_at = 1_792_901_812

    async def ready() -> bool:
        return True

    async def info(*args: str) -> dict:
        return {
            "address": address,
            "symbol": "GOLD",
            "open_timestamp": launch_at,
            "price": {"price": "0.1"},
        }

    async def dex(value: str, chain: str) -> dict:
        return {
            "address": value,
            "chain": chain,
            "symbol": "GOLD-DEX",
            "marketCap": 250_000,
            "priceUsd": "0.1",
            "launchAt": launch_at + 3600,
            "source": "dexscreener",
        }

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", info)
    monkeypatch.setattr(index, "_dexscreener", dex)

    stats = asyncio.run(index.quick_stats(address, "bsc", force=True))
    assert stats["mcap"] == 250_000
    assert stats["launchAt"] == launch_at
    assert stats["symbol"] == "GOLD"
    assert stats["source"] == "gmgn+dexscreener"


def test_prime_quick_batches_board_quotes_before_gmgn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """排行榜先用一次 DexScreener 批量请求，命中后不再逐币打 GMGN。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")
    addresses = ["0x" + char * 20 for char in ("11", "22", "33")]
    batches: list[tuple[str, list[str]]] = []

    async def pairs(chain: str, items: list[str], *, timeout: float = 2.5) -> list[dict]:
        batches.append((chain, list(items)))
        return [
            {
                "chainId": "bsc",
                "baseToken": {"address": address, "symbol": f"T{offset}", "name": "T"},
                "quoteToken": {"address": "WBNB", "symbol": "WBNB"},
                "priceUsd": "0.01",
                "marketCap": 900_000 + offset,
                "liquidity": {"usd": 0},
                "volume": {"h24": 1},
            }
            for offset, address in enumerate(items)
        ] + [
            {
                "chainId": "bsc",
                "baseToken": {"address": address, "symbol": f"T{offset}", "name": "T"},
                "quoteToken": {"address": "WBNB", "symbol": "WBNB"},
                "priceUsd": "0.01",
                "marketCap": 100_000 + offset,
                "liquidity": {"usd": 10_000},
                "volume": {"h24": 100_000},
                "pairCreatedAt": 1_791_955_000_000,
            }
            for offset, address in enumerate(items)
        ]

    async def no_gmgn(*args: str) -> None:
        raise AssertionError("批量行情命中后不该调用 GMGN")

    async def no_legacy(*args: object, **kwargs: object) -> list[dict]:
        raise AssertionError("链级接口成功时不该再走旧跨链接口")

    monkeypatch.setattr(index, "_dex_pairs_on_chain", pairs)
    monkeypatch.setattr(index, "_dex_pairs", no_legacy)
    monkeypatch.setattr(index, "_cli_ready_check", no_gmgn)

    asyncio.run(index.prime_quick([(address, "bsc") for address in addresses], fresh=True))

    async def load() -> list[dict]:
        return await asyncio.gather(
            *[index.quick_stats(address, "bsc", fresh=True) for address in addresses]
        )

    rows = asyncio.run(load())

    assert batches == [("bsc", addresses)]
    assert [row["mcap"] for row in rows] == [100_000.0, 100_001.0, 100_002.0]
    assert [row["launchAt"] for row in rows] == [1_791_955_000] * 3
    assert [row["launchSource"] for row in rows] == ["dexscreener"] * 3


def test_board_dex_prime_does_not_switch_normal_card_away_from_gmgn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """排行榜预热只写轻缓存；普通 CA 卡片仍必须先走 GMGN。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")
    address = "0x" + "55" * 20
    calls = {"gmgn": 0, "dex": 0}

    async def pairs(chain: str, items: list[str], *, timeout: float = 2.5) -> list[dict]:
        return [
            {
                "chainId": "bsc",
                "baseToken": {"address": address, "symbol": "BOARD", "name": "Board"},
                "quoteToken": {"address": "WBNB", "symbol": "WBNB"},
                "priceUsd": "0.1",
                "marketCap": 100_000,
                "liquidity": {"usd": 20_000},
            }
        ]

    async def gmgn(chain: str, value: str, *, on_partial=None) -> dict:
        calls["gmgn"] += 1
        return {
            "address": value,
            "chain": chain,
            "symbol": "CARD",
            "marketCap": 120_000,
            "priceUsd": "0.12",
            "source": "gmgn",
        }

    async def no_dex(*args: object, **kwargs: object) -> None:
        calls["dex"] += 1
        return None

    monkeypatch.setattr(index, "_dex_pairs_on_chain", pairs)
    monkeypatch.setattr(index, "_gmgn_pair", gmgn)
    monkeypatch.setattr(index, "_dexscreener", no_dex)

    asyncio.run(index.prime_quick([(address, "bsc")], fresh=True))
    card = asyncio.run(index.resolve_one({"address": address, "chain": "bsc", "resolved": True}))
    assert card is not None
    assert card["symbol"] == "CARD"
    assert card["source"] == "gmgn"
    assert calls == {"gmgn": 1, "dex": 0}


def test_security_verdict_backs_off_unknown_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """unknown 有短缓存；补全显式刷新未知结论时必须真正重查。"""

    from grouppulse import tokens as tokens_mod

    calls = {"n": 0}
    index = tokens_mod.TokenIndex(lambda: "")

    async def ready() -> bool:
        return True

    async def unknown(*args: str) -> dict:
        calls["n"] += 1
        return {"is_honeypot": None, "sell_tax": "0"}

    async def no_goplus(address: str, chain: str) -> dict:
        return {}

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", unknown)
    monkeypatch.setattr(index, "_goplus_security", no_goplus)

    address = "0x" + "cd" * 20
    assert asyncio.run(index.security_verdict(address, "bsc"))["honeypot"] == ""
    assert asyncio.run(index.security_verdict(address, "bsc")).get("honeypot", "") == ""
    assert calls["n"] == 1
    refreshed = asyncio.run(
        index.security_verdict(address, "bsc", refresh_unknown=True)
    )
    assert refreshed["honeypot"] == ""
    assert calls["n"] == 2


def test_security_verdict_uses_goplus_when_gmgn_returns_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GMGN 返回 null 时用 GoPlus 的明确 0/1 结论补位。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")

    async def ready() -> bool:
        return True

    async def unknown(*args: str) -> dict:
        return {"is_honeypot": None, "honeypot": -1, "sell_tax": "0"}

    async def goplus(address: str, chain: str) -> dict:
        return {
            "honeypot": "no",
            "sellTax": 0.0,
            "status": "safe",
            "source": "goplus",
        }

    monkeypatch.setattr(index, "_cli_ready_check", ready)
    monkeypatch.setattr(index, "_cli_call", unknown)
    monkeypatch.setattr(index, "_goplus_security", goplus)

    verdict = asyncio.run(
        index.security_verdict("0x" + "ce" * 20, "base")
    )
    assert verdict["honeypot"] == "no"
    assert verdict["source"] == "goplus"
    assert verdict["checkedAt"] > 0


def test_goplus_security_verdict_requires_explicit_zero_or_one() -> None:
    from grouppulse.tokens import _goplus_security_verdict

    address = "0x" + "cf" * 20
    payload = {
        "code": 1,
        "result": {
            address: {
                "is_honeypot": "0",
                "cannot_sell_all": "0",
                "sell_tax": "0",
            }
        },
    }
    verdict = _goplus_security_verdict(payload, address)
    assert verdict["honeypot"] == "no"
    assert verdict["sellTax"] == 0.0
    payload["result"][address]["is_honeypot"] = ""
    assert _goplus_security_verdict(payload, address) == {}


def test_kline_now_does_not_refresh_stale_cache_on_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """行情失败时可以临时返回旧值，但不能把旧值续期成刚抓到的行情。"""

    from grouppulse import tokens as tokens_mod

    index = tokens_mod.TokenIndex(lambda: "")
    address = "0x" + "ab" * 20
    key = f"bsc:{address}"
    stale_at = time.time() - 30
    stale = {"mcap": 123_000.0, "at": int(stale_at)}
    index._kline_now[key] = (stale_at, stale)
    calls = {"n": 0}

    async def fail(*_args, **_kwargs):
        calls["n"] += 1
        raise RuntimeError("offline")

    monkeypatch.setattr(index, "_kline_json", fail)

    first = asyncio.run(index.kline_mcap_now(address, "bsc"))
    second = asyncio.run(index.kline_mcap_now(address, "bsc"))

    assert first == stale
    assert second == stale
    assert calls["n"] == 2
    assert index._kline_now[key][0] == stale_at


def test_gmgn_without_cli_falls_back_to_http(monkeypatch: pytest.MonkeyPatch) -> None:
    """没装 gmgn-cli 的机器上，还是走原来的 httpx 路径。"""

    from grouppulse import tokens as tokens_mod

    async def no_cli(*args: str):
        return None

    async def fake_get(path: str, chain: str, address: str):
        if path == "/v1/token/info":
            return {"address": address, "symbol": "HTTP", "price": {"price": "2"}}
        return {"is_honeypot": False, "renounced": 1}

    monkeypatch.setattr(tokens_mod, "_cli_capture", no_cli)
    index = tokens_mod.TokenIndex(lambda: "gmgn_test")
    monkeypatch.setattr(index, "_gmgn_get", fake_get)

    token = asyncio.run(index._gmgn_pair("bsc", "0xdef"))
    assert token is not None
    assert token["symbol"] == "HTTP"


def test_blocked_ca_is_not_queried(monkeypatch: pytest.MonkeyPatch) -> None:
    """「不看此CA」屏蔽掉的地址连行情都不查：卡片本来就不显示，别白烧配额。"""

    from grouppulse import tokens as tokens_mod

    async def boom(*args, **kwargs):
        raise AssertionError("屏蔽过的合约不该去查行情")

    blocked_sol = "AbCdEfGhJkMnPqRsTuVwXyZ123456789abcdefghj"
    index = tokens_mod.TokenIndex(lambda: "gmgn_test", None, lambda: {"0xblocked", blocked_sol})
    monkeypatch.setattr(index, "_fetch", boom)
    # EVM 大小写等价；base58 只有完全一致才算同一个。
    assert asyncio.run(index.resolve_one({"address": "0xBlocked"})) is None
    assert asyncio.run(index.resolve_one({"address": "0xblocked", "chain": "bsc"})) is None
    assert asyncio.run(index.resolve_one({"address": blocked_sol})) is None
    with pytest.raises(AssertionError):
        asyncio.run(index.resolve_one({"address": blocked_sol.lower()}))
    # 没屏蔽的照旧去查（这里 _fetch 被换掉了，报错就说明确实走到查询了）
    with pytest.raises(AssertionError):
        asyncio.run(index.resolve_one({"address": "0xother"}))


def test_call_index_corrects_out_of_order_first_card(tmp_path: Path) -> None:
    """晚消息先补完、早消息后补完时，首见时间和基准必须回到更早消息。"""
    from grouppulse.calls import CallIndex

    path = tmp_path / "calls.json"
    index = CallIndex(path)
    address = "0x" + "46" * 20
    assert index.touch(address, "late-card", 2_000, chain="bsc")["at"] == 2_000
    index.set_mcap(address, 200_000, chain="bsc", quote_at=2_010)
    index.touch(address, "early-card", 1_000, chain="bsc")
    index.set_mcap(address, 100_000, chain="bsc", quote_at=1_010)

    record = index.lookup(address, chain="bsc")
    assert record["at"] == 1_000
    assert record["card"] == "early-card"
    assert record["mcap"] == 100_000
    assert record["quoteAt"] == 1_010
    assert record["lastAt"] == 2_000


def test_call_index_extends_retention_after_recent_mention(tmp_path: Path) -> None:
    """calls.json 的首发记录也按最近一次提及续期，连续 14 天无提及才删除。"""
    from grouppulse.calls import CallIndex

    path = tmp_path / "calls.json"
    now = int(time.time())
    index = CallIndex(path)
    active = "0x" + "71" * 20
    inactive = "0x" + "72" * 20
    first_at = now - 20 * 86400
    index.touch(active, "first-card", first_at, chain="bsc")
    index.set_mcap(active, 100_000, chain="bsc", quote_at=first_at + 10)
    index.touch(inactive, "old-card", first_at, chain="bsc")
    index.mark_seen(active, now - 10 * 86400, chain="bsc")

    index.prune()

    active_record = index.lookup(active, chain="bsc")
    assert active_record["at"] == first_at
    assert active_record["mcap"] == 100_000
    assert index.lookup(inactive, chain="bsc") == {}

    index.flush()
    reloaded = CallIndex(path)
    assert reloaded.lookup(active, chain="bsc")["at"] == first_at
    assert reloaded.lookup(active, chain="bsc")["mcap"] == 100_000


def test_call_index_flushes_delayed_batch_without_another_touch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """攒批窗口结束时主动写盘，别等下一次 touch 或正常退出。"""
    import json

    from grouppulse import calls as calls_mod

    monkeypatch.setattr(calls_mod, "_SAVE_INTERVAL", 0.01)
    path = tmp_path / "calls.json"
    index = calls_mod.CallIndex(path)
    index.touch("0xaaa", "card-1")
    assert set(json.loads(path.read_text(encoding="utf-8"))) == {"0xaaa"}
    index.touch("0xbbb", "card-2")
    assert set(json.loads(path.read_text(encoding="utf-8"))) == {"0xaaa"}
    deadline = time.time() + 1
    while time.time() < deadline:
        saved = json.loads(path.read_text(encoding="utf-8"))
        if set(saved) == {"0xaaa", "0xbbb"}:
            break
        time.sleep(0.01)
    assert set(saved) == {"0xaaa", "0xbbb"}


def test_contract_snapshot_uses_the_token_matching_head_address(tmp_path: Path) -> None:
    store = CardStore(tmp_path / "feed.db")
    head = "0x" + "a" * 40
    other = "0x" + "b" * 40
    store.save(
        {
            "id": "multi",
            "conversationId": "12345678@chatroom",
            "createTime": int(time.time()),
            "receivedAt": 1,
            "addresses": [head],
            "cas": [{"address": head}, {"address": other}],
            "tokenCards": [
                {"address": other, "marketCap": 100},
                {"address": head, "marketCap": 200},
            ],
        }
    )
    assert store.contract_snapshot(head)["baseMcap"] == 200


def test_token_cache_is_scoped_by_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    from grouppulse.tokens import TokenIndex

    index = TokenIndex(None, None)
    calls: list[str] = []

    async def fake_fetch(address, hint, resolved, on_partial=None):
        calls.append(hint)
        return {"address": address, "chain": hint, "symbol": hint}

    monkeypatch.setattr(index, "_fetch", fake_fetch)
    address = "0x" + "a" * 40
    assert asyncio.run(index.resolve_one({"address": address, "chain": "bsc"}))["chain"] == "bsc"
    assert asyncio.run(index.resolve_one({"address": address, "chain": "eth"}))["chain"] == "eth"
    assert calls == ["bsc", "eth"]
