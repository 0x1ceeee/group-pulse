"""从文本里抽出合约，并用 DexScreener 定链、取 ticker / 市值 / 图标。"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any
from urllib.parse import urlencode, urlsplit

import httpx
from loguru import logger

from .calls import CallIndex, call_key
from .http import market_client as market_http_client
from .surge import SurgeIndex

_EVM = re.compile(r"0x[a-fA-F0-9]{40}(?![a-fA-F0-9])")
_SUI = re.compile(r"0x[a-fA-F0-9]{64}(?![a-fA-F0-9])")
_TRON = re.compile(r"\bT[1-9A-HJ-NP-Za-km-z]{33}\b")
_TON = re.compile(r"\b(?:EQ|UQ)[A-Za-z0-9_-]{46}\b")
_PUMP = re.compile(r"\b[1-9A-HJ-NP-Za-km-z]{32,44}pump\b")
_SOL = re.compile(r"\b[1-9A-HJ-NP-Za-km-z]{32,44}\b")
_CHAIN_TOKEN = (
    r"sol|solana|bsc|bnb|base|eth|ethereum|arb|arbitrum|blast|polygon|matic|"
    r"monad|robinhood|tron|trx|ton|sui|avax|avalanche|op|optimism|linea|"
    r"scroll|zksync|hyperevm|plasma|ape|mantle|sei"
)
_GMGN_URL = re.compile(
    rf"https?://(?:www\.)?gmgn\.ai/({_CHAIN_TOKEN})/token/"
    r"(?:[^\s/]*?_?)?(0x[a-fA-F0-9]{40,64}|T[1-9A-HJ-NP-Za-km-z]{33}|"
    r"(?:EQ|UQ)[A-Za-z0-9_-]{46}|[1-9A-HJ-NP-Za-km-z]{32,44})",
    re.IGNORECASE,
)
_DEBOT_URL = re.compile(
    rf"https?://(?:www\.)?debot\.ai/token/({_CHAIN_TOKEN})/[^\s]*?"
    r"(0x[a-fA-F0-9]{40,64}|T[1-9A-HJ-NP-Za-km-z]{33}|[1-9A-HJ-NP-Za-km-z]{32,44}(?:pump)?)",
    re.IGNORECASE,
)
_DEX_URL = re.compile(
    rf"https?://(?:www\.)?dexscreener\.com/({_CHAIN_TOKEN})/"
    r"(0x[a-fA-F0-9]{40,64}|T[1-9A-HJ-NP-Za-km-z]{33}|[1-9A-HJ-NP-Za-km-z]{32,44})",
    re.IGNORECASE,
)
_BIRDEYE_URL = re.compile(
    r"https?://(?:www\.)?birdeye\.so/token/"
    r"(0x[a-fA-F0-9]{40,64}|[1-9A-HJ-NP-Za-km-z]{32,44})",
    re.IGNORECASE,
)
_SOLSCAN_URL = re.compile(
    r"https?://(?:www\.)?solscan\.io/token/([1-9A-HJ-NP-Za-km-z]{32,44})",
    re.IGNORECASE,
)
_TRONSCAN_URL = re.compile(
    r"https?://(?:www\.)?tronscan\.org/#/token20/(T[1-9A-HJ-NP-Za-km-z]{33})",
    re.IGNORECASE,
)

_CHAIN_ALIAS = {
    "bnb": "bsc",
    "binance": "bsc",
    "binance-smart-chain": "bsc",
    "ethereum": "eth",
    "solana": "sol",
    "solana-mainnet": "sol",
    "matic": "polygon",
    "trx": "tron",
    "avalanche": "avax",
    "optimism": "op",
    "arbitrum": "arb",
    "x-layer": "xlayer",
}

# 只把官网域名交给谷歌 s2 拉图标，避免直连官网被墙；下过一次就落在 data/chainicons/。
_CHAIN_SITES = {
    "sol": "solana.com",
    "base": "base.org",
    "bsc": "bnbchain.org",
    "eth": "ethereum.org",
    "robinhood": "robinhood.com",
    "arc": "arc.network",
    "tron": "tron.network",
    "ton": "ton.org",
    "sui": "sui.io",
    "polygon": "polygon.technology",
    "arb": "arbitrum.io",
    "avax": "avax.network",
    "op": "optimism.io",
    "blast": "blast.io",
    "monad": "monad.xyz",
    "linea": "linea.build",
    "scroll": "scroll.io",
    "zksync": "zksync.io",
    "sei": "sei.io",
    "mantle": "mantle.xyz",
    "ape": "apechain.com",
    "hyperevm": "hyperliquid.xyz",
    "plasma": "plasma.to",
    "xlayer": "www.okx.com",
}

# OpenAPI token/info 用全称；页面 URL 仍用短链名。
_GMGN_API_CHAIN = {
    "arb": "arbitrum",
    "arbitrum": "arbitrum",
    "eth": "eth",
    "ethereum": "eth",
    "bnb": "bsc",
    "binance": "bsc",
    "solana": "sol",
}

# 无链 search 没命中时按常见程度补搜。真正定链仍以 search 返回的 chain 为准，
# 绝不因为地址是 0x 开头就默认 BSC。
_EVM_SEARCH_CHAINS = (
    "bsc",
    "eth",
    "base",
    "arb",
    "robinhood",
    "polygon",
    "avax",
    "op",
    "blast",
    "monad",
    "linea",
    "scroll",
    "zksync",
    "sei",
    "mantle",
    "ape",
    "hyperevm",
    "plasma",
    "xlayer",
    "arc",
    "stable",
)


def _norm_chain(value: str | None) -> str:
    text = str(value or "").strip().lower()
    return _CHAIN_ALIAS.get(text, text)


def chain_favicon(name: str) -> tuple[str, str] | None:
    """谷歌网站图标接口。只放行表内链，避免做成开放代理；直连官网可能访问不到。"""
    key = _norm_chain(name)
    domain = _CHAIN_SITES.get(key)
    if not domain:
        return None
    url = f"https://www.google.com/s2/favicons?sz=64&domain={domain}"
    return url, f"{key}.png"


def allowed_chainicon_url(url: str) -> bool:
    parsed = urlsplit(str(url or ""))
    if parsed.scheme != "https":
        return False
    host = (parsed.hostname or "").lower()
    if host in {"www.google.com", "google.com"}:
        return parsed.path.startswith("/s2/favicons")
    return host == "gstatic.com" or host.endswith(".gstatic.com")


def gmgn_api_chain(value: str | None) -> str:
    text = _norm_chain(value)
    return _GMGN_API_CHAIN.get(text, text)


def candidate_chains(
    address: str,
    hint: str = "",
    *,
    resolved: bool = False,
    dex_chain: str = "",
) -> list[str]:
    """按地址形态给出 GMGN 探测顺序：已定链只留一条，EVM 按完整补搜顺序。"""
    kind = _kind_of(address, hint or dex_chain)
    ordered: list[str] = []

    def add(chain: str) -> None:
        mapped = gmgn_api_chain(chain)
        if mapped and mapped not in ordered:
            ordered.append(mapped)

    add(dex_chain)
    add(hint)
    if kind == "sol":
        add("sol")
        return ordered
    if kind == "tron":
        add("tron")
        return ordered
    if kind == "sui":
        add("sui")
        return ordered
    if kind == "ton":
        add("ton")
        return ordered
    if kind == "evm" and not resolved:
        for item in _EVM_SEARCH_CHAINS:
            add(item)
    return ordered


def _search_buckets(
    payload: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not isinstance(payload, dict):
        return [], []
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    if not isinstance(data, dict):
        return [], []
    coins = data.get("coins") or data.get("tokens") or data.get("list") or []
    wallets = data.get("wallets") or []
    return (
        [row for row in coins if isinstance(row, dict)],
        [row for row in wallets if isinstance(row, dict)],
    )


def parse_search(
    payload: dict[str, Any] | None, address: str
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """只认地址完全一致的 coin / wallet，避免把同名垃圾盘或钱包误当成代币。"""
    needle = call_key(str(address or ""))
    coins, wallets = _search_buckets(payload)
    if not needle:
        return [], []
    matched_coins = [
        row
        for row in coins
        if call_key(str(row.get("address") or row.get("token_address") or "")) == needle
    ]
    matched_wallets = [
        row for row in wallets if call_key(str(row.get("address") or "")) == needle
    ]
    return matched_coins, matched_wallets


def chain_from_search(payload: dict[str, Any] | None, address: str) -> str:
    coins, _wallets = parse_search(payload, address)
    if not coins:
        return ""
    return gmgn_api_chain(str(coins[0].get("chain") or coins[0].get("network") or ""))


def gmgn_address_url(chain: str, address: str) -> str:
    mapped = _norm_chain(chain)
    if mapped == "solana":
        mapped = "sol"
    if mapped in {"binance", "bnb"}:
        mapped = "bsc"
    if mapped:
        return f"https://gmgn.ai/{mapped}/address/{address}"
    return f"https://gmgn.ai/address/{address}"


def gmgn_token_url(chain: str, address: str) -> str:
    mapped = _norm_chain(chain) or "bsc"
    if mapped == "solana":
        mapped = "sol"
    if mapped in {"binance", "bnb"}:
        mapped = "bsc"
    return f"https://gmgn.ai/{mapped}/token/{address}"


def _kind_of(address: str, chain: str = "") -> str:
    text = str(address or "")
    mapped = _norm_chain(chain)
    if mapped in {"sol", "solana"} or text.endswith("pump"):
        return "sol"
    if mapped in {"tron", "trx"} or (text.startswith("T") and len(text) == 34):
        return "tron"
    if mapped == "sui" or (text.startswith("0x") and len(text) == 66):
        return "sui"
    if mapped == "ton" or text.startswith("EQ") or text.startswith("UQ"):
        return "ton"
    if text.startswith("0x"):
        return "evm"
    if mapped:
        return mapped
    return "sol"


def format_tax(value: Any) -> str:
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return "0%"
    if 0 < number <= 1:
        number *= 100
    text = f"{number:.1f}%".replace(".0%", "%")
    return text


def format_mcap(value: float) -> str:
    """市值 / 流动性统一用 K / M / B 表示（全站统一，不再用万 / 亿）。"""
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return "—"
    if number >= 1_000_000_000:
        return f"{number / 1_000_000_000:.2f}B"
    if number >= 1_000_000:
        return f"{number / 1_000_000:.2f}M"
    if number >= 1_000:
        return f"{number / 1_000:.2f}K"
    return f"{number:.2f}"


def extract_cas(text: str) -> list[dict[str, Any]]:
    """链接里的链作准；裸 EVM / Sui 先不定链。

    pump / 混排 base58 视为 Solana；T 开头 34 位视为 Tron。
    """

    source = str(text or "")
    hits: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()

    def add(address: str, *, kind: str = "", chain: str = "", resolved: bool = False) -> None:
        text_addr = str(address or "").strip()
        if not text_addr:
            return
        kind = kind or _kind_of(text_addr, chain)
        if kind in {"evm", "sui"}:
            stored = text_addr.lower()
        elif kind == "sol":
            stored = text_addr
        else:
            stored = text_addr
        address_key = call_key(stored)
        chain_key = _norm_chain(chain)
        if chain_key:
            key = (address_key, chain_key)
            # 先出现的是无链裸地址时，后续明确链链接把它升级掉。
            unresolved_key = (address_key, "")
            if unresolved_key in seen:
                seen.remove(unresolved_key)
                hits[:] = [
                    item
                    for item in hits
                    if not (
                        call_key(str(item.get("address") or "")) == address_key
                        and not _norm_chain(str(item.get("chain") or ""))
                    )
                ]
        else:
            if any(scope for found, scope in seen if found == address_key):
                return
            key = (address_key, "")
        if key in seen:
            return
        seen.add(key)
        hits.append(
            {
                "address": stored,
                "kind": kind,
                "chain": chain_key,
                "resolved": resolved,
            }
        )

    for match in _GMGN_URL.finditer(source):
        add(match.group(2), chain=_norm_chain(match.group(1)), resolved=True)
    for match in _DEBOT_URL.finditer(source):
        add(match.group(2), chain=_norm_chain(match.group(1)), resolved=True)
    for match in _DEX_URL.finditer(source):
        add(match.group(2), chain=_norm_chain(match.group(1)), resolved=True)
    for match in _BIRDEYE_URL.finditer(source):
        address = match.group(1)
        chain = "sol" if not address.startswith("0x") else ""
        add(address, chain=chain, resolved=bool(chain))
    for match in _SOLSCAN_URL.finditer(source):
        add(match.group(1), kind="sol", chain="sol", resolved=True)
    for match in _TRONSCAN_URL.finditer(source):
        add(match.group(1), kind="tron", chain="tron", resolved=True)
    for match in _SUI.finditer(source):
        add(match.group(0), kind="sui", chain="sui", resolved=True)
    for match in _EVM.finditer(source):
        add(match.group(0), kind="evm", chain="", resolved=False)
    for match in _TRON.finditer(source):
        add(match.group(0), kind="tron", chain="tron", resolved=True)
    for match in _TON.finditer(source):
        add(match.group(0), kind="ton", chain="ton", resolved=True)
    for match in _PUMP.finditer(source):
        add(match.group(0), kind="sol", chain="sol", resolved=True)
    for match in _SOL.finditer(source):
        address = match.group(0)
        if address.endswith("pump") or address.startswith("T"):
            continue
        add(address, kind="sol", chain="sol", resolved=True)
    return hits


def _from_pair(pair: dict[str, Any], address: str, hint: str) -> dict[str, Any]:
    chain = _norm_chain(str(pair.get("chainId") or hint or ""))
    base = pair.get("baseToken") if isinstance(pair.get("baseToken"), dict) else {}
    info = pair.get("info") if isinstance(pair.get("info"), dict) else {}
    quote = pair.get("quoteToken") if isinstance(pair.get("quoteToken"), dict) else {}
    token = base if call_key(str(base.get("address") or "")) == call_key(address) else quote
    if not token:
        token = base
    symbol = str(token.get("symbol") or "").strip() or "TOKEN"
    name = str(token.get("name") or symbol).strip()
    logo = str(info.get("imageUrl") or "").strip()
    market_cap = 0.0
    for key in ("marketCap", "fdv"):
        try:
            market_cap = float(pair.get(key) or 0)
        except (TypeError, ValueError):
            market_cap = 0.0
        if market_cap > 0:
            break
    liquidity = _pair_liquidity(pair)
    created = _unix_seconds(pair.get("pairCreatedAt"))
    return {
        "address": address,
        "chain": chain or hint or "",
        "symbol": symbol,
        "name": name,
        "logo": logo,
        "marketCap": market_cap,
        "marketCapText": format_mcap(market_cap) if market_cap else "—",
        "marketCapSource": "dexscreener" if market_cap else "",
        "priceUsd": str(pair.get("priceUsd") or ""),
        "url": gmgn_token_url(chain or hint or "bsc", address),
        "source": "dexscreener",
        "twitter": "",
        "website": "",
        "telegram": "",
        "buyTax": "",
        "sellTax": "",
        "honeypot": "",
        "openSource": "",
        "renounced": "",
        "top10": "",
        "launchpad": "",
        "liquidity": liquidity,
        "liquidityText": format_mcap(liquidity) if liquidity else "—",
        "holders": 0,
        "createdAt": created,
        # DexScreener 的交易对创建时间就是该币进入外盘交易的时间。
        "launchAt": created,
        "launchSource": "dexscreener" if created else "",
        "securityStatus": "",
        "securityCheckedAt": 0,
    }


def _gmgn_headers(api_key: str) -> dict[str, str]:
    return {
        "X-APIKEY": api_key,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


_GMGN_CLI = os.environ.get("WECHAT_FEED_GMGN_CLI", "gmgn-cli")
_GMGN_CLI_TIMEOUT = 25.0
# launchd 起的服务 PATH 很干净（只有 /usr/bin:/bin:…），既找不到 gmgn-cli，
# 也让它的 shebang（#!/usr/bin/env node）找不到 node。这里补几个常见装法的位置。
_CLI_EXTRA_PATH = ("/opt/homebrew/bin", "/usr/local/bin", str(Path.home() / ".npm-global/bin"))


def _cli_path() -> str:
    """gmgn-cli 的绝对路径；找不到就原样返回，让它按 PATH 去试。"""
    found = shutil.which(_GMGN_CLI)
    if found:
        return found
    for folder in _CLI_EXTRA_PATH:
        candidate = Path(folder) / _GMGN_CLI
        if candidate.is_file():
            return str(candidate)
    return _GMGN_CLI


def _cli_env() -> dict[str, str]:
    env = dict(os.environ)
    path = [part for part in env.get("PATH", "").split(os.pathsep) if part]
    for folder in _CLI_EXTRA_PATH:
        if folder not in path:
            path.append(folder)
    env["PATH"] = os.pathsep.join(path)
    return env


def _safe_chain_arg(chain: str) -> str:
    """交给 gmgn-cli 的链名（--chain 的值）。

    链名有一部分是从第三方返回里拿的，直接拼进命令行不妥：以 `-` 开头的字符串
    可能被当成另一个开关。这里只放行"字母数字下划线短横"，其余一律不用。
    """
    text = str(chain or "").strip()
    if not text or text.startswith("-"):
        return ""
    return text if re.fullmatch(r"[A-Za-z0-9_-]{1,20}", text) else ""


async def _cli_capture(*args: str) -> tuple[int, str, str] | None:
    """跑一次 gmgn-cli，返回 (退出码, stdout, stderr)。没装这个命令就返回 None。

    为什么要绕这一道：GMGN 前面挂着 Cloudflare，它按客户端指纹拦人 ——
    实测同一把 Key，curl 和 node 能过，Python(httpx) 直接吃 403 拦截页。
    直连永远进不去，所以能跑 gmgn-cli 就走它（它自己管 Key，我们这边不碰）。
    """
    try:
        proc = await asyncio.create_subprocess_exec(
            _cli_path(),
            *args,
            env=_cli_env(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except (FileNotFoundError, NotImplementedError):
        return None
    try:
        out, _err = await asyncio.wait_for(proc.communicate(), timeout=_GMGN_CLI_TIMEOUT)
    except TimeoutError:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        try:
            await proc.wait()
        except Exception:  # noqa: BLE001 - 已经被回收 / 平台差异都不影响主流程
            pass
        return None
    except asyncio.CancelledError:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        try:
            await proc.wait()
        except Exception:  # noqa: BLE001 - 已经退出时忽略回收错误
            pass
        raise
    return (
        int(proc.returncode or 0),
        out.decode("utf-8", "replace"),
        _err.decode("utf-8", "replace"),
    )


def _unwrap(payload: Any) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    if payload.get("code") in (0, "0"):
        data = payload.get("data")
        return data if isinstance(data, dict) else None
    if "symbol" in payload or "logo" in payload:
        return payload
    return None


def _from_gmgn(
    info: dict[str, Any],
    security: dict[str, Any] | None,
    chain: str,
    address: str,
) -> dict[str, Any]:
    price_obj = info.get("price") if isinstance(info.get("price"), dict) else {}
    link = info.get("link") if isinstance(info.get("link"), dict) else {}
    try:
        price = float(price_obj.get("price") or 0)
    except (TypeError, ValueError):
        price = 0.0
    try:
        supply = float(info.get("circulating_supply") or info.get("total_supply") or 0)
    except (TypeError, ValueError):
        supply = 0.0
    market_cap = price * supply if price and supply else 0.0
    if not market_cap:
        # 有的返回只给 market_cap / usd_market_cap，不给 supply；别把市值丢成 0。
        market_cap = _num(info.get("market_cap") or info.get("usd_market_cap"))
    try:
        liquidity = float(info.get("liquidity") or 0)
    except (TypeError, ValueError):
        liquidity = 0.0
    has_security = isinstance(security, dict)
    security_checked_at = int(time.time()) if has_security else 0
    security = security or {}
    created = _unix_seconds(info.get("creation_timestamp"))
    # GMGN 有些环境返回毫秒；金狗榜按秒做 24h 比较，不能原样透传。
    launch_at = _unix_seconds(info.get("open_timestamp"))
    holders = 0
    try:
        holders = int(info.get("holder_count") or 0)
    except (TypeError, ValueError):
        holders = 0
    # 底池：当前池子有多少钱 + 是哪个池子 + 开盘时池子多大（meme 交易里这两个都看）
    pool = info.get("pool") if isinstance(info.get("pool"), dict) else {}
    pool_type = str(pool.get("exchange") or info.get("pool_type") or "").strip()
    initial_liquidity = _num(pool.get("initial_liquidity"))
    pool_quote = _pool_quote(info)
    top10 = security.get("top_10_holder_rate")
    top10_text = ""
    try:
        if top10 is not None and str(top10) != "":
            rate = float(top10)
            if rate <= 1:
                rate *= 100
            top10_text = f"{rate:.1f}%".replace(".0%", "%")
    except (TypeError, ValueError):
        top10_text = ""
    logo = str(info.get("logo") or "").strip()
    return {
        "address": address,
        "chain": chain,
        "symbol": str(info.get("symbol") or "").strip() or "TOKEN",
        "name": str(info.get("name") or info.get("symbol") or "").strip(),
        "logo": logo,
        "marketCap": market_cap,
        "marketCapText": format_mcap(market_cap) if market_cap else "—",
        "marketCapSource": "gmgn" if market_cap else "",
        "priceUsd": str(price_obj.get("price") or ""),
        "circulatingSupply": supply,
        # 保留 ATH 字段兼容既有数据；排行榜的峰值不能用它，因为高点可能早于喊单。
        "athPrice": _num(info.get("ath_price")),
        "url": gmgn_token_url(chain or "bsc", address),
        "source": "gmgn",
        "twitter": str(link.get("twitter_username") or "").strip(),
        "website": str(link.get("website") or "").strip(),
        "telegram": str(link.get("telegram") or "").strip(),
        "buyTax": (
            format_tax(security.get("buy_tax"))
            if has_security and security.get("buy_tax") not in (None, "")
            else ""
        ),
        "sellTax": (
            format_tax(security.get("sell_tax"))
            if has_security and security.get("sell_tax") not in (None, "")
            else ""
        ),
        # 字段名两边不一样：REST 给 is_honeypot / owner_renounced，
        # CLI 给 is_honeypot(bool) / open_source(1) / is_renounced(bool) / renounced(1)。
        "honeypot": _yesno(security.get("is_honeypot", security.get("honeypot"))),
        "openSource": _yesno(security.get("open_source", security.get("is_open_source"))),
        "renounced": _yesno(
            security.get("is_renounced", security.get("owner_renounced", security.get("renounced")))
        ),
        "top10": top10_text,
        "launchpad": str(info.get("launchpad_platform") or info.get("launchpad") or "").strip(),
        "liquidity": liquidity,
        "liquidityText": format_mcap(liquidity) if liquidity else "—",
        "poolType": pool_type,
        "poolQuote": pool_quote,
        "initialLiquidity": initial_liquidity,
        "initialLiquidityText": format_mcap(initial_liquidity) if initial_liquidity else "",
        "holders": holders,
        "createdAt": created,
        "launchAt": launch_at,
        "launchSource": "gmgn" if launch_at else "",
        "securityStatus": (
            _security_status(
                _yesno(security.get("is_honeypot", security.get("honeypot")))
            )
            if has_security
            else "pending"
        ),
        "securityCheckedAt": security_checked_at,
    }


# 池子拿什么币计价（底池币种）。GMGN 大多直接给 quote_symbol（SOL / BNB / USDT，
# 也可能是股票代币 FXIon、BNCB 这种）；少数把成对标签放在 exchange（"淡人/FXIon"）。
_WRAPPED_NATIVE = {
    "WBNB": "BNB",
    "WSOL": "SOL",
    "WETH": "ETH",
    "WAVAX": "AVAX",
    "WTRX": "TRX",
    "WHYPE": "HYPE",
    "WSEI": "SEI",
    "WMNT": "MNT",
}


def _pool_quote(info: dict[str, Any]) -> str:
    pool = info.get("pool") if isinstance(info.get("pool"), dict) else {}
    quote = str(pool.get("quote_symbol") or "").strip()
    if not quote:
        exchange = str(pool.get("exchange") or "")
        if "/" in exchange:
            quote = exchange.rsplit("/", 1)[-1].strip()
    return _WRAPPED_NATIVE.get(quote.upper(), quote)


def _gmgn_info_usable(info: Any) -> bool:
    """错误链的 token/info 会返回只有 address 的全空占位，不能当成命中。"""
    if not isinstance(info, dict):
        return False
    price = info.get("price")
    price_value = _num(price.get("price")) if isinstance(price, dict) else _num(price)
    return bool(
        str(info.get("symbol") or "").strip()
        or str(info.get("name") or "").strip()
        or price_value > 0
        or _num(
            info.get("market_cap")
            or info.get("usd_market_cap")
            or info.get("mcp")
        )
        > 0
        or _num(info.get("liquidity")) > 0
    )


def _token_data_usable(item: dict[str, Any]) -> bool:
    symbol = str(item.get("symbol") or "").strip()
    return bool(
        (symbol and symbol.upper() != "TOKEN")
        or str(item.get("name") or "").strip()
        or _num(item.get("marketCap")) > 0
        or _num(item.get("priceUsd")) > 0
        or _num(item.get("liquidity")) > 0
    )


def needs_token_refresh(card: dict[str, Any]) -> bool:
    """这张卡的代币数据要不要重新查一遍。

    "够新"的标准：来源是 GMGN，而且带着本次新加的 `poolQuote` 键（底池币种）——
    这个键是这一版才开始写的，之前存下来的老数据没有，所以升级后会被自动补一遍。
    钱包卡不用再查。
    """
    if not (card.get("cas") or []):
        return False
    raw = card.get("tokenCards") or []
    if not raw:
        return True
    tokens = [item for item in raw if item.get("kind") != "wallet"]
    if not tokens:
        return False
    if any(item.get("localCached") for item in tokens):
        return True
    if any(not _token_data_usable(item) for item in tokens):
        return True
    return any(
        not str(item.get("source") or "").startswith("gmgn")
        or "poolQuote" not in item
        or (
            _num(item.get("liquidity")) > 0
            and not str(item.get("poolQuote") or "").strip()
        )
        for item in tokens
    )


def needs_security_refresh(card: dict[str, Any]) -> bool:
    """卡片基础 token 数据已齐时，是否需要单独补一次安全状态。"""
    for item in card.get("tokenCards") or []:
        if not isinstance(item, dict) or item.get("kind") == "wallet":
            continue
        if not item.get("address") or not item.get("chain"):
            continue
        if not str(item.get("source") or "").startswith("gmgn"):
            continue
        if int(_num(item.get("securityCheckedAt"))) <= 0:
            return True
    return False


def _num(value: Any, default: float = 0.0) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return default


def _pair_liquidity(pair: dict[str, Any]) -> float:
    liquidity = pair.get("liquidity")
    return _num(liquidity.get("usd") if isinstance(liquidity, dict) else liquidity)


def _pair_volume(pair: dict[str, Any]) -> float:
    volume = pair.get("volume")
    return _num(volume.get("h24") if isinstance(volume, dict) else volume)


def _yesno(value: Any) -> str:
    """安全字段统一成 yes / no。
    三种写法都见过：REST 的 "yes"/"no"、CLI 的 true/false、CLI 的 1/0。"""
    if value is None or value == "":
        return ""
    text = str(value).strip().lower()
    if text in {"yes", "true", "1"}:
        return "yes"
    if text in {"no", "false", "0"}:
        return "no"
    return ""


def _security_status(honeypot: str) -> str:
    if honeypot == "no":
        return "safe"
    if honeypot == "yes":
        return "danger"
    return "unknown"


def _security_verdict(security: dict[str, Any] | None) -> dict[str, Any]:
    verdict: dict[str, Any] = {
        "honeypot": "",
        "sellTax": 0.0,
        "status": "unknown",
        "checkedAt": int(time.time()),
    }
    if not isinstance(security, dict):
        return verdict
    verdict["honeypot"] = _yesno(
        security.get("is_honeypot", security.get("honeypot"))
    )
    try:
        tax = float(security.get("sell_tax") or 0)
    except (TypeError, ValueError):
        tax = 0.0
    if 0 < tax <= 1:
        tax *= 100
    verdict["sellTax"] = round(tax, 2)
    verdict["status"] = _security_status(str(verdict["honeypot"]))
    return verdict


def _goplus_security_verdict(
    payload: object, address: str
) -> dict[str, Any]:
    """把 GoPlus 的 0/1 字符串结论规范成内部 honeypot 口径。

    只有 GoPlus 明确给出 0（否）或 1（是）时才返回结果；接口失败、缺字段或
    合约不在返回中仍保持未知，不能因为字段是空字符串就当成安全。
    """
    if not isinstance(payload, dict) or payload.get("code") not in (1, "1"):
        return {}
    result = payload.get("result")
    if not isinstance(result, dict):
        return {}
    wanted = str(address or "").strip().lower()
    row = None
    for key, value in result.items():
        if str(key).lower() == wanted and isinstance(value, dict):
            row = value
            break
    if row is None:
        return {}
    honeypot = _yesno(row.get("is_honeypot"))
    cannot_sell = _yesno(row.get("cannot_sell_all"))
    if cannot_sell == "yes":
        honeypot = "yes"
    if honeypot not in {"yes", "no"}:
        return {}
    try:
        tax = float(row.get("sell_tax") or 0)
    except (TypeError, ValueError):
        tax = 0.0
    if 0 < tax <= 1:
        tax *= 100
    return {
        "honeypot": honeypot,
        "sellTax": round(tax, 2),
        "status": _security_status(honeypot),
        "source": "goplus",
    }


def _unix_seconds(value: Any) -> int:
    number = _num(value)
    if number >= 1_000_000_000_000:
        number /= 1000
    return int(number) if number > 0 else 0


def _best_coin(coins: list[dict[str, Any]]) -> dict[str, Any]:
    return max(coins, key=lambda row: _num(row.get("liquidity")))


def _from_search(row: dict[str, Any], address: str) -> dict[str, Any]:
    chain = gmgn_api_chain(str(row.get("chain") or row.get("network") or ""))
    price = _num(row.get("price"))
    liquidity = _num(row.get("liquidity"))
    market_cap = _num(
        row.get("market_cap") or row.get("usd_market_cap") or row.get("mcp")
    )
    holders = int(_num(row.get("holder_count")))
    created = _unix_seconds(row.get("created_at") or row.get("creation_timestamp"))
    launch_at = _unix_seconds(row.get("open_timestamp"))
    honeypot_text = _yesno(row.get("is_honeypot"))
    logo = str(row.get("logo") or "").strip()
    link = row.get("token_link") if isinstance(row.get("token_link"), dict) else {}
    twitter = str(
        row.get("twitter") or row.get("twitter_username") or link.get("twitter_username") or ""
    ).strip()
    website = str(row.get("website") or link.get("website") or "").strip()
    telegram = str(row.get("telegram") or link.get("telegram") or "").strip()
    return {
        "address": address,
        "chain": chain,
        "symbol": str(row.get("symbol") or "").strip() or "TOKEN",
        "name": str(row.get("name") or row.get("symbol") or "").strip(),
        "logo": logo,
        "marketCap": market_cap,
        "marketCapText": format_mcap(market_cap) if market_cap else "—",
        "priceUsd": str(row.get("price") or "") if price else "",
        "url": gmgn_token_url(chain or "bsc", address),
        "source": "gmgn-search",
        "twitter": twitter,
        "website": website,
        "telegram": telegram,
        "buyTax": format_tax(row.get("buy_tax")) if row.get("buy_tax") not in (None, "") else "",
        "sellTax": format_tax(row.get("sell_tax")) if row.get("sell_tax") not in (None, "") else "",
        "honeypot": honeypot_text,
        "openSource": "",
        "renounced": "",
        "top10": "",
        "launchpad": str(row.get("launchpad_platform") or row.get("launchpad") or "").strip(),
        "liquidity": liquidity,
        "liquidityText": format_mcap(liquidity) if liquidity else "—",
        "holders": holders,
        "createdAt": created,
        "launchAt": launch_at,
        "launchSource": "gmgn" if launch_at else "",
        "securityStatus": _security_status(honeypot_text),
        "securityCheckedAt": int(time.time()) if honeypot_text in {"yes", "no"} else 0,
    }


def _from_wallet(address: str, wallets: list[dict[str, Any]]) -> dict[str, Any]:
    by_chain: dict[str, dict[str, Any]] = {}
    for row in wallets:
        chain = gmgn_api_chain(str(row.get("chain") or ""))
        if chain and chain not in by_chain:
            by_chain[chain] = row
    ordered: list[dict[str, Any]] = []
    for chain in ("eth", "bsc", "robinhood"):
        if chain in by_chain:
            ordered.append(by_chain[chain])
    for row in wallets:
        if row not in ordered:
            ordered.append(row)
    top = ordered[0] if ordered else {}
    chain = gmgn_api_chain(str(top.get("chain") or ""))
    chains: list[str] = []
    for row in wallets:
        item = gmgn_api_chain(str(row.get("chain") or ""))
        if item and item not in chains:
            chains.append(item)
    name = str(top.get("twitter_name") or top.get("ens") or top.get("remark_name") or "").strip()
    twitter = str(top.get("twitter_username") or "").strip()
    return {
        "address": address,
        "chain": chain,
        "chains": chains,
        "symbol": "",
        "name": name or "钱包地址",
        "kind": "wallet",
        "note": "这是钱包地址，不是代币合约",
        "logo": str(top.get("avatar") or "").strip(),
        "marketCap": 0,
        "marketCapText": "—",
        "priceUsd": "",
        "url": gmgn_address_url(chain, address),
        "source": "gmgn-wallet",
        "twitter": twitter,
        "website": "",
        "telegram": "",
        "buyTax": "",
        "sellTax": "",
        "honeypot": "",
        "openSource": "",
        "renounced": "",
        "top10": "",
        "launchpad": "",
        "liquidity": 0,
        "liquidityText": "—",
        "holders": 0,
        "createdAt": 0,
        "launchAt": 0,
        "launchSource": "",
        "securityStatus": "",
        "securityCheckedAt": 0,
    }


def _unresolved(address: str, hint: str) -> dict[str, Any]:
    return {
        "address": address,
        "chain": hint,
        "symbol": "",
        "name": "",
        "logo": "",
        "marketCap": 0,
        "marketCapText": "—",
        "priceUsd": "",
        "url": gmgn_token_url(hint, address) if hint else "",
        "source": "unresolved",
        "twitter": "",
        "website": "",
        "telegram": "",
        "buyTax": "",
        "sellTax": "",
        "honeypot": "",
        "openSource": "",
        "renounced": "",
        "top10": "",
        "launchpad": "",
        "liquidity": 0,
        "liquidityText": "—",
        "holders": 0,
        "createdAt": 0,
        "launchAt": 0,
        "launchSource": "",
        "securityStatus": "",
        "securityCheckedAt": 0,
    }


# 免费套餐每秒可用权重 5，每次调用按接口权重扣，见 GMGN OpenAPI 限频规则。
_GMGN_WEIGHTS = {
    "/v1/token/info": 1,
    "/v1/token/security": 1,
    "/v1/token/pool": 1,
    "/v1/token/holders": 5,
    "/v1/token/traders": 5,
    "/v1/market/search": 1,
}
_CACHE_TTL = 60.0
_CACHE_MAX = 2000
# 排行榜的轻查询（只要价格 / 市值）单独缓存：一次刷新按钮按需补候选，
# 60 秒内重复打开面板就直接用缓存。
_QUICK_TTL = 60.0
_QUICK_MAX = 800
# 历史峰值只按 5 分钟周期刷新；普通 CA 查询写入后，短期榜单刷新直接复用。
_KLINE_TTL = 5 * 60.0
_KLINE_MAX = 400
# 同一时间最多抓 8 条 K 线。连接池和外部行情源都能承受这个并发，
# 再多只会让补峰、异动轮询和手动查询互相排队，最后一起吃 PoolTimeout。
_KLINE_REQUEST_LIMIT = 8
_KLINE_CONNECT_ATTEMPTS = 2
_KLINE_CONNECT_RETRY_DELAY = 0.25
# K 线源连续失败时短暂熔断。补峰是增强项，不能继续让几十个地址逐个
# 白等超时，把排行榜的首屏结果一起拖住。
_KLINE_FAIL_THRESHOLD = 3
_KLINE_QUIET_SECONDS = 120.0
_GMGN_CLI_ATTEMPTS = 2
_GMGN_CLI_RETRY_DELAY = 0.2
# 所有行情 HTTP（K 线、GMGN 直连、Dex）共用这个逻辑闸门。它必须小于
# httpx 的 32 连接上限，给连接复用和代理留余量，避免再落到 PoolTimeout。
_MARKET_REQUEST_LIMIT = 20
# 异动轮询按 15 秒节拍运行；缓存必须短于节拍，否则看似提速仍会复用上一轮行情。
_KLINE_NOW_TTL = 12.0
# 点刷新时也留个地板：同一批地址 60 秒内不重复打
_QUICK_FRESH_FLOOR = 60.0
# 行情查询失败后别在下一轮立刻重打；GMGN 短暂异常时，整榜几十个地址
# 反复重试会把一次普通失败升级成限频。这里只挡短时间，过了仍会重试。
_QUICK_FAIL_TTL = 45.0
# 明确安全/貔貅判定的信任窗口：12 小时内不重复查询。
_HONEYPOT_TTL = 12 * 3600
_HONEYPOT_MAX = 5000
# “未确认”本身也是有效结果：保留短缓存，避免每次刷新都把同一批币重查一遍。
_SECURITY_UNKNOWN_TTL = 15 * 60.0
_SECURITY_SAVE_INTERVAL = 5.0
# GMGN 对部分 EVM 币会返回 honeypot=-1/null。GoPlus 作为明确结论的
# 备用源补位；并发限制得低一点，避免一次补几十条未知结果时触发限流。
_SECURITY_FALLBACK_LIMIT = 4
_GOPLUS_CHAIN_IDS = {
    "eth": "1",
    "bsc": "56",
    "polygon": "137",
    "base": "8453",
    "arb": "42161",
    "op": "10",
    "avax": "43114",
    "xlayer": "196",
}
# DexScreener 在有些网络里整段不可达（DNS 被污染）。连续失败几次就先静默一段时间，
# 否则每个合约都要白等一次超时，日志也会被同样的报错刷满。
_DEX_FAIL_THRESHOLD = 3
_DEX_QUIET_SECONDS = 600.0
_INTERACTIVE_GMGN: ContextVar[bool] = ContextVar(
    "interactive_gmgn",
    default=False,
)
_QUEUE_PRIORITY_GMGN: ContextVar[bool] = ContextVar(
    "queue_priority_gmgn",
    default=False,
)
_GMGN_ONLY: ContextVar[bool] = ContextVar(
    "gmgn_only",
    default=False,
)
_KLINE_PLATFORM = {
    "bsc": "bsc",
    "eth": "ethereum",
    "base": "base",
    "sol": "solana",
    "arb": "arbitrum",
    "hyperevm": "hyperevm",
    "robinhood": "robinhood",
    "arc": "arc",
    "stable": "stable",
}
# 上游单次最多约 500 根 K 线。按发现后的时间跨度放粗粒度，避免长窗口被截断；
# 每个区间的 high 仍是区间内真实最高值，而不是某一次瞬时采样。
_KLINE_INTERVALS = (
    (6 * 3600, 60, "1min"),
    (24 * 3600, 300, "5min"),
    (3 * 24 * 3600, 900, "15min"),
    (12 * 24 * 3600, 3600, "1h"),
    (14 * 24 * 3600, 4 * 3600, "4h"),
)


def _search_covers_card(token: dict[str, Any] | None) -> bool:
    """search 已有链、代号和市值时，不再打 token/info。"""
    if not token:
        return False
    if not str(token.get("chain") or "").strip():
        return False
    if not str(token.get("symbol") or "").strip():
        return False
    return _num(token.get("marketCap")) > 0


def kline_supported(chain: str) -> bool:
    """这条链能不能用市值 K 线补峰。"""
    return _norm_chain(chain) in _KLINE_PLATFORM


def _kline_interval(span_seconds: int) -> tuple[int, str]:
    span = max(1, int(span_seconds))
    for max_span, seconds, name in _KLINE_INTERVALS:
        if span <= max_span:
            return seconds, name
    _max_span, seconds, name = _KLINE_INTERVALS[-1]
    return seconds, name


def _kline_mcap_peak(payload: object, *, since: int, until: int) -> dict[str, Any]:
    """从市值 K 线中取起点落在窗口内的最高值。"""
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("data")
    if not isinstance(rows, list):
        return {}
    best_mcap = 0.0
    best_at = 0
    since_ms = int(since) * 1000
    until_ms = int(until) * 1000
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            high = float(row[1] or 0)
            stamp_ms = int(row[5] or 0)
        except (TypeError, ValueError):
            continue
        if stamp_ms < since_ms or stamp_ms > until_ms:
            continue
        if high > best_mcap:
            best_mcap = high
            best_at = stamp_ms // 1000
    if best_mcap <= 0 or best_at <= 0:
        return {}
    return {"mcap": best_mcap, "at": best_at}


def _kline_mcap_first(payload: object, *, since: int, until: int) -> dict[str, Any]:
    """取起点落在窗口内的第一根有效 K 线开盘市值。"""
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("data")
    if not isinstance(rows, list):
        return {}
    first_mcap = 0.0
    first_at = 0
    since_ms = int(since) * 1000
    until_ms = int(until) * 1000
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            mcap = float(row[0] or 0)
            stamp_ms = int(row[5] or 0)
        except (TypeError, ValueError):
            continue
        if stamp_ms < since_ms or stamp_ms > until_ms or mcap <= 0:
            continue
        if first_at == 0 or stamp_ms < first_at:
            first_mcap = mcap
            first_at = stamp_ms
    if first_mcap <= 0 or first_at <= 0:
        return {}
    return {"mcap": first_mcap, "at": first_at // 1000}


def _kline_mcap_latest(payload: object, *, since: int, until: int) -> dict[str, Any]:
    """取窗口内最后一根 K 线的收盘市值，用于低频现价轮询。"""
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("data")
    if not isinstance(rows, list):
        return {}
    latest_mcap = 0.0
    latest_at = 0
    since_ms = int(since) * 1000
    until_ms = int(until) * 1000
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            mcap = float(row[3] or 0)
            stamp_ms = int(row[5] or 0)
        except (TypeError, ValueError):
            continue
        if stamp_ms < since_ms or stamp_ms > until_ms or mcap <= 0:
            continue
        if stamp_ms > latest_at:
            latest_mcap = mcap
            latest_at = stamp_ms
    if latest_mcap <= 0 or latest_at <= 0:
        return {}
    return {"mcap": latest_mcap, "at": latest_at // 1000}


def _kline_overlap_peak(
    payload: object,
    *,
    since: int,
    until: int,
    interval_seconds: int,
) -> dict[str, Any]:
    """取与窗口有交集的最粗粒度 K 线高点。

    上游返回的首根 K 线可能从发现时间之前开始；这里先允许它参与，随后再用
    1 分钟线核验那根 K 线，避免把发现前的 ATH 混进来。
    """
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("data")
    if not isinstance(rows, list):
        return {}
    best_mcap = 0.0
    best_at = 0
    since_ms = int(since) * 1000
    until_ms = int(until) * 1000
    duration_ms = max(1, int(interval_seconds)) * 1000
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            high = float(row[1] or 0)
            stamp_ms = int(row[5] or 0)
        except (TypeError, ValueError):
            continue
        if stamp_ms > until_ms or stamp_ms + duration_ms <= since_ms:
            continue
        if high > best_mcap:
            best_mcap = high
            best_at = stamp_ms // 1000
    if best_mcap <= 0 or best_at <= 0:
        return {}
    return {"mcap": best_mcap, "at": best_at}


def _kline_overlap_first(
    payload: object,
    *,
    since: int,
    until: int,
    interval_seconds: int,
) -> dict[str, Any]:
    """取与窗口相交的最早一根粗 K 线开盘值，供后续 1 分钟线核验。"""
    if not isinstance(payload, dict):
        return {}
    rows = payload.get("data")
    if not isinstance(rows, list):
        return {}
    first_mcap = 0.0
    first_at = 0
    since_ms = int(since) * 1000
    until_ms = int(until) * 1000
    duration_ms = max(1, int(interval_seconds)) * 1000
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            mcap = float(row[0] or 0)
            stamp_ms = int(row[5] or 0)
        except (TypeError, ValueError):
            continue
        if stamp_ms > until_ms or stamp_ms + duration_ms <= since_ms or mcap <= 0:
            continue
        if first_at == 0 or stamp_ms < first_at:
            first_mcap = mcap
            first_at = stamp_ms
    if first_mcap <= 0 or first_at <= 0:
        return {}
    return {"mcap": first_mcap, "at": first_at // 1000}


def _plan_weight() -> int:
    try:
        rate = max(1, int(os.environ.get("WECHAT_FEED_GMGN_RATE") or 5))
    except ValueError:
        rate = 5
    # GMGN 免费套餐官方是 5 权重/秒（Token Info / Security / Pool 各 1，
    # Holders / Traders 各 5）。默认只按 20%（1/秒）跑：实测 2–3/秒连续
    # 二十几次就会升级成封 IP 5 分钟（排行榜/启动补数据都踩过）。
    return max(1, int(rate * 0.2))


class RateWindow:
    """1 秒滑动窗口内已用权重不超过上限。"""

    def __init__(self, limit: int, window: float = 1.0) -> None:
        self.limit = limit
        self.window = window
        self._used: deque[tuple[float, int]] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self, weight: int) -> None:
        weight = min(weight, self.limit)
        async with self._lock:
            while True:
                now = time.monotonic()
                while self._used and now - self._used[0][0] >= self.window:
                    self._used.popleft()
                if sum(item[1] for item in self._used) + weight <= self.limit:
                    self._used.append((now, weight))
                    return
                await asyncio.sleep(self.window - (now - self._used[0][0]) + 0.01)

    def penalize(self, seconds: float) -> None:
        """被 429 后把窗口占满一段时间。"""
        self._used.append((time.monotonic() + seconds - self.window, self.limit))

    def record(self, weight: int) -> None:
        """立即占用额度但不等待，供手动查询插队使用。"""
        self._used.append((time.monotonic(), min(weight, self.limit)))


class PriorityGate:
    """有界执行位，高优先级请求可以越过已排队的后台任务。"""

    def __init__(self, limit: int = 1, *, priority_reserve: int = 0) -> None:
        self._condition = asyncio.Condition()
        self._limit = max(1, int(limit))
        self._background_limit = max(
            1,
            self._limit - max(0, int(priority_reserve)),
        )
        self._active = 0
        self._high_waiting = 0

    @asynccontextmanager
    async def slot(self, *, priority: bool = False):
        counted = priority
        if priority:
            self._high_waiting += 1
        try:
            async with self._condition:
                while self._active >= self._limit or (
                    not priority
                    and (
                        self._high_waiting
                        or self._active >= self._background_limit
                    )
                ):
                    await self._condition.wait()
                self._active += 1
                if priority:
                    self._high_waiting -= 1
                    counted = False
            try:
                yield
            finally:
                async with self._condition:
                    self._active -= 1
                    self._condition.notify_all()
        finally:
            if counted:
                async with self._condition:
                    self._high_waiting -= 1
                    self._condition.notify_all()


class EnrichmentTaskSupervisor:
    """有界、可追踪的卡片补全任务池；实时消息与历史回填分开限流。"""

    def __init__(self) -> None:
        # 实时卡片不排队等历史任务，但仍保留一个很高的防失控上限。
        self._live_limit = asyncio.Semaphore(64)
        self._backfill_limit = asyncio.Semaphore(4)
        self._tasks: set[asyncio.Task[None]] = set()
        self._keys: set[str] = set()
        self._closing = False

    def submit(
        self,
        coroutine: Coroutine[Any, Any, None],
        *,
        priority: str = "backfill",
        key: str = "",
    ) -> asyncio.Task[None] | None:
        if self._closing or (key and key in self._keys):
            coroutine.close()
            return None
        semaphore = self._live_limit if priority == "live" else self._backfill_limit

        async def guarded() -> None:
            try:
                async with semaphore:
                    await coroutine
            finally:
                if key:
                    self._keys.discard(key)

        task = asyncio.create_task(guarded())
        self._tasks.add(task)
        if key:
            self._keys.add(key)

        def done(finished: asyncio.Task[None]) -> None:
            self._tasks.discard(finished)
            if key:
                self._keys.discard(key)
            if not finished.cancelled():
                finished.exception()

        task.add_done_callback(done)
        return task

    async def close(self) -> None:
        self._closing = True
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()
        self._keys.clear()


class TokenIndex:
    def __init__(
        self,
        key_provider: Callable[[], str] | None = None,
        calls_path: Path | None = None,
        blocked_provider: Callable[[], set[str]] | None = None,
        security_path: Path | None = None,
        surge_path: Path | None = None,
        chain_reader: Callable[[str], dict[str, Any]] | None = None,
        chain_writer: Callable[[str, str, str], None] | None = None,
    ) -> None:
        self._key_provider = key_provider or (lambda: "")
        self._chain_reader = chain_reader
        self._chain_writer = chain_writer
        # 「不看此CA」名单：屏蔽掉的地址不查行情，卡片本来就不显示，别白烧配额
        self._blocked_provider = blocked_provider or (lambda: set())
        self._cache: dict[str, tuple[float, dict[str, Any] | None]] = {}
        self._quick: dict[str, tuple[float, dict[str, Any]]] = {}
        self._quick_miss: dict[str, float] = {}
        self._kline: dict[str, tuple[float, dict[str, Any]]] = {}
        self._kline_first: dict[str, tuple[float, dict[str, Any]]] = {}
        self._kline_now: dict[str, tuple[float, dict[str, Any]]] = {}
        self._quick_inflight: dict[str, asyncio.Task[dict[str, Any]]] = {}
        self._security_inflight: dict[str, asyncio.Task[dict[str, Any]]] = {}
        self._resolve_inflight: dict[str, dict[str, Any]] = {}
        self._inflight_waiters: dict[int, int] = {}
        self._honeypot_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self._security_retry_after: dict[str, float] = {}
        # 貔貅 / 卖出税判定落盘：重启之后不用再一个一个重查（重启时的批量请求
        # 本来就是最容易把 GMGN 打到限频的动作）
        self._security_path = Path(security_path) if security_path else None
        self._security_saved_at = 0.0
        self._security_dirty = False
        self._security_flush_handle: asyncio.TimerHandle | None = None
        self._security_flush_loop: asyncio.AbstractEventLoop | None = None
        self._load_security()
        self._lock = asyncio.Lock()
        self._rate = RateWindow(_plan_weight())
        # 速率窗口只限制“什么时候开始”，不限制已经启动的 gmgn-cli 进程数。
        # 多个进程同时飞行时，一个进程收到 RATE_LIMIT 后，其它进程会继续
        # 撞上去，把 10 秒警告续成 5 分钟封禁。GMGN 查询统一单并发。
        self._gmgn_slot = PriorityGate()
        # K 线共享一个更宽的有界通道；不能在 httpx 连接池里无限排队。
        # 永远给手动 CA 查询留 2 个 K 线执行位。异动和补峰可以并发，
        # 但不能把所有在途请求占满后让正常查询等它们超时。
        self._kline_slot = PriorityGate(
            limit=_KLINE_REQUEST_LIMIT,
            priority_reserve=2,
        )
        self._kline_fails = 0
        self._kline_quiet_until = 0.0
        self._kline_quiet_reported = False
        # 总闸门只做公平限流。这里再用优先级会让大量卡片补全把 Dex/榜单
        # 一直挡在门外；真正的交互优先交给上面的 K 线闸门处理。
        self._market_slot = asyncio.Semaphore(_MARKET_REQUEST_LIMIT)
        self._security_fallback_slot = asyncio.Semaphore(
            _SECURITY_FALLBACK_LIMIT
        )
        self._enrichment_tasks = EnrichmentTaskSupervisor()
        self._priority_active = 0
        self._gmgn_cooldown = 0.0
        # 合约首发记录：算"再次出现时涨了几倍"用
        self.calls = CallIndex(calls_path)
        # 10 分钟异动轮询的上次提醒时间和市值
        self.surge = SurgeIndex(surge_path)
        self._dex_fails = 0
        self._dex_quiet_until = 0.0
        self._dex_reported = False
        self._dex_last_error = ""
        self._cli_ready: bool | None = None
        self._cli_ready_lock = asyncio.Lock()

    def _client(self) -> httpx.AsyncClient:
        return market_http_client()

    def _kline_quiet(self) -> bool:
        now = time.time()
        if not self._kline_quiet_until:
            return False
        if now < self._kline_quiet_until:
            return True
        self._kline_quiet_until = 0.0
        self._kline_quiet_reported = False
        self._kline_fails = 0
        return False

    def _note_kline_failure(self, exc: BaseException) -> None:
        self._kline_fails += 1
        if self._kline_fails < _KLINE_FAIL_THRESHOLD:
            return
        self._kline_quiet_until = time.time() + _KLINE_QUIET_SECONDS
        if not self._kline_quiet_reported:
            self._kline_quiet_reported = True
            logger.info(
                "K 线源连续失败（{}），暂停补峰 {} 秒；榜单先使用本地快照",
                type(exc).__name__,
                int(_KLINE_QUIET_SECONDS),
            )

    def _note_kline_success(self) -> None:
        self._kline_fails = 0
        self._kline_quiet_reported = False

    async def _kline_json(self, url: str, *, timeout: float) -> object:
        """抓一条 K 线；连接失败时退避后重试一次，HTTP 错误不重试。"""
        if self._kline_quiet():
            return {}
        priority = _INTERACTIVE_GMGN.get() or _QUEUE_PRIORITY_GMGN.get()
        try:
            for attempt in range(_KLINE_CONNECT_ATTEMPTS):
                try:
                    # 先抢 K 线执行位，再占总连接位。反过来的话，排在 K 线
                    # 闸门外的任务会先占满总名额，导致 GMGN/Dex 也没连接可用。
                    async with self._kline_slot.slot(priority=priority):
                        async with self._market_slot:
                            response = await market_http_client().get(
                                url, timeout=timeout
                            )
                    response.raise_for_status()
                    payload = response.json()
                    self._note_kline_success()
                    return payload
                except (httpx.ConnectError, httpx.ConnectTimeout):
                    if attempt + 1 >= _KLINE_CONNECT_ATTEMPTS:
                        raise
                    await asyncio.sleep(_KLINE_CONNECT_RETRY_DELAY * (attempt + 1))
        except Exception as exc:
            self._note_kline_failure(exc)
            raise
        raise RuntimeError("K 线请求未执行")

    @asynccontextmanager
    async def interactive(self):
        """手动插入查询优先于后台补卡、补峰和排行榜。"""
        token = _INTERACTIVE_GMGN.set(True)
        priority = _QUEUE_PRIORITY_GMGN.set(True)
        self._priority_active += 1
        try:
            yield
        finally:
            self._priority_active = max(0, self._priority_active - 1)
            _QUEUE_PRIORITY_GMGN.reset(priority)
            _INTERACTIVE_GMGN.reset(token)

    @asynccontextmanager
    async def prioritized(self):
        """消息卡片和手动刷新优先排队，但仍走正常 GMGN 速率限制。"""
        token = _QUEUE_PRIORITY_GMGN.set(True)
        self._priority_active += 1
        try:
            yield
        finally:
            self._priority_active = max(0, self._priority_active - 1)
            _QUEUE_PRIORITY_GMGN.reset(token)

    @asynccontextmanager
    async def gmgn_only(self):
        """信息流卡片只认 GMGN；Dex 只留给其他调用方兜底。"""
        token = _GMGN_ONLY.set(True)
        try:
            yield
        finally:
            _GMGN_ONLY.reset(token)

    @property
    def priority_active(self) -> bool:
        """是否有消息卡片、手动查询等交互请求正在使用高优先级通道。"""
        return self._priority_active > 0

    def schedule_enrichment(
        self,
        coroutine: Coroutine[Any, Any, None],
        *,
        priority: str = "backfill",
        key: str = "",
    ) -> asyncio.Task[None] | None:
        return self._enrichment_tasks.submit(
            coroutine,
            priority=priority,
            key=key,
        )

    async def close_enrichment_tasks(self) -> None:
        await self._enrichment_tasks.close()

    def has_key(self) -> bool:
        """配没配 GMGN Key。没配的话 GMGN 那几个接口一律不会打。"""
        return bool(str(self._key_provider() or "").strip())

    async def ready(self) -> bool:
        """GMGN 这条路通不通：自己配了 Key，或者本机有 gmgn-cli。"""
        if self.has_key():
            return True
        return await self._cli_ready_check()

    @property
    def cli_ready(self) -> bool:
        return bool(self._cli_ready)

    async def _cli_ready_check(self) -> bool:
        """探一次本机有没有 gmgn-cli（有就走它，绕开 Cloudflare）。"""
        if self._cli_ready is not None:
            return bool(self._cli_ready)
        async with self._cli_ready_lock:
            if self._cli_ready is None:
                probe = await _cli_capture("--version")
                self._cli_ready = bool(probe) and probe[0] == 0
                if self._cli_ready:
                    logger.info("GMGN 走本机 gmgn-cli 取数（Python 直连会被 Cloudflare 拦）")
        return bool(self._cli_ready)

    async def _cli_call(self, weight: int, *args: str) -> dict[str, Any] | None:
        """跑一次 gmgn-cli 并解析 JSON。

        每次调用都是一个独立进程，CLI 自己的限速器在两次调用之间没有记忆 ——
        所以**限频必须由我们这边管**（启动时重补 160 张卡片就是这么把 IP 打到
        被 GMGN 封 5 分钟的）。另外收到限频要停手：封禁期间每发一次请求都会把
        封禁续 5 分钟。
        """
        if time.time() < self._gmgn_cooldown:
            return None
        interactive = _INTERACTIVE_GMGN.get()
        priority = interactive or _QUEUE_PRIORITY_GMGN.get()
        async with self._gmgn_slot.slot(priority=priority):
            # 等待速率窗口或前一个进程期间，别的请求可能已经触发封禁。
            # 拿到唯一执行位后必须再查一次，避免排队请求继续撞上去。
            if time.time() < self._gmgn_cooldown:
                return None
            if interactive:
                self._rate.record(weight)
            else:
                await self._rate.acquire(weight)
            if time.time() < self._gmgn_cooldown:
                return None
            result = await _cli_capture(*args)
            if result is None:
                return None
            code, out, err = result
            if code != 0:
                text = f"{err} {out}"
                if "RATE_LIMIT" in text:
                    wait = 300.0 if "BANNED" in text else 60.0
                    self._gmgn_cooldown = max(self._gmgn_cooldown, time.time() + wait)
                    logger.info("GMGN 限频（gmgn-cli），先停 {} 秒", int(wait))
                return None
            try:
                loaded = json.loads(out)
            except json.JSONDecodeError:
                return None
            return loaded if isinstance(loaded, dict) else None

    def _remember(self, key: str, value: dict[str, Any] | None) -> None:
        now = time.time()
        self._cache[key] = (now, value)
        if len(self._cache) <= _CACHE_MAX:
            return
        for stale in [k for k, (at, _) in self._cache.items() if now - at >= _CACHE_TTL]:
            del self._cache[stale]
        while len(self._cache) > _CACHE_MAX:
            del self._cache[next(iter(self._cache))]

    async def _singleflight(
        self,
        registry: dict[str, asyncio.Task[dict[str, Any]]],
        key: str,
        loader: Callable[[], Awaitable[dict[str, Any]]],
        *,
        cancel_on_abandon: bool = False,
    ) -> dict[str, Any]:
        """同一地址的并发查询共用一个上游请求，避免重复扣 GMGN 权重。"""
        task = registry.get(key)
        if task is None:
            task = asyncio.create_task(loader())
            registry[key] = task
        task_id = id(task)
        self._inflight_waiters[task_id] = self._inflight_waiters.get(task_id, 0) + 1
        try:
            return dict(await asyncio.shield(task))
        finally:
            remaining = max(0, self._inflight_waiters.get(task_id, 1) - 1)
            if remaining:
                self._inflight_waiters[task_id] = remaining
            else:
                self._inflight_waiters.pop(task_id, None)
                if cancel_on_abandon and not task.done():
                    if registry.get(key) is task:
                        registry.pop(key, None)
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            if registry.get(key) is task and task.done():
                registry.pop(key, None)

    # ---------- 貔貅判定落盘 ----------

    def _load_security(self) -> None:
        if self._security_path is None:
            return
        try:
            raw = json.loads(self._security_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(raw, dict):
            return
        now = time.time()
        for key, item in raw.items():
            if not isinstance(item, dict):
                continue
            try:
                at = float(item.get("at") or 0)
                tax = float(item.get("sellTax") or 0)
            except (TypeError, ValueError):
                continue
            honeypot = str(item.get("honeypot") or "")
            known = honeypot in {"yes", "no"}
            if not known and item.get("checked") is not True:
                # 旧版本可能把失败的空判定写进了文件；新版本才把“已查但未知”
                # 明确写成 checked=true。
                continue
            ttl = _HONEYPOT_TTL if known else _SECURITY_UNKNOWN_TTL
            if now - at > ttl:
                continue
            self._honeypot_cache[str(key)] = (
                at,
                {
                    "honeypot": honeypot,
                    "sellTax": tax,
                    "status": str(item.get("status") or _security_status(honeypot)),
                    "checkedAt": int(at),
                },
            )

    def _prune_security(self, now: float | None = None) -> None:
        """清掉过期的貔貅判定，并给运行内存一个硬上限。"""
        stamp = now or time.time()
        for key, (at, value) in list(self._honeypot_cache.items()):
            ttl = (
                _HONEYPOT_TTL
                if str(value.get("honeypot") or "") in {"yes", "no"}
                else _SECURITY_UNKNOWN_TTL
            )
            if at < stamp - ttl:
                self._honeypot_cache.pop(key, None)
        for key, retry_after in list(self._security_retry_after.items()):
            if retry_after <= stamp:
                self._security_retry_after.pop(key, None)
        while len(self._honeypot_cache) > _HONEYPOT_MAX:
            self._honeypot_cache.pop(next(iter(self._honeypot_cache)), None)
        while len(self._security_retry_after) > _HONEYPOT_MAX:
            self._security_retry_after.pop(next(iter(self._security_retry_after)), None)

    def prune(self) -> None:
        self._prune_security()

    def _save_security(self, *, force: bool = False) -> None:
        if self._security_path is None:
            return
        now = time.time()
        if force:
            self._cancel_security_flush()
        elif now - self._security_saved_at < _SECURITY_SAVE_INTERVAL:
            self._security_dirty = True
            self._schedule_security_flush(
                _SECURITY_SAVE_INTERVAL - (now - self._security_saved_at)
            )
            return
        self._prune_security(now)
        payload = {
            key: {"at": int(at), "checked": True, **value}
            for key, (at, value) in self._honeypot_cache.items()
        }
        try:
            self._security_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._security_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            tmp.chmod(0o600)
            tmp.replace(self._security_path)
        except OSError:
            self._security_dirty = True
            return
        self._security_dirty = False
        self._security_saved_at = now

    def _cancel_security_flush(self) -> None:
        if self._security_flush_handle is not None:
            self._security_flush_handle.cancel()
        self._security_flush_handle = None
        self._security_flush_loop = None

    def _schedule_security_flush(self, delay: float) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if (
            self._security_flush_handle is not None
            and self._security_flush_loop is loop
            and not self._security_flush_handle.cancelled()
            and not loop.is_closed()
        ):
            return
        self._cancel_security_flush()

        def flush() -> None:
            if self._security_flush_handle is not handle:
                return
            self._security_flush_handle = None
            self._security_flush_loop = None
            if self._security_dirty:
                self._save_security(force=True)

        handle = loop.call_later(max(0.01, float(delay)), flush)
        self._security_flush_handle = handle
        self._security_flush_loop = loop

    def flush(self) -> None:
        """退出前把没落盘的判定写下去。"""
        self._cancel_security_flush()
        if self._security_dirty:
            self._save_security(force=True)

    def cooling(self) -> int:
        """GMGN 还在限频冷却里的话，返回还要等多少秒。"""
        return max(0, int(self._gmgn_cooldown - time.time()))

    def cached_security_verdict(
        self, address: str, chain: str
    ) -> dict[str, Any] | None:
        """只读安全缓存，不触发上游请求；供排行榜判断本次查询预算。"""
        key = f"{_norm_chain(chain)}:{call_key(address)}"
        cached = self._honeypot_cache.get(key)
        if not cached:
            return None
        at, value = cached
        ttl = (
            _HONEYPOT_TTL
            if str(value.get("honeypot") or "") in {"yes", "no"}
            else _SECURITY_UNKNOWN_TTL
        )
        if time.time() - at > ttl:
            return None
        return dict(value)

    def cached_quick(
        self, address: str, chain: str
    ) -> dict[str, Any] | None:
        """读取排行榜轻行情缓存；允许过期，只供热榜纯本地重建使用。"""
        key = f"{_norm_chain(chain)}:{call_key(address)}"
        cached = self._quick.get(key)
        return dict(cached[1]) if cached else None

    def _remember_security(
        self,
        address: str,
        chain: str,
        security: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """正常 CA 查询已经拿到的安全结果直接登记，榜单不再重复查。"""
        verdict = _security_verdict(security)
        key = f"{_norm_chain(chain)}:{call_key(address)}"
        checked = float(verdict.pop("checkedAt")) or time.time()
        self._honeypot_cache[key] = (checked, verdict)
        self._security_retry_after.pop(key, None)
        self._save_security()
        return dict(verdict)

    async def resolve_many(
        self,
        cas: list[dict[str, Any]],
        on_partial: Callable[[list[dict[str, Any]]], None] | None = None,
    ) -> list[dict[str, Any]]:
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return []
        slots: list[dict[str, Any] | None] = [None] * len(cas)

        def emit() -> None:
            if on_partial is None:
                return
            ready = [item for item in slots if item is not None]
            if ready:
                on_partial(ready)

        async def one(index: int, item: dict[str, Any]) -> None:
            def partial(token: dict[str, Any]) -> None:
                slots[index] = token
                emit()

            slots[index] = await self.resolve_one(item, on_partial=partial)
            emit()

        results = await asyncio.gather(
            *[one(index, item) for index, item in enumerate(cas)],
            return_exceptions=True,
        )
        for item, result in zip(cas, results, strict=True):
            if isinstance(result, Exception):
                logger.info(
                    "单个 CA 补全失败 {}: {}",
                    str(item.get("address") or "")[:10],
                    type(result).__name__,
                )
        return [item for item in slots if item is not None]

    async def resolve_one(
        self,
        item: dict[str, Any],
        on_partial: Callable[[dict[str, Any]], None] | None = None,
        *,
        force: bool = False,
    ) -> dict[str, Any] | None:
        address = str(item.get("address") or "").strip()
        if not address:
            return None
        if call_key(address) in self._blocked_provider():
            return None
        # 同一个 EVM 地址可能同时出现在 BSC / ETH；缓存必须把链也算进去。
        strict_gmgn = _GMGN_ONLY.get()
        base_key = (
            f"{_norm_chain(str(item.get('chain') or ''))}:{call_key(address)}"
        )
        cache_key = f"{base_key}|gmgn" if strict_gmgn else base_key
        if not force:
            async with self._lock:
                for cached_key in (
                    (cache_key, base_key) if strict_gmgn else (cache_key,)
                ):
                    cached = self._cache.get(cached_key)
                    if not cached or time.time() - cached[0] >= _CACHE_TTL:
                        continue
                    value = cached[1]
                    if strict_gmgn and isinstance(value, dict):
                        if (
                            value.get("kind") != "wallet"
                            and not str(value.get("source") or "").startswith("gmgn")
                        ):
                            continue
                    return dict(value) if isinstance(value, dict) else None

        state = self._resolve_inflight.get(cache_key)
        if state is None or state["task"].done():
            state = {"callbacks": []}
            self._resolve_inflight[cache_key] = state

            def broadcast(token: dict[str, Any]) -> None:
                for callback in list(state["callbacks"]):
                    try:
                        callback(token)
                    except Exception as exc:  # noqa: BLE001 - 单张卡失败不连累其它等待者
                        logger.info(
                            "CA 局部结果派发失败 {}: {}",
                            address[:10],
                            type(exc).__name__,
                        )

            async def load() -> dict[str, Any] | None:
                looked = await self._fetch(
                    address,
                    str(item.get("chain") or ""),
                    bool(item.get("resolved")),
                    on_partial=broadcast,
                )
                if (
                    isinstance(looked, dict)
                    and looked.get("kind") != "wallet"
                    and looked.get("chain")
                    and _token_data_usable(looked)
                    and str(looked.get("source") or "").startswith("gmgn")
                    and self._chain_writer is not None
                ):
                    try:
                        await asyncio.to_thread(
                            self._chain_writer,
                            str(looked.get("address") or address),
                            str(looked.get("chain") or ""),
                            str(looked.get("source") or ""),
                        )
                    except Exception as exc:  # noqa: BLE001 - 链缓存失败不能影响本次查询
                        logger.info(
                            "CA 链缓存写入失败 {}: {}",
                            address[:10],
                            type(exc).__name__,
                        )
                if (
                    isinstance(looked, dict)
                    and looked.get("kind") != "wallet"
                    and (
                        _num(looked.get("marketCap")) > 0
                        or _num(looked.get("priceUsd")) > 0
                    )
                ):
                    # marketCap 是抓取时的快照，不是消息创建时的快照。这个时间用于
                    # 判断它能不能作为“首次发现”的基准；缺了它就会把后来补到的
                    # 实时市值错误地挂到几小时前的首发消息上。
                    looked = {**looked, "quoteAt": int(time.time())}
                async with self._lock:
                    self._remember(cache_key, looked)
                    if isinstance(looked, dict):
                        resolved_base_key = (
                            f"{_norm_chain(str(looked.get('chain') or ''))}:"
                            f"{call_key(str(looked.get('address') or address))}"
                        )
                        authoritative = (
                            looked.get("kind") == "wallet"
                            or str(looked.get("source") or "").startswith("gmgn")
                        )
                        resolved_keys = {
                            (
                                f"{resolved_base_key}|gmgn"
                                if strict_gmgn
                                else resolved_base_key
                            )
                        }
                        if not strict_gmgn or authoritative:
                            resolved_keys.add(resolved_base_key)
                        for resolved_key in resolved_keys:
                            if resolved_key != cache_key:
                                self._remember(resolved_key, looked)
                return looked

            task = asyncio.create_task(load())
            state["task"] = task

            def cleanup(done: asyncio.Task[dict[str, Any] | None]) -> None:
                if self._resolve_inflight.get(cache_key) is state:
                    self._resolve_inflight.pop(cache_key, None)
                if not done.cancelled():
                    done.exception()

            task.add_done_callback(cleanup)

        if on_partial is not None:
            state["callbacks"].append(on_partial)
        try:
            looked = await asyncio.shield(state["task"])
            return dict(looked) if isinstance(looked, dict) else None
        finally:
            if on_partial is not None:
                try:
                    state["callbacks"].remove(on_partial)
                except ValueError:
                    pass

    async def quick_stats(
        self,
        address: str,
        chain: str,
        *,
        fresh: bool = False,
        force: bool = False,
        cancel_on_abandon: bool = False,
        include_diagnostic: bool = False,
    ) -> dict[str, Any]:
        """排行榜 / 异动轮询要的一次轻查询：现价 / 市值。

        跟 resolve_one 不一样：不搜链、不查安全，只打一次 `token info`
        （链从卡片上带过来）。缓存 60 秒 —— 实时榜的刷新按钮就是靠它，
        一次刷新最多几十个请求，连着点也打不爆配额。GMGN 不可用时走
        DexScreener 兜底。
        """
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return {"error": "token_disabled"} if include_diagnostic else {}
        addr = str(address or "").strip()
        net = _norm_chain(chain)
        if not addr or not net:
            return (
                {"error": "invalid_address_or_chain"}
                if include_diagnostic
                else {}
            )
        key = f"{net}:{call_key(addr)}"
        now = time.time()
        cached = self._quick.get(key)
        # fresh 留 60 秒地板；按钮触发的 force 才是真正绕过所有缓存。
        if not force and cached and now - cached[0] < (
            _QUICK_FRESH_FLOOR if fresh else _QUICK_TTL
        ):
            return dict(cached[1])
        retry_after = self._quick_miss.get(key, 0.0)
        if not force and retry_after > now:
            return dict(cached[1]) if cached else {}
        if self.cooling():
            if cached:
                return dict(cached[1])
            # 冷却期间仍可用不占 GMGN 权重的行情源补现价。安全结论另算，
            # 卡片上已经确认安全的币依然能正常进榜。
            token = await self._dexscreener(addr, net)
            if not isinstance(token, dict) or not _token_data_usable(token):
                dex_detail = (
                    f"dexscreener_{self._dex_last_error}"
                    if self._dex_last_error
                    else "dexscreener_no_pair"
                )
                return (
                    {
                        "error": f"gmgn_cooldown；{dex_detail}"
                    }
                    if include_diagnostic
                    else {}
                )
            stats = self._stats_from_token(token)
            self._quick[key] = (time.time(), stats)
            return dict(stats)

        async def load() -> dict[str, Any]:
            api_chain = _safe_chain_arg(gmgn_api_chain(net))
            if api_chain and await self._cli_ready_check():
                info = await self._cli_call(
                    1, "token", "info", "--chain", api_chain, "--address", addr
                )
            else:
                info = await self._gmgn_get("/v1/token/info", net, addr)
            used_gmgn = _gmgn_info_usable(info)
            if used_gmgn:
                token = _from_gmgn(info, None, net, addr)
            else:
                # GMGN 不可用时用 DexScreener 兜底，至少让异动轮询/榜单还有现价。
                token = await self._dexscreener(addr, net)
            if (
                used_gmgn
                and isinstance(token, dict)
                and _token_data_usable(token)
                and not _num(token.get("marketCap"))
            ):
                # GMGN 只回了代号/价格、没算市值时也补一次；异动判断必须有市值。
                fallback = await self._dexscreener(addr, net)
                if isinstance(fallback, dict) and _num(fallback.get("marketCap")):
                    gmgn = token
                    token = {
                        **fallback,
                        "symbol": str(gmgn.get("symbol") or fallback.get("symbol") or ""),
                        "name": str(gmgn.get("name") or fallback.get("name") or ""),
                        # 金狗榜必须用 GMGN 的外盘发射时间；Dex 的
                        # pairCreatedAt 是候选池创建时间，不能覆盖它。
                        "launchAt": _unix_seconds(gmgn.get("launchAt")),
                        "createdAt": _unix_seconds(
                            gmgn.get("createdAt") or fallback.get("createdAt")
                        ),
                        "source": "gmgn+dexscreener",
                    }
            if not isinstance(token, dict) or not _token_data_usable(token):
                failed_at = time.time()
                self._quick_miss[key] = failed_at + _QUICK_FAIL_TTL
                while len(self._quick_miss) > _QUICK_MAX:
                    self._quick_miss.pop(next(iter(self._quick_miss)), None)
                if cached:
                    return dict(cached[1])
                dex_detail = (
                    f"dexscreener_{self._dex_last_error}"
                    if self._dex_last_error
                    else "dexscreener_no_pair"
                )
                return (
                    {
                        "error": f"gmgn_token_info_missing；{dex_detail}"
                    }
                    if include_diagnostic
                    else {}
                )
            stats = self._stats_from_token(token)
            stamp = time.time()
            self._quick_miss.pop(key, None)
            if len(self._quick) > _QUICK_MAX:
                for stale in [
                    item_key
                    for item_key, (at, _) in self._quick.items()
                    if stamp - at >= _QUICK_TTL
                ]:
                    self._quick.pop(stale, None)
                while len(self._quick) > _QUICK_MAX:
                    self._quick.pop(next(iter(self._quick)), None)
            self._quick[key] = (stamp, stats)
            out = dict(stats)
            if include_diagnostic and _num(out.get("mcap")) <= 0:
                out["error"] = "market_cap_missing"
            return out

        return await self._singleflight(
            self._quick_inflight,
            key,
            load,
            cancel_on_abandon=cancel_on_abandon,
        )

    async def surge_confirm_stats(
        self,
        address: str,
        chain: str,
    ) -> dict[str, Any]:
        """异动命中后的二次确认；必须绕过排行榜的短期缓存。"""
        return await self.quick_stats(address, chain, force=True)

    @staticmethod
    def _stats_from_token(token: dict[str, Any]) -> dict[str, Any]:
        """把完整 token 卡压成排行榜需要的轻量行情。"""
        return {
            "price": _num(token.get("priceUsd")),
            "mcap": _num(token.get("marketCap")),
            "ath": _num(token.get("athPrice")),
            "liquidity": _num(token.get("liquidity")),
            "symbol": str(token.get("symbol") or ""),
            "name": str(token.get("name") or ""),
            "poolQuote": str(token.get("poolQuote") or ""),
            "poolType": str(token.get("poolType") or ""),
            "launchpad": str(token.get("launchpad") or ""),
            "launchAt": _unix_seconds(token.get("launchAt")),
            "launchSource": str(token.get("launchSource") or ""),
            "source": str(token.get("source") or ""),
            "marketCapSource": str(token.get("marketCapSource") or ""),
            "circulatingSupply": _num(token.get("circulatingSupply")),
            "securityStatus": str(token.get("securityStatus") or ""),
            "securityCheckedAt": int(_num(token.get("securityCheckedAt"))),
        }

    async def prime_quick(
        self,
        items: list[tuple[str, str]],
        *,
        fresh: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """用 DexScreener 批量预热排行榜行情，避免逐个消耗 GMGN 权重。

        DexScreener 单次最多查 30 个地址。只写入市值有效的行情；查不到的地址
        仍由 quick_stats 按原有顺序回退 GMGN。
        """
        ready: dict[str, dict[str, Any]] = {}
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return ready
        now = time.time()
        wanted: dict[str, tuple[str, str]] = {}
        for address, chain in items:
            addr = str(address or "").strip()
            net = _norm_chain(chain)
            key = f"{net}:{call_key(addr)}"
            if not addr or not net:
                continue
            cached = self._quick.get(key)
            if cached and now - cached[0] < (
                _QUICK_FRESH_FLOOR if fresh else _QUICK_TTL
            ):
                ready[key] = dict(cached[1])
                continue
            wanted[key] = (addr, net)
        if not wanted:
            return ready

        pairs: list[dict[str, Any]] = []
        by_chain: dict[str, list[str]] = {}
        for address, net in wanted.values():
            by_chain.setdefault(net, []).append(address)
        for net, chain_addresses in by_chain.items():
            unique = list(dict.fromkeys(chain_addresses))
            for offset in range(0, len(unique), 30):
                chunk = unique[offset : offset + 30]
                chain_pairs = await self._dex_pairs_on_chain(
                    net, chunk, timeout=4.0
                )
                if chain_pairs:
                    pairs.extend(chain_pairs)
                else:
                    pairs.extend(await self._dex_pairs(chunk, timeout=4.0))
        if not pairs:
            return ready
        best: dict[str, tuple[tuple[int, float, float, int], dict[str, Any]]] = {}
        for pair in pairs:
            base = pair.get("baseToken") if isinstance(pair, dict) else None
            if not isinstance(base, dict):
                continue
            address = str(base.get("address") or "")
            net = _norm_chain(str(pair.get("chainId") or ""))
            key = f"{net}:{call_key(address)}"
            if key not in wanted or _num(pair.get("marketCap") or pair.get("fdv")) <= 0:
                continue
            liquidity = _pair_liquidity(pair)
            volume = _pair_volume(pair)
            created = _unix_seconds(pair.get("pairCreatedAt"))
            # 迁移币经常同时挂着没有流动性的旧 pumpfun 池和当前 AMM 池。
            # 先看是否有真实流动性，再看流动性、24h 成交额，最后才看创建时间。
            score = (1 if liquidity > 0 else 0, liquidity, volume, created)
            previous = best.get(key)
            if previous is None or score > previous[0]:
                best[key] = (score, pair)

        stamp = time.time()
        for key, (_score, pair) in best.items():
            address, net = wanted[key]
            token = _from_pair(pair, address, net)
            if not isinstance(token, dict) or _num(token.get("marketCap")) <= 0:
                continue
            if not _token_data_usable(token):
                continue
            supply = 0.0
            cached_token = self._cache.get(key)
            if cached_token and isinstance(cached_token[1], dict):
                supply = _num(cached_token[1].get("circulatingSupply"))
            if not supply:
                previous_quick = self._quick.get(key)
                if previous_quick:
                    supply = _num(previous_quick[1].get("circulatingSupply"))
            price = _num(token.get("priceUsd"))
            if supply > 0 and price > 0:
                token = {
                    **token,
                    "circulatingSupply": supply,
                    "marketCap": price * supply,
                    "marketCapText": format_mcap(price * supply),
                    "marketCapSource": "dex_price_x_supply",
                }
            self._quick[key] = (stamp, self._stats_from_token(token))
            self._quick_miss.pop(key, None)
            ready[key] = dict(self._quick[key][1])
        while len(self._quick) > _QUICK_MAX:
            self._quick.pop(next(iter(self._quick)), None)
        return ready

    async def kline_mcap_now(self, address: str, chain: str) -> dict[str, Any]:
        """低频轮询用的当前市值：走 K 线数据源，不消耗 GMGN OpenAPI 权重。"""
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return {}
        addr = str(address or "").strip()
        net = _norm_chain(chain)
        platform = _KLINE_PLATFORM.get(net)
        if not addr or not platform:
            return {}
        key = f"{platform}:{call_key(addr)}"
        stamp = time.time()
        cached = self._kline_now.get(key)
        if cached and stamp - cached[0] < _KLINE_NOW_TTL:
            return dict(cached[1])

        end = int(stamp)
        start = end - 4 * 60
        params = {
            "platform": platform,
            "address": addr,
            "interval": "1min",
            "from": start * 1000,
            "to": end * 1000,
            "pm": "m",
        }
        request_url = (
            "https://dquery.sintral.io/u-kline/v1/k-line/candles?"
            f"{urlencode(params)}"
        )
        try:
            payload = await self._kline_json(request_url, timeout=5.0)
            latest = _kline_mcap_latest(payload, since=start, until=end)
        except Exception as exc:  # noqa: BLE001 - 现价 K 线失败时保留上一份缓存
            logger.info("现价 K 线失败 {}: {}", addr[:10], type(exc).__name__)
            if cached:
                # 可以临时返回旧值，但不能把旧值的时间戳续成“刚抓到的”。
                # 否则每次失败都会让同一份旧行情看起来永久新鲜。
                return dict(cached[1])
            latest = {}
        self._kline_now[key] = (stamp, latest)
        if len(self._kline_now) > _KLINE_MAX:
            for stale in [
                item_key
                for item_key, (at, _) in self._kline_now.items()
                if stamp - at >= _KLINE_NOW_TTL
            ]:
                self._kline_now.pop(stale, None)
            while len(self._kline_now) > _KLINE_MAX:
                self._kline_now.pop(next(iter(self._kline_now)), None)
        return dict(latest)

    async def kline_mcap_peak(
        self,
        address: str,
        chain: str,
        *,
        since: int,
        until: int | None = None,
    ) -> dict[str, Any]:
        """首次喊单后的市值 K 线最高点，用于修正离散采样漏掉的高点。

        短窗口用 1 分钟线；长窗口先按跨度取 5m / 15m / 1h / 4h，
        再回到候选区间用 1 分钟线核验。这样 14 天窗口也不会被上游
        单次约 500 根 K 线的上限截断。
        """
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return {}
        addr = str(address or "").strip()
        net = _norm_chain(chain)
        platform = _KLINE_PLATFORM.get(net)
        start = max(0, int(since or 0))
        end = int(until if until is not None else time.time())
        if not addr or not platform or start <= 0 or end < start:
            if not addr or not platform:
                return {"error": "invalid_request_or_unsupported_chain"}
            return {"error": "invalid_time_window"}
        key = f"{platform}:{call_key(addr)}:{start}:{end // int(_KLINE_TTL)}"
        now = time.time()
        cached = self._kline.get(key)
        if cached and now - cached[0] < _KLINE_TTL:
            return dict(cached[1])
        interval_seconds, interval = _kline_interval(end - start)

        async def fetch(interval_name: str, left: int, right: int) -> object:
            params = {
                "platform": platform,
                "address": addr,
                "interval": interval_name,
                "from": left * 1000,
                "to": right * 1000,
                "pm": "m",
            }
            request_url = (
                "https://dquery.sintral.io/u-kline/v1/k-line/candles?"
                f"{urlencode(params)}"
            )
            return await self._kline_json(request_url, timeout=8.0)

        try:
            payload = await fetch(interval, start, end)
            coarse: dict[str, Any] = {}
            if interval_seconds <= 60:
                # 上游会把 from 向下取整到分钟。那根线可能横跨首发时刻，
                # high 里混有首发前价格，不能直接拿来当发现后峰值。
                peak = _kline_mcap_peak(payload, since=start, until=end)
            else:
                coarse = _kline_overlap_peak(
                    payload,
                    since=start,
                    until=end,
                    interval_seconds=interval_seconds,
                )
                peak = coarse
            if interval_seconds > 60 and coarse:
                coarse_at = int(coarse["at"])
                # 从粗 K 线自己的起点取整分钟数据，再用严格 since 过滤；
                # 首根若跨过发现时间，这样既不会漏掉发现后的部分，也不会吃进发现前的高点。
                fine_start = coarse_at
                fine_end = min(end, coarse_at + interval_seconds)
                fine = _kline_mcap_peak(
                    await fetch("1min", fine_start, fine_end),
                    since=start,
                    until=fine_end,
                )
                # 首根粗 K 线可能有一部分早于“首次发现”；那根只信 1 分钟核验值。
                if coarse_at >= start:
                    peak = max((coarse, fine), key=lambda item: _num(item.get("mcap")))
                else:
                    peak = fine
        except Exception as exc:  # noqa: BLE001 - K 线失败时继续用本地采样峰值
            logger.info("市值 K 线失败 {}: {}", addr[:10], type(exc).__name__)
            peak = {}
        if len(self._kline) > _KLINE_MAX:
            for stale in [
                item_key
                for item_key, (at, _value) in self._kline.items()
                if now - at >= _KLINE_TTL
            ]:
                self._kline.pop(stale, None)
            while len(self._kline) > _KLINE_MAX:
                self._kline.pop(next(iter(self._kline)), None)
        self._kline[key] = (now, peak)
        return dict(peak)

    async def kline_mcap_first(
        self,
        address: str,
        chain: str,
        *,
        since: int,
        until: int | None = None,
    ) -> dict[str, Any]:
        """发现后最早的有效市值，用于回补首发时没拿到行情的基准。"""
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return {"error": "token_disabled"}
        addr = str(address or "").strip()
        net = _norm_chain(chain)
        platform = _KLINE_PLATFORM.get(net)
        start = max(0, int(since or 0))
        end = int(until if until is not None else time.time())
        if not addr:
            return {"error": "invalid_address"}
        if not platform:
            return {"error": "unsupported_chain"}
        if start <= 0 or end < start:
            return {"error": "invalid_time_window"}
        key = f"{platform}:{call_key(addr)}:{start}:{end // int(_KLINE_TTL)}"
        now = time.time()
        cached = self._kline_first.get(key)
        if cached and now - cached[0] < _KLINE_TTL:
            return dict(cached[1])
        interval_seconds, interval = _kline_interval(end - start)

        async def fetch(interval_name: str, left: int, right: int) -> object:
            params = {
                "platform": platform,
                "address": addr,
                "interval": interval_name,
                "from": left * 1000,
                "to": right * 1000,
                "pm": "m",
            }
            request_url = (
                "https://dquery.sintral.io/u-kline/v1/k-line/candles?"
                f"{urlencode(params)}"
            )
            return await self._kline_json(request_url, timeout=8.0)

        try:
            payload = await fetch(interval, start, end)
            if interval_seconds <= 60:
                # 上游会把 from 向下取整到分钟；严格过滤，避免把首发前那一分钟
                # 的最高值当成发现时市值。
                first = _kline_mcap_first(payload, since=start, until=end)
            else:
                coarse = _kline_overlap_first(
                    payload,
                    since=start,
                    until=end,
                    interval_seconds=interval_seconds,
                )
                first = {}
                if coarse:
                    coarse_at = int(coarse["at"])
                    fine_start = max(start, coarse_at)
                    fine_end = min(end, coarse_at + interval_seconds)
                    fine = _kline_mcap_first(
                        await fetch("1min", fine_start, fine_end),
                        since=start,
                        until=fine_end,
                    )
                    # 粗线从首发前开始且分钟核验拿不到时，宁可不用它。
                    first = fine or (coarse if coarse_at >= start else {})
        except Exception as exc:  # noqa: BLE001 - 回补失败时保留本地首个价格
            logger.info("首发市值 K 线失败 {}: {}", addr[:10], type(exc).__name__)
            first = {"error": type(exc).__name__}
        if not first:
            first = {"error": "no_candle_in_window"}
        if len(self._kline_first) > _KLINE_MAX:
            for stale in [
                item_key
                for item_key, (at, _value) in self._kline_first.items()
                if now - at >= _KLINE_TTL
            ]:
                self._kline_first.pop(stale, None)
            while len(self._kline_first) > _KLINE_MAX:
                self._kline_first.pop(next(iter(self._kline_first)), None)
        self._kline_first[key] = (now, first)
        return dict(first)

    async def gmgn_kline_first(
        self,
        address: str,
        chain: str,
        *,
        since: int,
        until: int | None = None,
        supply: float = 0,
        fallback_mcap: float = 0,
        fallback_price: float = 0,
    ) -> dict[str, Any]:
        """旧记录缺首发缓存时，一次性用 GMGN 30 秒线恢复市值。"""
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return {"error": "token_disabled"}
        addr = str(address or "").strip()
        net = _norm_chain(chain)
        api_chain = _safe_chain_arg(gmgn_api_chain(net))
        start = max(0, int(since or 0))
        end = int(until or start)
        known_supply = _num(supply)
        if not known_supply:
            cached = self._cache.get(f"{net}:{call_key(addr)}")
            if cached and isinstance(cached[1], dict):
                known_supply = _num(cached[1].get("circulatingSupply"))
        if not known_supply:
            quick = self._quick.get(f"{net}:{call_key(addr)}")
            if quick and isinstance(quick[1], dict):
                quick_mcap = _num(quick[1].get("mcap"))
                quick_price = _num(quick[1].get("price"))
                if quick_mcap > 0 and quick_price > 0:
                    known_supply = quick_mcap / quick_price
        if not known_supply and _num(fallback_mcap) > 0 and _num(fallback_price) > 0:
            known_supply = _num(fallback_mcap) / _num(fallback_price)
        if not addr:
            return {"error": "invalid_address"}
        if not api_chain:
            return {"error": "unsupported_chain"}
        if start <= 0 or end <= start:
            return {"error": "invalid_time_window"}
        if not known_supply:
            return {"error": "supply_unknown"}
        if not await self._cli_ready_check():
            return {"error": "gmgn_cli_unavailable"}
        payload = await self._cli_call(
            2,
            "market",
            "kline",
            "--chain",
            api_chain,
            "--address",
            addr,
            "--resolution",
            "30s",
            "--from",
            str(start),
            "--to",
            str(end),
            "--raw",
        )
        rows = payload.get("list") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            return {"error": "request_failed_or_invalid_response"}
        candles: list[tuple[int, float]] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            stamp = int(row.get("time") or 0) // 1000
            price = _num(row.get("close"))
            if start <= stamp <= end and price > 0:
                candles.append((stamp, price))
        if not candles:
            return {"error": "no_candle_in_window"}
        candles.sort()
        # 上游实际返回的窗口可能从整 30 秒边界开始。只接受落在首发窗口内的
        # 第一根；不能用首发前最后一根冒充首发后市值。
        stamp, price = candles[0]
        return {
            "mcap": price * known_supply,
            "price": price,
            "at": stamp,
            "source": "gmgn-kline",
        }

    async def security_verdict(
        self,
        address: str,
        chain: str,
        *,
        refresh_unknown: bool = False,
        cancel_on_abandon: bool = False,
    ) -> dict[str, Any]:
        """貔貅 / 卖出税：榜单要把「买了卖不掉」的币挡在门外。

        返回 {"honeypot": "yes"/"no"/"", "sellTax": 百分比数字}；
        明确 yes/no 缓存 12 小时；未确认结果单独短缓存，不冒充安全。
        """
        if os.environ.get("WECHAT_FEED_DISABLE_TOKEN") == "1":
            return {}
        addr = str(address or "").strip()
        net = _norm_chain(chain)
        if not addr or not net:
            return {}
        if net in {"sol", "solana"}:
            return {
                "honeypot": "",
                "sellTax": 0.0,
                "status": "safe",
                "checkedAt": int(time.time()),
            }
        key = f"{net}:{call_key(addr)}"
        now = time.time()
        cached = self._honeypot_cache.get(key)
        if cached:
            cached_known = str(cached[1].get("honeypot") or "") in {"yes", "no"}
            ttl = (
                _HONEYPOT_TTL
                if cached_known
                else _SECURITY_UNKNOWN_TTL
            )
            # 补全流程要的正是重查 unknown；旧实现收下了 refresh_unknown
            # 参数却没有使用，导致 15 分钟内把旧的“不知道”原样返回。
            if now - cached[0] < ttl and (cached_known or not refresh_unknown):
                return {**cached[1], "checkedAt": int(cached[0])}
        retry_after = self._security_retry_after.get(key, 0.0)
        if retry_after > now:
            return {}
        if self.cooling():
            return {}

        async def load() -> dict[str, Any]:
            api_chain = _safe_chain_arg(gmgn_api_chain(net))
            if api_chain and await self._cli_ready_check():
                security = await self._cli_call(
                    1, "token", "security", "--chain", api_chain, "--address", addr
                )
            else:
                security = await self._gmgn_get("/v1/token/security", net, addr)
            verdict = _security_verdict(
                security if isinstance(security, dict) else None
            )
            fallback: dict[str, Any] = {}
            if str(verdict.get("honeypot") or "") not in {"yes", "no"}:
                fallback = await self._goplus_security(addr, net)
                if fallback:
                    verdict = {**fallback, "checkedAt": int(time.time())}
            if not isinstance(security, dict) and not fallback:
                # 网络失败不是“已确认未知”；保留退避并继续按失败处理。
                self._security_retry_after[key] = time.time() + 60.0
                return {}
            checked = float(verdict.pop("checkedAt")) or time.time()
            self._honeypot_cache[key] = (checked, verdict)
            self._security_retry_after.pop(key, None)
            self._save_security()
            return {**verdict, "checkedAt": int(checked)}

        return await self._singleflight(
            self._security_inflight,
            key,
            load,
            cancel_on_abandon=cancel_on_abandon,
        )

    async def _goplus_security(
        self, address: str, chain: str
    ) -> dict[str, Any]:
        """GMGN 未给结论时向 GoPlus 要一次明确的貔貅判定。"""
        chain_id = _GOPLUS_CHAIN_IDS.get(_norm_chain(chain))
        if not chain_id or not address:
            return {}
        url = (
            "https://api.gopluslabs.io/api/v1/token_security/"
            f"{chain_id}"
        )
        try:
            async with self._security_fallback_slot:
                async with self._market_slot:
                    response = await self._client().get(
                        url,
                        params={"contract_addresses": address},
                        headers={"user-agent": "group-pulse/0.2"},
                        timeout=5.0,
                    )
            response.raise_for_status()
            payload = response.json()
        except Exception as exc:  # noqa: BLE001 - 备用源失败仍保持未知
            logger.info(
                "GoPlus 安全查询失败 {}: {}",
                address[:10],
                type(exc).__name__,
            )
            return {}
        return _goplus_security_verdict(payload, address)

    async def _gmgn_call(self, path: str, extra: dict[str, str]) -> dict[str, Any] | None:
        api_key = str(self._key_provider() or "").strip()
        if not api_key:
            return None
        if time.time() < self._gmgn_cooldown:
            return None
        last_status = 0
        weight = _GMGN_WEIGHTS.get(path, 1)
        for _attempt in range(2):
            interactive = _INTERACTIVE_GMGN.get()
            priority = interactive or _QUEUE_PRIORITY_GMGN.get()
            async with self._gmgn_slot.slot(priority=priority):
                if time.time() < self._gmgn_cooldown:
                    return None
                if interactive:
                    self._rate.record(weight)
                else:
                    await self._rate.acquire(weight)
                if time.time() < self._gmgn_cooldown:
                    return None
                params = {
                    "timestamp": str(int(time.time())),
                    "client_id": str(uuid.uuid4()),
                    **extra,
                }
                try:
                    async with self._market_slot:
                        response = await self._client().get(
                            f"https://openapi.gmgn.ai{path}",
                            params=params,
                            headers=_gmgn_headers(api_key),
                        )
                    last_status = response.status_code
                    if response.status_code in {429, 408}:
                        self._rate.penalize(60.0)
                        self._gmgn_cooldown = max(self._gmgn_cooldown, time.time() + 60)
                        logger.info("GMGN 限频 {} status={}", path, response.status_code)
                        return None
                    if response.status_code in {401, 403}:
                        self._gmgn_cooldown = time.time() + 90
                        # 带上路径和响应里的一句话：GMGN 前面挂着 Cloudflare，
                        # 认不出的凭据统一回 403，光看状态码分不出是 Key 不对还是被拦。
                        hint = ""
                        try:
                            body = response.text.strip()
                            if body and not body.startswith("<"):
                                hint = body[:100].replace("\n", " ")
                        except Exception:
                            hint = ""
                        logger.info(
                            "GMGN 鉴权失败 status={} path={} {}",
                            response.status_code,
                            path,
                            hint,
                        )
                        return None
                    if response.status_code >= 400:
                        detail = ""
                        try:
                            payload = response.json()
                            if isinstance(payload, dict):
                                detail = str(
                                    payload.get("message") or payload.get("msg") or ""
                                )[:80]
                        except Exception:
                            detail = response.text[:80]
                        logger.info("GMGN {} status={} {}", path, response.status_code, detail)
                        if "timestamp" in detail.lower():
                            await asyncio.sleep(0.2)
                            continue
                        return None
                    loaded = response.json()
                    unwrapped = _unwrap(loaded)
                    return (
                        unwrapped
                        if unwrapped is not None
                        else (loaded if isinstance(loaded, dict) else None)
                    )
                except Exception as exc:
                    logger.info("GMGN {} 请求或响应失败: {}", path, type(exc).__name__)
                    return None
        if last_status:
            logger.info("GMGN {} 最终失败 status={}", path, last_status)
        return None

    async def _gmgn_get(self, path: str, chain: str, address: str) -> dict[str, Any] | None:
        return await self._gmgn_call(path, {"chain": gmgn_api_chain(chain), "address": address})

    async def _gmgn_search(self, address: str, chain: str = "") -> dict[str, Any] | None:
        if await self._cli_ready_check():
            safe_chain = _safe_chain_arg(gmgn_api_chain(chain)) if chain else ""
            args = ["market", "search", "-q", address, "--raw"]
            if safe_chain:
                args += ["--chain", safe_chain]
            for attempt in range(_GMGN_CLI_ATTEMPTS):
                payload = await self._cli_call(1, *args)
                if payload is not None:
                    return _unwrap(payload) or payload
                if attempt + 1 < _GMGN_CLI_ATTEMPTS:
                    await asyncio.sleep(_GMGN_CLI_RETRY_DELAY * (attempt + 1))
            # CLI 正常时不要退回已知不稳的 Python 直连：那条路会继续制造
            # 403 / ConnectError，也绕开了 CLI 自己的鉴权和限频处理。
            return None
        extra = {"q": address}
        if chain:
            extra["chain"] = gmgn_api_chain(chain)
        return await self._gmgn_call("/v1/market/search", extra)

    async def _search_hits(
        self,
        address: str,
        hint: str = "",
        *,
        chain_fallback: bool = True,
        skip_initial: bool = False,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        hint_norm = _norm_chain(hint)
        coins: list[dict[str, Any]] = []
        wallets: list[dict[str, Any]] = []
        seen_coins: set[tuple[str, str]] = set()
        seen_wallets: set[tuple[str, str]] = set()

        def absorb(payload: object) -> None:
            if not isinstance(payload, dict):
                return
            more_coins, more_wallets = parse_search(payload, address)
            for row in more_coins:
                key = (
                    gmgn_api_chain(str(row.get("chain") or row.get("network") or "")),
                    call_key(str(row.get("address") or "")),
                )
                if key in seen_coins:
                    continue
                seen_coins.add(key)
                coins.append(row)
            for row in more_wallets:
                key = (
                    gmgn_api_chain(str(row.get("chain") or "")),
                    call_key(str(row.get("address") or "")),
                )
                if key in seen_wallets:
                    continue
                seen_wallets.add(key)
                wallets.append(row)

        # 官方 OpenAPI：不带 chain 的 search 会全链反查，coins[].chain 就是链。
        if not skip_initial:
            first = await self._gmgn_search(address, hint_norm)
            absorb(first)
        if (
            coins
            or wallets
            or hint_norm
            or _kind_of(address) != "evm"
            or not chain_fallback
        ):
            return coins, wallets
        # GMGN 查询本来就是单并发。按链顺序查并在首次命中后立即返回，
        # 不要等 ETH / Robinhood 的排队请求跑完；新 CA 通常第一站就能命中。
        for chain in _EVM_SEARCH_CHAINS:
            absorb(await self._gmgn_search(address, chain))
            if coins or wallets:
                break
        return coins, wallets

    async def _gmgn_pair(
        self,
        chain: str,
        address: str,
        *,
        on_partial: Callable[[dict[str, Any]], None] | None = None,
    ) -> dict[str, Any] | None:
        api_chain = _safe_chain_arg(gmgn_api_chain(chain))
        use_cli = bool(api_chain) and await self._cli_ready_check()

        async def read_info() -> dict[str, Any] | None:
            if use_cli:
                return await self._cli_call(
                    1, "token", "info", "--chain", api_chain, "--address", address
                )
            return await self._gmgn_get("/v1/token/info", chain, address)

        async def read_security() -> dict[str, Any] | None:
            if use_cli:
                return await self._cli_call(
                    1, "token", "security", "--chain", api_chain, "--address", address
                )
            return await self._gmgn_get("/v1/token/security", chain, address)

        security_key = f"{_norm_chain(chain)}:{call_key(address)}"
        is_solana = _norm_chain(chain) in {"sol", "solana"}
        security_allowed = not is_solana and (
            self._security_retry_after.get(security_key, 0.0) <= time.time()
        )
        if on_partial is None:
            if security_allowed:
                info, security = await asyncio.gather(read_info(), read_security())
            else:
                info, security = await read_info(), None
        else:
            # 先让名称、市值、底池等信息上屏；税率/安全随后再补。
            info = await read_info()
            if not _gmgn_info_usable(info):
                return None
            partial = _from_gmgn(info, None, chain, address)
            partial["quoteAt"] = int(time.time())
            on_partial(partial)
            security = await read_security() if security_allowed else None
        if not _gmgn_info_usable(info):
            return None
        if is_solana:
            security = {}
            security_checked_at = int(time.time())
        elif isinstance(security, dict):
            self._remember_security(address, chain, security)
            security_checked_at = int(time.time())
        elif security_allowed:
            self._security_retry_after[security_key] = time.time() + 60.0
            security_checked_at = 0
        else:
            security_checked_at = 0
        token = _from_gmgn(
            info,
            security if isinstance(security, dict) else None,
            chain,
            address,
        )
        if is_solana:
            # Solana 没有 EVM honeypot 字段；按产品规则默认视为安全，且不调用
            # security 接口，省下一次 GMGN 配额。
            token.update(
                {
                    "honeypot": "",
                    "buyTax": "",
                    "sellTax": "",
                    "securityStatus": "safe",
                    "securityCheckedAt": security_checked_at,
                }
            )
        return token

    async def _dex_request(self, url: str, *, timeout: float) -> object | None:
        """请求 DexScreener；连续失败时短暂暂停，避免整榜等待超时。"""
        now = time.time()
        if now < self._dex_quiet_until:
            return None
        if self._dex_quiet_until and now >= self._dex_quiet_until:
            # 静默期结束，放它试一次；这次成功就完全恢复，失败就再静默一轮。
            self._dex_quiet_until = 0.0
            self._dex_reported = False
        try:
            async with self._market_slot:
                response = await self._client().get(
                    url,
                    headers={"user-agent": "group-pulse/0.2"},
                    timeout=timeout,
                )
            response.raise_for_status()
            loaded = response.json()
        except Exception as exc:
            self._dex_last_error = type(exc).__name__
            self._dex_fails += 1
            if self._dex_fails >= _DEX_FAIL_THRESHOLD:
                self._dex_fails = 0
                self._dex_quiet_until = time.time() + _DEX_QUIET_SECONDS
                if not self._dex_reported:
                    self._dex_reported = True
                    logger.info(
                        "DexScreener 连不上（{}），暂停查询 {:d} 分钟；"
                        "期间合约卡片只有地址、没有行情",
                        type(exc).__name__,
                        int(_DEX_QUIET_SECONDS // 60),
                    )
            elif not self._dex_reported:
                logger.info("DexScreener 查询失败: {}", type(exc).__name__)
            return None
        self._dex_fails = 0
        self._dex_reported = False
        self._dex_quiet_until = 0.0
        self._dex_last_error = ""
        return loaded

    async def _dex_pairs(
        self, addresses: list[str], *, timeout: float = 2.5
    ) -> list[dict[str, Any]]:
        """旧版跨链批量接口；作为链级接口的兼容兜底。"""
        unique = list(dict.fromkeys(str(item or "").strip() for item in addresses))
        unique = [item for item in unique if item][:30]
        if not unique:
            return []
        url = f"https://api.dexscreener.com/latest/dex/tokens/{','.join(unique)}"
        loaded = await self._dex_request(url, timeout=timeout)
        payload = loaded if isinstance(loaded, dict) else {}
        return [row for row in (payload.get("pairs") or []) if isinstance(row, dict)]

    async def _dex_pairs_on_chain(
        self,
        chain: str,
        addresses: list[str],
        *,
        timeout: float = 2.5,
    ) -> list[dict[str, Any]]:
        """链级批量接口：同一批请求只返回指定链的池子，避免跨链同名干扰。"""
        unique = list(dict.fromkeys(str(item or "").strip() for item in addresses))
        unique = [item for item in unique if item][:30]
        net = _norm_chain(chain)
        platform = _KLINE_PLATFORM.get(net)
        if not unique or not platform:
            return []
        url = f"https://api.dexscreener.com/tokens/v1/{platform}/{','.join(unique)}"
        loaded = await self._dex_request(url, timeout=timeout)
        if isinstance(loaded, list):
            return [row for row in loaded if isinstance(row, dict)]
        payload = loaded if isinstance(loaded, dict) else {}
        return [row for row in (payload.get("pairs") or []) if isinstance(row, dict)]

    async def _dexscreener(self, address: str, hint: str) -> dict[str, Any] | None:
        hint_norm = _norm_chain(hint)
        pairs = (
            await self._dex_pairs_on_chain(hint_norm, [address])
            if hint_norm
            else []
        )
        if not pairs:
            pairs = await self._dex_pairs([address])
        if hint_norm:
            filtered = [
                row for row in pairs if _norm_chain(str(row.get("chainId") or "")) == hint_norm
            ]
            if filtered:
                pairs = filtered
        pairs.sort(
            key=_pair_liquidity,
            reverse=True,
        )
        if not pairs:
            return None
        return _from_pair(pairs[0], address, hint_norm)

    async def _fetch(
        self,
        address: str,
        hint: str,
        resolved: bool,
        on_partial: Callable[[dict[str, Any]], None] | None = None,
    ) -> dict[str, Any] | None:
        """解析普通 CA 卡片：GMGN 是主数据源，DexScreener 只做失败兜底。

        排行榜的 Dex 批量预热只写 `_quick`，不会写这里的 `_cache`，所以不会
        把普通卡片悄悄切到 Dex。
        """
        hint_norm = _norm_chain(hint)
        allow_dex = not _GMGN_ONLY.get()

        async def enrich(chain: str, seed: dict[str, Any] | None) -> dict[str, Any] | None:
            if seed and on_partial:
                on_partial(seed)
            # 走 CLI 时不吃这个捷径：search 的返回里没有池子明细（哪个池子、开盘底池），
            # 而卡片要显示它们；限频我们自己管得住，这点量吃得下。
            if seed and _search_covers_card(seed) and not self.cli_ready:
                return seed
            if not chain:
                return seed
            gmgn = await self._gmgn_pair(
                chain,
                address,
                on_partial=on_partial,
            )
            if gmgn and seed:
                if not gmgn.get("marketCap") and seed.get("marketCap"):
                    gmgn["marketCap"] = seed["marketCap"]
                    gmgn["marketCapText"] = seed.get("marketCapText") or format_mcap(
                        seed["marketCap"]
                    )
            return gmgn or seed

        # 链接里已经明确写了链（resolved=True）时，不必再打一次全链 search；
        # 直接问 info + security 更省配额。失败再回退到 search / DexScreener。
        if resolved and hint_norm:
            found = await enrich(hint_norm, None)
            if found:
                return found

        # Solana / Tron / Sui / TON 的地址形态本身就能定链。手动插入的卡
        # 常常没有 chain 字段，这里直接走对应链的详情查询；否则新 SOL 仍会
        # 先排一次全链 search，详情查不到时还要再等 Dex 兜底。
        direct_chain = hint_norm
        deterministic_chain = False
        if not direct_chain and self._chain_reader is not None:
            try:
                remembered = await asyncio.to_thread(
                    self._chain_reader, address
                )
            except Exception as exc:  # noqa: BLE001 - 链缓存损坏时继续全链识别
                remembered = {}
                logger.info(
                    "CA 链缓存读取失败 {}: {}",
                    address[:10],
                    type(exc).__name__,
                )
            if isinstance(remembered, dict):
                remembered_chain = _norm_chain(
                    str(remembered.get("chain") or "")
                )
                if remembered_chain:
                    direct_chain = remembered_chain
                    deterministic_chain = True
        if not direct_chain:
            candidates = candidate_chains(address, resolved=resolved)
            if len(candidates) == 1:
                direct_chain = candidates[0]
                deterministic_chain = True
        dex_checked = False
        if direct_chain and (resolved or deterministic_chain):
            if direct_chain != hint_norm or not resolved:
                found = await enrich(direct_chain, None)
                if found:
                    return found
            # 新 SOL 经常还没进 GMGN 详情，但 Dex 已经有池子。先拿 Dex
            # 让卡片上屏，不再等一次必然可能落空的 GMGN search。
            if direct_chain == "sol" and allow_dex:
                dex_checked = True
                dex = await self._dexscreener(address, direct_chain)
                if dex:
                    if on_partial:
                        on_partial(dex)
                    return dex

        coins, wallets = await self._search_hits(
            address,
            hint_norm,
            chain_fallback=False,
        )
        if not coins and not wallets and allow_dex and not dex_checked:
            # 非严格信息流（例如手动查询）先用 Dex 快速定链，最终详情仍由
            # GMGN 按该链确认；这样不会为了一个后排 EVM 链串行搜索十几条链。
            dex_checked = True
            dex = await self._dexscreener(address, hint_norm)
            if dex:
                found = await enrich(str(dex.get("chain") or ""), dex)
                if found:
                    return found
        if not coins and not wallets:
            coins, wallets = await self._search_hits(
                address,
                hint_norm,
                skip_initial=True,
            )
        if coins:
            coin = _best_coin(coins)
            chain = gmgn_api_chain(str(coin.get("chain") or coin.get("network") or hint_norm))
            logger.info("GMGN search 命中 {} -> {}", address[:10], chain or "?")
            found = await enrich(chain, _from_search(coin, address))
            if found:
                return found
        if wallets:
            card = _from_wallet(address, wallets)
            logger.info(
                "GMGN search 钱包 {} chains={}",
                address[:10],
                ",".join(card.get("chains") or []),
            )
            if on_partial:
                on_partial(card)
            return card

        dex = None
        if allow_dex and not dex_checked:
            dex = await self._dexscreener(address, hint_norm)
        if dex:
            chain = str(dex.get("chain") or "")
            found = await enrich(chain, dex)
            if found:
                return found
        return _unresolved(address, hint)
