"""记录每个合约第一次出现的时间和市值，用来算它之后再次出现时涨了几倍。

不做历史索引：从服务第一次看到这个地址开始记。重启不丢（落在 data/calls.json）。
基准市值取"第一次真的查到价格"的那次——新盘刚发出来时行情源常常还没有数据，
如果拿一个空值当基准，后面的倍数就全废了。
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any

from .config import harden

_MAX_ENTRIES = 5000
_KEEP_SECONDS = 14 * 24 * 3600
_FIRST_QUOTE_GRACE_SECONDS = 120


def call_key(address: str) -> str:
    """打卡用的键。

    EVM 地址（0x 开头）大小写等价，统一小写；其余链（Solana / Tron / TON 的
    base58）**大小写敏感**，一律原样保留 —— 否则两个不同的地址会被当成同一个，
    「首发」和倍数就串味了。
    """
    text = str(address or "").strip()
    if text[:2].lower() == "0x":
        return text.lower()
    return text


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


def chain_key(chain: str) -> str:
    text = str(chain or "").strip().lower()
    return _CHAIN_ALIAS.get(text, text)


def token_key(address: str, chain: str = "") -> str:
    """合约的持久化键。地址本身不够：同一地址可能同时部署在多条 EVM 链。"""
    key = call_key(address)
    net = chain_key(chain)
    if not key:
        return ""
    return f"{net}:{key}" if net else key


def _stored_token_key(value: str) -> str:
    """兼容旧 calls.json：旧键只有地址，统一迁到空链作用域。"""
    text = str(value or "").strip()
    if ":" in text:
        chain, address = text.split(":", 1)
        return token_key(address, chain)
    return token_key(text)


# 每见到一个新地址就重写一遍整个文件太浪费（最多 5000 条），
# 改成攒一会儿写一次；退出时 flush 一次兜底。
_SAVE_INTERVAL = 5.0


def _num(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


class CallIndex:
    def __init__(self, path: Path | None) -> None:
        self._path = Path(path) if path else None
        self._lock = threading.Lock()
        self._items: dict[str, dict[str, Any]] = {}
        self._dirty = False
        self._saved_at = 0.0
        self._flush_timer: threading.Timer | None = None
        self._load()

    # ---------- 落盘 ----------

    def _load(self) -> None:
        if self._path is None:
            return
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(raw, dict):
            return
        cutoff = time.time() - _KEEP_SECONDS
        for key, item in raw.items():
            last_at = max(
                _num(item.get("lastAt")) if isinstance(item, dict) else 0,
                _num(item.get("at")) if isinstance(item, dict) else 0,
            )
            if isinstance(item, dict) and last_at >= cutoff:
                normalized = _stored_token_key(str(key))
                previous = self._items.get(normalized)
                if previous is None:
                    self._items[normalized] = item
                    continue
                # 旧文件的链名别名可能归一成同一个键（例如 bnb 和 bsc）。
                # 合并时保留更早的首发时间和更早/有效的市值，不能后写覆盖前写。
                merged = dict(previous)
                if _num(item.get("at")) < _num(previous.get("at")):
                    merged["at"] = item.get("at")
                    merged["card"] = item.get("card", merged.get("card", ""))
                item_mcap = _num(item.get("mcap"))
                previous_mcap = _num(merged.get("mcap"))
                item_quote_at = _num(item.get("quoteAt") or item.get("at"))
                previous_quote_at = _num(merged.get("quoteAt") or merged.get("at"))
                earlier_quote = item_quote_at < previous_quote_at
                if item_mcap > 0 and (previous_mcap <= 0 or earlier_quote):
                    merged["mcap"] = item_mcap
                    if item.get("quoteAt"):
                        merged["quoteAt"] = item.get("quoteAt")
                merged["lastAt"] = int(
                    max(
                        _num(previous.get("lastAt")),
                        _num(previous.get("at")),
                        last_at,
                    )
                )
                self._items[normalized] = merged

    def _schedule_flush(self) -> None:
        """在攒批窗口结束时主动落盘，不能等下一次 touch 或正常退出。"""
        if self._path is None or self._flush_timer is not None:
            return
        timer = threading.Timer(max(0.01, _SAVE_INTERVAL), self._flush_timer_fire)
        timer.daemon = True
        self._flush_timer = timer
        timer.start()

    def _flush_timer_fire(self) -> None:
        with self._lock:
            self._flush_timer = None
            if self._dirty:
                self._save(force=True)

    def _save(self, *, force: bool = False) -> None:
        if self._path is None:
            return
        now = time.time()
        if not force and now - self._saved_at < _SAVE_INTERVAL:
            self._dirty = True
            self._schedule_flush()
            return
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self._items, ensure_ascii=False), encoding="utf-8")
            harden(tmp)
            tmp.replace(self._path)
        except OSError:
            self._dirty = True
            return
        self._dirty = False
        self._saved_at = now

    def flush(self) -> None:
        """退出前把没落盘的写下去。"""
        with self._lock:
            if self._flush_timer is not None:
                self._flush_timer.cancel()
                self._flush_timer = None
            if self._dirty:
                self._save(force=True)

    def _prune(self) -> None:
        if len(self._items) <= _MAX_ENTRIES:
            return
        ordered = sorted(
            self._items.items(),
            key=lambda kv: max(
                _num(kv[1].get("lastAt")),
                _num(kv[1].get("at")),
            ),
        )
        for key, _item in ordered[: len(self._items) - _MAX_ENTRIES]:
            self._items.pop(key, None)

    def prune(self) -> None:
        """维护任务：删掉 14 天前不再活跃的地址记录。"""
        cutoff = time.time() - _KEEP_SECONDS
        with self._lock:
            stale = [
                key
                for key, item in self._items.items()
                if max(
                    _num(item.get("lastAt")),
                    _num(item.get("at")),
                )
                < cutoff
            ]
            for key in stale:
                self._items.pop(key, None)
            if stale:
                self._dirty = True
                self._save()

    # ---------- 使用 ----------

    def _migrate_unscoped(self, address: str, chain: str) -> str:
        """把唯一可归属的旧无链记录迁到链作用域。

        calls.json 早期只按地址存。现在同一个 EVM 地址可以在多条链出现，不能
        无条件合并；只有当前地址尚没有任何带链记录时，才把旧记录迁给这条链。
        """
        key = token_key(address, chain)
        legacy = token_key(address)
        if not key or not chain_key(chain) or key == legacy:
            return key
        if key in self._items or legacy not in self._items:
            return key
        address_key = call_key(address)
        if any(
            item_key != legacy
            and item_key.endswith(f":{address_key}")
            for item_key in self._items
        ):
            return key
        self._items[key] = self._items.pop(legacy)
        self._dirty = True
        self._save()
        return key

    def touch(
        self,
        address: str,
        card_id: str,
        now: float | None = None,
        *,
        chain: str = "",
    ) -> dict[str, Any]:
        """打卡。第一次见到这个地址就建记录；否则返回已有记录。"""
        key = token_key(address, chain)
        if not key:
            return {}
        stamp = float(now if now is not None else time.time())
        with self._lock:
            key = self._migrate_unscoped(address, chain)
            item = self._items.get(key)
            if item is None:
                item = {
                    "at": int(stamp),
                    "lastAt": int(stamp),
                    "mcap": 0.0,
                    "card": str(card_id or ""),
                }
                self._items[key] = item
                self._prune()
                self._save()
            elif stamp < float(item.get("at") or 0):
                # 补全完成顺序不等于消息时间顺序。更早的卡片晚到时，
                # 必须把“首见”向前修正；旧基准来自较晚抓取，不能再沿用。
                last_at = max(
                    int(item.get("lastAt") or 0),
                    int(item.get("at") or 0),
                    int(stamp),
                )
                item["at"] = int(stamp)
                item["card"] = str(card_id or "")
                item["mcap"] = 0.0
                item.pop("quoteAt", None)
                item["lastAt"] = last_at
                self._dirty = True
                self._save()
            elif int(stamp) > int(item.get("lastAt") or item.get("at") or 0):
                item["lastAt"] = int(stamp)
                self._dirty = True
                self._save()
            return dict(item)

    def mark_seen(
        self,
        address: str,
        when: float | None = None,
        *,
        chain: str = "",
    ) -> dict[str, Any]:
        """记录再次提及，延长保留窗口；不改首发时间和首发基准。"""
        key = token_key(address, chain)
        if not key:
            return {}
        stamp = int(when if when is not None else time.time())
        if stamp <= 0:
            return {}
        with self._lock:
            key = self._migrate_unscoped(address, chain)
            item = self._items.get(key)
            if item is None:
                return {}
            last_at = max(
                int(item.get("lastAt") or 0),
                int(item.get("at") or 0),
            )
            if stamp > last_at:
                item["lastAt"] = stamp
                self._dirty = True
                self._save()
            return dict(item)

    def lookup(self, address: str, *, chain: str = "") -> dict[str, Any]:
        """读取第一次见到该合约时的本地记录。"""
        key = token_key(address, chain)
        if not key:
            return {}
        with self._lock:
            key = self._migrate_unscoped(address, chain)
            item = self._items.get(key)
            return dict(item) if item is not None else {}

    def set_mcap(
        self,
        address: str,
        mcap: float,
        *,
        chain: str = "",
        quote_at: int = 0,
    ) -> None:
        """补基准市值。已经有了就不再改——改了倍数就没意义。"""
        key = token_key(address, chain)
        if not key or not mcap:
            return
        with self._lock:
            key = self._migrate_unscoped(address, chain)
            item = self._items.get(key)
            if item is None:
                return
            first_at = float(item.get("at") or 0)
            quote = int(quote_at or 0)
            if quote and first_at and quote > first_at + _FIRST_QUOTE_GRACE_SECONDS:
                # 旧卡片后来才抓到的实时价不能回填成首发基准。
                return
            existing_mcap = float(item.get("mcap") or 0)
            existing_quote = int(item.get("quoteAt") or 0)
            if existing_mcap > 0 and (
                not quote or (existing_quote and quote >= existing_quote)
            ):
                return
            item["mcap"] = float(mcap)
            if quote:
                item["quoteAt"] = quote
            self._dirty = True
            self._save()
