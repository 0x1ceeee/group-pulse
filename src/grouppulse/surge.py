"""市值急速拉升：每轮用聊天提及做基准，判断当前市值是否翻倍。

轮询器负责从库里取最近 10 分钟的提及；这里只做纯判断：
首次拿当前市值和窗口内任意一条「聊天提及」的市值比，≥2 倍就提醒；
同一 10 分钟窗口内，相对上一次提醒时的市值和价格再涨 ≥2 倍，可以再次提醒。
当前市值优先来自轮询时的分钟 K 线，只有命中阈值后才补 token info 和安全信息。
行情查询不会算成一次新的提及。
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any

from .config import harden

WINDOW_SECONDS = 10 * 60
RATIO = 2.0
REPEAT_RATIO = 2.0

_RETAIN_SECONDS = 15 * 60
_MAX_ENTRIES = 2000
_SAVE_INTERVAL = 5.0


def surge_key(address: str, chain: str = "") -> str:
    """EVM 地址大小写等价；Solana / Tron / TON 的 base58 保持原样。"""
    text = str(address or "").strip()
    if text[:2].lower() == "0x":
        text = text.lower()
    net = str(chain or "").strip().lower()
    return f"{net}:{text}" if net and text else text


def _num(value: Any) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _pct(value: Any) -> float:
    text = str(value or "").strip().rstrip("%")
    return _num(text)


class SurgeIndex:
    """记录每个 CA 上一次提醒的时间和市值，文件落盘，重启不丢。"""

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
        now = time.time()
        for key, item in raw.items():
            if not isinstance(item, dict):
                continue
            last = _num(item.get("lastAlertAt"))
            if last and now - last <= _RETAIN_SECONDS:
                self._items[surge_key(str(key))] = {
                    "lastAlertAt": last,
                    "lastAlertMcap": _num(item.get("lastAlertMcap")),
                    "lastAlertPrice": _num(item.get("lastAlertPrice")),
                    "fromUser": str(item.get("fromUser") or ""),
                    "fromConv": str(item.get("fromConv") or ""),
                }
        self._prune()

    def _save(self, *, force: bool = False) -> None:
        if self._path is None:
            return
        now = time.time()
        if force:
            self._cancel_flush()
        elif now - self._saved_at < _SAVE_INTERVAL:
            self._dirty = True
            self._schedule_flush(_SAVE_INTERVAL - (now - self._saved_at))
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

    def _cancel_flush(self) -> None:
        if self._flush_timer is not None:
            self._flush_timer.cancel()
        self._flush_timer = None

    def _schedule_flush(self, delay: float) -> None:
        if self._path is None or self._flush_timer is not None:
            return
        timer = threading.Timer(max(0.01, float(delay)), self._flush_timer_fire)
        timer.daemon = True
        self._flush_timer = timer
        timer.start()

    def _flush_timer_fire(self) -> None:
        with self._lock:
            self._flush_timer = None
            if self._dirty:
                self._save(force=True)

    def flush(self) -> None:
        with self._lock:
            self._cancel_flush()
            if self._dirty:
                self._save(force=True)

    def _prune(self) -> None:
        if len(self._items) <= _MAX_ENTRIES:
            return
        ordered = sorted(
            self._items.items(),
            key=lambda kv: _num(kv[1].get("lastAlertAt")),
        )
        for key, _item in ordered[: len(self._items) - _MAX_ENTRIES]:
            self._items.pop(key, None)

    def prune(self) -> None:
        """维护任务调用：清掉超过保留期的提醒记录，并控制条目数。"""
        now = time.time()
        with self._lock:
            for key, item in list(self._items.items()):
                last = _num(item.get("lastAlertAt"))
                if not last or now - last > _RETAIN_SECONDS:
                    self._items.pop(key, None)
            self._prune()
            self._save()

    # ---------- 判断 ----------

    def mark_alert(
        self,
        key: str,
        at: int,
        *,
        mcap: float = 0,
        price: float = 0,
        from_user: str = "",
        from_conv: str = "",
    ) -> None:
        """卡片真正插入成功后，记录这次提醒的市值，作为下一次跃升的基准。"""
        if not key:
            return
        with self._lock:
            self._items[key] = {
                "lastAlertAt": int(at),
                "lastAlertMcap": round(_num(mcap), 2),
                "lastAlertPrice": _num(price),
                "fromUser": str(from_user or ""),
                "fromConv": str(from_conv or ""),
            }
            self._save()

    def check(
        self,
        *,
        key: str,
        address: str,
        chain: str,
        symbol: str,
        at: int,
        mcap: float,
        price: float,
        mentions: list[dict[str, Any]],
        honeypot: str = "",
        sell_tax: Any = 0,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        """判断首次翻倍或相对上次提醒的新跃升；插入成功后再 mark_alert。"""
        if not key or _num(mcap) <= 0:
            return None
        if str(honeypot or "").lower() == "yes" or _pct(sell_tax) >= 50:
            return None
        clock = float(now if now is not None else time.time())
        with self._lock:
            item = self._items.get(key) or {}
            last_at = int(_num(item.get("lastAlertAt")))
            last_mcap = _num(item.get("lastAlertMcap"))
            last_price = _num(item.get("lastAlertPrice"))
            same_series = last_at > 0 and 0 <= at - last_at <= WINDOW_SECONDS
            repeat_ready = same_series and last_mcap > 0
            # 旧版本只存时间、不存提醒市值。保留一次 10 分钟兼容锁，避免升级后立刻重复提醒。
            if same_series and last_mcap <= 0:
                return None
            if not same_series:
                # 新一次群聊提及开启新波段，旧提醒不再影响今天的基准。
                item = {}
                last_at = 0
                last_mcap = 0
                last_price = 0
            window = [
                row
                for row in mentions
                if 0 <= at - int(_num(row.get("at"))) <= WINDOW_SECONDS
            ]
            if repeat_ready:
                ratio = _num(mcap) / last_mcap
                price_ratio = (
                    _num(price) / last_price
                    if _num(price) > 0 and last_price > 0
                    else 0
                )
                if ratio + 1e-9 < REPEAT_RATIO or (
                    price_ratio and price_ratio + 1e-9 < REPEAT_RATIO
                ):
                    return None
                base = {
                    "at": last_at,
                    "mcap": last_mcap,
                    "price": last_price,
                    "senderName": "上次异动",
                    "sender": str(item.get("fromUser") or ""),
                    "conv": str(item.get("fromConv") or ""),
                    "convName": "",
                }
            else:
                best: tuple[float, dict[str, Any]] | None = None
                for row in window:
                    base_mcap = _num(row.get("mcap"))
                    if base_mcap <= 0:
                        continue
                    row_ratio = _num(mcap) / base_mcap
                    if row_ratio < RATIO:
                        continue
                    base_price = _num(row.get("price"))
                    if (
                        _num(price) > 0
                        and base_price > 0
                        and _num(price) / base_price < 1.5
                    ):
                        continue
                    # 首次提醒用窗口内最早一条合格提及做基准。
                    if best is None or int(_num(row.get("at"))) < int(
                        _num(best[1].get("at"))
                    ):
                        best = (row_ratio, row)
                if best is None:
                    return None
                ratio, base = best

            groups = len({row.get("conv") for row in window if row.get("conv")})
            alert = {
                "id": f"{key}:{int(clock * 1000)}",
                "address": str(address or "").strip(),
                "chain": str(chain or ""),
                "symbol": str(symbol or ""),
                "fromMcap": round(_num(base.get("mcap")), 2),
                "toMcap": round(_num(mcap), 2),
                "toPrice": _num(price),
                "ratio": round(ratio, 2),
                "seconds": max(1, at - int(_num(base.get("at")))),
                "fromAt": int(_num(base.get("at"))),
                "toAt": int(at),
                "fromName": str(base.get("senderName") or base.get("sender") or "群友"),
                "fromGroup": str(base.get("convName") or ""),
                "fromUser": str(base.get("sender") or ""),
                "fromConv": str(base.get("conv") or ""),
                "toName": "自动检测",
                "count": len(window),
                "groups": groups,
                "alertAt": int(clock),
                "mode": "auto",
            }
            return alert
