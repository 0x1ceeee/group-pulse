"""Telegram 一次性设置：登录 + 挑选要跟的群/频道。

自己单独跑，不进服务进程：
    ./group-pulse.sh telegram

登录会生成 data/telegram.session —— 那等同于你 Telegram 账号的完整凭据
（能读所有聊天、能以你的身份发消息）。脚本会把它设成只有你能读写，绝不要外传。

全程只读：不发送、不撤回、不改任何东西。
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

from .config import SettingsStore, data_dir

SESSION = "telegram.session"


def _proxy_tuple(url: str):
    """把设置里的代理地址转成 Telethon 要的格式。Telegram 在有些网络里必须走代理。"""
    text = str(url or "").strip()
    if not text:
        return None
    from python_socks import ProxyType

    parsed = urlsplit(text)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 7897
    kind = ProxyType.SOCKS5 if parsed.scheme.startswith("socks") else ProxyType.HTTP
    return (kind, host, port, True)


def _ask(prompt: str) -> str:
    try:
        return input(prompt).strip()
    except EOFError:
        print()
        raise SystemExit(0) from None


def _harden(path: Path) -> None:
    for candidate in (path, Path(str(path) + "-journal")):
        try:
            if candidate.exists():
                os.chmod(candidate, 0o600)
        except OSError:
            pass


def _kind(chat) -> str:
    if getattr(chat, "broadcast", False):
        return "频道"
    from telethon.tl.types import Channel, Chat

    if isinstance(chat, Channel):
        return "群"
    if isinstance(chat, Chat):
        return "群"
    return "会话"


def _label(chat) -> str:
    return str(getattr(chat, "title", None) or getattr(chat, "username", None) or "（无名）")


async def _run(store: SettingsStore) -> int:
    from telethon import TelegramClient

    settings = store.get()
    api_id = str(settings.get("telegram_api_id") or "").strip()
    api_hash = str(settings.get("telegram_api_hash") or "").strip()
    if not api_id or not api_hash:
        print("还没有 api_id / api_hash。")
        print("  1. 打开 https://my.telegram.org（要开着代理）")
        print("  2. 用手机号登录 → 「API development tools」→ 随便建一个应用")
        print("  3. 把拿到的 api_id 和 api_hash 填到本地页面的「Telegram」那一栏，保存")
        print("  4. 再回来跑 ./group-pulse.sh telegram")
        return 1

    session_path = data_dir() / SESSION
    proxy = _proxy_tuple(str(settings.get("proxy_url") or ""))
    print(f"  session 文件: {session_path}")
    print(f"  代理: {settings.get('proxy_url') or '（直连）'}")
    print()
    print("接下来 Telethon 会问你手机号和验证码（验证码会发到你的 Telegram 里）。")
    print("手机号要带国家代码，例如 +86 138 0000 0000。")
    print()

    client = TelegramClient(str(session_path), int(api_id), api_hash, proxy=proxy)
    try:
        await client.start()
    except Exception as exc:  # noqa: BLE001 - 要把各种登录失败都报成人话
        print(f"\n  登录失败: {type(exc).__name__} {exc}")
        print("  代理没开、或 api_id/api_hash 填错了，都会走到这里。")
        return 1

    me = await client.get_me()
    who = getattr(me, "first_name", "") or ""
    handle = getattr(me, "username", "") or "-"
    print(f"\n  登录成功: {who} @{handle}")
    _harden(session_path)

    print("\n  正在拉取你的群和频道…")
    rows = []
    async for dialog in client.iter_dialogs():
        chat = dialog.entity
        kind = _kind(chat)
        if kind == "会话":
            continue  # 只列群和频道，私聊不要
        rows.append((str(dialog.id), kind, _label(chat)))
    rows.sort(key=lambda item: (item[1], item[2]))

    if not rows:
        print("  没找到任何群或频道。")
        await client.disconnect()
        return 1

    print()
    for index, (chat_id, kind, title) in enumerate(rows, start=1):
        mark = "✔" if chat_id in (settings.get("telegram_chats") or []) else " "
        print(f"  {index:>3}. [{mark}] {kind}  {title}   (id {chat_id})")

    print()
    print("  输入要跟的编号，例如「1,3,5-7」；输入 all 全跟；直接回车保持不变。")
    answer = _ask("  选择: ")
    if not answer:
        print("  保持不变。")
        await client.disconnect()
        return 0

    if answer.lower() == "all":
        picked = [chat_id for chat_id, _kind_, _title in rows]
    else:
        chosen: set[int] = set()
        for piece in answer.replace("，", ",").split(","):
            piece = piece.strip()
            if not piece:
                continue
            if "-" in piece:
                left, _, right = piece.partition("-")
                if left.strip().isdigit() and right.strip().isdigit():
                    chosen.update(range(int(left), int(right) + 1))
                continue
            if piece.isdigit():
                chosen.add(int(piece))
        picked = [rows[i - 1][0] for i in sorted(chosen) if 1 <= i <= len(rows)]

    if not picked:
        print("  没有选中任何群，保持不变。")
        await client.disconnect()
        return 0

    store.replace({"telegram_chats": picked, "telegram_enabled": True})
    print(f"\n  已保存 {len(picked)} 个群/频道，并打开了 Telegram 开关。")
    print("  服务会在 30 秒内自动接上，不用重启。")
    await client.disconnect()
    return 0


def main(argv: list[str] | None = None) -> int:
    import asyncio

    args = list(argv if argv is not None else sys.argv[1:])
    store = SettingsStore(data_dir() / "settings.json")

    if args and args[0] == "logout":
        session_path = data_dir() / SESSION
        removed = 0
        for candidate in (session_path, Path(str(session_path) + "-journal")):
            try:
                candidate.unlink()
                removed += 1
            except OSError:
                pass
        store.replace({"telegram_enabled": False, "telegram_chats": []})
        print(f"  已删除 session（{removed} 个文件）并关掉 Telegram 开关。")
        return 0

    print("Telegram 设置")
    return asyncio.run(_run(store))


if __name__ == "__main__":
    raise SystemExit(main())
