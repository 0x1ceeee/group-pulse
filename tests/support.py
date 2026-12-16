from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def event(username: str = "12345678@chatroom", **message: object) -> dict:
    payload = {
        "type": "message",
        "username": username,
        "conversationName": "信号群",
        "message": {
            "id": "msg-1",
            "localId": 7,
            "createTime": 1_700_000_000,
            "senderUsername": "wxid_alpha",
            "senderDisplayName": "示例号",
            "isSent": False,
            "renderType": "text",
            "content": "看一下 0x" + "ab" * 20 + " 和 $BTC",
        },
    }
    payload["message"].update(message)
    return payload


class StubTranslator:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    async def translate(self, texts: list[str]) -> list[str]:
        self.calls.append(texts)
        return [f"中文译文。{text}" for text in texts]


NO_SECURITY = object()


class StubIndex:
    """排行榜测试通用的最小索引桩，按需覆盖行情或安全结果。"""

    def __init__(self, stats: object, security: object = None) -> None:
        self.stats = stats
        self.security = (
            {"honeypot": "no", "sellTax": 0} if security is None else security
        )
        self.security_calls = 0

    async def quick_stats(
        self, address: str, chain: str, **kwargs: object
    ) -> dict[str, object]:
        value = self.stats(address, chain) if callable(self.stats) else self.stats
        return dict(value)

    async def security_verdict(
        self, address: str, chain: str, **kwargs: object
    ) -> dict[str, object]:
        self.security_calls += 1
        if self.security is NO_SECURITY:
            raise AssertionError("该测试不应查询安全接口")
        value = (
            self.security(address, chain)
            if callable(self.security)
            else self.security
        )
        return dict(value)
