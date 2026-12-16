"""进程内复用的 httpx 客户端，避免每次请求重新握手 TLS。

外网请求（GMGN / DexScreener / 远程图片）可以走本机代理——有些网络里
这些域名被 DNS 投毒，直连必然超时。本机请求（127.0.0.1、localhost）
永远直连，绝不被代理带走，否则 WDA 上游和本地页面自己就先断了。
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from urllib.parse import urljoin

import httpx

_LIMITS = httpx.Limits(
    max_keepalive_connections=20,
    max_connections=40,
    keepalive_expiry=60.0,
)
# 行情源与聊天图片走不同的连接池。页面同时加载几十张图片时，不能让
# K 线 / DexScreener 请求在共享池里排队排到 PoolTimeout。
_MARKET_LIMITS = httpx.Limits(
    max_keepalive_connections=16,
    max_connections=32,
    keepalive_expiry=60.0,
)
_REDIRECTS = {301, 302, 303, 307, 308}
_http: httpx.AsyncClient | None = None
_market_http: httpx.AsyncClient | None = None
_proxy = ""
_client_proxy: str | None = None
_market_client_proxy: str | None = None
_closing_tasks: set[asyncio.Task[None]] = set()

# 这些前缀必须直连。httpx 的 mounts 是按 URL 前缀匹配的，比它自己的
# NO_PROXY 处理更好掌控。
_LOCAL_PREFIXES = (
    "http://127.0.0.1",
    "http://localhost",
    "https://127.0.0.1",
    "https://localhost",
)


class HopDenied(Exception):
    """跳转后的地址不在白名单里。"""

    def __init__(self, url: str) -> None:
        self.url = url
        super().__init__(url)


class BodyTooLarge(Exception):
    """远程响应超过调用方允许的大小。"""

    def __init__(self, url: str, limit: int) -> None:
        self.url = url
        self.limit = int(limit)
        super().__init__(url)


def set_proxy(url: str) -> None:
    """设置外网请求用的代理；空字符串表示直连。下一次取客户端时生效。"""
    global _proxy
    _proxy = str(url or "").strip()


def _new_client(limits: httpx.Limits) -> httpx.AsyncClient:
    options: dict[str, object] = {
        "timeout": httpx.Timeout(10.0, connect=3.0),
        "follow_redirects": False,
        "trust_env": False,
        "limits": limits,
    }
    if _proxy:
        direct = httpx.AsyncHTTPTransport(trust_env=False)
        options["proxy"] = _proxy
        options["mounts"] = {prefix: direct for prefix in _LOCAL_PREFIXES}
    return httpx.AsyncClient(**options)


def _close_stale(stale: httpx.AsyncClient | None) -> None:
    if stale is None or stale.is_closed:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # 从同步代码里换代理（启动阶段、脚本）没有循环可用，就地关掉，
        # 否则这次换代理会把上一个客户端的连接整个漏在那儿。
        asyncio.run(stale.aclose())
    else:
        task = loop.create_task(stale.aclose())
        _closing_tasks.add(task)
        task.add_done_callback(_closing_tasks.discard)


def client() -> httpx.AsyncClient:
    global _http, _client_proxy
    if _http is None or _http.is_closed or _client_proxy != _proxy:
        stale = _http
        _http = None
        _close_stale(stale)
        _client_proxy = _proxy
        _http = _new_client(_LIMITS)
    return _http


def market_client() -> httpx.AsyncClient:
    """行情 / 交易数据专用连接池，避免被页面媒体下载挤占。"""
    global _market_http, _market_client_proxy
    if (
        _market_http is None
        or _market_http.is_closed
        or _market_client_proxy != _proxy
    ):
        stale = _market_http
        _market_http = None
        _close_stale(stale)
        _market_client_proxy = _proxy
        _market_http = _new_client(_MARKET_LIMITS)
    return _market_http


async def get_hops(
    url: str,
    allow: Callable[[str], bool],
    *,
    timeout: float = 8.0,
    headers: dict[str, str] | None = None,
    max_hops: int = 4,
    max_bytes: int | None = None,
) -> httpx.Response:
    """GET 远程资源；每一跳都要过 allow，避免开放跳转到内网。"""
    current = str(url or "").strip()
    for _ in range(max(1, max_hops) + 1):
        if not allow(current):
            raise HopDenied(current)
        if max_bytes is None:
            response = await client().get(current, timeout=timeout, headers=headers)
        else:
            response = await _limited_get(
                current,
                timeout=timeout,
                headers=headers,
                max_bytes=max_bytes,
            )
        if response.status_code not in _REDIRECTS:
            return response
        location = str(response.headers.get("location") or "").strip()
        if not location:
            return response
        # 重定向响应不读 body 就丢掉会让连接池里的连接一直占着；
        # 下一跳开始前先显式关闭。
        await response.aclose()
        current = urljoin(current, location)
    raise HopDenied(current)


async def _limited_get(
    url: str,
    *,
    timeout: float,
    headers: dict[str, str] | None,
    max_bytes: int,
) -> httpx.Response:
    """流式读取远程响应，超过上限立即中止，避免先占满内存再检查。"""
    limit = max(1, int(max_bytes))
    async with client().stream("GET", url, timeout=timeout, headers=headers) as response:
        request = response.request
        if response.status_code in _REDIRECTS:
            return httpx.Response(
                response.status_code,
                headers=response.headers,
                content=b"",
                request=request,
            )
        declared = str(response.headers.get("content-length") or "").strip()
        if declared.isdigit() and int(declared) > limit:
            raise BodyTooLarge(url, limit)
        body = bytearray()
        async for chunk in response.aiter_bytes():
            if len(body) + len(chunk) > limit:
                raise BodyTooLarge(url, limit)
            body.extend(chunk)
        return httpx.Response(
            response.status_code,
            headers=response.headers,
            content=bytes(body),
            request=request,
        )


async def aclose() -> None:
    global _http, _market_http, _client_proxy, _market_client_proxy
    clients = [
        item
        for item in (_http, _market_http)
        if item is not None and not item.is_closed
    ]
    pending = list(_closing_tasks)
    _closing_tasks.clear()
    if not clients and not pending:
        return
    await asyncio.gather(
        *(item.aclose() for item in clients),
        *pending,
        return_exceptions=True,
    )
    _http = None
    _market_http = None
    _client_proxy = None
    _market_client_proxy = None
