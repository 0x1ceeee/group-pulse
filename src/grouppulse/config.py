"""本机配置。只允许回环地址上的上游，避免把群消息接到外网服务。"""

from __future__ import annotations

import copy
import json
import os
import secrets
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

GROUP_LIMIT = 50
_LOOPBACK_HOSTS = {"127.0.0.1", "localhost"}


def project_root() -> Path:
    override = os.environ.get("WECHAT_FEED_ROOT", "").strip()
    if override:
        return Path(override)
    return Path(__file__).resolve().parents[2]


def data_dir() -> Path:
    override = os.environ.get("WECHAT_FEED_HOME", "").strip()
    if override:
        return Path(override)
    return project_root() / "data"


def api_token(folder: Path | None = None) -> str:
    """本地接口的访问令牌，第一次用时生成，落在 data/api_token（0600）。

    为什么要这个：服务绑的是 127.0.0.1，但 loopback 是**整台机器**共享的 ——
    同一台 Mac 上其它用户账号也能连上来读你的群消息、改配置。这个文件 0600，
    他们读不到；浏览器那边登录一次（`./group-pulse.sh open` 打开的带令牌链接）
    之后靠 cookie 走，日常不用管。
    """
    folder = folder or data_dir()
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / "api_token"
    try:
        existing = target.read_text(encoding="utf-8").strip()
    except OSError:
        existing = ""
    if len(existing) >= 32:
        harden(target)
        return existing
    token = secrets.token_hex(16)
    # 首次创建就用 0600 落盘，不能先生成 0644 文件再补 chmod。
    # 正常路径用 O_EXCL 直接创建；损坏/过短文件则原子替换。
    try:
        descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        # 两个进程可能同时首次启动；后到者看到已有有效令牌时必须复用，
        # 不能把先启动服务正在使用的那一枚覆盖掉。
        existing = ""
        for _ in range(20):
            try:
                existing = target.read_text(encoding="utf-8").strip()
            except OSError:
                existing = ""
            if len(existing) >= 32:
                break
            time.sleep(0.01)
        if len(existing) >= 32:
            harden(target)
            return existing
        temporary = folder / f".{target.name}.{secrets.token_hex(6)}.tmp"
        try:
            descriptor = os.open(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                handle.write(token)
            harden(temporary)
            temporary.replace(target)
        finally:
            try:
                temporary.unlink()
            except OSError:
                pass
    else:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(token)
    harden(target)
    return token


def harden(path: Path, mode: int = 0o600) -> None:
    """把文件/目录权限收紧到只有自己能读写。

    data/ 里放的是：聊天明文库（feed.db）、GMGN Key（settings.json）、
    微信库密钥（direct.json）、Telegram 登录态（telegram.session）。
    默认 umask 022 会让这些文件是 0644 —— 同一台 Mac 上的其它用户账号就能读，
    所以每次落盘都顺手 chmod 一次（失败也不影响主流程）。
    """
    try:
        os.chmod(path, mode)
    except (OSError, NotImplementedError):
        pass


def harden_data_dir(folder: Path | None = None) -> None:
    """启动时把 data/ 和里面已经存在的敏感文件统一收紧一次。"""
    folder = folder or data_dir()
    harden(folder, 0o700)
    for name in (
        "settings.json",
        "direct.json",
        "feed.db",
        "feed.db-wal",
        "feed.db-shm",
        "calls.json",
        "surge.json",
        "board_security.json",
        "telegram.session",
        "telegram.session-journal",
        "api_token",
    ):
        target = folder / name
        if target.exists():
            harden(target)
    logs = folder / "logs"
    if logs.is_dir():
        harden(logs, 0o700)
        for item in logs.glob("*.log"):
            harden(item)


def default_settings() -> dict[str, Any]:
    return {
        "upstream_base": "http://127.0.0.1:10392",
        "groups": [],
        "gmgn_overlay": False,
        "float_panel": False,
        "blocked_groups": [],
        "blocked_users": [],
        "blocked_cas": [],
        "block_labels": {},
        "user_remarks": {},
        "group_remarks": {},
        "starred_users": [],
        "focus_starred_users": [],
        "star_colors": {},
        "group_users": {},
        "ca_only": False,
        "gmgn_ca_only": False,
        "float_ca_only": False,
        "all_feed_groups": [],
        "ca_feed_groups": [],
        "highlight_keywords": [],
        "collapse_spam": True,
        "compact_ui": False,
        "context_collapsed": True,
        "proxy_url": "",
        "telegram_api_id": "",
        "telegram_api_hash": "",
        "telegram_chats": [],
        "telegram_enabled": False,
        # 防卖检查未确认的币默认允许补排在已验证币之后；可手动关闭。
        "board_allow_unverified": True,
        # 旧版本默认关闭时落盘的 false 需要迁移成新默认值；版本 3 之后
        # 用户在页面显式关闭的选择会被保留。
        "settings_revision": 3,
        "gmgn_api_key": "",
        # 市值一律 K / M / B，这个字段只为兼容老配置保留
        "mcap_format": "en",
    }


def validate_upstream_base(value: str) -> str:
    text = str(value or "").strip().rstrip("/")
    parsed = urlsplit(text)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "http" or host not in _LOOPBACK_HOSTS:
        raise ValueError("上游只允许 http://127.0.0.1 或 http://localhost")
    if parsed.username or parsed.password or parsed.path not in {"", "/"}:
        raise ValueError("上游地址只能是本机源，不能带路径、账号或查询参数")
    if parsed.port is None:
        raise ValueError("上游地址需要带端口，例如 http://127.0.0.1:10392")
    return f"http://{host}:{parsed.port}"


def validate_group_id(value: str) -> str:
    text = str(value or "").strip()
    if len(text) < 12 or len(text) > 96 or not text.endswith("@chatroom"):
        raise ValueError("群 ID 需要是微信群会话，形如 12345678@chatroom")
    local = text[: -len("@chatroom")]
    if not local or any(char.isspace() or char in "@/\\#" for char in local):
        raise ValueError("群 ID 格式不正确")
    return text


def _clean_id_list(value: Any, *, limit: int, label: str) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{label}必须是数组")
    if len(value) > limit:
        raise ValueError(f"{label}最多 {limit} 条")
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in value:
        group_id = _validate_any_group_id(str(item))
        if group_id in seen:
            continue
        seen.add(group_id)
        cleaned.append(group_id)
    return cleaned


def _validate_any_group_id(value: str) -> str:
    """群 id：微信群（xxx@chatroom），或者 Telegram 的 tg:-100… 。

    以前这里只认 @chatroom，导致 Telegram 的群一屏蔽就被拒，而且前端没接错误，
    表现就是「点了不看此群没反应」。
    """
    text = str(value or "").strip()
    if text.startswith("tg:"):
        if len(text) > 32 or any(char in text for char in " /\\?#"):
            raise ValueError("Telegram 群 id 不合法")
        return text
    return validate_group_id(text)


def _clean_block_labels(value: Any) -> dict[str, str]:
    """屏蔽项对应的显示名字（id → 名字）。只用来在界面上认出是谁，不参与过滤。"""
    if not isinstance(value, dict):
        raise ValueError("屏蔽备注必须是对象")
    if len(value) > 300:
        raise ValueError("屏蔽备注条数过多")
    cleaned: dict[str, str] = {}
    for key, name in value.items():
        ident = str(key or "").strip()
        text = str(name or "").strip()
        if not ident or len(ident) > 80:
            continue
        if len(text) > 40:
            text = text[:40]
        if text:
            cleaned[ident] = text
    return cleaned


def _clean_cas(value: Any) -> list[str]:
    """不看此 CA：存合约地址，谁发的都拦。

    EVM 统一小写（hex 大小写等价）；其它链的 base58 大小写敏感，原样保留。
    """
    if not isinstance(value, list):
        raise ValueError("屏蔽合约必须是数组")
    if len(value) > 200:
        raise ValueError("屏蔽合约最多 200 条")
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in value:
        text = str(item or "").strip()
        if not 20 <= len(text) <= 80 or not all(
            char.isalnum() or char in "_-" for char in text
        ):
            raise ValueError("屏蔽合约的地址不合法")
        key = text.lower() if text[:2].lower() == "0x" else text
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(key)
    return cleaned


def _clean_user_list(
    value: Any, *, limit: int | None = None, label: str
) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{label}必须是数组")
    if limit is not None and len(value) > limit:
        raise ValueError(f"{label}最多 {limit} 条")
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in value:
        ident = str(item or "").strip()
        if not ident or len(ident) > 80 or any(char in ident for char in "/\\?#"):
            raise ValueError(f"{label}的用户名不合法")
        if ident in seen:
            continue
        seen.add(ident)
        cleaned.append(ident)
    return cleaned


_STAR_COLORS = {
    "mint",
    "amber",
    "red",
    "rose",
    "violet",
    "indigo",
    "cyan",
    "green",
    "lime",
    "orange",
    "slate",
}


def _clean_group_users(value: Any) -> dict[str, list[str]]:
    if not isinstance(value, dict):
        raise ValueError("群成员监听必须是对象")
    if len(value) > GROUP_LIMIT:
        raise ValueError(f"群成员监听最多 {GROUP_LIMIT} 个群")
    cleaned: dict[str, list[str]] = {}
    for key, users in value.items():
        group_id = validate_group_id(str(key))
        cleaned[group_id] = _clean_user_list(users, limit=200, label="群监听用户")
    return cleaned


def _clean_star_colors(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ValueError("星标颜色必须是对象")
    cleaned: dict[str, str] = {}
    for key, color in value.items():
        ident = str(key or "").strip()
        name = str(color or "").strip()
        if not ident or len(ident) > 80 or any(char in ident for char in "/\\?#"):
            raise ValueError("星标颜色的用户名不合法")
        if name not in _STAR_COLORS:
            raise ValueError("星标颜色不在预设里")
        cleaned[ident] = name
    return cleaned


def _clean_remarks(value: Any, *, label: str) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ValueError(f"{label}必须是对象")
    if len(value) > 300:
        raise ValueError(f"{label}条数过多")
    cleaned: dict[str, str] = {}
    for key, name in value.items():
        ident = str(key or "").strip()
        text = str(name or "").strip()
        if not ident or len(ident) > 96 or any(char in ident for char in "/\\?#"):
            raise ValueError(f"{label}的键不合法")
        if len(text) > 40:
            raise ValueError("备注最多 40 个字")
        if text:
            cleaned[ident] = text
    return cleaned


def _clean_group(item: Any) -> dict[str, str]:
    if isinstance(item, str):
        return {"id": validate_group_id(item), "name": ""}
    if not isinstance(item, dict):
        raise ValueError("群配置必须是对象或群 ID")
    name = str(item.get("name") or "").strip()
    if len(name) > 80:
        raise ValueError("群名称过长")
    return {"id": validate_group_id(str(item.get("id") or "")), "name": name}


KEYWORD_LIMIT = 50


# 跟多少个 Telegram 群/频道。这只是我们自己的一个上限，Telegram 那边没有这个限制；
# 原本写 80 是随手定的，实际有人跟满 80 还想加，所以放宽到 300（监听成本跟消息量走，
# 跟群数量基本无关）。
_CHAT_LIMIT = 300


def _clean_chat_ids(value: Any) -> list[str]:
    """Telegram 要跟的群/频道。存成字符串 id（可能是负数，比如 -1001234567890）。"""
    if not isinstance(value, list):
        raise ValueError("Telegram 群列表必须是列表")
    out: list[str] = []
    for item in value:
        text = str(item or "").strip()
        if not text:
            continue
        if len(text) > 32 or any(char in text for char in " /\\?#"):
            raise ValueError("Telegram 群 id 不合法")
        if text not in out:
            out.append(text)
    if len(out) > _CHAT_LIMIT:
        raise ValueError(f"Telegram 最多跟 {_CHAT_LIMIT} 个群/频道")
    return out


def validate_proxy_url(value: str) -> str:
    """代币查询代理：只允许本机地址。

    和 upstream_base 一个道理——不让群消息/查询跑到别的机器上去。
    本机代理（Clash / V2Ray 之类）在有些网络里是唯一能连上行情接口的路。
    """
    text = str(value or "").strip().rstrip("/")
    if not text:
        return ""
    parsed = urlsplit(text)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "http" or host not in _LOOPBACK_HOSTS:
        raise ValueError("代理只允许 http://127.0.0.1 或 http://localhost")
    if parsed.username or parsed.password or parsed.path not in {"", "/"}:
        raise ValueError("代理地址不能带路径、账号或查询参数")
    if parsed.port is None:
        raise ValueError("代理地址要带端口，例如 http://127.0.0.1:7897")
    return f"http://{host}:{parsed.port}"


def _clean_keywords(value: Any) -> list[str]:
    """高亮关键词：短、去重、限量。太长的词等于选中半个屏幕，直接拦掉。"""
    if not isinstance(value, list):
        raise ValueError("高亮关键词必须是列表")
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in value:
        word = str(item or "").strip()
        if not word:
            continue
        if len(word) > 20:
            raise ValueError("单个高亮关键词最多 20 个字")
        key = word.casefold()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(word)
    if len(cleaned) > KEYWORD_LIMIT:
        raise ValueError(f"高亮关键词最多 {KEYWORD_LIMIT} 个")
    return cleaned


def normalize_settings(raw: dict[str, Any]) -> dict[str, Any]:
    merged = default_settings()
    if not isinstance(raw, dict):
        raise ValueError("配置必须是对象")
    if "upstream_base" in raw:
        merged["upstream_base"] = validate_upstream_base(str(raw["upstream_base"]))
    if "gmgn_overlay" in raw:
        if not isinstance(raw["gmgn_overlay"], bool):
            raise ValueError("gmgn.ai 显示开关必须是布尔值")
        merged["gmgn_overlay"] = raw["gmgn_overlay"]
    if "float_panel" in raw:
        if not isinstance(raw["float_panel"], bool):
            raise ValueError("网页浮窗开关必须是布尔值")
        merged["float_panel"] = raw["float_panel"]
    if "ca_only" in raw:
        if not isinstance(raw["ca_only"], bool):
            raise ValueError("只看 CA 开关必须是布尔值")
        merged["ca_only"] = raw["ca_only"]
    if "gmgn_ca_only" in raw:
        if not isinstance(raw["gmgn_ca_only"], bool):
            raise ValueError("gmgn 只看 CA 开关必须是布尔值")
        merged["gmgn_ca_only"] = raw["gmgn_ca_only"]
    elif "ca_only" in raw:
        merged["gmgn_ca_only"] = merged["ca_only"]
    if "float_ca_only" in raw:
        if not isinstance(raw["float_ca_only"], bool):
            raise ValueError("浮窗只看 CA 开关必须是布尔值")
        merged["float_ca_only"] = raw["float_ca_only"]
    elif "ca_only" in raw:
        merged["float_ca_only"] = merged["ca_only"]
    if "all_feed_groups" in raw:
        merged["all_feed_groups"] = _clean_id_list(
            raw["all_feed_groups"], limit=GROUP_LIMIT, label="全部消息群"
        )
    if "ca_feed_groups" in raw:
        merged["ca_feed_groups"] = _clean_id_list(
            raw["ca_feed_groups"], limit=GROUP_LIMIT, label="只看 CA 群"
        )
    if "highlight_keywords" in raw:
        merged["highlight_keywords"] = _clean_keywords(raw["highlight_keywords"])
    if "collapse_spam" in raw:
        if not isinstance(raw["collapse_spam"], bool):
            raise ValueError("刷屏折叠开关必须是布尔值")
        merged["collapse_spam"] = raw["collapse_spam"]
    if "board_allow_unverified" in raw:
        if not isinstance(raw["board_allow_unverified"], bool):
            raise ValueError("排行榜未验证补位开关必须是布尔值")
        try:
            raw_revision = int(raw.get("settings_revision") or 0)
        except (TypeError, ValueError):
            raw_revision = 0
        # 版本 2 及更早没有可靠的显式选择记录；其中的 false 来自旧默认值
        # 或旧页面回写。迁移到版本 3 时统一打开，之后用户关闭才保留。
        merged["board_allow_unverified"] = (
            raw["board_allow_unverified"] if raw_revision >= 3 else True
        )
    if "compact_ui" in raw:
        if not isinstance(raw["compact_ui"], bool):
            raise ValueError("精简模式开关必须是布尔值")
        merged["compact_ui"] = raw["compact_ui"]
    if "context_collapsed" in raw:
        if not isinstance(raw["context_collapsed"], bool):
            raise ValueError("前后三句折叠开关必须是布尔值")
        merged["context_collapsed"] = raw["context_collapsed"]
    if "proxy_url" in raw:
        merged["proxy_url"] = validate_proxy_url(str(raw["proxy_url"]))
    if "telegram_api_id" in raw:
        api_id = str(raw["telegram_api_id"] or "").strip()
        if api_id and (not api_id.isdigit() or len(api_id) > 12):
            raise ValueError("api_id 应该是纯数字")
        merged["telegram_api_id"] = api_id
    if "telegram_api_hash" in raw:
        api_hash = str(raw["telegram_api_hash"] or "").strip()
        hexdigits = "0123456789abcdefABCDEF"
        if api_hash and (len(api_hash) != 32 or not all(c in hexdigits for c in api_hash)):
            raise ValueError("api_hash 应该是 32 位十六进制字符")
        merged["telegram_api_hash"] = api_hash
    if "telegram_chats" in raw:
        merged["telegram_chats"] = _clean_chat_ids(raw["telegram_chats"])
    if "telegram_enabled" in raw:
        if not isinstance(raw["telegram_enabled"], bool):
            raise ValueError("Telegram 开关必须是布尔值")
        merged["telegram_enabled"] = raw["telegram_enabled"]
    if "gmgn_api_key" in raw:
        key = str(raw.get("gmgn_api_key") or "").strip()
        if key and (not key.startswith("gmgn_") or len(key) > 256):
            raise ValueError("GMGN API Key 格式不正确")
        merged["gmgn_api_key"] = key
    if "mcap_format" in raw:
        # 已经统一成 K / M / B：老配置里的 "cn" 也直接落成 "en"
        merged["mcap_format"] = "en"
    if "blocked_groups" in raw:
        merged["blocked_groups"] = _clean_id_list(raw["blocked_groups"], limit=200, label="屏蔽群")
    if "blocked_users" in raw:
        merged["blocked_users"] = _clean_user_list(
            raw["blocked_users"], limit=200, label="屏蔽用户"
        )
    if "blocked_cas" in raw:
        merged["blocked_cas"] = _clean_cas(raw["blocked_cas"])
    if "block_labels" in raw:
        merged["block_labels"] = _clean_block_labels(raw["block_labels"])
    if "user_remarks" in raw:
        merged["user_remarks"] = _clean_remarks(raw["user_remarks"], label="用户备注")
    if "group_remarks" in raw:
        merged["group_remarks"] = _clean_remarks(raw["group_remarks"], label="群备注")
    if "starred_users" in raw:
        # 星标和重点关注都是用户自己的集合，不设人为条数上限；
        # 内容仍是去重后的字符串列表，过滤时按 Set 查找。
        merged["starred_users"] = _clean_user_list(raw["starred_users"], label="星标用户")
    if "focus_starred_users" in raw:
        merged["focus_starred_users"] = _clean_user_list(
            raw["focus_starred_users"], label="重点关注用户"
        )
    starred = set(merged.get("starred_users") or [])
    merged["focus_starred_users"] = [
        user for user in (merged.get("focus_starred_users") or []) if user in starred
    ]
    if "star_colors" in raw:
        merged["star_colors"] = _clean_star_colors(raw["star_colors"])
        merged["star_colors"] = {
            user: color for user, color in merged["star_colors"].items() if user in starred
        }
    if "group_users" in raw:
        merged["group_users"] = _clean_group_users(raw["group_users"])
    if "groups" in raw:
        groups = raw["groups"]
        if not isinstance(groups, list):
            raise ValueError("群列表必须是数组")
        if len(groups) > GROUP_LIMIT:
            raise ValueError(f"最多监控 {GROUP_LIMIT} 个群")
        cleaned: list[dict[str, str]] = []
        seen: set[str] = set()
        for item in groups:
            group = _clean_group(item)
            if group["id"] in seen:
                continue
            seen.add(group["id"])
            cleaned.append(group)
        merged["groups"] = cleaned
    unknown = set(raw) - {
        "upstream_base",
        "groups",
        "gmgn_overlay",
        "float_panel",
        "blocked_groups",
        "blocked_users",
        "blocked_cas",
        "block_labels",
        "user_remarks",
        "group_remarks",
        "starred_users",
        "focus_starred_users",
        "star_colors",
        "group_users",
        "ca_only",
        "gmgn_ca_only",
        "float_ca_only",
        "all_feed_groups",
        "ca_feed_groups",
        "highlight_keywords",
        "collapse_spam",
        "compact_ui",
        "context_collapsed",
        "proxy_url",
        "telegram_api_id",
        "telegram_api_hash",
        "telegram_chats",
        "telegram_enabled",
        "board_allow_unverified",
        "settings_revision",
        "gmgn_api_key",
        "mcap_format",
    }
    if unknown:
        raise ValueError("含有不支持的配置项")
    watched = {str(item["id"]) for item in merged.get("groups") or [] if item.get("id")}
    if watched:
        merged["group_users"] = {
            key: users for key, users in (merged.get("group_users") or {}).items() if key in watched
        }
    return merged


def display_group_ids(settings: dict[str, Any], *, ca_only: bool) -> list[str]:
    """全部消息和只看 CA 共用同一套群来源；空列表表示看监控里的全部群。

    ca_only 参数保留给旧调用方和持久化配置兼容，不再选择单独的 CA 来源。
    """
    picked = [str(item) for item in (settings.get("all_feed_groups") or []) if item]
    # 选群里勾了具体微信群时，Telegram 的群也要放行——它们是登录时单独勾的
    if picked:
        picked = picked + [f"tg:{item}" for item in (settings.get("telegram_chats") or [])]
    return picked


def group_senders_by_id(settings: dict[str, Any]) -> dict[str, list[str]]:
    """只监听部分用户的群。缺这个键表示全员；空数组表示这个群暂时谁都不显示。"""
    mapping = settings.get("group_users") or {}
    if not isinstance(mapping, dict):
        return {}
    cleaned: dict[str, list[str]] = {}
    for key, users in mapping.items():
        group_id = str(key or "")
        if not group_id:
            continue
        cleaned[group_id] = [str(item) for item in (users or []) if item]
    return cleaned


class SettingsStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._cache = self._load_file()
        self._stamp = self._snapshot()

    def _snapshot(self) -> tuple[int, int] | None:
        try:
            stat = self.path.stat()
        except OSError:
            return None
        return (stat.st_mtime_ns, stat.st_size)

    def _refresh(self) -> None:
        """文件被别的进程改过就重新读。

        没有这一步会出事：像 ./group-pulse.sh telegram 这种单独跑的工具改了磁盘上的配置，
        常驻服务却还抱着内存里的旧副本，下一次保存就把对方写的东西整个冲掉
        （Telegram 的选群结果就是这么丢的）。调用方必须已经持有 self._lock。
        """
        snapshot = self._snapshot()
        if snapshot is None or snapshot == self._stamp:
            return
        try:
            self._cache = self._load_file()
        except ValueError:
            return  # 文件正被写一半或者坏了，先用旧值，下次再看
        self._stamp = snapshot

    def _load_file(self) -> dict[str, Any]:
        if not self.path.exists():
            return default_settings()
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError("配置文件无法读取") from exc
        return normalize_settings(raw)

    def get(self) -> dict[str, Any]:
        with self._lock:
            self._refresh()
            return copy.deepcopy(self._cache)

    def replace(self, patch: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            self._refresh()
            updated = normalize_settings({**self._cache, **patch})
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.path.with_name(
                f".{self.path.name}.{secrets.token_hex(6)}.tmp"
            )
            try:
                temporary.write_text(
                    json.dumps(updated, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                harden(temporary)  # 里面有 GMGN Key / Telegram api_hash
                temporary.replace(self.path)
            finally:
                try:
                    temporary.unlink()
                except OSError:
                    pass
            self._cache = updated
            self._stamp = self._snapshot()
            return copy.deepcopy(updated)
