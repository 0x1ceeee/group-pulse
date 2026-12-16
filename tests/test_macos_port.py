"""macOS 移植部分的行为：密钥文件路径、只读 URI 转义。

这两个点是移植时唯一按平台分支的地方，钉住它们免得以后改动踩回去。
"""

import sys
import threading
from pathlib import Path

import pytest

from grouppulse.direct import read_wda_image_keys, wda_key_file
from grouppulse.wechatdb import WeChatDB, derive_key, sqlite_uri, table_name


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/tmp/some dir/message_0.db", "file:/tmp/some%20dir/message_0.db?mode=ro"),
        ("D:/wechat/msg/message_0.db", "file:D:/wechat/msg/message_0.db?mode=ro"),
        ("/tmp/a%b.db", "file:/tmp/a%25b.db?mode=ro"),
        ("/tmp/a#b.db", "file:/tmp/a%23b.db?mode=ro"),
    ],
)
def test_sqlite_uri_escapes_paths_without_touching_windows_drives(
    path: str, expected: str
) -> None:
    assert sqlite_uri(Path(path)) == expected


def test_wda_key_file_is_none_on_macos(monkeypatch):
    """macOS 默认不去读 ~/Library/Application Support，图片密钥走本机接口。"""
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.delenv("WECHAT_FEED_WDA_KEY_FILE", raising=False)
    assert wda_key_file() is None


def test_wda_key_file_env_override_wins(monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setenv("WECHAT_FEED_WDA_KEY_FILE", str(tmp_path / "account_keys.json"))
    assert wda_key_file() == tmp_path / "account_keys.json"


def test_wda_key_file_keeps_windows_default(monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("WECHAT_FEED_WDA_KEY_FILE", raising=False)
    monkeypatch.setenv("APPDATA", str(tmp_path))
    expected = tmp_path / "wechat-data-analysis-desktop" / "output" / "account_keys.json"
    assert wda_key_file() == expected


def test_read_wda_image_keys_returns_empty_when_path_is_none(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.delenv("WECHAT_FEED_WDA_KEY_FILE", raising=False)
    assert read_wda_image_keys("wxid_demo", "/Users/x/xwechat_files/wxid_demo/db_storage") == {}


def test_derive_key_known_answer():
    """钉住派生参数：轮数、盐长度或摘要算法一变，微信库就打不开了。"""
    derived = derive_key(b"0123456789abcdef0123456789abcdef", bytes(range(16)))
    assert derived.hex() == "994052bb6bb6c239f233894c12c45b434145288540920907d97663401873d33a"


def test_table_name_known_answer():
    assert table_name("12345678@chatroom") == "Msg_119a8175743562ed4ca81c079875e884"


def test_prime_cursors_initializes_all_shards_before_history():
    db = object.__new__(WeChatDB)
    db._lock = threading.Lock()
    db._primed = False
    touched: list[Path] = []
    db.shards = lambda: [Path("/tmp/message_0.db"), Path("/tmp/message_1.db")]
    db._shard_tables = lambda path: touched.append(path) or {}

    db.prime_cursors()

    assert touched == [Path("/tmp/message_0.db"), Path("/tmp/message_1.db")]
    assert db._primed is True
