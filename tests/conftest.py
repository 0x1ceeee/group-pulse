from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tests.support import ROOT


@pytest.fixture
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setenv("WECHAT_FEED_HOME", str(tmp_path))
    monkeypatch.setenv("WECHAT_FEED_ROOT", str(ROOT))
    monkeypatch.setenv("WECHAT_FEED_DISABLE_UPSTREAM", "1")
    monkeypatch.setenv("WECHAT_FEED_DISABLE_TOKEN", "1")
    monkeypatch.setenv("WECHAT_FEED_DISABLE_DIRECT", "1")
    from grouppulse.config import api_token
    from grouppulse.server import create_app

    with TestClient(create_app()) as test_client:
        # 接口要带访问令牌；这里用临时目录里刚生成的那串（不是本机真实令牌）
        test_client.headers.update({"x-wf-token": api_token(tmp_path)})
        yield test_client
