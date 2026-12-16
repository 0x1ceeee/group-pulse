"""macOS 自检：把「装没装好 / 连不连得上 WDA / 能不能读到微信库」一次问清楚。

只用标准库，任何 python3 都能跑；判断 sqlcipher3 时才需要项目自己的 .venv 解释器。
这里只报「有没有、能不能、几个」，不打印任何密钥内容，也不打印聊天内容。
"""

from __future__ import annotations

import importlib.util
import json
import os
import platform
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_UPSTREAM = "http://127.0.0.1:10392"
LOCAL_API = "http://127.0.0.1:8765"

_OK = "  [ok]  "
_NO = "  [--]  "
_BAD = "  [!!]  "
_warnings: list[str] = []


def line(mark: str, text: str) -> None:
    print(f"{mark}{text}")


def head(text: str) -> None:
    print(f"\n{text}")


def real_interpreter() -> str:
    """venv 里的 python 是符号链接，TCC 认的是真正的可执行文件。"""
    return os.path.realpath(sys.executable)


def http_json(url: str, timeout: float = 8.0, token: str = "") -> tuple[object, str]:
    request = urllib.request.Request(url)
    if token:
        request.add_header("x-wf-token", token)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8")), ""
    except urllib.error.HTTPError as exc:
        return None, f"HTTP {exc.code}"
    except Exception as exc:  # noqa: BLE001 - 自检要把所有异常都报成人话
        return None, type(exc).__name__


def read_upstream() -> str:
    override = os.environ.get("WECHAT_FEED_UPSTREAM", "").strip()
    if override:
        return override.rstrip("/")
    try:
        settings = json.loads((ROOT / "data" / "settings.json").read_text(encoding="utf-8"))
        return str(settings.get("upstream_base") or DEFAULT_UPSTREAM).rstrip("/")
    except (OSError, json.JSONDecodeError):
        return DEFAULT_UPSTREAM


def check_system() -> None:
    head("1. 系统")
    line(
        _OK,
        f"架构 {platform.machine()}，macOS {platform.mac_ver()[0]}，"
        f"Python {platform.python_version()}",
    )
    if platform.machine() != "arm64":
        _warnings.append("WDA 的 macOS 版本目前只有 arm64 包，Intel 机器需要另找取密钥的办法")


def check_venv() -> None:
    head("2. 运行环境")
    uv = shutil.which("uv")
    line(_OK if uv else _BAD, f"uv：{uv or '没找到（先 brew install uv）'}")
    if not uv:
        _warnings.append("没有 uv，没法安装依赖")

    venv_python = ROOT / ".venv" / "bin" / "python"
    if venv_python.exists():
        line(_OK, f"项目 venv：{venv_python}")
        line(_OK, f"本解释器实体：{real_interpreter()}")
        line(_NO, "读不到微信库时，把上面这个实体路径加进「完全磁盘访问权限」")
    else:
        line(_BAD, "项目 venv 不存在（先执行 ./group-pulse.sh setup）")
        _warnings.append("还没装依赖")

    if importlib.util.find_spec("sqlcipher3") is None:
        line(_BAD, f"sqlcipher3：当前解释器读不到（{sys.executable}）")
        if venv_python.exists():
            try:
                out = subprocess.run(
                    [str(venv_python), "-c", "import sqlcipher3;print(sqlcipher3.__file__)"],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                if out.returncode == 0:
                    line(_OK, f"用项目 venv 可以 import：{out.stdout.strip()}")
                else:
                    tail = out.stderr.strip().splitlines()[-1:]
                    line(_BAD, f"项目 venv 里也 import 不了：{tail}")
                    _warnings.append("sqlcipher3 装不上，微信库读不了")
            except OSError as exc:
                line(_BAD, f"调用项目 venv 失败：{type(exc).__name__}")
    else:
        line(_OK, "sqlcipher3：可以 import")


def check_wda(upstream: str) -> dict:
    head(f"3. WeChatDataAnalysis（{upstream}）")
    status, err = http_json(f"{upstream}/api/chat/realtime/status")
    if status is None:
        line(_BAD, f"连不上（{err}）。先把 WDA 打开，并完成一次解密")
        _warnings.append("WDA 没在跑或端口不对")
        return {}

    realtime = status.get("realtime") or {}
    account = str(status.get("account") or realtime.get("account") or "")
    db_dir = str(realtime.get("db_storage_dir") or "")
    line(_OK if account else _NO, f"账号：{account or '没读到'}")
    line(_OK if db_dir else _NO, f"库目录：{db_dir or '没读到'}")

    if not account or not db_dir:
        _warnings.append("WDA 还没选出账号或库目录，先在 WDA 里完成解密")
        return {}

    query = urllib.parse.urlencode({"account": account, "db_storage_path": db_dir})
    keys, err = http_json(f"{upstream}/api/keys?{query}")
    if keys is None:
        line(_BAD, f"取密钥接口失败（{err}）")
        _warnings.append("取不到库密钥")
        return {"account": account, "db_dir": db_dir}

    payload = keys.get("keys") if isinstance(keys, dict) else None
    payload = payload if isinstance(payload, dict) else keys
    has_db = len(str((payload or {}).get("db_key") or "")) == 64
    has_img = bool((payload or {}).get("image_aes_key")) and bool(
        (payload or {}).get("image_xor_key")
    )
    db_text = "已就绪" if has_db else "没有，WDA 里还没解出来"
    img_text = "已就绪" if has_img else "没有（群图片会显示占位）"
    line(_OK if has_db else _BAD, f"库密钥（db_key）：{db_text}")
    line(_OK if has_img else _NO, f"图片密钥：{img_text}")
    if not has_db:
        _warnings.append("WDA 里没有可用的库密钥")
    if not has_img:
        _warnings.append("没有图片密钥，群图片解不开（不影响文字消息）")
    return {"account": account, "db_dir": db_dir}


def check_wechat_files(info: dict) -> None:
    head("4. 微信本机数据（只读检查，不读内容）")
    db_dir = Path(str(info.get("db_dir") or ""))
    if not str(db_dir) or not db_dir.exists():
        line(_BAD, "库目录不存在")
        _warnings.append("微信库目录不存在")
        return

    try:
        entries = sorted(p.name for p in db_dir.iterdir())
        line(_OK, f"库目录可读，下面有 {len(entries)} 个条目")
    except PermissionError:
        line(_BAD, "库目录读不了（注意：这反映的是当前这个终端的权限）")
        line(_NO, "如果下面第 5 项显示数据来源是 direct，说明服务自己读得到，这里可以忽略")
        line(_NO, "否则给下面这个二进制开「完全磁盘访问权限」：")
        line(_NO, f"       {real_interpreter()}")
        _warnings.append(
            "库目录读不了。先看第 5 项：若服务的数据来源是 direct 就无需处理；"
            "否则给上面那个二进制开完全磁盘访问权限"
        )
        return
    except OSError as exc:
        line(_BAD, f"列目录失败：{type(exc).__name__}")
        _warnings.append("库目录读不了")
        return

    for relative, label in (
        ("message", "message/message_N.db"),
        ("session/session.db", "session/session.db"),
        ("contact/contact.db", "contact/contact.db"),
        ("head_image/head_image.db", "head_image/head_image.db（可选，头像）"),
    ):
        target = db_dir / relative
        line(_OK if target.exists() else _NO, f"{label}：{'有' if target.exists() else '没有'}")

    attach = db_dir.parent / "msg" / "attach"
    attach_text = "有" if attach.is_dir() else "没有（群图片会显示占位）"
    line(_OK if attach.is_dir() else _NO, f"群图片目录 msg/attach：{attach_text}")

def check_service() -> None:
    head("5. 本地服务")
    health, err = http_json(f"{LOCAL_API}/api/health", timeout=6.0)
    if health is None:
        if err == "HTTP 401":
            line(_OK, "在运行（接口需要访问令牌，自检不读取令牌）")
            return
        line(_NO, f"没在跑（{err}）——./group-pulse.sh start")
        return
    source = ""
    if isinstance(health, dict):
        source = str(health.get("source") or health.get("data_source") or "")
    line(_OK, f"在跑，数据来源 source={source or '未知'}（direct=直读，wda=走 WDA）")
    if source and source != "direct":
        _warnings.append("数据来源还是 wda，不是直读：WDA 里的密钥多半还没解出来")


def main() -> int:
    print("群脉 · macOS 自检")
    print(f"项目目录：{ROOT}")
    check_system()
    check_venv()
    upstream = read_upstream()
    info = check_wda(upstream)
    if info:
        check_wechat_files(info)
    check_service()

    head("结论")
    if _warnings:
        for item in _warnings:
            print(f"  - {item}")
        print("\n按上面的顺序逐条解决，改完再跑一次本自检。")
    else:
        print("  没发现问题。打开 http://127.0.0.1:8765/ 就能看了。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
