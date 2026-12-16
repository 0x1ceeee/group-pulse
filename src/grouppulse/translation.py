"""按需调用 macOS 系统翻译，不常驻模型，也不把聊天正文交给外部 API。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import platform
import plistlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_LATIN_LETTER = re.compile(r"[A-Za-z]")
_URL = re.compile(r"(?i)\b(?:https?://|www\.)[^\s<>]+")
_EVM_ADDRESS = re.compile(r"\b0x[0-9a-f]{40,64}\b", re.IGNORECASE)
_TICKER = re.compile(r"\$[A-Za-z][A-Za-z0-9]{1,15}\b")
_HANDLE = re.compile(r"(?<![\w.])@[A-Za-z_][A-Za-z0-9_.-]{0,63}\b")
_EMAIL = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_TRAILING_URL_PUNCTUATION = ".,!?;:)]}，。！？；：）】》"
_HELPER_VERSION = "1"
_CRYPTO_PHRASES = (
    ("流动性池合同", "流动性池合约"),
    ("智能合同", "智能合约"),
    ("合同所有权", "合约所有权"),
    ("官方合同", "官方合约"),
    ("合同地址", "合约地址"),
    ("代币合同", "代币合约"),
    ("项目合同", "项目合约"),
)


class TranslationError(RuntimeError):
    """系统翻译不可用或返回结果不合格。"""

    def __init__(self, message: str, *, status: str = "error") -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class TranslationPart:
    text: str
    translate: bool


@dataclass(frozen=True)
class ProtectedText:
    parts: tuple[TranslationPart, ...]

    @property
    def text(self) -> str:
        return "".join(part.text for part in self.parts)

    @property
    def request_texts(self) -> list[str]:
        return [part.text for part in self.parts if part.translate]


def translation_source_hash(text: str, quote_text: str = "") -> str:
    raw = json.dumps(
        {"text": str(text or ""), "quoteText": str(quote_text or "")},
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def is_translation_candidate(text: str) -> bool:
    """有英文正文或引用就允许手动翻译；纯 CA、链接和纯中文不显示按钮。"""

    value = str(text or "")
    if not value:
        return False
    visible = _URL.sub(" ", value)
    visible = _EVM_ADDRESS.sub(" ", visible)
    visible = _TICKER.sub(" ", visible)
    visible = _EMAIL.sub(" ", visible)
    visible = _HANDLE.sub(" ", visible)
    visible = re.sub(r"\[(?:图片|表情|视频|语音|位置|文件|转账|链接|消息)\]", " ", visible)
    return len(_LATIN_LETTER.findall(visible)) >= 2


def protect_translation_text(
    text: str,
    *,
    addresses: list[str] | None = None,
    tickers: list[str] | None = None,
) -> ProtectedText:
    """把链接、合约、代币、用户名和邮箱换成标记，翻译后再原样放回。"""

    raw = str(text or "")
    spans: list[tuple[int, int, str]] = []

    def add_matches(pattern: re.Pattern[str], *, trim: bool = False) -> None:
        for match in pattern.finditer(raw):
            start, end = match.span()
            if trim:
                while end > start and raw[end - 1] in _TRAILING_URL_PUNCTUATION:
                    end -= 1
            overlaps = any(
                end > other_start and start < other_end
                for other_start, other_end, _ in spans
            )
            if end > start and not overlaps:
                spans.append((start, end, raw[start:end]))

    add_matches(_URL, trim=True)
    add_matches(_EVM_ADDRESS)
    add_matches(_TICKER)
    add_matches(_EMAIL)
    add_matches(_HANDLE)

    for value in [*(addresses or []), *(tickers or [])]:
        needle = str(value or "").strip()
        if not needle:
            continue
        flags = re.IGNORECASE if needle.lower().startswith("0x") else 0
        add_matches(re.compile(re.escape(needle), flags))

    spans.sort()
    parts: list[TranslationPart] = []

    def append_text(value: str) -> None:
        if not value:
            return
        core = value.strip()
        if not core:
            parts.append(TranslationPart(value, False))
            return
        start = value.find(core)
        leading = value[:start]
        trailing = value[start + len(core) :]
        if leading:
            parts.append(TranslationPart(leading, False))
        parts.append(TranslationPart(core, bool(_LATIN_LETTER.search(core))))
        if trailing:
            parts.append(TranslationPart(trailing, False))

    cursor = 0
    for start, end, value in spans:
        before = raw[cursor:start]
        append_text(before)
        parts.append(TranslationPart(value, False))
        cursor = end
    tail = raw[cursor:]
    append_text(tail)
    return ProtectedText(tuple(parts))


def restore_translation_text(translated: list[str], protected: ProtectedText) -> str:
    requests = protected.request_texts
    if len(translated) != len(requests):
        raise TranslationError("系统翻译返回的段落数量不完整", status="invalid")
    iterator = iter(translated)
    restored = "".join(
        str(next(iterator)) if part.translate else part.text
        for part in protected.parts
    )
    return _tidy_crypto_chinese(restored)


class SystemTranslator:
    """按需启动一个短命的 macOS 辅助 App，完成系统翻译后立即退出。"""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.app = folder / "GroupPulseTranslate.app"
        self.source = Path(__file__).with_name("native") / "macos_translation_helper.swift"
        self._build_lock = threading.Lock()
        self._run_lock = asyncio.Lock()

    async def status(self) -> dict[str, Any]:
        if sys.platform != "darwin":
            return self._status("unsupported", "系统翻译只在 macOS 上可用")
        if not _macos_supports_translation():
            return self._status("unsupported", "需要 macOS 15 或更高版本")
        try:
            result = await asyncio.to_thread(self._invoke, "status", [], timeout=45)
        except TranslationError as exc:
            return self._status(exc.status, str(exc))
        return {
            "ready": bool(result.get("ok")),
            "status": str(result.get("status") or "error"),
            "message": _status_message(str(result.get("status") or "error")),
        }

    async def prepare(self) -> dict[str, Any]:
        async with self._run_lock:
            result = await asyncio.to_thread(self._invoke, "prepare", [], timeout=300)
        return {
            "ready": bool(result.get("ok")),
            "status": str(result.get("status") or "error"),
            "message": _status_message(str(result.get("status") or "error")),
        }

    async def translate(self, texts: list[str]) -> list[str]:
        if not texts:
            return []
        async with self._run_lock:
            result = await asyncio.to_thread(self._invoke, "translate", texts, timeout=60)
        translated = result.get("translations")
        if not isinstance(translated, list) or len(translated) != len(texts):
            raise TranslationError("系统翻译没有返回完整结果")
        return [str(item) for item in translated]

    def _invoke(self, mode: str, texts: list[str], *, timeout: int) -> dict[str, Any]:
        app = self._ensure_helper()
        self.folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        with tempfile.TemporaryDirectory(prefix="request-", dir=self.folder) as temp:
            temp_dir = Path(temp)
            input_path = temp_dir / "input.json"
            output_path = temp_dir / "output.json"
            input_path.write_text(
                json.dumps({"texts": texts}, ensure_ascii=False),
                encoding="utf-8",
            )
            input_path.chmod(0o600)
            command = [
                str(app / "Contents" / "MacOS" / "group-pulse-translate"),
                mode,
                str(input_path),
                str(output_path),
            ]
            try:
                subprocess.run(
                    command,
                    check=False,
                    capture_output=True,
                    timeout=timeout,
                )
            except subprocess.TimeoutExpired as exc:
                raise TranslationError("系统翻译等待超时", status="timeout") from exc
            if not output_path.is_file():
                raise TranslationError("系统翻译没有返回结果")
            output_path.chmod(0o600)
            try:
                payload = json.loads(output_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise TranslationError("系统翻译返回了无效结果") from exc
        if not isinstance(payload, dict):
            raise TranslationError("系统翻译返回了无效结果")
        status = str(payload.get("status") or "error")
        if not payload.get("ok"):
            if status == "supported":
                raise TranslationError("中英翻译语言包尚未安装", status=status)
            if status == "unsupported":
                raise TranslationError("系统不支持英文翻译成简体中文", status=status)
            if status == "timeout":
                raise TranslationError("系统翻译等待超时", status=status)
            raise TranslationError("系统翻译失败", status=status)
        return payload

    def _ensure_helper(self) -> Path:
        if not self.source.is_file():
            raise TranslationError("缺少系统翻译辅助程序源码", status="unavailable")
        source_hash = hashlib.sha256(
            (_HELPER_VERSION + "\0").encode("utf-8") + self.source.read_bytes()
        ).hexdigest()
        stamp = self.folder / "helper.sha256"
        executable = self.app / "Contents" / "MacOS" / "group-pulse-translate"
        if executable.is_file() and stamp.is_file():
            try:
                if stamp.read_text(encoding="utf-8").strip() == source_hash:
                    return self.app
            except OSError:
                pass
        with self._build_lock:
            if executable.is_file() and stamp.is_file():
                try:
                    if stamp.read_text(encoding="utf-8").strip() == source_hash:
                        return self.app
                except OSError:
                    pass
            self._build_helper()
            stamp.write_text(source_hash, encoding="utf-8")
            stamp.chmod(0o600)
        return self.app

    def _build_helper(self) -> None:
        swiftc = shutil.which("swiftc")
        xcrun = shutil.which("xcrun")
        codesign = shutil.which("codesign")
        if not swiftc or not xcrun or not codesign:
            raise TranslationError(
                "需要安装 Xcode Command Line Tools 才能启用系统翻译",
                status="unavailable",
            )
        self.folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        contents = self.app / "Contents"
        executable_dir = contents / "MacOS"
        executable_dir.mkdir(parents=True, exist_ok=True)
        executable = executable_dir / "group-pulse-translate"
        info = {
            "CFBundleExecutable": executable.name,
            "CFBundleIdentifier": "local.group-pulse.translate",
            "CFBundleName": "Group Pulse Translate",
            "CFBundlePackageType": "APPL",
            "CFBundleVersion": "1",
            "CFBundleShortVersionString": "1.0",
            "LSMinimumSystemVersion": "15.0",
            "LSUIElement": True,
            "NSHighResolutionCapable": True,
            "NSPrincipalClass": "NSApplication",
        }
        (contents / "Info.plist").write_bytes(plistlib.dumps(info))
        sdk = subprocess.run(
            [xcrun, "--sdk", "macosx", "--show-sdk-path"],
            check=False,
            capture_output=True,
            text=True,
        ).stdout.strip()
        sdk_paths = _sdk_candidates(Path(sdk) if sdk else None)
        machine = platform.machine() or "arm64"
        target_arch = "x86_64" if machine == "x86_64" else "arm64"
        target = f"{target_arch}-apple-macos15.0"
        cache = self.folder / "swift-cache"
        cache.mkdir(parents=True, exist_ok=True)
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin:/usr/sbin:/sbin"),
            "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
            "CLANG_MODULE_CACHE_PATH": str(cache / "clang"),
            "SWIFT_MODULE_CACHE_PATH": str(cache / "swift"),
        }
        for sdk_path in sdk_paths:
            command = [
                swiftc,
                "-sdk",
                str(sdk_path),
                "-parse-as-library",
                "-O",
                "-target",
                target,
                "-framework",
                "AppKit",
                "-framework",
                "SwiftUI",
                "-framework",
                "Translation",
                str(self.source),
                "-o",
                str(executable),
            ]
            try:
                result = subprocess.run(
                    command,
                    check=False,
                    capture_output=True,
                    text=True,
                    env=env,
                    timeout=90,
                )
            except subprocess.TimeoutExpired:
                continue
            if result.returncode == 0:
                break
        else:
            raise TranslationError("系统翻译辅助程序编译失败", status="unavailable")
        signed = subprocess.run(
            [codesign, "--force", "--deep", "--sign", "-", str(self.app)],
            check=False,
            capture_output=True,
            text=True,
        )
        if signed.returncode != 0:
            raise TranslationError("系统翻译辅助程序签名失败", status="unavailable")

    @staticmethod
    def _status(status: str, message: str) -> dict[str, Any]:
        return {"ready": False, "status": status, "message": message}


def _status_message(status: str) -> str:
    return {
        "installed": "中英翻译语言包已就绪",
        "supported": "系统支持中英翻译，语言包尚未安装",
        "unsupported": "当前系统不支持英文翻译成简体中文",
        "unavailable": "系统翻译组件不可用",
        "timeout": "系统翻译等待超时",
    }.get(status, "系统翻译暂不可用")


def _tidy_crypto_chinese(text: str) -> str:
    """系统词典会把链上的 contract 译成“合同”，统一成群聊里的“合约”。"""

    value = str(text or "")
    for source, target in _CRYPTO_PHRASES:
        value = value.replace(source, target)
    return re.sub(r"(?:永久地?)?(?:消耗了|烧毁了|燃烧了)流动性", "销毁流动性", value)


def _macos_supports_translation() -> bool:
    version = platform.mac_ver()[0]
    try:
        major = int(version.split(".", 1)[0])
    except (TypeError, ValueError):
        return False
    return major >= 15


def _sdk_candidates(preferred: Path | None) -> list[Path]:
    candidates: list[Path] = []
    if preferred:
        sdk_dir = preferred.parent
        discovered = sorted(
            (
                path
                for path in sdk_dir.glob("MacOSX*.sdk")
                if _sdk_version(path.name) >= (15,)
            ),
            key=lambda path: _sdk_version(path.name),
        )
        candidates.extend(discovered)
    if preferred:
        candidates.append(preferred)
    unique: list[Path] = []
    seen: set[str] = set()
    for path in candidates:
        key = str(path.resolve())
        if key not in seen and path.is_dir():
            seen.add(key)
            unique.append(path)
    return unique


def _sdk_version(name: str) -> tuple[int, ...]:
    match = re.search(r"MacOSX(\d+(?:\.\d+)*)\.sdk", name)
    if not match:
        return ()
    return tuple(int(part) for part in match.group(1).split("."))
