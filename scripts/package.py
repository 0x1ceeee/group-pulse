"""打一个可以发给别人的压缩包：uv run python scripts/package.py

只放源码、网页、脚本和文档；data/（聊天缓存、库密钥、Key）和 .venv 一律不进包。
"""

import re
import sys
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ITEMS = (
    "src",
    "web",
    "scripts",
    "tests",
    "docs",
    "pyproject.toml",
    "uv.lock",
    "README.md",
    "SECURITY.md",
    "CONTRIBUTING.md",
    "LICENSE",
    ".python-version",
    ".gitattributes",
    "group-pulse.sh",
    "group-pulse.cmd",
    "wechat-feed.sh",
    "wechat-feed.cmd",
    ".gitignore",
)
SKIP_DIRS = {"__pycache__", ".pytest_cache", ".ruff_cache"}
SKIP_FILES = {
    "scripts/direct_compare.py",
    "scripts/direct_e2e.py",
}
PRIVATE = {
    "direct.json",
    "settings.json",
    "api_token",
    "telegram.session",
    "telegram.session-journal",
    "calls.json",
    "feed.db",
    "feed.db-wal",
    "feed.db-shm",
    "feed.db-journal",
}


def versions() -> dict[str, str]:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    init = (ROOT / "src" / "grouppulse" / "__init__.py").read_text(encoding="utf-8")
    index = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    tags = {
        name: value
        for name, value in re.findall(
            r"(app\.css|feed\.js|app\.js)\?v=([^\"'\s>]+)", index
        )
    }
    found = {
        "pyproject.toml": project["project"]["version"],
        "__init__.py": re.search(r'__version__ = "([^"]+)"', init).group(1),
    }
    for name in ("app.css", "feed.js", "app.js"):
        if name not in tags:
            raise SystemExit(f"web/index.html 缺少 {name} 的 ?v= 版本标记")
        found[f"web/{name}"] = tags[name]
    return found


def files() -> list[Path]:
    picked: list[Path] = []
    for item in ITEMS:
        path = ROOT / item
        if path.is_file():
            picked.append(path)
            continue
        for child in sorted(path.rglob("*")):
            if not child.is_file() or SKIP_DIRS & set(child.relative_to(ROOT).parts):
                continue
            if child.relative_to(ROOT).as_posix() in SKIP_FILES:
                continue
            if child.suffix == ".pyc" or child.name.startswith("_run_"):
                continue
            picked.append(child)
    return picked


def main() -> int:
    found = versions()
    project_version = found["pyproject.toml"]
    if found["__init__.py"] != project_version:
        print("版本号不一致：", found)
        return 1
    tag_values = {key: value for key, value in found.items() if key.startswith("web/")}
    if len(set(tag_values.values())) != 1:
        print("web/index.html 三处静态资源版本不一致：", tag_values)
        return 1
    tag = next(iter(tag_values.values()))
    if not tag.startswith(project_version):
        print("web/index.html 的版本与项目版本不一致：", tag, project_version)
        return 1
    version = project_version
    picked = files()
    leaks = [path for path in picked if path.name in PRIVATE]
    if leaks:
        print("包里混进了本机数据：", leaks)
        return 1
    data_leaks = [path for path in picked if "data" in path.relative_to(ROOT).parts]
    if data_leaks:
        print("包里混进了 data/：", data_leaks)
        return 1
    dist = ROOT / "dist"
    dist.mkdir(exist_ok=True)
    target = dist / f"group-pulse-{version}.zip"
    base = f"group-pulse-{version}"
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in picked:
            archive.write(path, f"{base}/{path.relative_to(ROOT).as_posix()}")
    print(f"已生成 {target}（{len(picked)} 个文件，{target.stat().st_size // 1024} KB）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
