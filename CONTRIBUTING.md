# 参与开发

欢迎提 issue 和 PR。这个项目处理本机聊天数据，所以「测试里不要出现真实数据」
是硬性要求。

## 环境

```bash
uv sync
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check src tests scripts
```

Windows 把 `.venv/bin/python` 换成 `.venv\Scripts\python.exe`。

macOS 需要 Python 3.12（`.python-version` 已钉住），否则 `sqlcipher3-wheels`
可能现场编译失败。

## 代码结构

| 路径 | 作用 |
| --- | --- |
| `src/grouppulse/server.py` | FastAPI 接口、令牌、页面、排行榜 |
| `src/grouppulse/store.py` | SQLite 存储、分页、上下文、提及统计 |
| `src/grouppulse/direct.py` · `wechatdb.py` | 只读微信库 |
| `src/grouppulse/telegram.py` | Telegram 只读接入 |
| `src/grouppulse/tokens.py` | GMGN / DexScreener 行情、限频、缓存 |
| `src/grouppulse/upstream.py` · `normalize.py` | 消息归一化与入流 |
| `web/` | 本地页面（无构建步骤，直接改） |

## 测试数据

- 只用合成的 `wxid_alpha`、`12345678@chatroom` 这类假值；
- 不要提交真实聊天记录、真实群 ID、真实微信号、头像或截图；
- 不要提交任何 `.env`、Key、`direct.json`、`telegram.session`、`feed.db`；
- 需要测试行情时，用公开的合约地址或明显的假地址。

## 提交前

1. 跑测试和 lint；
2. 改了 `web/`：把 `web/index.html` 里三处 `?v=` 换一个新后缀；
3. 改了 `src/`：本地重启一次，确认日志里出现「本地页面 http://127.0.0.1:8765/」；
4. 改了行为或配置：同步更新 `README.md` 或 `docs/`；
5. 确认 `git status` 里没有 `data/`、`dist/`、`.venv/`、`AGENTS.md`。

## PR

- 一个 PR 只做一件事，说明「改了什么、为什么」；
- 涉及隐私或安全的改动，请在描述里写清边界；
- 不要为了让测试通过而放宽令牌、CORS、路径校验。

发现安全问题时不要开公开 issue，按 [SECURITY.md](SECURITY.md) 私密报告。
