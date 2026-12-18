# 安全策略

群脉处理的是微信 / Telegram 的本地聊天数据，安全边界比普通工具更重要。
这份文档说明我们保护什么、不保护什么，以及怎么报告问题。

## 支持范围

- 最新 Release；
- `main` 分支上的最新提交。

更早的版本只做「能复现就看看」，不保证修复。

## 报告漏洞

请用 GitHub 仓库的 **Security → Report a vulnerability**（私密安全公告），
不要开公开 issue。

报告里请包含：

- 版本、操作系统、微信 / WDA 版本；
- 复现步骤和影响（能读到什么、能写什么）；
- 如果涉及日志，请先删掉群名、微信号、令牌、Key 和聊天正文。

**不要在报告里粘贴真实的 `data/` 内容、`direct.json`、`telegram.session`、
`api_token` 或任何 API Key。** 需要证明问题时，用自己造的假数据。

我们会尽量在 7 天内回复；这是个人维护的项目，没有企业级 SLA。

## 威胁模型

### 打算防住的

- 同一台电脑上的**其他系统账号**读取页面数据：接口要令牌，令牌文件 0600；
- 局域网里的其他设备访问服务：只绑定 `127.0.0.1`；
- 恶意网页跨源读取接口：没有 CORS 放行，cookie 是 `SameSite=Lax`；
- 误把本机数据提交到 Git 或打进压缩包：`.gitignore` + 打包脚本检查；
- 令牌长期留在浏览器地址栏 / 历史记录：页面加载后会从 URL 里移除 `?t=`。

### 不打算防住的

- **同一个操作系统账号下的恶意程序**。它能直接读 `data/`，等同于拿到全部聊天记录；
- 物理接触且磁盘未加密；
- WDA、微信、Telegram 客户端自身的漏洞或行为；
- 你主动点击的外链、你配置的代理；
- 微信服务条款层面的合规问题。

换句话说：群脉把「本机其他账号」和「局域网」挡在外面，但**真正的安全边界是你的电脑账号**。

## 敏感数据

| 文件 | 权限 | 泄露后果 |
| --- | --- | --- |
| `data/direct.json` | 0600 | 可解密微信本地库 |
| `data/telegram.session` | 0600 | Telegram 登录态 |
| `data/api_token` | 0600 | 可访问本地页面接口 |
| `data/settings.json` | 0600 | 群配置、备注、GMGN Key、`api_hash` |
| `data/feed.db*` | 0600 | 12 小时普通消息 + 14 天 CA 代表卡 |
| `data/board_security.json` | 0600 | 近期 CA 安全判定缓存 |
| `data/logs/`、`data/avatars/`、`data/stickers/` | 0700 | 元数据、头像、表情 |

完整的出网清单和处理建议见 [docs/注意事项.md](docs/注意事项.md)。

## 已实现的安全设计

- 服务只监听 `127.0.0.1:8765`；
- `/api/*` 统一校验访问令牌，比较用 `secrets.compare_digest`；
- 登录 cookie：`HttpOnly; SameSite=Lax`；
- 不放行 CORS；`POST /api/demo` 额外校验 `Content-Type` 与 `Origin`；
- uvicorn `access_log=False`，令牌不会因访问日志落盘；
- `data/` 目录 0700，敏感文件 0600；
- `scripts/package.py` 会拒绝包含 `data/`、密钥文件或本机 GMGN Key 的压缩包。

## 不在范围内的报告

- 「用同一个系统账号能读到 `data/`」——这是设计边界，不是漏洞；
- WDA / 微信 / Telegram 自身的问题——请报给对应项目；
- 需要先拿到本机账号或物理接触才能利用的问题；
- 上游行情接口（GMGN、DexScreener）的行为。

## 披露

修复发布后，如果你愿意，可以在 Release Notes 里署名致谢；不愿意也完全没问题。
