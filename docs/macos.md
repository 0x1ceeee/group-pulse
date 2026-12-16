# 群脉 · macOS 安装与说明

macOS 版和 Windows 版共用同一套读库、解图、页面代码；差异主要在启动方式、
磁盘权限和 WDA 的密钥接口上。

## 前置条件

| 项目 | 要求 |
| --- | --- |
| 机器 | Apple Silicon（WDA 的 macOS 版只发 arm64 包） |
| 系统 | macOS 15 或更高 |
| 微信 | macOS 版微信 4.x，已登录、群消息已同步到这台机器 |
| 浏览器 | Chrome / Edge / Safari |
| uv | `brew install uv`，或 `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| WDA | 开源版，**只用来取一次密钥**。本项目不含 WDA |
| 浏览器插件 | 不需要 |

## 安装

### 1. 装 uv

```bash
brew install uv
```

装完重新开一个终端窗口。

### 2. 把项目放到固定位置

建议 `~/group-pulse`。开机自启记的是绝对路径，之后不要随意挪动；真挪了重新 `install` 即可。

```bash
git clone https://github.com/0x1ceeee/group-pulse.git ~/group-pulse
cd ~/group-pulse
```

没有用 Git 的话，解压后把目录放到同样位置即可。

### 3. 装依赖

```bash
./group-pulse.sh setup
```

这一步会拉 Python 3.12 和依赖，不会动系统自带的 Python。

### 4. 用 WDA 取一次密钥

到 [WeChatDataAnalysis 的 Releases](https://github.com/LifeArchiveProject/WeChatDataAnalysis/releases)
下载 `WeChatDataAnalysis-<版本>-mac-arm64.dmg`，装好打开。

按它界面上的提示走，大致是：临时重签名微信 → 退出账号 → 启动监测 → 重新登录 →
从内存里抓密钥 → 恢复官方微信。三件事要有数：

- **只有一次登录窗口**。它说「监测已就绪」之后再重新登录，登录早了这一轮就废了。
- 抓完就可以把 WDA 关掉，普通使用不需要它常驻。
- 微信升级或换账号会让密钥失效，那时 `status` 会显示 `wda`，重开 WDA 再抓一次。

WDA 本身的风险（管理员权限、自签证书、自动更新）见 [注意事项](注意事项.md) 第四节。

### 5. 自检

```bash
./group-pulse.sh doctor
```

它按顺序检查：系统与架构、uv 与依赖、WDA 连不连得上、密钥拿没拿到、微信库读不读得了、
本地服务在不在跑。**它只报「有没有、能不能」，不打印密钥内容，也不打印聊天内容。**

### 6. 给磁盘权限

如果 doctor 说库目录读不了，把 doctor 打印出的「本解释器实体」路径加进：

**系统设置 → 隐私与安全性 → 完全磁盘访问权限 → ＋**

然后重新开一个终端窗口再跑一次 doctor。

### 7. 启动并设置开机自启

```bash
./group-pulse.sh install
./group-pulse.sh status      # 数据来源显示 direct 即可
./group-pulse.sh open
```

本地页面：<http://127.0.0.1:8765/>

## 日常命令

| 命令 | 作用 |
| --- | --- |
| `./group-pulse.sh start` | 后台启动（终端方式，可能没有磁盘权限） |
| `./group-pulse.sh stop` | 停止 |
| `./group-pulse.sh restart` | 重启（改了 `src/` 或配置后） |
| `./group-pulse.sh status` | 是否在跑、内存、数据来源、开机自启 |
| `./group-pulse.sh install` / `uninstall` | 开启 / 取消开机自启 |
| `./group-pulse.sh logs` | 最近 40 行日志 |
| `./group-pulse.sh doctor` | 全套自检 |
| `./group-pulse.sh open` | 带令牌打开本地页面 |
| `./group-pulse.sh telegram` | 登录 Telegram 并选群 |

想看实时输出就前台跑 `.venv/bin/python -m grouppulse serve`（先 `stop` 掉后台的，
两个会抢 8765 端口）。

## macOS 上需要额外知道的事

**Python 必须是 3.12。** 已经由 `.python-version` 钉住；如果看到 `sqlcipher3-wheels`
在「Building wheel…」然后失败，多半是解释器跑到 3.15 去了。确认 `.python-version`
还在，然后 `rm -rf .venv && ./group-pulse.sh setup`。

**开机自启走 LaunchAgent**，标签是 `local.group-pulse`，plist 写在
`~/Library/LaunchAgents/local.group-pulse.plist`。`uninstall` 会把它挪到
`data/group-pulse.plist.removed`，不是直接删掉。

**图片密钥的来源和 Windows 不一样。** Windows 版会去读 WDA 生成的
`%APPDATA%\wechat-data-analysis-desktop\output\account_keys.json`；macOS 上那个文件在
`~/Library/Application Support/` 下面，而那个目录同时装着浏览器和钱包类应用的配置，
本服务默认不去翻。macOS 的图片密钥走 WDA 的本机接口（`/api/keys` 返回
`image_aes_key` 和 `image_xor_key`）。

如果确实想让本服务去读那个文件，可以显式指定（不推荐）：

```bash
WECHAT_FEED_WDA_KEY_FILE="$HOME/Library/Application Support/wechat-data-analysis-desktop/output/account_keys.json" ./group-pulse.sh restart
```

**WDA 的端口可以在它界面里改。** 改过的话，本服务的上游地址也要跟着改：
本地页面右上角的设置，或者菜单里的「设置上游地址」。

**`scripts/` 里的 `.ps1` 和 `direct_e2e.py` 是 Windows 专用**，macOS 上不用管；
`make_icon.py` 只有改素材时才用得到。

## 排错

| 现象 | 先看这里 |
| --- | --- |
| `setup` 卡在编译 sqlcipher3 然后失败 | 解释器版本不对，见上面「Python 必须是 3.12」 |
| doctor 说 WDA 连不上 | WDA 没开，或端口不是 10392 |
| doctor 说没有 db_key | WDA 里密钥还没抓到，回第 4 步 |
| doctor 说库目录读不了 | 给「本解释器实体」开完全磁盘访问权限，见第 6 步 |
| `status` 一直显示 `wda` 而不是 `direct` | 密钥没生效：WDA 重抓一次，或看 `logs` |
| 群图片一直是占位 | 没拿到图片密钥（不影响文字）；高清图还需要你在微信里点开过一次 |
| 本地页面打不开 | 先 `status`，再 `logs`；401 就用 `open` 打开 |

## 验证到什么程度

- 单元测试覆盖读库参数、消息解析、图片解密、接口和打包检查；当前版本共 149 个测试。
- 在 Apple Silicon + macOS 15 上验证过直读消息、本地页面和 LaunchAgent；
  其他 macOS 版本与微信小版本没有逐一验证。
- WDA 对新版微信的取密钥成功率不由本项目决定；失败时以 WDA 的说明为准。
