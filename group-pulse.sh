#!/bin/bash
# 群脉 · macOS 启动器
#   ./group-pulse.sh setup | start | stop | restart | status | install | uninstall | logs | doctor | open
#
# 和 Windows 的 group-pulse.cmd 一一对应，只是把「启动文件夹 + pythonw」换成
# 「LaunchAgent + 无窗口后台进程」。

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LABEL="local.group-pulse"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
PIDFILE="$ROOT/data/group-pulse.pid"
LOG="$ROOT/data/logs/group-pulse.log"
VENV_PY="$ROOT/.venv/bin/python"
PORT=8765
LOCAL_API="http://127.0.0.1:$PORT"

ok()   { printf '  %s\n' "$1"; }
warn() { printf '  !! %s\n' "$1"; }

usage() {
  cat <<'TXT'
用法：./group-pulse.sh <命令>

  setup       安装依赖（用 uv）
  start       后台启动本地服务
  stop        停止
  restart     重启（改了代码或配置后用）
  status      是否在跑、内存、数据来源、是否开机自启
  install     开启开机自启（LaunchAgent）
  uninstall   取消开机自启
  logs        看最近 40 行日志
  doctor      自检：环境、WDA、密钥、微信库权限、服务状态
  open        用浏览器打开本地页面
  telegram    设置 Telegram（登录、挑选要跟的群/频道）
TXT
}

need_venv() {
  if [ ! -x "$VENV_PY" ]; then
    warn "还没装依赖。先执行：./group-pulse.sh setup"
    return 1
  fi
  return 0
}

pid_of() {
  [ -f "$PIDFILE" ] || return 1
  local pid
  pid="$(cat "$PIDFILE" 2>/dev/null)"
  case "$pid" in
    ''|*[!0-9]*) return 1 ;;
  esac
  kill -0 "$pid" 2>/dev/null || return 1
  printf '%s' "$pid"
}

port_owner() {
  lsof -nP -iTCP:"$PORT" -sTCP:LISTEN -t 2>/dev/null | head -n 1
}

is_our_process() {
  local pid="${1:-}"
  [ -n "$pid" ] || return 1
  local command
  command="$(ps -o command= -p "$pid" 2>/dev/null || true)"
  case "$command" in
    *grouppulse*serve*) return 0 ;;
  esac
  return 1
}

service_pid() {
  # 先看 pidfile（本脚本 start 起的），再问 launchd（开机自启起的）。
  # launchd 启动的进程不写 pidfile，早期版本只看 pidfile 会误报"没在跑"。
  local pid
  pid="$(pid_of || true)"
  if [ -n "${pid:-}" ]; then
    printf '%s' "$pid"
    return 0
  fi
  launchctl print "gui/$UID/$LABEL" 2>/dev/null \
    | sed -n 's/^[[:space:]]*pid = \([0-9][0-9]*\)$/\1/p' | head -n 1
}

launchd_loaded() {
  launchctl print "gui/$UID/$LABEL" >/dev/null 2>&1
}

launchd_pid() {
  launchctl print "gui/$UID/$LABEL" 2>/dev/null \
    | sed -n 's/^[[:space:]]*pid = \([0-9][0-9]*\)$/\1/p' | head -n 1
}

data_source() {
  [ -x "$VENV_PY" ] || return 0
  # 令牌只在 Python 进程内读取并放进请求头，不进入 curl/ps 的命令行参数。
  "$VENV_PY" - "$ROOT/data/api_token" "$LOCAL_API/api/health" <<'PY' 2>/dev/null
import json
import sys
import urllib.request
from pathlib import Path

token_path, url = sys.argv[1:]
request = urllib.request.Request(url)
try:
    token = Path(token_path).read_text(encoding="utf-8").strip()
except OSError:
    token = ""
if token:
    request.add_header("x-wf-token", token)
try:
    with urllib.request.urlopen(request, timeout=10) as response:
        print(json.load(response).get("source") or "")
except Exception:
    pass
PY
}

cmd_setup() {
  if ! command -v uv >/dev/null 2>&1; then
    warn "没有找到 uv。任选一种装好再回来："
    echo "       brew install uv"
    echo "       curl -LsSf https://astral.sh/uv/install.sh | sh"
    exit 1
  fi
  echo "在 $ROOT 安装依赖…"
  ( cd "$ROOT" && uv sync ) || { warn "uv sync 失败，把上面的报错发出来看看"; exit 1; }
  mkdir -p "$ROOT/data/logs"
  ok "依赖已装好。下一步："
  echo "       1) 打开 WeChatDataAnalysis，按它的提示完成一次解密"
  echo "       2) ./group-pulse.sh doctor    # 确认密钥和权限都就绪"
  echo "       3) ./group-pulse.sh install   # 启动并设开机自启"
}

cmd_start() {
  need_venv || exit 1
  if launchd_loaded; then
    launchctl kickstart "gui/$UID/$LABEL" && ok "已通过 LaunchAgent 启动"
    return 0
  fi
  # 完全磁盘访问权限是授给 python 二进制的，而 nohup 起的进程归属是终端，
  # 那份授权不生效，服务会退化成 wda 模式（读不到微信库）。
  if [ -f "$PLIST" ]; then
    warn "注意：用 start 启动时进程归属是终端，完全磁盘访问权限不生效，"
    warn "      服务会退化成 wda 模式。装了开机自启的话请改用："
    warn "        ./group-pulse.sh install"
  fi
  if [ -n "$(port_owner)" ]; then
    warn "端口 $PORT 已经被进程 $(port_owner) 占用（可能是上一次没停干净的），先 ./group-pulse.sh stop"
    exit 1
  fi
  mkdir -p "$ROOT/data/logs"
  # 不要在子 shell 里后台启动：那样 $! 拿到的是子 shell 的 PID，不是服务的 PID，
  # 后面 stop / status 就会认错进程。这里直接在当前 shell 里后台跑。
  local here
  here="$PWD"
  cd "$ROOT" || exit 1
  nohup "$VENV_PY" -m grouppulse serve >>"$LOG" 2>&1 &
  echo $! >"$PIDFILE"
  cd "$here" || true
  sleep 1
  if [ -n "$(pid_of)" ]; then
    ok "已后台启动，PID $(pid_of)。本地页面：$LOCAL_API/"
    ok "日志：./group-pulse.sh logs"
  else
    warn "启动失败，看日志：./group-pulse.sh logs"
    exit 1
  fi
}

cmd_stop() {
  if launchd_loaded; then
    launchctl bootout "gui/$UID/$LABEL" 2>/dev/null
    ok "已停止 LaunchAgent"
  fi
  local pid
  pid="$(pid_of || true)"
  if [ -n "${pid:-}" ]; then
    if is_our_process "$pid"; then
      kill "$pid" 2>/dev/null
      for _ in 1 2 3 4 5 6 7 8 9 10; do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.3
      done
      kill -9 "$pid" 2>/dev/null
      ok "已停止 PID $pid"
    else
      warn "PID $pid 不是 group-pulse 服务，未停止（pidfile 可能是旧的）"
    fi
  fi
  local owner
  owner="$(port_owner)"
  if [ -n "$owner" ]; then
    if is_our_process "$owner"; then
      kill "$owner" 2>/dev/null && ok "端口占用进程 $owner 已停止"
    else
      warn "端口 $PORT 被其他进程 $owner 占用，未停止它"
    fi
  fi
  rm -f "$PIDFILE"
  ok "完成"
}

cmd_status() {
  echo "群脉 · macOS"
  # 判活以本地接口为准：launchd 起的进程不写 pidfile，光看 pidfile 会误报。
  local source pid
  source="$(data_source)"
  pid="$(service_pid || true)"
  if [ -n "$source" ]; then
    if [ -n "${pid:-}" ]; then
      local rss
      rss="$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ')"
      case "$rss" in ''|*[!0-9]*) rss="" ;; esac
      # 这里必须用 ${} 包起来：macOS 自带的是 bash 3.2，它会把紧跟变量的中文
      # 当成变量名的一部分，然后报 unbound variable。
      if [ -n "$rss" ]; then
        ok "运行中：PID ${pid}，内存 $(( rss / 1024 )) MB"
      else
        ok "运行中：PID ${pid}"
      fi
    else
      ok "运行中"
    fi
    ok "数据来源：$source"
    [ "$source" = "direct" ] || warn "还不是直接读库（WDA 模式），./group-pulse.sh doctor 看原因"
  else
    if launchd_loaded && launchctl print "gui/$UID/$LABEL" 2>/dev/null | grep -q 'state = running'; then
      ok "运行中（本地接口这次没响应，可能正在忙，稍后再看）"
    else
      warn "没在跑"
      if [ -f "$LOG" ]; then
        echo "     最后几行日志："
        tail -n 5 "$LOG" 2>/dev/null | sed 's/^/       /'
      fi
    fi
  fi

  if launchd_loaded; then
    ok "开机自启：已开启"
  elif [ -f "$PLIST" ]; then
    warn "开机自启：装了 plist 但没生效，重新执行 ./group-pulse.sh install"
  else
    ok "开机自启：未开启"
  fi
  [ -x "$VENV_PY" ] && ok "依赖：已装" || warn "依赖：没装（./group-pulse.sh setup）"
}

cmd_install() {
  need_venv || exit 1
  mkdir -p "$HOME/Library/LaunchAgents" "$ROOT/data/logs"
  "$VENV_PY" - "$PLIST" "$ROOT" "$VENV_PY" "$LOG" "$LABEL" <<'PY'
import plistlib
import sys

target, root, python, log, label = sys.argv[1:]
payload = {
    "Label": label,
    "ProgramArguments": [python, "-m", "grouppulse", "serve"],
    "WorkingDirectory": root,
    "RunAtLoad": True,
    "KeepAlive": {"SuccessfulExit": False},
    "ProcessType": "Background",
    "StandardOutPath": log,
    "StandardErrorPath": log,
}
with open(target, "wb") as handle:
    plistlib.dump(payload, handle, fmt=plistlib.FMT_XML, sort_keys=False)
PY
  if [ "$?" -ne 0 ]; then
    warn "写 LaunchAgent 配置失败"
    return 1
  fi

  # 先卸掉旧的，并且等它退干净——紧接着 bootstrap 会因为上一份 job 还没拆完
  # 报 "Input/output error"，所以这里要等一等、失败还要重试。
  local before_pid
  before_pid="$(launchd_pid)"
  if launchd_loaded; then
    launchctl bootout "gui/$UID/$LABEL" 2>/dev/null
    sleep 2
  fi

  local attempt registered=0
  for attempt in 1 2 3; do
    if launchctl bootstrap "gui/$UID" "$PLIST" 2>/dev/null; then
      registered=1
      break
    fi
    sleep 2
  done
  if [ "$registered" != "1" ]; then
    launchctl load -w "$PLIST" 2>/dev/null
    sleep 2
    launchd_loaded && registered=1
  fi

  if [ "$registered" != "1" ]; then
    warn "注册开机自启失败（试了 bootstrap 和 load 都不行）"
    echo "       先用这条把服务跑起来，开机自启回头再修："
    echo "         ./group-pulse.sh start"
    return 1
  fi
  # 注册成功 != 真的重启了。沙箱里 launchctl 会被拦、脚本却照样走到这里，
  # 看起来一切正常其实服务没动。用 PID 变没变来判定。
  local after_pid
  after_pid="$(launchd_pid)"
  if [ -n "$before_pid" ] && [ "$before_pid" = "$after_pid" ]; then
    warn "注册成功，但服务进程没换（PID 还是 ${after_pid}）——这次重启没有生效。"
    warn "  常见原因：权限不足（比如从沙箱里跑）。请在普通终端里再执行一次。"
    return 1
  fi
  ok "已开启开机自启，并且现在就在跑"
  sleep 1
  cmd_status
}

cmd_uninstall() {
  launchd_loaded && launchctl bootout "gui/$UID/$LABEL" 2>/dev/null
  if [ -f "$PLIST" ]; then
    mv "$PLIST" "$ROOT/data/group-pulse.plist.removed"
    ok "已取消开机自启（原 plist 挪到 data/group-pulse.plist.removed）"
  else
    ok "本来就没开"
  fi
}

cmd_logs() {
  if [ -f "$LOG" ]; then
    tail -n 40 "$LOG"
  else
    warn "还没有日志：$LOG"
  fi
}

cmd_restart() {
  # 已经设了开机自启的话，重启要走 launchd（重新 bootstrap），
  # 不然 stop 把 job 卸掉、start 又用 nohup 起一个，两边状态就错位了。
  if [ -f "$PLIST" ]; then
    cmd_install
    return
  fi
  cmd_stop
  cmd_start
}

cmd_doctor() {
  if [ -x "$VENV_PY" ]; then
    "$VENV_PY" "$ROOT/scripts/macos_doctor.py"
  elif command -v python3 >/dev/null 2>&1; then
    python3 "$ROOT/scripts/macos_doctor.py"
  else
    warn "找不到 python3，装完依赖再跑"
  fi
}

cmd_telegram() {
  need_venv || exit 1
  ( cd "$ROOT" && "$VENV_PY" -m grouppulse.telegram_setup "$@" )
}

cmd_open() {
  # 令牌只在 Python 进程内拼接，不先放进 shell 的命令行参数。
  "$VENV_PY" - "$ROOT/data/api_token" "$LOCAL_API/" <<'PY'
import sys
import webbrowser
from pathlib import Path

token_path, base = sys.argv[1:]
try:
    token = Path(token_path).read_text(encoding="utf-8").strip()
except OSError:
    token = ""
webbrowser.open(base + (f"?t={token}" if token else ""))
PY
}

case "${1:-}" in
  setup)     cmd_setup ;;
  start)     cmd_start ;;
  stop)      cmd_stop ;;
  restart)   cmd_restart ;;
  status)    cmd_status ;;
  install)   cmd_install ;;
  uninstall) cmd_uninstall ;;
  logs)      cmd_logs ;;
  doctor)    cmd_doctor ;;
  telegram)  shift; cmd_telegram "$@" ;;
  open)      cmd_open ;;
  ''|-h|--help|help) usage ;;
  *) warn "不认识的命令：$1"; echo; usage; exit 1 ;;
esac
