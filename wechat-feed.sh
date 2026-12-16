#!/bin/bash
# 兼容旧名字：项目已改名为「群脉 · GroupPulse」，真正的脚本是 group-pulse.sh
exec "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/group-pulse.sh" "$@"
