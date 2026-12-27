#!/bin/bash
set -Eeuo pipefail

# 服务清单不写死：统一从 deploy.sh 的 SERVICES 数组读取
# 默认取本脚本同目录下的 deploy.sh，可用 DEPLOY_SCRIPT=/path/to/deploy.sh 覆盖
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_SCRIPT="${DEPLOY_SCRIPT:-$SCRIPT_DIR/deploy.sh}"

# 只以文本方式截取 deploy.sh 中 SERVICES=( ... ) 的内容，不执行 deploy.sh 本体
read_services() {
    awk '
        /^[[:space:]]*SERVICES=\(/ {
            in_block = 1
            sub(/^[[:space:]]*SERVICES=\(/, "")
        }
        in_block { print }
        in_block && /\)[[:space:]]*$/ { in_block = 0 }
    ' "$1" | grep -oE '[[:alnum:]_.@-]+\.(service|timer)' || true
}

trap 'echo "❌ 停止中止，请检查上方错误及服务状态；未停止的服务保持原状。" >&2' ERR

if [[ "$EUID" -ne 0 ]]; then
    echo "请使用 root 执行"
    exit 1
fi

if [[ ! -f "$DEPLOY_SCRIPT" ]]; then
    echo "❌ 找不到部署脚本：$DEPLOY_SCRIPT" >&2
    echo "   请把 stop.sh 与 deploy.sh 放在同一目录，或用 DEPLOY_SCRIPT=... 指定路径" >&2
    exit 1
fi

mapfile -t SERVICES < <(read_services "$DEPLOY_SCRIPT")
if [[ "${#SERVICES[@]}" -eq 0 ]]; then
    echo "❌ 未从 $DEPLOY_SCRIPT 解析到任何服务，请检查其 SERVICES 数组格式" >&2
    exit 1
fi

# 停止顺序取清单的逆序：deploy.sh 先列入口再列执行进程，
# 倒过来先停下游消费者与任务来源，最后停 Web 入口
STOP_ORDER=()
for ((i = ${#SERVICES[@]} - 1; i >= 0; i--)); do
    STOP_ORDER+=("${SERVICES[i]}")
done

echo "从 $DEPLOY_SCRIPT 读取到 ${#SERVICES[@]} 个服务："
printf '  - %s\n' "${SERVICES[@]}"

# 与 deploy.sh 共用同一把锁，避免部署过程中被停止脚本打断
exec 9>/run/lock/tencent-translator-deploy.lock
if ! flock -n 9; then
    echo "已有部署或停止操作正在进行"
    exit 1
fi

# 提前核对服务已安装，避免服务名写错被当成"未运行"而跳过
for service in "${SERVICES[@]}"; do
    systemctl cat "$service" >/dev/null
done

echo "[1/2] 停止服务（等待在途任务收尾，受各服务 TimeoutStopSec 限制）..."
for service in "${STOP_ORDER[@]}"; do
    if ! systemctl is-active --quiet "$service"; then
        echo "⏭  $service 未在运行，跳过"
        continue
    fi
    echo "停止 $service ..."
    # 使用普通 stop 而不是 kill，让进程有机会优雅退出；超时才由 systemd 强杀
    systemctl stop "$service"
done

echo "[2/2] 核对停止结果..."
failed=0
for service in "${SERVICES[@]}"; do
    if systemctl is-active --quiet "$service"; then
        echo "❌ $service 仍在运行"
        failed=1
    else
        echo "✅ $service 已停止"
    fi
done

if [[ "$failed" -ne 0 ]]; then
    echo "❌ 存在未停止的服务，请人工检查：systemctl status <service> --no-pager -l" >&2
    exit 1
fi

echo "✅ ${#SERVICES[@]} 个服务已全部停止。"
echo "   恢复方式：systemctl start ${SERVICES[*]}，或直接重新运行 deploy.sh"
echo "   注意：本脚本不处理系统 crontab，如业务 cron 需要一并停止请人工核对。"
