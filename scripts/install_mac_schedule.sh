#!/bin/zsh
# 在這台 Mac 上每天 06:30（本機時間）自動跑 ETL 背景檢查。
# 專案資料夾搬動後請重跑一次本腳本。移除：./scripts/install_mac_schedule.sh --uninstall
set -euo pipefail
LABEL="local.sp500-earnings.update"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
DIR="$(cd "$(dirname "$0")/.." && pwd)"
PY="$(command -v python3)"

if [[ "${1:-}" == "--uninstall" ]]; then
  launchctl bootout "gui/$(id -u)" "$PLIST" 2>/dev/null || true
  rm -f "$PLIST"; echo "已移除排程"; exit 0
fi
[[ -f "$DIR/.env" ]] || { echo "找不到 $DIR/.env，請先依 .env.example 建立"; exit 1; }
mkdir -p "$DIR/logs" "$HOME/Library/LaunchAgents"
cat > "$PLIST" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key><array><string>$PY</string><string>$DIR/etl/update.py</string></array>
  <key>WorkingDirectory</key><string>$DIR</string>
  <key>StartCalendarInterval</key><array>
    <dict><key>Hour</key><integer>6</integer><key>Minute</key><integer>30</integer></dict>
  </array>
  <key>StandardOutPath</key><string>$DIR/logs/update.log</string>
  <key>StandardErrorPath</key><string>$DIR/logs/update.log</string>
</dict></plist>
PL
launchctl bootout "gui/$(id -u)" "$PLIST" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$PLIST"
echo "已安裝：每天 06:30 執行 $DIR/etl/update.py（Mac 睡眠時錯過的會在喚醒後補跑），紀錄在 logs/update.log"
