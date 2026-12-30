#!/usr/bin/env bash
# Install/refresh user systemd units and the pi-task launcher for this repo.
set -euo pipefail

REPO="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)"
UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
BIN_DIR="$HOME/.local/bin"

mkdir -p "$UNIT_DIR" "$BIN_DIR"
install -Dm644 "$REPO/deploy/systemd/gemini-bridge.slice" "$UNIT_DIR/gemini-bridge.slice"
watch_conf=gemini-task-profile-watch.service.d/70-browser-memory.conf
install -Dm644 "$REPO/deploy/systemd/$watch_conf" "$UNIT_DIR/$watch_conf"
for unit in gemini-unified-bridge.service gemini-task-probe.service \
            gemini-task-profile-watch.service; do
  rm -f "$UNIT_DIR/$unit"
  sed "s|@@REPO@@|$REPO|g" "$REPO/deploy/systemd/$unit" > "$UNIT_DIR/$unit"
  chmod 644 "$UNIT_DIR/$unit"
  echo "installed $UNIT_DIR/$unit"
done
ln -sfn "$REPO/mcp/pi-task" "$BIN_DIR/pi-task"
echo "installed $BIN_DIR/pi-task -> $REPO/mcp/pi-task"
PI_EXT_DIR="${PI_CODING_AGENT_DIR:-$HOME/.pi/agent}/extensions"
mkdir -p "$PI_EXT_DIR"
src="$REPO/bridge/examples/gemini-task-confirm.ts"
dest="$PI_EXT_DIR/gemini-task-confirm.ts"
if [[ ! -e "$dest" && ! -L "$dest" ]]; then
  ln -s "$src" "$dest"
elif ! [[ "$dest" -ef "$src" ]]; then
  echo "Existing Pi extension preserved at $dest. Check its version before use." >&2
fi
systemctl --user daemon-reload || true

cat <<MSG

Дальше:
  1. cp "$REPO/deploy/bridge.env.example" ~/.config/gemini-unified-bridge/bridge.env
     chmod 600 ~/.config/gemini-unified-bridge/bridge.env  # заполнить аккаунты/proxy/profile
  2. Собрать мост и probe:
     cd "$REPO/bridge" && cargo build --release && cargo build --example task_probe
  3. Настроить ~/.config/gemini-task-mcp/{dev.enabled,tunnel.token} (0600) и домен туннеля.
  4. systemctl --user enable --now gemini-unified-bridge.service
     systemctl --user enable --now gemini-task-probe.service
MSG
