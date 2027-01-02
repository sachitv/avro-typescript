#!/bin/bash
set -e

# Docker makes the folders of the mounted files, and root owns them. The files
# are read-only, so this cannot be recursive.
sudo mkdir -p /home/vscode/.local/state
sudo chown vscode:vscode /home/vscode/.codex /home/vscode/.config \
  /home/vscode/.local /home/vscode/.local/share /home/vscode/.local/share/opencode \
  /home/vscode/.local/state

deno task interop:install
