#!/usr/bin/env bash
# Agent Task Queue launcher (Linux / WSL / container). No virtualenv needed (stdlib only).
set -euo pipefail
cd "$(dirname "$0")"
exec python3 main.py "$@"