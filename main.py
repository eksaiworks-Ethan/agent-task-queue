#!/usr/bin/env python3
"""Agent Task Queue launcher: python3 main.py <command> [args]"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from agent_task_queue.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())