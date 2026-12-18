#!/usr/bin/env python3
"""Local-only admin CLI for the synthetic Gemini task MCP prototype.

Not exposed over HTTP/MCP. Secrets live only in the state directory (0600).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from task_store import StoreError, TaskStore, init_auth


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", default="~/Projects/_tmp/gem-task-mcp/state")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init", help="create OAuth client credentials (write-only)")
    create = sub.add_parser("create-task", help="create one isolated synthetic task")
    create.add_argument("--ttl", type=int, default=600, help="task access TTL in seconds (1..3600)")
    args = parser.parse_args()
    state_dir = Path(args.state_dir).expanduser().resolve()
    try:
        if args.cmd == "init":
            print(json.dumps(init_auth(state_dir), ensure_ascii=False))
        elif args.cmd == "create-task":
            store = TaskStore(state_dir)
            print(json.dumps(store.create_task(args.ttl), ensure_ascii=False))
    except StoreError as exc:
        print(f"admin error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
