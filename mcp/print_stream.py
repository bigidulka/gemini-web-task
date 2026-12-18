"""Render only Pi assistant text deltas. Keep errors off stdout for pipelines."""

import json
import sys

preview = ""
ok = False
for line in sys.stdin:
    try:
        event = json.loads(line)
    except ValueError:
        sys.exit("Invalid Pi JSON stream")
    if event.get("type") == "message_update":
        change = event.get("assistantMessageEvent", {})
        if change.get("type") == "text_delta":
            delta = change["delta"]
            preview += delta
            sys.stdout.write(delta)
            sys.stdout.flush()
            ok = False
    if event.get("type") != "message_end":
        continue
    msg = event["message"]
    if msg["role"] != "assistant":
        continue
    if msg.get("stopReason") != "stop":
        print(msg.get("errorMessage") or "Task interrupted", file=sys.stderr)
        preview = ""
        ok = False
        continue
    final = "".join(b["text"] for b in msg["content"] if b["type"] == "text")
    if not final.startswith(preview):
        # A plain pipe cannot retract bytes that have already been consumed.
        print("\nTask revised its preview. Final answer follows.", file=sys.stderr)
        print("\n" + final, flush=True)
        sys.exit(1)
    print(final[len(preview) :], flush=True)
    ok = True
    preview = ""

if not ok:
    sys.exit(1)
