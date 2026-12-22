---
description: One-shot status of fleet runs, queue and capacity
---

Run this once and report the state of runs, queue, capacity and what waits for the owner.

```sh
FLEET_BIN="${FLEET_BIN:-$(command -v fleet)}"
[ -n "$FLEET_BIN" ] || { echo "FLEET_BIN unset and fleet not on PATH" >&2; exit 1; }
"$FLEET_BIN" top
```

It prints once and exits. Do not poll or repeat the command. Change nothing.
