---
description: List fleet runs and summarise them
---

Run this and summarise the result for the owner.

```sh
FLEET_BIN="${FLEET_BIN:-$(command -v fleet)}"
[ -n "$FLEET_BIN" ] || { echo "FLEET_BIN unset and fleet not on PATH" >&2; exit 1; }
"$FLEET_BIN" ls
```

Lead with the runs that need the owner or the manager (blocked, review, failed), then
count the rest by state. Keep it short. Change nothing.
