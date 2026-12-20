# Notifications

Owner alerts go to three channels. Each dedupes per channel, so one problem is one alert.

- Rex: a notification in the Rex session.
- osascript: a macOS notification.
- ntfy: a push to your phone (optional).

## ntfy

    [ntfy]
    enabled = false
    server = "https://ntfy.sh"
    topic = "op://Vault/item/topic"
    token = ""             # optional op:// reference for a protected topic
    when = "always"        # or "away": only when the Mac is idle or locked
    away_after = "15m"     # idle time that counts as away
    events = ["NEEDS_OWNER", "BLOCKED", "review"]
    max_per_hour = 20

- The topic and token are `op://` references. Nothing secret is written to the config, a log or
  an error. On ntfy.sh the topic is the secret: use a long random one.
- Text is minimal: the title is `<project> <ticket>`, the body is a short redacted line (at most
  200 characters). NEEDS_OWNER pushes use high priority; a PR review item carries a click link.
- The cap is `max_per_hour`. The next alerts in that hour are held and one summary
  ("more alerts held") is sent.
- `when = "away"` needs `ioreg`; if it cannot tell, you count as away.
- A slow or dead ntfy server never delays the Rex and osascript alerts.

## Test

    fleet-next notify test            # every channel
    fleet-next notify test --ntfy     # only ntfy
