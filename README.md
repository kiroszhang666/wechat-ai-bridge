# WeChat AI Bridge

A lightweight, security-conscious bridge that connects an AI assistant to
WeChat through Tencent's official ClawBot / `openclaw-weixin` channel.

The bridge itself never generates answers. It long-polls the official
`getupdates` API, stores incoming private text messages in a local SQLite
task queue, and lets an external AI worker claim tasks and send replies back
through the official `sendmessage` API. This separation keeps credentials,
message transport, and task execution cleanly apart.

## Why

- **Official channel only** — built on Tencent's published
  [`openclaw-weixin`](https://github.com/Tencent/openclaw-weixin) protocol.
  No hooks, no simulated clients, no session hijacking, no risk-control
  evasion.
- **Single bound user** — only private text messages from the scan-bound
  WeChat account are accepted. Group messages and other senders are ignored.
- **Reliable queueing** — messages and the polling cursor are persisted in
  one SQLite transaction, with deduplication, a single-consumer lock, and
  explicit handling of ambiguous sends (`send_unknown`) instead of blind
  retries.
- **Credential hygiene** — credentials live in `state/credentials.json`
  with `0600` permissions inside a `0700` directory, are never logged, and
  status output is masked.
- **Zero dependencies** — pure Python 3 standard library.

## Architecture

```
WeChat user ──► Tencent ClawBot (official API)
                     │  getupdates (long poll)
                     ▼
              bridge.py serve ──► SQLite task queue (dedup, cursor)
                     ▲                     │
                     │  sendmessage        │ claim / complete
                     └────────────── AI worker (external)
```

1. `serve` long-polls `getupdates`, filters to the bound user's private
   text messages, and enqueues them transactionally.
2. A worker polls `hook-check` / `claim` to pick up the next task.
3. The worker executes the task and calls `complete`, which replies via
   `sendmessage` with the original `context_token`.
4. On `ret/errcode = -14` the session pauses for one hour, following the
   official client's behavior. Network disconnects retry with backoff.

## Safety design

- Only the scan-bound account, private chats, text messages.
- Unsupported media types receive a fixed reply asking for text.
- High-risk actions (payments, public posting, deleting files, changing
  sensitive configuration) must be confirmed outside WeChat before the
  worker executes them — WeChat instructions alone are not unconditional
  authority.
- Tokens and message bodies are never written to logs.

## Quick start

Requires Python 3.10+. No third-party packages.

```bash
# 1. Initialize local state directories
python3 bridge.py init

# 2. Prepare login (does not request a QR code yet)
python3 bridge.py login

# 3. Request a QR code and scan it with WeChat to bind your account
python3 bridge.py login --confirm-scan
python3 bridge.py wait-login

# 4. Start the polling service
python3 bridge.py serve

# 5. Check status (masked output only)
python3 bridge.py status
```

Worker-side commands:

```bash
python3 bridge.py hook-check                 # next pending task id, if any
python3 bridge.py claim --task-id <id>       # claim a task for execution
python3 bridge.py complete --task-id <id> --text "reply text"
python3 bridge.py fail --task-id <id> --reason "..."
python3 bridge.py requeue --task-id <id>
```

Set `WECHAT_BRIDGE_ROOT` to relocate state/logs/run directories.

## systemd

An example unit is in `systemd/wechat-bridge.service`. Adjust the paths
and user, then:

```bash
sudo cp systemd/wechat-bridge.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now wechat-bridge
```

## Tests

```bash
python3 -m unittest discover -s tests -v
```

Tests cover queue deduplication, claim/complete flow, no double-claim,
login preparation without scanning, and requeue after failure — all against
a temporary state directory, no network or credentials required.

## Project layout

```
bridge.py                       # the whole bridge (stdlib only)
tests/test_bridge.py            # unit tests
systemd/wechat-bridge.service   # example service unit
state/  logs/  run/             # created at runtime, git-ignored
```

## License

MIT
