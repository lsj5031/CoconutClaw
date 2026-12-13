# CoconutClaw

Telegram ↔ Codex, two ways: standalone polling on one machine, or one thin
Cloudflare Worker that routes a task to the machine it names.

- `crates/coconutclaw-cli` (package `coconutclaw`): runtime, Telegram, task
  lanes, approvals, delivery outbox, recovery, SQLite, and `machine join` /
  `machine start` for the Worker mode.
- `crates/coconutclaw-gateway` (the Worker): Telegram ingress, the machine
  registry, join codes, task routing, signed start grants. `registry.rs` and
  `commands.rs` are plain Rust and are tested natively; only `worker_app.rs` is
  wasm glue.
- `crates/coconutclaw-config`: single data-directory configuration.
- `crates/coconutclaw-provider`: Codex exec integration, session resume, image
  input, progress, timeout and process-group cancellation.
- `sql/schema.sql`, `sql/memory.sql`: SQLite runtime and scoped local memory.
  Never delete real external user data.

Validate with `cargo fmt --all -- --check`,
`cargo clippy --workspace --all-targets --locked -- -D warnings`, and
`cargo test --workspace --all-targets --locked`.
Do not run injected smoke commands with live Codex or Telegram credentials.
The tests supply local mocks.

The join, the routing and the offline answer are specified in
`docs/machines.md`. Keep it thin: the Worker takes Telegram updates, holds the
machine list, routes a task and forwards the reply. It does not run Codex and it
keeps no job state machine. One command on a new machine prints one code; the
owner sends that code to the bot. There is no control host, no pairing window,
no admission rule and no certificate to copy by hand.

Signed starts and no automatic retry of an `Unknown` result stay as they are,
including on the join path. Preserve Unknown without automatic effect retries.

Supported plain-text marker prefixes:

- `TELEGRAM_REPLY:`
- `SEND_PHOTO:`
- `SEND_DOCUMENT:`
- `SEND_VIDEO:`
- `MEMORY_APPEND:`
- `TASK_APPEND:`
- `SEND_APPROVAL:`
- `DELEGATE_TASK:`
- `WAIT_FOR_TASK:`

Do not restore voice, alternate providers/transports or named assistant
management. Owner's 16 November always-on amendment authorizes narrow durable
inbox-backed one-off followups and recurring schedules in the existing
Rust/SQLite runtime. Use explicit timezone/DST/missed-run policies. Historical
schedule rows remain inactive, never implicitly imported. No actual user jobs
without an explicit task/cadence. See `docs/memory.md`.
