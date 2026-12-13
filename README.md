# CoconutClaw

<img src="logo.jpg" alt="The CoconutClaw mark" width="96" align="right">

Send a task to a Telegram bot. A machine runs Codex and the reply comes back to
the same topic. There are two ways to run it:

- **Standalone.** One machine polls Telegram itself and runs Codex locally.
- **Worker and machines.** A small Cloudflare Worker takes the Telegram updates
  and sends each task to the machine the message names.

Both keep signed starts and neither retries an `Unknown` result.

## Install

```sh
cargo build --release -p coconutclaw --locked
```

Prebuilt binaries for macOS, Linux and Windows are on the [releases page](https://github.com/lsj5031/CoconutClaw/releases).

Then follow [Standalone polling](#standalone-polling-on-linux-or-macos) to create your bot, set the config and start it.

## Machines: one Worker, many machines

The Worker is one thin layer. It receives Telegram updates, holds the list of
machines, and routes each task to the machine it names. It does not run Codex
and it does not track a job through a state machine.

The full design is in [Machines](docs/machines.md): what the Worker holds, what
a machine sends when it joins, and what a task's life looks like.

### Join a machine in one command

On a new machine, in the repository root:

```sh
cargo build --release --locked -p coconutclaw
./target/release/coconutclaw machine join --worker https://claw.example.com --name office-mac
```

The command makes a key pair on that machine and prints one short code:

```
Send this code to your bot: AB7K2M
Or open: https://t.me/your_bot?start=AB7K2M
Waiting for the bot to accept it
```

Send that code to the bot. The bot answers `office-mac is ready.` and the
command exits. That is the whole join: one command, one message. There is no
control host, no pairing window, no admission rule and no certificate to copy.

Then start the runner:

```sh
./target/release/coconutclaw machine start
```

The runner makes outbound HTTPS requests only. It says which machine it is,
runs Codex in its own workspace when a task arrives, and sends the reply back.
If the network drops it keeps retrying the connection; it does not run a task
twice.

`./target/release/coconutclaw machine status` shows the machine, whether the
Worker sees it online, and its last few tasks.

### From Telegram

| Message | What happens |
| --- | --- |
| `@office-mac run the tests` | The task goes to `office-mac` |
| `/task office-mac run the tests` | The same, written out |
| `run the tests` | Goes to the only online machine; if there is not exactly one, the bot lists them |
| `/machines` | Every machine and whether it is online |
| `/result 12` | The state of task 12 and its text |
| `/join AB7K2M` | Accepts a machine that is waiting |

If the named machine is offline the bot says so: `office-mac is offline.
Nothing was queued.` The task is not stored and nothing waits for it.

### Deploy the Worker

Build and stage the Worker bundle, then deploy it with the pinned `cf` CLI:

```sh
npm --prefix crates/coconutclaw-gateway ci --ignore-scripts
npm --prefix crates/coconutclaw-gateway run stage
npm --prefix crates/coconutclaw-gateway run check:cf
```

Set these Worker secrets:

| Name | What it is |
| --- | --- |
| `TELEGRAM_BOT_TOKEN` | The bot that sends replies |
| `TELEGRAM_WEBHOOK_SECRET` | The value Telegram sends in `x-telegram-bot-api-secret-token` |
| `TELEGRAM_CHAT_ID` | The one private chat that may use the bot |
| `TELEGRAM_TOPIC_ID` | Optional: the only topic that may use the bot |
| `WORKER_SIGNING_KEY` | 32 random bytes as hex; it signs start grants |

Point the bot's webhook at `https://<your worker>/v1/telegram` with that secret.
`BOT_USERNAME` is a plain variable, used to print the join link.

## Standalone polling on Linux or macOS

Use a separate bot and a private data directory with its own `config.toml` and
SQLite state. Standalone `run` polls Telegram, runs Codex locally and owns
conversation history, memory, schedules and delivery. Use one poller per bot
and one runtime per data directory.
[Storage lifecycle](docs/storage-retention.md)

1. Install stable Rust and a C toolchain for bundled SQLite. Install and
   authenticate Codex on the host, and check `codex --version`.

   ```sh
   cargo build --release -p coconutclaw --locked
   BIN="$PWD/target/release/coconutclaw"
   ```

2. Create a bot with **@BotFather**, get its numeric chat ID, and copy
   `config.toml.example` into a private data directory as `config.toml`. Set
   `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`, keep `EXEC_POLICY = "safe"`, and
   set `CODEX_BIN` if `codex` is not on the PATH. On Unix use mode `0700` for
   the directory and `0600` for the file.
   [Configuration example](config.toml.example)

3. Check local setup, then run in the foreground.

   ```sh
   "$BIN" --data-dir "$DATA" doctor --json
   "$BIN" --data-dir "$DATA" run
   ```

   `/start` opens Home, `/tasks` lists attempts, `/cancel <run-id>` cancels in
   the originating scope, `/fresh` starts a new context and keeps memory.
   [Telegram operations](docs/telegram-operations.md) ·
   [Topics, rich replies and delivery](docs/topics-rich.md)

After the foreground run works, stop it before using `service install`,
`service start` and `service status`. The CLI manages a systemd user service on
Linux or a launchd agent on macOS.

### Schedules and memory

`coconutclaw schedule` creates one-off and recurring schedules with explicit
timezone, DST and missed-run policies. In Telegram, `/schedules` lists them.
[Scheduling](docs/inbox-scheduling.md#entry-points)

Standalone stores scoped memory in local SQLite. `/memory remember` saves a
fact; `/memory promote` activates a candidate. There is no background dreaming
scheduler. [Memory](docs/memory.md) · [Provider timeouts](docs/provider-timeouts.md)

## What an `Unknown` result means

A start is signed. When the Worker hands a task to a machine it signs a start
grant, and the machine checks that signature before it runs Codex. A task is
handed out at most once.

An ambiguous launch or send can leave a task `unknown`. The Worker does not run
it again, and the machine does not send it again. `/result <id>` shows what is
known. Send a new task if you want the work done again.

## Local verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo build -p coconutclaw --bin coconutclaw --locked
cargo test --workspace --all-targets --locked
```

Workspace tests use fake Telegram endpoints and fake Codex executables. The
Worker's registry is plain Rust, so the join, the routing and the offline
answer are tested by `cargo test` on any host. CI also runs the native checks on
Linux, macOS and Windows.
[Architecture](docs/architecture.md)

## Specifications

The TLA+ specifications live in their own repository:
[`CoconutClaw-formal`](../CoconutClaw-formal) (local only for now, no remote).
