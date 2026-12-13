# Machines: one Worker, many machines

CoconutClaw has one cloud piece: a Cloudflare Worker. It takes Telegram
updates, holds the list of machines, and sends a task to the machine the
message names. It does not run Codex and it does not keep a job state machine.

Each machine runs one runner. The runner only makes outbound HTTPS requests to
the Worker. It runs Codex locally when a task arrives. It retries the network,
not the task.

## What the Worker holds

| Data | Fields | Why |
| --- | --- | --- |
| Machine | id (hex of its public key), name, platform, added time, last seen time, pending code | The list `/machines` shows, and the route for a task |
| Join code | six characters, machine id, expiry | One short code for the owner to approve |
| Task | number, machine, prompt, chat, topic, state, created/started/finished time, result text | `/result` and the reply to the chat |
| Signing key | Ed25519 seed in a Worker secret | Signs each start grant |

The Worker keeps no admission limits, no authority host, no cutover state, and
no per-machine certificate. A machine is online when its last poll was less
than 20 seconds ago.

A task has four states: `sent`, `running`, `done`, `unknown`.

- `sent`: the Worker has the task and no machine has it.
- `running`: one start grant was signed for it. It is never sent again.
- `done`: the machine sent the reply text and the Worker sent it to Telegram.
- `unknown`: the task was handed out and no reply is confirmed. The Worker does
  not retry it. `/result` says so.

## What a machine sends when it joins

```
coconutclaw machine join --name office-mac
```

1. The runner makes an Ed25519 key pair on the machine and keeps the private
   key in its own data directory.
2. It sends its name, platform and public key to `POST /v1/machine/join`.
   No secret is needed: the machine is only a request until the owner
   approves it.
3. The Worker stores the machine as pending, makes a six-character code, and
   answers with that code and a `t.me` link.
4. The runner prints the code. The owner sends the code to the bot, or opens
   the link, which sends it as `/start CODE`.
5. The Worker marks the machine active with its name and replies
   `office-mac is ready.` The runner sees this on its next poll.

The machine needs no certificate, no copied key, no pairing window and no
second step in the terminal. One command prints one code.

## Task lifecycle

```
Telegram: @office-mac run the tests
   |
   |  POST /v1/telegram  (Telegram webhook)
   v
Worker: machine online? ---- no ---> reply "office-mac is offline. Nothing was queued." (task not stored)
   | yes
   |  store task (sent)
   v
Runner: POST /v1/machine/poll (signed)
   |
   |  Worker signs a start grant for this task and machine, marks it running
   v
Runner: check the grant signature, then run Codex once in the workspace
   |
   |  POST /v1/machine/result (signed)
   v
Worker: send the text to the same chat and topic, mark the task done
```

Every runner request is signed with the machine key over the exact request
body. The Worker checks the signature with the machine's public key.

A start grant is a JSON object: `task`, `machine`, `prompt_sha256`,
`expires_at`, and `sig`. The Worker signs it with its Ed25519 key. The signed
bytes are exactly:

```
cc-start-v1
<task id>
<machine id, 64 hex>
<blake3 of the prompt, 64 hex>
<expires_at, milliseconds>
```

joined by `
`. The runner checks the signature, the machine id, the expiry and
the prompt hash before it starts Codex. A grant that does not verify, or a
prompt that does not match, starts nothing. This is the signed start.

A task is handed out at most once. If the reply never arrives, the task stays
`running` or becomes `unknown`. Nothing runs it again automatically. Send a new
task if you want it run again.

## Telegram commands

| Command | Effect |
| --- | --- |
| `@name task text` | Send a task to the machine `name` |
| `/task name task text` | Same, written out |
| plain task text | Send to the only online machine; if there is not exactly one, list the machines |
| `/machines` | List machines, online or offline, with the time they were last seen |
| `/result <id>` | Show the state of a task and its text |
| `/join <code>` or `/start <code>` | Approve a pending machine |
| `/help` | The short command list |

## What a machine run costs

`coconutclaw machine start` uses `run_workspace`: one fresh Codex run per task,
workspace-write sandbox, approvals off, no session resume and no retry.
Authentication stays on the machine.
