# Retained runtime

The CLI has six commands: `run`, `once`, `service`, `doctor`, `schedule`, and
`machine`. One locked data directory owns Telegram update ordering and
execution. `schedule` edits the durable calendar through SQLite transactions
without taking the execution lock, so it can be used while the core runs.
`machine join` and `machine start` are the Worker mode and need no local
Telegram polling. Standalone `run` is the mode where this computer polls
Telegram itself.

Telegram polling accepts configured chats and downloads image/document/video
attachments. Ordered chat lanes execute Codex through the existing subprocess
driver, with prompts over stdin, JSON progress, an output-last-message file,
timeouts and process-group cancellation. Explicit Codex thread IDs are persisted
per chat and context-boundary generation, never resumed using `--last`.
Delegated attempts use distinct task-scoped session keys. A result is also saved
in the origin conversation history.
Delegated jobs receive their prompt, not the parent transcript or automatic
attachment inheritance. Pass durable artifact paths explicitly only for jobs
executing on the same host.

## Worker mode

A machine sends one short code from `machine join` to the bot. The Worker keeps
the machine list, the join codes and one record per task. A task names a machine;
the Worker signs a start grant and hands the task out once. The machine checks
the signature and the prompt hash, runs Codex in its own workspace and posts the
reply, which the Worker sends to the same chat and topic. An offline machine gets
a plain answer and nothing is queued. A task that never gets a confirmed reply
stays `running` and is not run again. See [Machines](machines.md).

For an eligible text task, the assignment can include bounded approved facts
from the exact Telegram topic. Fact selection and assignment commit serialize
with memory mutations; no network call holds the write transaction. There is no
shared database, remote memory index, transcript or credential transfer.

## Local effects and delivery

`TASK_APPEND` is a local pending-memory item. `DELEGATE_TASK` instead materializes
a durable executable job. It does not recursively delegate. Approval requests
pause the task and can be resolved only in the originating chat. New delegated
jobs, approval state and their parent delivery output are finalized atomically.

SQLite is authoritative for result/outbox state. Delivery is serialized in-process,
records completed Telegram operations and retries only eligible incomplete
operations. Ambiguous sends are held for inspection, and recorded acknowledgments
do not grant a fresh resend.
Text has a saved representation/chunk plan; document fallback is saved before
chunk delivery, and each successful chunk has its own acknowledgment.
Owned input attachments remain available until result delivery is acknowledged;
pending approvals retain their inputs for an explicit resume.
Crash recovery reconciles final turns, not arbitrary provider execution.
Memory proposals use unique source-turn/append identities, not managed Markdown.
Incoming chat commands authorize promotion, direct remembering, correction and
undo. SQLite transactions own immutable records/history, effective state and
FTS5 indexing. A small scoped curated layer plus bounded snippets enters context;
bulk sources require bounded scoped reads. See [memory](memory.md).
Task appends still project managed Markdown with in-process read/write serialization.
Replacements are staged and synced beside the target, renamed atomically, and
the parent directory is synced on Unix. Recovery materializes results/children
before reconstructing lanes in durable ID order. It never launches a recovered
child ahead of an older accepted job.

SIGINT/SIGTERM stops acceptance and lane advancement. Execution workers receive
cancellation and are joined within the shutdown budget; owned provider groups
are forcibly killed if needed. Blocking HTTP workers own only requests/response
buffers, never SQLite/projection state, and can be interrupted by their callers.
Provider deadlines cover stdin and output draining even after the leader exits.

Scheduling is enabled only through explicit one-off tasks or recurring cadences,
with timezone, DST and missed-run policies. Historical schedule rows remain
inactive and are never implicitly imported; unknown effects are not automatically
retried. Historical database tables/columns do not enable voice, Slack or other
providers. No automatic legacy memory import/projection is supported. Historical design documents under
`superpowers/` and past changelog entries are not current feature documentation.
