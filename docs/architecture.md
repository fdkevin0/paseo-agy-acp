# Architecture

Internal design and invariants of `paseo-agy-acp` targeting `agy >= 1.5.16` and `@getpaseo/plugin` `0.19.x`. See [reference](reference.md) for operator contracts and [development](development.md) for setup, source layout, and releases.

## Data planes and containment

The plugin coordinates three local `agy` planes:

1. **ACP JSON-RPC over stdio (`server/transport.ts`):** Live session RPCs (`initialize`, `session/new`, `session/load`, `session/resume`, `session/list`, `session/close`, `session/prompt`, `session/cancel`), config options, streaming chunks, tool snapshots, permissions, and `elicitation/create`.
2. **Brain directory (`<appDataDir>/brain/<nativeId>/.system_generated/`):** JSONL transcript (`logs/transcript_full.jsonl`), inbox (`messages/*.json`, `read.json`), and subagents (`subagents/*.json`) for post-RPC Reactive Wakeup, background settlement, result/child recovery, and per-step token snapshots.
3. **Conversation SQLite DB (`<appDataDir>/conversations/<nativeId>.db`):** Read-only source for server compaction windows (`gen_metadata`) and hidden upstream API errors (`steps` `step_type = 17` / `refusal`).

All filesystem and SQLite paths enforce realpath containment (`isContainedIn`, `resolveBrainPath`) with `lstat` checks rejecting symlink leaves and symlinked `appDataDir` roots (`BrainEscapeError`). Brain directory scans (`messages/`, `subagents/`) reject escapes but skip entries that are not regular files, so a stray `*.json` directory or FIFO cannot abort the whole read.

## Identity model

- `sessionId` — Paseo root session ID; `nativeId` — `agy` UUIDv4 (`sessionIdPattern`).
- `<sessionId>:child:<nativeChildId>` — Provider-scoped read-only subsession ID; grandchildren link under their direct parent subsession ID.
- `<childUUID>:<origCallId>` — Child-forwarded `toolCallId` emitted by `agy >= 1.5.16` on the root ACP stream for subagents and `run_workflow`.
- **Catalog cache key (`server/preflight.ts`):** `resolveCatalogCacheKey` hashes `(command, args, sorted merged env, executable realpath/dev/ino/size/mtimeNs)` with SHA-256 — resolving case-insensitive `PATH`/`Path`, Windows `PATHEXT`, and default install locations without storing plain-text env values.

## Control runtimes, availability cache, and process shutdown

- **Ephemeral control runtimes (`server/transport.ts`, `server/provider.ts`):** `withAcp` spawns a short-lived `agy acp` process for each `catalog` (`on_demand`) or `sessions` probe (tracked in `provider.ts` via `pending`), validates `agentInfo.version >= 1.5.16` via `initializeAcp`, honors `request.cancel` via `raceAbort`, closes disposable catalog sessions via `closeDisposableSession`, and shuts down the transport on completion or abort. Concurrent `catalog` probes for the same `cwd` share one in-flight promise and abort only when all waiting callers cancel.
- **Dedicated session runtimes (`server/session.ts`):** Each interactive session spawns and owns its own `agy acp` process directly on open and reload (tracked via `TransportTracker`), closing it on session close or shutdown.
- **Availability cache (`server/preflight.ts`):** Coalesces concurrent `--version` probes (5 s timeout, stable `>= 1.5.16`) and caches up to 100 entries for 60 s by binary fingerprint.
- **Process-group shutdown (`server/transport.ts`):** On Unix, snapshots descendant process groups within a 200 ms `ps` budget (BusyBox fallback, broken-`ps` latch, 50 ms stdout flush on early child exit), closes `stdin` (300 ms graceful wait), refreshes and `SIGKILL`s descendant groups, `SIGKILL`s the child at 650 ms, and enforces a 1,100 ms hard deadline. Disconnects drain `stderr` and exit status before closing streams.

## Session state machine and epoch fencing (`server/session.ts`)

- **Lifecycle phases:** Explicit session phases (`buffering`, `loading`, `ready`, `reloading`, `closing`, `silenced`) plus failure state and `isUnavailable` gating control all incoming notifications, permissions, and requests. During `reloading`, `config_option_update` updates internal metadata without publishing transient state.
- **Per-turn `activeTurn`:** Groups turn-scoped state (turn ID, `running`, abort controller, completion guard, foreground ACP segments, insertion-ordered `toolCallIds`, denied tool calls, handled elicitations, declined wakeup question flag, `watcher`, and token estimate) into one nullable struct cleared to `null` after `terminalize()` on turn finish. Replay snapshots stay in a separate history collector during `session/load`.
- **Interrupt & recovery:** Because `agy >= 1.5.16` `session/cancel` (`ForceStopTree`) uses a 5 s grace period that can leave detached groups and `SUBAGENT_STATE_ALIVE` metadata behind:
  1. Fast path probes Brain within 200 ms (excluding standing `IsDaemon: true` daemons); if idle and no reload is in flight, sends `session/cancel` and awaits convergence within 350 ms.
  2. Otherwise drains child watchers (150 ms cap, force-canceling stragglers), sends 100 ms best-effort `session/cancel`, kills the process tree within Paseo's 2 s budget, and reloads asynchronously (`session/resume` / `session/load`) preserving model, thinking level, and `fullAccess`. Subsequent configure/prompt calls serialize behind recovery.
- **`RuntimeEpoch` (`server/brain.ts`):** Captured monotonically on retirement, reload, and persisted reopen (`afterStepIndex`, `ignoredMessageIds`, `ignoredUnreadMessages` by signature, `ignoredSubagentIds` unless touched post-epoch) so pre-stop artifacts never poison later turns.
- **Idle runtime gate (`session.can_stop_runtime`):** Returns `false` while opening, loading, reloading, closing, control-active, turning, interrupting, holding pending permissions, tracking running child watchers (`subagents.hasRunningChildren()`), or while `hasActiveBackgroundWork(..., { includeDaemons: true })` sees post-epoch tasks, daemons, non-daemon cron schedules, unread wakeups, woken turns, unresolved retries, active descendants, or Brain read errors.

## Tool normalization, MCP, and child isolation

- **Normalization (`server/common.ts`):** `normalizeToolCandidate` prefers explicit raw `name` over `title`, strips `Run ` wrappers and `default_api:`, and feeds native lifecycle matching (`isNativeToolName`), `isAskQuestionName`, `classifyPlanModeTool`, and MCP resolution. `classifyPlanModeTool` rejects `mcp_*`, `call_mcp_tool`, and foreign `<ns>:<tool>` names from triggering `switch_mode` / `mode` / `plan`.
- **MCP (`server/permissions.ts`):** Matches only `call_mcp_tool` (`ServerName`/`ToolName` + aliases), unique configured `mcp_<server>_<tool>` prefixes, and built-in `mcp_paseo_<tool>` fallback when no configured server matches.
- **ACP v1 & display (`server/mapping.ts`):** `Timeline` tracks raw-input/output presence independently from content blocks so top-level `null`/omission preserves previous values. `toolDetail` merges all `type: 'diff'` content blocks (and `rawInput.Edits` / `ReplacementChunks` fallbacks) for multi-hunk `edit_file` calls. `stripToolSummary` removes top-level string `toolSummary` from display-only `unknown` cards and permission inputs without mutating raw replay snapshots.
- **Child-prefixed `<childUUID>:<callId>` isolation (`server/session.ts`):** Drops child-prefixed `tool_call`/`tool_call_update` on root live and during `session/load` (`SubagentRegistry` renders child timelines from Brain). Forwards child-prefixed permissions and elicitations only while `activeTurn` exists without mutating root wakeup-decline or handled-elicitation state; cancels outside an active turn.
- **Elicitation intercept (`server/transport.ts`, `server/questions.ts`):** Intercepts `agy`'s `elicitation/create` requests directly on the ndjson stream before SDK schema validation (avoiding SDK rejection of omitted array item `type`) and maps forms to/from `QuestionCard`s.

## Brain pipeline, transcript recovery, and reconciliation

### Incremental I/O (`server/brain-store.ts`)

- **`TranscriptReader`:** Splits complete lines on `0x0a` (`Buffer.indexOf(10)`), retaining split UTF-8 tails. Detects in-place `O_TRUNC` rewrites via path/inode change, size shrink, 1 KiB head probe, or corrupt partial lines, resetting to byte 0 (`reset: true`).
- **Atomic rollback:** Failed reads deliver zero rows and roll back cursor, remainder, probes, and pending `snapshotStepIndices` together.
- **`StepDedupe`:** SHA-1 digests `(type, source, status, content, thinking, tool_calls, error)` to skip unchanged replays. Emits `CHECKPOINT` completion once per retained index; `BrainNode.pollTranscript` handles reset, pruning of missing indices and stale retry clocks after a complete non-empty replacement snapshot (`snapshotStepIndices`), and row ingestion. Ignores transient `PENDING`/`QUEUED`/`GENERATING` rows.
- **EOF tail scan:** Turn-end, cancel, and restore usage recovery reads backwards in 64 KiB blocks (8 MiB record cap), accepting a complete newline-less EOF JSON record without authorizing snapshot pruning.

### Projection, tasks, and reconciliation (`server/brain.ts`)

| Transcript row     | State transition                                                                                                              |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| `USER_INPUT`       | Turn boundary anchor and user message.                                                                                        |
| `PLANNER_RESPONSE` | Thoughts, text, running tools, per-step `extractStepUsage`.                                                                   |
| `GENERIC`          | Matches pending tool (`stepIndex` -> non-`ask_question` -> FIFO); registers tasks/daemons/cron in `tasks`.                    |
| `SYSTEM_MESSAGE`   | Line-anchored `extractHeaderMessageSenders` matches completions/reports; skips pure `planexecute` (`countRowMessages === 0`). |
| `CHECKPOINT`       | Shifts pending `stepIndex >= checkpoint` by `+1`; emits compaction on `DONE` via `checkpointItem`.                            |
| `ERROR_MESSAGE`    | Splits recognized retry warnings (`isRetryWarningMessage`) from terminal errors.                                              |

- **Unified `tasks` map (`Task`):** Combines blocking tasks, non-daemon `CronExpression` schedules (counting down `MaxIterations` ticks), and `IsDaemon: true` standing daemons so daemon `run_command` results update their tool cards while keeping `hasBackground()` (`!daemon`), `hasDaemons()` (`daemon`), and `TimerCondition` cancellation (`!daemon && !cron`) distinct. `manage_task` `kill` clears the task.
- **Root observation (`openBrainTurn`, `ModelUsageObserver`):** Watches the root transcript through a single two-phase reader from prompt start through settling (`settleBrainTurn` wraps the settle phase); `ModelUsageObserver` compares 4-field `StepUsage` directly and publishes reliable foreground context and checkpoints while transient I/O faults recover. Foreground ACP segments reconcile against Brain (tolerating added paragraph breaks) and track post-RPC ACP frames so intra-RPC work and silent trailing `DONE` rows are not double-billed as post-RPC Reactive Wakeup.
- **Wait & retry timers (`settleBrainTurn`, `watchBrain`):** 2 s `USER_INPUT` flush grace; 15 min `wokenStallTimeoutMs` and `RETRY_IDLE_TIMEOUT_MS` (anchored to `mtimeMs` on initial read, `Date.now()` live, preserved across `O_TRUNC` unless dropped/mutated); 120 s `stallTimeoutMs` with >10 s sleep-jump `lastAct` reset.
- **Subagents & re-wakeup floor (`server/subagents.ts`, `server/brain.ts`):** `SubagentRegistry` tracks `SUBAGENT_STATE_ALIVE` / `SUBAGENT_STATE_KILLED` (draining history before cancel). On `send_message` re-wakeup, `readTurnBoundaryBefore` (fail-closed on non-missing errors) advances the child's monotonic turn floor past prior-turn failures. Header-anchored `system` restart notices and new child `PLANNER_RESPONSE` rows clear abandoned calls.

## History replay alignment and SQLite inspection

- **Replay (`server/history.ts`):** Preserves ACP snapshots and order. Tools carry verified identity provenance (`tool_id` | `step_metadata` | `acp_input`); shared `bindAcpTools` skips `GENERIC` `INVALID` rows and aligns forked suffixes, sizing the replay tail window by valid (non-`INVALID`) slots because an `INVALID` call never consumed an ACP id. `mergeCompactionHistory` inserts checkpoints only into gaps proved by verified tool IDs or unique normalized text; unlocated checkpoints emit one timestamp-less info notice. Supplied ACP outputs/errors take precedence over Brain recovery.
- **SQLite (`server/brain-store.ts`):** Enforces realpath containment, rejects symlinks on `conversations/`, `<id>.db`, `-wal`, and `-shm`, verifies `(dev, ino)` parity, and opens read-only with a 50 ms busy timeout (fail-closed on missing tables/corruption).
  - `readConversationCompactionWindow`: Scans `gen_metadata` by `idx DESC` above monotonic `genIdx`, breaking immediately on `maxTokens` while continuing past `estimatedTokens`-only rows so newer estimates pair with the active model's window without leaking older estimates across model switches.
  - `readConversationStepError` / `classifyStepError`: Diffs `steps` against `captureConversationStepBaseline` both while `settleBrainTurn` waits on unsettled turns (throttled every 1 s and before stalls) and post-settle to classify hidden `step_type = 17` / `refusal` errors (`QUOTA_EXHAUSTED` with reset times / retry delays, `INVALID_THINKING_SIGNATURE`, structured `agy` API errors), decoding protobuf `short_error` (`[24, 3, 2]`, tolerating `substr` container truncation) so retry warnings are not misclassified as terminal failures.
