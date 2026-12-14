# Agent Ledger

Agent Ledger is a framework-neutral execution ledger and checkpoint store for agent harnesses and
orchestrators. It records immutable execution facts and versioned harness-native recovery baselines
so a host can audit execution, derive trajectories, and recover safely.

The specification is the stable product. Language SDKs implement the same object and append
contracts; framework adapters bind those contracts to concrete harness hooks and recovery APIs.

## Architecture position

Agent Ledger is not an agent loop, workflow engine, scheduler, or universal checkpoint format.

```text
Upstream host ── Session / Run identity ─────────────┐
                                                    ├── Agent Ledger
Harness ── Lane / Turn / Action / Attempt facts ────┘       │
                                                            ├── audit
Harness-native state ── Checkpoint Store ───────────────────┼── recovery
                                                            └── trajectory / eval
```

The orchestrator owns control state. Each harness owns the meaning of its native state. Agent
Ledger stores that state opaquely as Checkpoints and owns the append-only execution facts that
connect it to later work.

## Model

```text
Session → Run → Lane → Turn → Action → Attempt
                         ↘ immutable Events

Actor ────────────────────────────────↗

Checkpoint key → Checkpoint revision* ── optional Lane/Event anchor
```

- `Session` is one upstream task. `Run` is the upstream-defined grouping between Session and Lane;
  Ledger requires a stable `run_id` but does not define its domain meaning or lifecycle.
- `Lane` is one serial line inside a Run and the optimistic-concurrency boundary. A Run normally
  has a `main` Lane and may have branch or framework-native-state Lanes.
- `Turn` is a stable interaction boundary.
- `Action` identifies logical work such as `model_call`, `tool_call`, or `compact`; its optional
  caller-owned `key` and fixed `Effect` remain stable across retries.
- `Attempt` is one physical try of an Action. Its Events record the complete request and observed
  outcome for that try; retrying creates a new `attempt_no`.
- `Event` is an immutable lifecycle, input, output, or audit fact about any hierarchy subject.
- `Actor` stores stable producer identity once; an optional upstream `key` resolves the same Actor
  across producer restarts, while high-volume Events only retain `actor_id`.

Session and Run IDs are supplied by the host. Ledger-owned IDs use UUIDv7. Requested Events are
committed before external calls. A requested Attempt without a terminal Event is unresolved after
a crash and must be reconciled. Ledger preserves the Action's Effect but leaves retry decisions to
the caller; an unknown or non-idempotent write is never silently retried.

SDKs export constants for the Core Action and Event vocabulary. The stored fields remain open
strings: framework and application extensions use namespaced values and are preserved by Stores.
The normative list lives in [`spec/vocabulary.json`](spec/vocabulary.json).

Core `model_call` and `tool_call` Attempts share canonical request, result, usage, error,
cancellation, and unknown-outcome payloads. Large bodies are registered as immutable Artifact
versions and referenced by `input_artifact_id` or `output_artifact_id`; the normative profiles live in
[`spec/schemas/call-payload.schema.json`](spec/schemas/call-payload.schema.json).

## Repository

| Area | Responsibility |
| --- | --- |
| `spec/` | Object model, append semantics, adapter capabilities, recovery boundaries, reference SQL |
| `conformance/` | Cross-language canonical encoding and digest vectors |
| `python/` | Python SDK with Memory, Redis, and SQLAlchemy Stores |
| `typescript/` | TypeScript SDK and Pi adapter |
| `go/` | Go SDK with Memory, Bolt, and GORM Stores plus AgentGo adapter |

GORM and SQLAlchemy Stores accept application-owned database handles. SQLite is used in contract
tests; production applications may inject MySQL or another supported relational driver. The SQL
schema deliberately has no foreign-key constraints: Store implementations validate immutable
ownership relationships in application code.

## Store contract

Applications inject an `EventStore`:

```text
create_actor / get_actor_by_key / ensure_actor
create_lane / create_turn / create_action / create_attempt
append(lane_id, expected_last_seq, append_id, events)
load_lane(lane_id, after_seq)
load_run(session_id, run_id)
load_session(session_id)
```

An empty Lane has `last_seq = 0`; its first Event has `seq = 1`. Appends are atomic, idempotent by
RFC 8785 canonical Event content, and protected by Lane-local optimistic concurrency. Event and
append IDs are globally unique. `seq` orders one Lane only; cross-Lane display order never implies
causality. `LaneRecorder` exposes the same ordered batch append while serializing concurrent calls
and advancing its cached Lane head after each accepted receipt.

Committed Events are append-only. Corrections and redactions are later Events; physical retention
is an explicit deployment policy outside the logical Store contract.

Applications that need recovery inject a `CheckpointStore`:

```text
save_checkpoint(expected_revision, proposed_checkpoint)
get_checkpoint(checkpoint_id)
load_latest_checkpoint(key)
```

Checkpoint formats are opaque to Ledger, for example
`application/vnd.compforge.agentgo.snapshot+json;version=1`. A Checkpoint may stand alone or anchor
the last applied Event in a Lane; recovery then reads Events after that seq. See
[Checkpoint](docs/checkpoint.md) for the full boundary and save contract.

When a persisted Checkpoint is the safe terminal boundary of a Run, a Recorder batch can append
`lane.framework.checkpoint.linked` and `run.completed` in one atomic Lane batch. Run inspection
then exposes terminal Events, linked Checkpoints, and unresolved Attempts without choosing an
orchestrator status or recovery policy.

Go applications inject an already configured GORM handle:

```go
db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
store, err := gormstore.New(db, 5*time.Second)
err = store.Initialize(ctx)
```

The application remains responsible for driver choice, credentials, pool sizing, and connection
lifecycle. `Initialize` creates the Ledger tables without foreign keys.

## Framework adapters

| Adapter | Recording | Recovery |
| --- | --- | --- |
| Pi Agent (1.4.x) | Stream prewrite and awaited lifecycle events | Native `SessionManager` files or opt-in Checkpoint snapshots |
| AgentGo | Run/Turn hooks plus model and tool middleware | `AgentSnapshot` Checkpoint plus native Loop replay |
| Plain Python loop | Explicit `LaneRecorder` calls | Snapshot plus completed-outcome replay |

Every adapter publishes actual guarantees such as `strict`, `best_effort`, or `unsupported`.
Normalized Events support inspection and trajectories; only a harness-native state binding may
claim lossless recovery.

The AgentGo Adapter installs as one option bundle after the application's base options:

```go
adapter, err := agentgoadapter.New(ctx, agentgoadapter.Config{
    Store: store, CheckpointKey: "agent:" + sessionID,
    SessionID: sessionID, RunID: runID, Actor: actor,
    OperationTimeout: 5 * time.Second,
})
options := append(baseOptions, adapter.Options()...)
agent := agentgo.NewAgent(options...)
```

`SnapshotLoader` restores the native `AgentSnapshot`; `BeforeRun` initializes materials afterward. Completed model and tool outcomes are returned by
middleware to the AgentGo Loop, which rebuilds its own messages and progress without repeating the
provider call or tool side effect. An unresolved tool blocks admission by default; a caller may
authorize one retry with a caller-owned `recovery_decision_id`. The host still owns its durable
inbox and must re-deliver accepted input after a process loss.

## Development

```bash
make fix
make lint
make test
make build
```

See [RFC 0001](spec/rfcs/0001-agent-ledger.md) for the core contract and
[RFC 0002](spec/rfcs/0002-polyglot-adapters.md) for adapter boundaries.

## Session recoverability and observability

`common` holds shared execution facts. `ledger` supports Session recoverability with durable Events,
Action/Attempt identity and Checkpoints. `observation` provides two evaluation perspectives: `SessionView` follows one Session across
inputs and loop runs; `JobView` organizes task work across Sessions using the same call facts. It accepts native evidence without a Ledger Store.

- Python: `agent_ledger.common`, `agent_ledger.observation`, `agent_ledger.ledger.observation`.
- Go: `common`, `observation`, and the optional `ledger/observation` read-side entrypoint.
- TypeScript: `@compforge/agent-common`, `@compforge/agent-ledger`, `@compforge/agent-observation`.

Library-specific adaptation lives together: `@compforge/agent-pi/ledger` and `/observation` for Pi;
[Go PiG observation](docs/observation.md#pig-in-go) for coding sessions and embedded loops, and the standalone `go/agentgo` module for AgentGo ledger and observation. Generic Ledger conversion is an optional entrypoint
inside Ledger, not a separate package. Same-named types with different purposes remain scoped to
their package; consumers alias them where needed.

See [Agent observation](docs/observation.md) for the model, independent entrypoints and rendering.
