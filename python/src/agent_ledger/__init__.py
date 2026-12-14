from typing import TYPE_CHECKING, Any

from agent_ledger.adapters import (
    AdapterCapabilities,
    AdapterDescriptor,
    RecordingGuarantee,
    RecoveryMode,
)
from agent_ledger.artifacts import ArtifactContentStore, MemoryArtifactContentStore
from agent_ledger.errors import (
    AgentLedgerError,
    CheckpointConflict,
    CheckpointIdempotencyViolation,
    DuplicateEvent,
    EntityConflict,
    EntityNotFound,
    IdempotencyViolation,
    LaneConflict,
    StoreError,
    SubjectMismatch,
)
from agent_ledger.inspection import (
    LaneGap,
    LinkedCheckpoint,
    RunEdge,
    RunInspection,
    SessionInspection,
    UnresolvedAttempt,
    inspect_run,
    inspect_session,
)
from agent_ledger.models import (
    SCHEMA_VERSION,
    Action,
    ActionType,
    Actor,
    AppendReceipt,
    Artifact,
    Attempt,
    Checkpoint,
    CheckpointAnchor,
    Effect,
    EffectKind,
    EventType,
    Idempotency,
    Lane,
    ProposedCheckpoint,
    ProposedEvent,
    RunView,
    SessionView,
    StoredEvent,
    Turn,
    canonical_checkpoint_digest,
    new_id,
    select_run,
)
from agent_ledger.recorder import AttemptHandle, LaneRecorder
from agent_ledger.store import ActorStore, ArtifactStore, CheckpointStore, EventStore

if TYPE_CHECKING:
    from agent_ledger.trajectory import dumps_atif, project_atif


def __getattr__(name: str) -> Any:
    # Keep observation an optional read side for Store and recorder users.
    if name in {"project_atif", "dumps_atif"}:
        from agent_ledger import trajectory

        return getattr(trajectory, name)
    raise AttributeError(name)
