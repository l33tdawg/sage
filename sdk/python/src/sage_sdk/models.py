"""SAGE SDK Pydantic models."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
import json
import math
import re
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class MemoryType(str, Enum):
    fact = "fact"
    observation = "observation"
    inference = "inference"
    task = "task"


class MemoryStatus(str, Enum):
    proposed = "proposed"
    validated = "validated"
    committed = "committed"
    challenged = "challenged"
    deprecated = "deprecated"


class TaskStatus(str, Enum):
    planned = "planned"
    in_progress = "in_progress"
    done = "done"
    dropped = "dropped"


class PipelineStatus(str, Enum):
    pending = "pending"
    claimed = "claimed"
    completed = "completed"
    expired = "expired"
    failed = "failed"


class KnowledgeTriple(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    subject: str
    predicate: str
    object_: str = Field(alias="object")


class DerivedFromParent(BaseModel):
    """One authenticated app-v30 lineage parent reference."""

    source_chain_id: str = Field(min_length=1, max_length=64)
    memory_id: str = Field(min_length=1, max_length=512)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("source_chain_id")
    @classmethod
    def validate_source_chain_id_bytes(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 64:
            raise ValueError("source_chain_id exceeds 64 UTF-8 bytes")
        return value

    @field_validator("memory_id")
    @classmethod
    def validate_memory_id_bytes(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 512:
            raise ValueError("memory_id exceeds 512 UTF-8 bytes")
        return value


class MemoryRecord(BaseModel):
    memory_id: str
    submitting_agent: str
    content: str
    content_hash: str
    memory_type: MemoryType
    domain_tag: str
    confidence_score: float = Field(ge=0, le=1)
    # Stored (undecayed) confidence, sibling to the decayed confidence_score.
    # None for federated results and pre-11.2 servers that don't emit it.
    initial_confidence: float | None = Field(default=None, ge=0, le=1)
    # Distinct evidence-agent counts emitted by current recall/detail APIs.
    # Defaults preserve compatibility with older SAGE servers that omit them.
    corroboration_count: int = Field(default=0, ge=0)
    challenge_count: int = Field(default=0, ge=0)
    # True means both count queries succeeded and no recovery/repair-incomplete
    # marker was detected. False may still accompany canonical lower bounds
    # from pristine state sync or repair; zero is then not proof that no
    # historical evidence existed.
    evidence_counts_available: bool = False
    # Present only while an app-v21 corroboration-weighted challenge is open.
    challenge_round: int | None = Field(default=None, ge=1)
    current_challenger_count: int | None = Field(default=None, ge=1)
    required_challengers: int | None = Field(default=None, ge=1)
    status: MemoryStatus
    parent_hash: str | None = None
    task_status: str | None = None
    classification: int | None = None
    created_at: datetime
    committed_at: datetime | None = None
    deprecated_at: datetime | None = None
    votes: list | None = None
    corroborations: list | None = None
    # Memories linked to this one. The server emits `linked_memories` on the
    # GET /v1/memory/{id} detail response (memory_handler.go), the OpenAPI
    # MemoryRecord schema documents it, and link_memories() already lets a
    # caller WRITE links — but the model dropped it on read, so links could be
    # created yet never read back. Untyped list to match votes/corroborations.
    linked_memories: list | None = None
    similarity_score: float | None = None
    # Provenance tag the submitter attached to the memory (e.g. "claude-code",
    # "chatgpt"). The server emits it as `provider` (json:"provider,omitempty")
    # on every record and list_memories()/query() already accept it as a
    # filter, but the model dropped it on read — so a caller could filter by
    # provider yet never see which provider a returned record carried.
    # Additive Optional: older servers omit it, so it defaults to None.
    provider: str | None = None
    # app-v17 two-phase-challenged marker: the memory is still live and
    # recallable but under dispute; the server sets disputed=true and has
    # already applied the confidence haircut to confidence_score. Emitted as
    # `disputed` (json:"disputed,omitempty") on recall. Additive Optional:
    # older servers omit it, so it defaults to None.
    disputed: bool | None = None


class MemorySubmitRequest(BaseModel):
    content: str
    memory_type: MemoryType
    domain_tag: str | None
    confidence_score: float = Field(ge=0, le=1)
    embedding: list[float] | None = None
    knowledge_triples: list[KnowledgeTriple] | None = None
    parent_hash: str | None = None
    tags: list[str] | None = None
    provider: str | None = None
    task_status: TaskStatus | None = None
    linked_memories: list[str] | None = None
    idempotency_key: str | None = None
    # Per-record clearance level 0-4 (PUBLIC, INTERNAL, CONFIDENTIAL, SECRET,
    # TOP SECRET). When omitted the server stores the memory as PUBLIC (0).
    classification: int | None = None
    # App-v30 authenticated lineage refs. The node verifies each local parent's
    # lifecycle, content hash, clearance and exact content-addressed identity.
    derived_from: list[DerivedFromParent] | None = Field(
        default=None,
        min_length=1,
        max_length=16,
    )

    @field_validator("idempotency_key")
    @classmethod
    def validate_idempotency_key(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if not 1 <= len(value.encode("utf-8")) <= 128:
            raise ValueError("idempotency_key must contain 1-128 bytes")
        if any(ord(char) < 0x21 or ord(char) > 0x7E for char in value):
            raise ValueError(
                "idempotency_key must contain only visible ASCII without spaces"
            )
        return value

    @model_validator(mode="after")
    def validate_submission_shape(self) -> MemorySubmitRequest:
        if self.memory_type != MemoryType.task and not self.domain_tag:
            raise ValueError("domain_tag is required for non-task memories")
        if self.memory_type != MemoryType.task:
            if self.task_status is not None:
                raise ValueError("task_status is supported only for task memories")
            if self.idempotency_key is not None:
                raise ValueError("idempotency_key is supported only for task memories")
        else:
            if self.task_status not in (None, TaskStatus.planned):
                raise ValueError("new tasks must enter consensus as planned")
            # Normalize an omitted status to planned so it is present in the
            # SIGNED body.
            #
            # The server defaults an omitted task_status to "planned", but it
            # does so by MUTATING the request after the caller's signature
            # already covered it; the consensus proof check then rebuilds the
            # expected transaction from the signed bytes, where task_status is
            # still absent, and rejects the whole submission as
            # "agent proof does not match the submitted action".
            #
            # Since the payload is serialized with exclude_none=True, leaving
            # this None drops the field from the wire entirely — so omitting it
            # does not get a helpful default, it makes the write impossible for
            # a signed client. planned is not a choice: the check immediately
            # above is what rejects anything else.
            if self.task_status is None:
                self.task_status = TaskStatus.planned
            if self.knowledge_triples or self.linked_memories:
                raise ValueError(
                    "app-v23 tasks cannot include knowledge_triples or linked_memories"
                )
        return self


class MemorySubmitResponse(BaseModel):
    # Absent when status=="indeterminate": the transaction is on the wire but the
    # node could not observe whether it committed, so there is no confirmed id to
    # report. Every other status carries one.
    memory_id: str | None = None
    tx_hash: str
    status: str
    # Allocated signer nonce, present on an indeterminate outcome. Public
    # on-chain data, and the field that makes a held signing key actionable.
    nonce: int | None = None
    task_status: str | None = None
    committed: bool | None = None
    committed_height: int | None = None
    projection_confirmed: bool | None = None
    retryable: bool | None = None
    message: str | None = None
    idempotency_key: str | None = None
    idempotent_replay: bool = False
    embedding_provider: str | None = None
    embedding_queued: bool = False


class MemoryQueryRequest(BaseModel):
    embedding: list[float]
    domain_tag: str | None = None
    min_confidence: float | None = None
    status_filter: str | None = None
    top_k: int = 10
    cursor: str | None = None
    tags: list[str] | None = None


class FilterInfo(BaseModel):
    by: list[str] = Field(default_factory=list)
    # Legacy/pre-app-v23 nodes may expose these counts. App-v23 nodes omit
    # denied/raw inventory counts.
    total_before_filter: int | None = None
    visible: int | None = None
    hidden_count: int | None = None


class TaintCoverage(BaseModel):
    """Content-free uncertainty from SAGE's bounded app-v30 taint read."""

    model_config = ConfigDict(extra="forbid")

    complete: bool
    truncated: bool
    reason: str = Field(min_length=1)


IndexStatus = Literal["complete", "incomplete", "unavailable"]


class MemoryQueryResponse(BaseModel):
    results: list[MemoryRecord]
    next_cursor: str | None = None
    total_count: int
    index_status: IndexStatus | None = None
    taint_coverage: TaintCoverage | None = None
    filtered: FilterInfo | None = None


class MemoryListResponse(BaseModel):
    memories: list[MemoryRecord]
    total: int
    limit: int
    offset: int
    has_more: bool | None = None
    total_exact: bool | None = None
    taint_coverage: TaintCoverage | None = None
    filtered: FilterInfo | None = None


class TimelineBucket(BaseModel):
    period: str
    count: int
    domain: str | None = None


class TimelineResponse(BaseModel):
    buckets: list[TimelineBucket]
    total: int


class TaskRecord(BaseModel):
    memory_id: str
    content: str
    domain_tag: str
    task_status: str
    confidence_score: float
    created_at: datetime
    assignee: str | None = None
    task_picked_up_by: str | None = None
    task_picked_up_at: datetime | None = None


class TaskListResponse(BaseModel):
    tasks: list[TaskRecord]
    total: int


class PreValidateVote(BaseModel):
    validator: str
    decision: str
    reason: str


class PreValidateResponse(BaseModel):
    accepted: bool
    votes: list[PreValidateVote]
    quorum: str


class MemoryLinkRequest(BaseModel):
    source_id: str
    target_id: str
    link_type: str = "related"


class MemoryLinkResponse(BaseModel):
    source_id: str
    target_id: str
    link_type: str


class VoteRequest(BaseModel):
    decision: Literal["accept", "reject", "abstain"]
    rationale: str | None = None


class ChallengeRequest(BaseModel):
    reason: str
    evidence: str | None = None


class CorroborateRequest(BaseModel):
    evidence: str | None = None


class ForgetRequest(BaseModel):
    reason: str | None = None


class ReinstateRequest(BaseModel):
    reason: str | None = None


# --- Agent Models ---

class AgentProfile(BaseModel):
    agent_id: str
    poe_weight: float
    vote_count: int
    display_name: str | None = None
    domains: list[str] | None = None
    # Global verdict-correctness accuracy (the EWMA driving quorum weight).
    accuracy: float | None = None
    # Lifetime corroboration count — votes that matched a terminal verdict.
    corr_count: int | None = None
    # Per-domain verdict-correctness expertise, keyed by domain tag. Only
    # present for domains the agent has actually voted in.
    domain_expertise: dict[str, float] | None = None
    on_chain_height: int | None = None
    # App-v23 caller-scoped standing. These are intentionally additive so an
    # SDK can still read a profile from an older server that omits them.
    role: str | None = None
    profile: str | None = None
    home_domain: str | None = None
    enrollment_status: str | None = None
    registration_status: str | None = None
    approval_required: bool | None = None
    clearance: int | None = None
    capabilities: int | None = None
    can_read: bool | None = None
    can_write: bool | None = None
    access_scope: str | None = None


class AgentDomainAccessSample(BaseModel):
    """Bounded caller-only policy sample; not a complete ownership inventory."""

    domains: list[str]
    owned_domains: list[str]
    readable_domains: list[str]
    writable_domains: list[str]
    truncated: bool
    scope: str


class AgentRegistration(BaseModel):
    agent_id: str
    name: str
    registered_name: str | None = None
    role: str | None = None
    provider: str | None = None
    status: str
    on_chain_height: int | None = None
    tx_hash: str | None = None


class AgentInfo(BaseModel):
    agent_id: str
    name: str | None = None
    registered_name: str | None = None
    role: str | None = None
    avatar: str | None = None
    boot_bio: str | None = None
    validator_pubkey: str | None = None
    node_id: str | None = None
    p2p_address: str | None = None
    status: str | None = None
    clearance: int | None = None
    org_id: str | None = None
    dept_id: str | None = None
    domain_access: str | None = None
    bundle_path: str | None = None
    first_seen: datetime | None = None
    last_seen: datetime | None = None
    created_at: datetime | None = None
    removed_at: datetime | None = None
    on_chain_height: int | None = None
    visible_agents: str | None = None
    provider: str | None = None
    memory_count: int | None = None


class AgentDirectoryEntry(BaseModel):
    """Minimal caller-visible recipient identity without presence evidence."""

    agent_id: str
    name: str
    registered_name: str
    provider: str | None = None
    status: Literal["active"]


class AgentDirectoryResponse(BaseModel):
    agents: list[AgentDirectoryEntry]
    total: int
    truncated: bool = False


class AgentLookupEntry(AgentDirectoryEntry):
    match_kind: Literal["exact", "substring"]


class AgentLookupResponse(BaseModel):
    agents: list[AgentLookupEntry]
    total: int


class OwnedDomainPage(BaseModel):
    """One authoritative page of domains currently owned by this caller."""

    domains: list[str]
    next_cursor: str | None = None
    has_more: bool
    scope: Literal["authoritative_current_owner"]


# --- Pipeline Models ---

class PipeSendRequest(BaseModel):
    to_agent: str | None = None
    to_provider: str | None = None
    source_chain_id: str | None = None
    destination_chain_id: str | None = None
    intent: str | None = None
    payload: str
    ttl_minutes: int | None = None


class PipeSendResponse(BaseModel):
    pipe_id: str
    status: str
    expires_at: str
    destination_chain_id: str | None = None


class PipeResolveResponse(BaseModel):
    to_agent: str | None = None
    to_provider: str | None = None
    source_chain_id: str | None = None
    destination_chain_id: str | None = None
    address: str | None = None
    handle: str | None = None
    display_name: str | None = None


class PipeMessage(BaseModel):
    pipe_id: str
    from_agent: str | None = None
    from_provider: str | None = None
    from_display_name: str | None = None
    from_registered_name: str | None = None
    from_agent_provider: str | None = None
    to_agent: str | None = None
    to_provider: str | None = None
    to_display_name: str | None = None
    to_registered_name: str | None = None
    to_agent_provider: str | None = None
    intent: str | None = None
    payload: str | None = None
    result: str | None = None
    completion_kind: str | None = None
    close_reason: str | None = None
    status: str
    created_at: str | None = None
    claimed_at: str | None = None
    completed_at: str | None = None
    expires_at: str | None = None
    journal_id: str | None = None
    claimed_by: str | None = None
    # replied_by is the PROVENANCE of a completed reply: the agent that actually
    # wrote the result, which is not necessarily `to_agent`. An operator/admin
    # may claim any local pipe and any same-provider agent may claim a
    # provider-addressed one, so trusting `to_agent` as the author lets content
    # an agent never wrote be attributed to it. The server derives this from
    # claimed_by on GET /v1/pipe/results; it is None on nodes that predate
    # v11.18.2 or when the node cannot attribute the row — in which case the
    # addressee must NOT be substituted for it.
    replied_by: str | None = None
    source_chain_id: str | None = None
    source_pipe_id: str | None = None
    destination_chain_id: str | None = None
    reply_source_chain_id: str | None = None
    federation_policy_epoch: str | None = None
    federation_agreement_id: str | None = None
    federation_contact_id: str | None = None
    federation_contact_revision: str | None = None
    receipt_protocol_version: int | None = None
    # Response-only trust metadata derived by SAGE. These fields are optional
    # so the SDK remains compatible with older nodes that predate the explicit
    # pipeline authority boundary.
    authority: str | None = None
    trust: str | None = None
    security_notice: str | None = None
    payload_authority: str | None = None
    result_authority: str | None = None


class PipeInboxResponse(BaseModel):
    passive: bool = False
    has_more: bool = False
    next_cursor: str | None = None
    limit: int | None = None
    items: list[PipeMessage]
    count: int

    @field_validator("items", mode="before")
    @classmethod
    def normalize_null_items(cls, value: object) -> object:
        """Tolerate older SAGE nodes that encoded an empty slice as null."""
        return [] if value is None else value


class PipeDeliveryUpdate(BaseModel):
    event_id: str
    pipe_id: str
    event_kind: str
    remote_chain_id: str
    target_agent_id: str
    state: str
    attempts: int = 0
    last_error: str | None = None
    created_at: str | None = None
    authority: str | None = None
    trust: str | None = None
    security_notice: str | None = None


class PipeDeliveryUpdatesResponse(BaseModel):
    items: list[PipeDeliveryUpdate]
    count: int

    @field_validator("items", mode="before")
    @classmethod
    def normalize_null_items(cls, value: object) -> object:
        """Tolerate older SAGE nodes that encoded an empty slice as null."""
        return [] if value is None else value


class PipeResultResponse(BaseModel):
    status: str
    journal_id: str | None = None
    journaled: bool = False


# --- Canonical local Messages models (v11.17) ---

WORKFLOW_MAX_REVISION = 9007199254740991
WORKFLOW_MAX_PAYLOAD = 16384


def _workflow_record_id(value: str) -> str:
    if type(value) is not str or len(value) != 36:
        raise ValueError("record_id must be a canonical nonzero UUID")
    parsed = UUID(value)
    if parsed.int == 0 or str(parsed) != value:
        raise ValueError("record_id must be a canonical nonzero UUID")
    return value


def _workflow_payload(value: Any) -> Any:
    visited = 0

    def validate(item: Any, depth: int) -> None:
        nonlocal visited
        visited += 1
        if depth > 64 or visited > WORKFLOW_MAX_PAYLOAD:
            raise ValueError("workflow payload exceeds bounds")
        if type(item) is str:
            if len(item.encode("utf-8")) > WORKFLOW_MAX_PAYLOAD:
                raise ValueError("workflow payload exceeds bounds")
        elif type(item) is dict:
            for key, child in item.items():
                if type(key) is not str:
                    raise ValueError("workflow payload keys must be strings")
                validate(key, depth + 1)
                validate(child, depth + 1)
        elif type(item) is list:
            for child in item:
                validate(child, depth + 1)
        elif item is None or type(item) in (bool, int):
            return
        elif type(item) is not float or not math.isfinite(item):
            raise ValueError("workflow payload must be strict JSON")

    validate(value, 0)
    encoded = json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)
    if len(encoded.encode("utf-8")) > WORKFLOW_MAX_PAYLOAD:
        raise ValueError("workflow payload exceeds 16384 encoded bytes")
    return value


class _WorkflowWireModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", populate_by_name=False)

    def model_dump(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        kwargs.setdefault("by_alias", True)
        return super().model_dump(*args, **kwargs)

    def model_dump_json(self, *args: Any, **kwargs: Any) -> str:
        kwargs.setdefault("by_alias", True)
        return super().model_dump_json(*args, **kwargs)


class PrivateMediaMetadata(_WorkflowWireModel):
    """Immutable local vault object metadata, not provenance or readiness."""

    schema_: Literal["sage.private-media.v1"] = Field(alias="schema")
    agent_id: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    object_id: str
    revision: int = Field(ge=1, le=1)
    length: int = Field(ge=1, le=2097152)
    digest: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")

    @field_validator("object_id")
    @classmethod
    def validate_object_id(cls, value: str) -> str:
        return _workflow_record_id(value)


class WorkflowJournalGuard(_WorkflowWireModel):
    """Same-actor control revision condition for a conversation session write."""

    record_id: str
    expected_revision: int = Field(ge=1, le=WORKFLOW_MAX_REVISION)

    @field_validator("record_id")
    @classmethod
    def validate_record_id(cls, value: str) -> str:
        return _workflow_record_id(value)


class WorkflowJournalRecord(_WorkflowWireModel):
    """Actor-bound auxiliary untrusted state; never a send or approval receipt."""

    schema_: Literal["sage.workflow-journal.v1"] = Field(alias="schema")
    agent_id: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    record_id: str
    revision: int = Field(ge=1, le=WORKFLOW_MAX_REVISION)
    kind: Literal["mesh_outbound", "mesh_inbound", "public_proposal", "conversation_control", "conversation_session"]
    payload: Any
    trust: Literal["untrusted_auxiliary"]

    @field_validator("record_id")
    @classmethod
    def validate_record_id(cls, value: str) -> str:
        return _workflow_record_id(value)

    @field_validator("payload")
    @classmethod
    def validate_payload(cls, value: Any) -> Any:
        return _workflow_payload(value)


class WorkflowJournalPage(_WorkflowWireModel):
    """Bounded actor-owned page; consecutive pages are not a snapshot."""

    schema_: Literal["sage.workflow-journal.v1"] = Field(alias="schema")
    items: list[WorkflowJournalRecord] = Field(max_length=50)
    next_after: str | None
    has_more: bool

    @model_validator(mode="after")
    def validate_cursor(self) -> WorkflowJournalPage:
        identifiers = [item.record_id for item in self.items]
        if identifiers != sorted(set(identifiers)):
            raise ValueError("workflow page identifiers must be unique and ordered")
        if self.has_more:
            if not identifiers or self.next_after != identifiers[-1]:
                raise ValueError("workflow cursor must match the last item")
        elif self.next_after is not None:
            raise ValueError("terminal workflow page must have no cursor")
        return self


class MessageStorageStatus(_WorkflowWireModel):
    """Strict storage evidence, not an authorization or activation decision."""

    schema_: Literal["sage.message-storage.v1"] = Field(alias="schema")
    instance_id: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    agent_id: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    encryption_expected: bool
    vault_active: bool
    vault_generation: str = Field(min_length=1, max_length=20)
    stable: bool
    canonical_send_idempotency: bool
    encrypted_send_admission: bool

    @field_validator("vault_generation")
    @classmethod
    def validate_vault_generation(cls, value: str) -> str:
        if re.fullmatch(r"0|[1-9][0-9]*", value) is None or int(value) > 18446744073709551615:
            raise ValueError("vault_generation must be a canonical uint64 decimal string")
        return value


class MessageSendResponse(BaseModel):
    message_id: str
    status: str
    expires_at: datetime | None = None
    retention: Literal["durable_until_handled"] | None = None
    idempotent_replay: bool = False

    @model_validator(mode="after")
    def validate_lifetime(self) -> MessageSendResponse:
        if (self.expires_at is None) == (self.retention is None):
            raise ValueError("Expected either expires_at or durable retention")
        return self


class MessageItem(BaseModel):
    message_id: str
    from_agent: str
    from_provider: str | None = None
    from_display_name: str | None = None
    from_registered_name: str | None = None
    intent: str | None = None
    payload: str
    status: str
    created_at: datetime
    expires_at: datetime
    authority: str
    trust: str
    security_notice: str


class MessageReceiveResponse(BaseModel):
    items: list[MessageItem]
    count: int
    idempotent_replay: bool = False

    @field_validator("items", mode="before")
    @classmethod
    def normalize_null_items(cls, value: object) -> object:
        return [] if value is None else value


class MessageActionResponse(BaseModel):
    message_id: str
    status: str | None = None
    completion_kind: str | None = None
    reply_sent: bool | None = None
    read_status: str | None = None
    idempotent_replay: bool = False


class MessageStatusResponse(BaseModel):
    message_id: str
    scope: str
    transport_status: str
    read_status: str
    read_evidence: str | None = None
    completion_kind: str | None = None
    workflow_status: str
    sent_at: datetime
    delivered_at: datetime | None = None
    read_at: datetime | None = None
    completed_at: datetime | None = None
    expires_at: datetime
    terminal_at: datetime | None = None
    terminal_reason: str | None = None


# --- Validator Models ---

class ValidatorScore(BaseModel):
    validator_id: str
    weighted_sum: float | None = None
    weight_denom: float | None = None
    vote_count: int | None = None
    expertise_vec: list[float] | None = None
    last_active_ts: str | None = None
    current_weight: float | None = None
    updated_at: str | None = None


class EpochInfo(BaseModel):
    epoch_num: int
    block_height: int
    scores: list[ValidatorScore]


class PendingMemoriesResponse(BaseModel):
    memories: list[MemoryRecord]


# --- Error Models ---

class ProblemDetails(BaseModel):
    type: str
    title: str
    status: int
    detail: str
    instance: str | None = None


# --- Access Control Models ---

class AccessRequestModel(BaseModel):
    target_domain: str
    justification: str | None = None
    requested_level: int = 1


class AccessGrantModel(BaseModel):
    grantee_id: str
    domain: str
    level: int = 1
    expires_at: int = 0
    request_id: str | None = None


class AccessRevokeModel(BaseModel):
    grantee_id: str
    domain: str
    reason: str | None = None


class DomainRegisterModel(BaseModel):
    name: str
    description: str | None = None
    parent: str | None = None


class DomainInfo(BaseModel):
    domain_name: str
    owner_agent_id: str
    parent_domain: str | None = None
    description: str | None = None
    created_height: int
    created_at: datetime | None = None


class AccessGrantInfo(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    domain: str
    grantee_id: str
    granter_id: str
    access_level: int = Field(alias="level", default=1)
    expires_at: datetime | None = None
    created_at: datetime | None = None
    revoked_at: datetime | None = None


# --- Department RBAC Models ---

class DeptRegisterRequest(BaseModel):
    name: str
    description: str | None = None
    parent_dept: str | None = None


class DeptRegisterResponse(BaseModel):
    status: str
    dept_id: str
    tx_hash: str


class DeptAddMemberRequest(BaseModel):
    agent_id: str
    clearance: int = 1
    role: str = "member"


class DeptAddMemberResponse(BaseModel):
    status: str
    tx_hash: str


class DeptInfo(BaseModel):
    org_id: str
    dept_id: str
    dept_name: str
    description: str | None = None
    parent_dept: str | None = None
    created_height: int | None = None


class DeptMemberInfo(BaseModel):
    org_id: str
    dept_id: str
    agent_id: str
    clearance: int = 1
    role: str = "member"


# --- Governance Models ---

class GovernanceActiveValidator(BaseModel):
    """One AppHash-covered validator in the node's persisted ABCI roster."""

    validator_id: str = Field(min_length=1)
    voting_power: int = Field(gt=0)


class GovernanceContext(BaseModel):
    """Validator-bound authorization context for governance mutations."""

    validator_id: str = Field(min_length=1)
    # Empty before app-v20 activation; active contexts are revalidated by the
    # mutation request models, which require a non-empty domain.
    governance_domain: str
    app_v20_active: bool
    # Defaults keep clients compatible with older v11.9 prerelease nodes that
    # returned only the mutation-binding fields.
    validator_active: bool = False
    active_validators: list[GovernanceActiveValidator] = Field(default_factory=list)


class ScopeActionMember(BaseModel):
    """One member in a guided app-v20 scope governance template."""

    validator_id: str
    assigned_weight: int
    joined_revision: int | None = None
    active: bool = True


class ScopeActionTemplate(BaseModel):
    """Human-facing scope template; the server creates canonical wire bytes."""

    scope_id: str
    revision: int
    state: str
    controller_validator_id: str
    domains: list[str]
    members: list[ScopeActionMember]


class GovProposeRequest(BaseModel):
    operation: str  # validator ops, "domain_reassign", "memory_domain_repair", or "scope_action"
    target_id: str
    target_pubkey: str | None = None
    target_power: int | None = None
    reason: str
    # payload is base64-encoded raw bytes attached to operations that need a
    # structured body (e.g. ``domain_reassign`` carries the JSON-encoded
    # DomainReassignRequest). None omits the field from the on-wire request.
    payload: str | None = None
    # Guided scope_action input. Mutually exclusive with payload; the server
    # sorts it canonically and materializes consensus-owned heights later.
    scope: ScopeActionTemplate | None = None
    # App-v20 binds the exact operator-signed HTTP request to the local
    # validator and governance domain. These stay optional so a new SDK can
    # still talk to a pre-v20 server that lacks the context endpoint.
    validator_id: str | None = Field(default=None, min_length=1)
    governance_domain: str | None = Field(default=None, min_length=1)


class GovProposeResponse(BaseModel):
    proposal_id: str
    tx_hash: str
    status: str


class GovVoteRequest(BaseModel):
    proposal_id: str
    decision: str  # "accept", "reject", "abstain"
    validator_id: str | None = Field(default=None, min_length=1)
    governance_domain: str | None = Field(default=None, min_length=1)


class GovVoteResponse(BaseModel):
    tx_hash: str
    status: str


class GovCancelRequest(BaseModel):
    proposal_id: str
    validator_id: str | None = Field(default=None, min_length=1)
    governance_domain: str | None = Field(default=None, min_length=1)


class ScopeDomain(BaseModel):
    name: str
    subtree: bool = False


class ScopeMember(BaseModel):
    validator_id: str
    assigned_weight: int
    joined_revision: int
    active: bool
    pending_ballot_count: int = 0
    validator_removal_blocked: bool = False


class ScopeDrain(BaseModel):
    pending_ballot_count: int = 0
    pending_memory_ids: list[str] = Field(default_factory=list)
    blocking_validator_ids: list[str] = Field(default_factory=list)


class ScopeRecord(BaseModel):
    scope_id: str
    revision: int
    revision_hash: str
    state: str
    controller_validator_id: str
    created_height: int
    updated_height: int
    domains: list[ScopeDomain]
    members: list[ScopeMember]
    drain: ScopeDrain = Field(default_factory=ScopeDrain)


class ScopeListResponse(BaseModel):
    scopes: list[ScopeRecord]
    count: int


class GovCancelResponse(BaseModel):
    tx_hash: str
    status: str


class GovProposal(BaseModel):
    proposal_id: str
    operation: str
    target_agent_id: str
    target_pubkey: str | None = None
    target_power: int | None = None
    proposer_id: str
    status: str
    created_height: int
    expiry_height: int
    executed_height: int | None = None
    reason: str | None = None
    # Wall-clock creation time the server stamps on every proposal row
    # (governance_proposals.created_at, NOT NULL DEFAULT RFC3339 — always
    # populated) and emits as `created_at` on BOTH the list and detail
    # responses (json:"created_at,omitempty"). The model dropped it on read, so
    # a caller listing/inspecting proposals could never see when each was
    # raised. Additive Optional: older servers omit it, so it defaults to None.
    created_at: datetime | None = None


class GovVote(BaseModel):
    proposal_id: str
    validator_id: str
    decision: str
    height: int


class GovProposalListResponse(BaseModel):
    proposals: list[GovProposal]


class GovProposalDetailResponse(BaseModel):
    proposal: GovProposal
    votes: list[GovVote]
    quorum_progress: dict | None = None


# --- Domain Reassign (v8.0) Models ---


class DomainReassignRequest(BaseModel):
    """Body of POST /v1/domain/reassign.

    Consumes an accepted ``operation='domain_reassign'`` governance proposal
    and atomically transfers domain ownership, clears all existing grants on
    the domain, and (when ``open_to_shared`` is true) promotes the domain to
    shared status. Requires chain admin role.
    """

    domain: str
    new_owner_id: str
    proposal_id: str
    parent_domain: str = ""
    open_to_shared: bool = False
    expected_owner_id: str = ""


class DomainReassignResponse(BaseModel):
    """Response from POST /v1/domain/reassign."""

    tx_hash: str
    purged_grants: int
