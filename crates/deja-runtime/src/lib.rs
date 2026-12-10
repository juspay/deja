//! Semantic recording primitives for Déjà.
//!
//! Captures trait-level operations (DB, Redis, HTTP, gRPC) with full call-site
//! tracking, correlation IDs, atomic sequencing, and timestamps.
//!
//! Replay is fully wired: the orchestrator renders a `LookupTable` from a
//! recording, and the candidate runs a `LookupTableHook` (installed via
//! `RuntimeHook`/`DEJA_MODE=replay`) that substitutes recorded results
//! per-boundary and emits an `ObservedCall` per lookup for post-hoc
//! divergence scoring.
//!
//! # Architecture
//!
//! The recording layer sits at the trait-object DI boundary:
//!
//! ```text
//! Handler → DejaStore (decorator) → Real Store
//!              │
//!              └─ DejaHook::record(BoundaryEvent)
//!                    │
//!                    └─ semantic-events.jsonl
//! ```
//!
//! Each event carries:
//! - `global_sequence`: monotonic atomic counter across all requests
//! - `request_sequence`: per-correlation-id ordering
//! - `call_file:call_line:call_column`: from `#[track_caller]`
//! - `correlation_id`: from `deja_context::current_correlation_id()`
//! - `timestamp_ns`: nanoseconds since UNIX epoch

use std::collections::HashMap;
use std::future::Future;
use std::panic::Location;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tracing::Instrument;

pub mod auto;
pub mod canonical;
pub mod correlation_layer;
pub mod graph;
pub mod hash_seed;
pub mod identity;
pub mod replay;
pub mod round_trip;
pub mod synth;
pub mod wire_capture;
pub mod writer;
pub use correlation_layer::{current_span_instance, current_span_path, DejaCorrelationLayer};
pub use graph::{
    current_execution_graph_context, read_execution_graph_records, ExecutionGraphLayer,
    GraphNodeSink,
};
pub use replay::{
    is_pure_boundary, ArgMismatchPolicy, Divergence, DivergenceKind, ReplayConfig, ReplayHook,
    ReplayReport,
};
pub use writer::{
    AsyncRecordWriter, CompositeSink, JsonlSink, MarkerKind, RecordSink, SinkPolicy, WriterConfig,
    WriterStatsSnapshot,
};

/// Optional stable identifier for one process/run inside an appended artifact.
pub const DEJA_RUN_ID_ENV_VAR: &str = "DEJA_RUN_ID";

pub(crate) fn current_recording_run_id() -> Option<String> {
    std::env::var(DEJA_RUN_ID_ENV_VAR)
        .ok()
        .filter(|value| !value.is_empty())
}

// ---------------------------------------------------------------------------
// Core event type
// ---------------------------------------------------------------------------

/// A JSON payload kept as the text it was recorded as, parsed only when a
/// caller needs its structure.
///
/// Memory is the reason this type exists. Scoring holds every recorded event
/// and every observed call of a run at once, and a parsed `serde_json::Value`
/// costs many times the text it came from: one measured run spent 764 MiB on
/// 15,195 events' payloads and a further 604 MiB on 9,076 observed calls,
/// reached 2.4 GiB, and was killed by the OOM killer partway through
/// classifying them. Most of those payloads are never looked inside — they are
/// carried so that the few which ARE compared can be.
///
/// Equality is STRUCTURAL, not textual, and that is the whole care of this
/// type. Comparing two `Value`s — what every call site did before — normalizes
/// things the raw bytes do not: the order of an object's keys, insignificant
/// whitespace, and the spelling of a float (`1.0` against `1.00`). Those
/// distinctions do not survive parsing, so they have never reached a verdict.
/// Comparing text instead would turn each of them into a divergence, which is a
/// change to what this harness reports dressed up as a memory optimization. So
/// `PartialEq` parses.
///
/// What parsing does NOT normalize is worth stating, because it is easy to
/// assume otherwise: `serde_json` keeps an integer and a float apart, so `1`
/// and `1.0` are not equal, and neither are `1` and `1e0`. This type inherits
/// that exactly, which is the point — it is defined to agree with the `Value`
/// comparison it replaces, including where that comparison is strict.
#[derive(Debug, Clone)]
pub struct Payload {
    /// Plain text rather than a `serde_json` `RawValue`. `RawValue`'s whole
    /// value is its magic serialize/deserialize path, and this type cannot use
    /// that path — see the note above the serde impls — so it would have bought
    /// a wrapper, a validation pass over text that came from a `Value` already,
    /// and a `serde_json` feature flag on a crate the recorded service links.
    text: std::sync::Arc<str>,
    /// Populated the first time a caller needs structure, and only then. A
    /// payload nobody looks inside — `request` and `response` are copies of
    /// `args` and `result` kept for readability, and scoring reads neither —
    /// costs its text and nothing more.
    parsed: std::sync::OnceLock<serde_json::Value>,
}

impl std::ops::Deref for Payload {
    type Target = serde_json::Value;

    /// Parses on first use and caches, so every `Value` method a caller already
    /// writes keeps working. This is what makes the representation change cheap
    /// at the call sites: the storage moves, the vocabulary does not.
    fn deref(&self) -> &serde_json::Value {
        self.parsed
            .get_or_init(|| serde_json::from_str(&self.text).unwrap_or(serde_json::Value::Null))
    }
}

// Both directions go through `Value` rather than through `RawValue`'s own
// impls, and that is forced rather than chosen. Every event travels inside
// `DejaRecord`, which is internally tagged (`#[serde(tag = "record_kind")]`),
// and serde buffers an internally-tagged body through its `Content` type before
// replaying it into the variant. A `RawValue` cannot survive that buffer — it
// is captured by a private newtype token that only `serde_json`'s own
// deserializer emits, so replaying it yields `invalid type: newtype struct,
// expected any valid JSON value`, and every event fails to parse.
//
// So a `Value` is built transiently at the boundary and dropped immediately;
// what this type STORES is still the text. That is the whole saving: the
// transient costs one payload at a time, where the old field cost every payload
// of every event at once, for the life of the run.
impl Serialize for Payload {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.to_value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Payload {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(Self::from(serde_json::Value::deserialize(deserializer)?))
    }
}

impl Payload {
    fn from_text(text: std::sync::Arc<str>) -> Self {
        Self {
            text,
            parsed: std::sync::OnceLock::new(),
        }
    }

    /// The payload's JSON text.
    ///
    /// Deliberately not named `get`: a caller reaching for `get` on a payload
    /// almost always means `Value::get(key)`, and a same-named method taking no
    /// key would let that compile into something else entirely at any site
    /// where the argument happened to fit.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Parse the payload into a `Value`.
    ///
    /// Infallible in practice: the stored text is always rendered from a
    /// `Value`, so no path stores text this cannot read back. The impossible
    /// branch yields `Value::Null` rather than panicking, because a payload
    /// must never be able to kill a scoring run.
    pub fn to_value(&self) -> serde_json::Value {
        (**self).clone()
    }

    /// The JSON `null` payload, which is also [`Default`].
    pub fn null() -> Self {
        Self::from_text(std::sync::Arc::from("null"))
    }

    /// Whether the payload is JSON `null`, without paying a full parse.
    pub fn is_null(&self) -> bool {
        self.text.trim() == "null"
    }
}

impl Default for Payload {
    fn default() -> Self {
        Self::null()
    }
}

impl From<serde_json::Value> for Payload {
    fn from(value: serde_json::Value) -> Self {
        match serde_json::to_string(&value) {
            Ok(text) => Self::from_text(std::sync::Arc::from(text.as_str())),
            // Serializing fails only where the value cannot be serialized,
            // which a `Value` always can.
            Err(_) => Self::null(),
        }
    }
}

impl From<Payload> for serde_json::Value {
    fn from(payload: Payload) -> Self {
        payload.to_value()
    }
}

impl PartialEq for Payload {
    fn eq(&self, other: &Self) -> bool {
        // Shared storage, then identical text, then structure. The first two
        // are exact answers rather than approximations: the same allocation and
        // the same bytes are both the same JSON. Only differing text has to be
        // parsed — see the type's documentation for why textual equality alone
        // is the wrong answer.
        std::sync::Arc::ptr_eq(&self.text, &other.text)
            || self.text == other.text
            || **self == **other
    }
}

impl Eq for Payload {}

/// Comparing a payload against a bare `Value`, which is what a caller holding
/// one side already parsed does. Structural, exactly as [`Payload`]'s own
/// equality is — the point of these impls is that moving a field onto this type
/// changes no call site's MEANING, only where the parse happens.
impl PartialEq<serde_json::Value> for Payload {
    fn eq(&self, other: &serde_json::Value) -> bool {
        **self == *other
    }
}

impl PartialEq<Payload> for serde_json::Value {
    fn eq(&self, other: &Payload) -> bool {
        *self == **other
    }
}

/// A single semantic operation captured at the trait boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BoundaryEvent {
    /// Monotonically increasing counter across all requests (no gaps).
    pub global_sequence: u64,
    /// Per-request ordering (1st, 2nd, 3rd call within this correlation scope).
    pub request_sequence: u64,
    /// Correlation ID from `deja_context::current_correlation_id()`.
    pub correlation_id: Option<String>,
    /// Nanoseconds since UNIX epoch.
    pub timestamp_ns: u64,
    /// Process/run identity for append-only recordings that contain many router runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recording_run_id: Option<String>,
    /// Active execution graph node id, when the execution graph layer is installed.
    /// Lenient u64 (number-or-string): the Kafka->Vector->S3 pipeline stringifies
    /// integers > i64::MAX, so a large node id would otherwise fail to parse and
    /// drop the whole event from replay (same class as `value_digest` below).
    #[serde(
        default,
        deserialize_with = "de_u64_opt_lenient",
        skip_serializing_if = "Option::is_none"
    )]
    pub graph_node_id: Option<u64>,
    /// Active `tracing` span id. Useful for diagnosing missing graph-node joins.
    /// Lenient u64 (number-or-string): span ids are effectively random 64-bit and
    /// routinely exceed i64::MAX, which the Kafka->Vector->S3 pipeline stringifies
    /// — the exact failure that silently dropped ~half of a real recording's events
    /// from replay (same class as `value_digest` below).
    #[serde(
        default,
        deserialize_with = "de_u64_opt_lenient",
        skip_serializing_if = "Option::is_none"
    )]
    pub tracing_span_id: Option<u64>,
    /// Stable replay task id for lineage/canonicalization consumers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Parent replay task id when this event was emitted inside spawned detached work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_task_id: Option<String>,
    /// Legacy task-bucket field. Stamped as a compatibility alias for `bucket_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_bucket: Option<String>,
    /// Canonical lineage bucket for occurrence/lookup partitioning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_id: Option<String>,
    /// Monotonic fork sequence for the task bucket (`0` for root lineage).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_seq: Option<u64>,
    /// Boundary layer: "storage", "redis", "http_client", "grpc".
    pub boundary: String,
    /// Trait name: "PaymentIntentInterface", "AddressInterface", etc.
    pub trait_name: String,
    /// Method name: "find_payment_intent_by_id", "insert_address", etc.
    pub method_name: String,
    /// Source file of the caller (from `#[track_caller]`).
    pub call_file: String,
    /// Source line of the caller.
    pub call_line: u32,
    /// Source column of the caller.
    pub call_column: u32,
    /// Receiver/decorator context captured before dispatch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receiver: Option<Payload>,
    /// Request-like method input payload. Kept alongside `args` for readability.
    pub request: Payload,
    /// Serialized key arguments (JSON).
    pub args: Payload,
    /// Response-like method output payload. Kept alongside `result` for readability.
    pub response: Payload,
    /// Serialized result (JSON). For errors, contains `{"error": "..."}`.
    pub result: Payload,
    /// Whether the operation returned an error.
    pub is_error: bool,
    /// Wall-clock duration in microseconds.
    pub duration_us: u64,
    /// Wire-format schema version for this event. Fresh events are stamped with
    /// [`CURRENT_EVENT_SCHEMA_VERSION`]; recordings must carry the field.
    pub event_schema_version: u16,
    /// Optional structured call-site identity (syntactic hash, lexical path,
    /// operation occurrence, etc.) used for stable replay matching when source
    /// line/column information shifts.
    #[serde(default)]
    pub callsite_identity: Option<CallsiteIdentity>,
    /// How this event entered the artifact: a primary recording capture, or a
    /// shadow capture written while an execute-mode dispatch ran the REAL
    /// boundary during replay. Lets the post-hoc tally pair recorded vs shadow
    /// events to classify [`ValueDiverged`](crate::DivergenceKind::ValueDiverged).
    pub provenance: Provenance,
    /// Whether `result` rebuilds as the value it was captured from, as measured
    /// by the recorder; see [`Fidelity`]. Wire name pinned to `recon`.
    #[serde(rename = "recon")]
    pub fidelity: Fidelity,
    /// Post-image of affected state after this operation, when explicitly
    /// captured by the boundary instrumentation. Omitted for legacy/plain events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_image: Option<Payload>,
    /// Pre-image of affected state before this operation, when explicitly
    /// captured by the boundary instrumentation. Omitted for legacy/plain events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_image: Option<Payload>,
    /// Explicit state keys this crossing READ, when supplied by instrumentation.
    /// Empty means the boundary did not provide read capture; the recorder never
    /// infers keys from boundary or method names.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read_set: Vec<String>,
    /// Explicit state keys this crossing WROTE, when supplied by instrumentation.
    /// Empty means the boundary did not provide write capture.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub write_set: Vec<String>,
    /// Stable content digest over `(args, result)` — the cheapest dataflow hint
    /// (a write whose digest matches an upstream read's is a probable read→write
    /// edge). Reuses the canonical args hashing, never a second hash function.
    /// An FNV-1a u64 routinely exceeds `i64::MAX`; the Kafka→Vector→MinIO record
    /// pipeline stringifies such integers (to dodge JSON float-precision loss),
    /// so deserialize leniently (accept number OR string) — otherwise every event
    /// carrying a large digest fails to parse and is dropped from replay.
    #[serde(
        default,
        deserialize_with = "de_u64_opt_lenient",
        skip_serializing_if = "Option::is_none"
    )]
    pub value_digest: Option<u64>,
    /// For Entropy/Time crossings, the generator family that produced the value
    /// ("id", "time"). A classification PRIMITIVE recorded for replay to read;
    /// never a replay verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entropy_source: Option<String>,
    /// The per-site replay knob (`Execute` | `Substitute`) declared for this
    /// boundary (design #28). Stamped on every event; the routing source of truth
    /// at replay.
    pub replay_strategy: ReplayStrategy,
    /// Free-text descriptive label ("db"/"http"/"redis") for the dashboard /
    /// provenance. NOT routing. `None` when the site declared no label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The event's structural role within its correlation. `Some("ingress")`
    /// ([`ROLE_INGRESS`]) marks the correlation's root request — the one a replay
    /// driver re-drives and the lookup renderer skips — so tapes self-describe
    /// their ingress instead of every consumer hardcoding boundary names.
    /// `None` on egress/side-effect events and on all tapes recorded before this
    /// field existed; consumers go through [`BoundaryEvent::is_ingress`], which
    /// keeps the legacy `http_incoming` name working.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Typed declarative boundary metadata for seed planning/reporting. Metadata
    /// only; replay routing still uses `replay_strategy`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration: Option<BoundaryDeclaration>,
    /// Resampleable pre-transform draw for Entropy/Clock crossings where the
    /// boundary is a direct source. Reserved (usually `None`): black-box wrapping
    /// observes only the post-transform `result`, so this is populated only when
    /// the boundary returns the raw draw itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_draw: Option<serde_json::Value>,
    /// Wall-clock completion time (ns since epoch). Paired with `timestamp_ns`
    /// it gives the true span without collapsing it into `duration_us`;
    /// un-back-fillable, so captured now for latency/interleaving replay modes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_timestamp_ns: Option<u64>,
}

impl BoundaryEvent {
    /// Collapse the payload pairs this type records as copies of one another
    /// onto shared storage.
    ///
    /// `request` is written as a clone of `args`, and `response` as a clone of
    /// `result` — one construction site, unconditionally — so every event holds
    /// each of those payloads twice. Building an event already shares them,
    /// because a `Payload` clone is a refcount bump. Reading one back does not:
    /// the two fields are captured independently from the JSON and land in two
    /// allocations. A bulk reader calls this so that a tape's events cost what
    /// their DISTINCT payloads cost.
    ///
    /// Only an exact byte match is shared, so this can never change what an
    /// event says, and a tape whose fields genuinely differ keeps both.
    pub fn share_duplicate_payloads(&mut self) {
        if self.request.text() == self.args.text() {
            self.request = self.args.clone();
        }
        if self.response.text() == self.result.text() {
            self.response = self.result.clone();
        }
    }
}

/// One record on the recording stream. The tape carries every record kind
/// through the ONE transport — the JSONL file or the application-owned sink
/// (Kafka in the vendor integration): boundary events are the judgment
/// stream; execution-graph nodes are the causal enrichment stream powering
/// fork trees, span timelines, and record-vs-replay graph alignment.
///
/// Internally tagged so each JSONL line / message stays one flat object and
/// consumers route on `record_kind` alone. Both kinds share the hook's
/// global sequence counter, so drop accounting and ordering describe one
/// totally-ordered stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record_kind", rename_all = "snake_case")]
pub enum DejaRecord {
    /// A semantic boundary crossing. Boxed: it is by far the largest variant
    /// (~1 KiB), so keeping it inline would bloat every queued `DejaRecord` in
    /// the writer channel and every `GraphNode`/`Observed` line to match.
    BoundaryEvent(Box<BoundaryEvent>),
    /// An execution-graph span node (open/close lifecycle with parent and
    /// `follows_from` edges). Boxed for the same reason as the other two: with
    /// the node stating its own correlation it became the largest remaining
    /// variant, and an unboxed largest variant sizes every queued `DejaRecord`
    /// in the writer channel to it.
    GraphNode(Box<deja_core::ExecutionGraphNode>),
    /// A replay-side observation (lookup resolution or shadow execution);
    /// carried on the replay observed stream, never on record-mode tapes.
    /// Boxed for the same reason as `BoundaryEvent` — it is the largest of the
    /// remaining variants, so inlining it would size the enum to it.
    Observed(Box<crate::replay::ObservedCall>),
}

impl DejaRecord {
    /// Global stream sequence of the record, whichever kind it is.
    pub fn global_sequence(&self) -> u64 {
        match self {
            Self::BoundaryEvent(event) => event.global_sequence,
            Self::GraphNode(node) => node.global_sequence,
            Self::Observed(call) => call.source_event_global_sequence.unwrap_or(0),
        }
    }
}

/// Wire-format schema version stamped on freshly recorded events. Bumped in
/// lock-step with changes to the captured field set so tapes are distinguishable;
/// older readers tolerate newer tapes via `#[serde(default)]` on each added field,
/// and newer readers tolerate older tapes the same way. v2 adds the
/// forward-looking handler-completeness fields (read_set/write_set/value_digest/
/// entropy_source/raw_draw/end_timestamp_ns). v3 adds the optional typed
/// declarative boundary metadata (`declaration`). v4 adds `detached` to identify
/// events emitted from fire-and-forget work. v5 makes `result_image` /
/// `pre_image` an explicit producer API. v6 switches inferred argument capture to
/// autoref-specialized `deja::capture!` (structured serde preferred, tagged
/// `{"debug": …}` fallback, tagged
/// `{"deja_unserializable"|"deja_opaque_type": …}` markers instead of silent
/// nulls) — args-hash lookup keys are self-consistent within a v6 recording but
/// not comparable to pre-v6 tapes at fallback-affected sites. v7 adds Phase F
/// task-lineage/canonicalization scaffolding. v8 switches detached spawning to a
/// stamp-only model and adds canonical `bucket_id` plus `fork_seq` lineage.
/// (The optional `role` field is additive within v8: absent on old tapes,
/// defaulted on read, and never required by any consumer.) v9 canonicalises
/// capture by TYPE ([`canonical`]): a collection whose static Rust type says its
/// order carries no information — a `HashSet`, at any nesting depth — is
/// recorded in a canonical order instead of in this process's hash-seed order.
///
/// v9 adds and removes NO field; it changes what the existing `args` and
/// `result` hold, which is why it takes a version rather than a comment. What a
/// pre-v9 tape means when read afterwards, stated plainly because #100 showed
/// what silence costs: **its arrays are in whatever order the recording
/// process's hash seed produced.** Two consequences, and both are real:
///
/// - `canonical_args_hash` hashes array elements in position, so a v9 candidate
///   computes a different `args_hash` from a pre-v9 tape at any site whose args
///   carry such a collection, and therefore misses at every address rank. The
///   unresolved call is still repaired by the scorer's args-free twin pairing,
///   but it is a miss. **A pre-v9 recording is re-recorded rather than replayed
///   against a v9 candidate** — the same call made for #100's `bucket_id`
///   composition change, which is this same shape.
/// - A strict array comparison across the version line would report an ordering
///   difference that is a capture-version artefact and nothing else, so any such
///   comparison must be gated on the RECORDING's `event_schema_version >= 9`.
///
/// Self-consistent within a v9 recording, exactly as v6 was for `capture!`.
///
/// v10 records a present `Option` whose contents serialise to `null` — a cache
/// hit holding `None` — as `{"deja:some": null}` ([`canonical::PRESENT_KEY`])
/// instead of the bare `null` that also means `None`, in `args` and `result`
/// alike. Like v9 it adds no field. A pre-v10 tape still decodes, bare `null`
/// as `None`, so its collapsed values stay collapsed, and an argument holding
/// such a value hashes differently across the line. **A pre-v10 recording is
/// re-recorded rather than replayed against a v10 candidate**, as for v9.
pub const CURRENT_EVENT_SCHEMA_VERSION: u16 = 10;

/// The [`BoundaryEvent::role`] value marking a correlation's ingress root.
pub const ROLE_INGRESS: &str = "ingress";

impl BoundaryEvent {
    /// Whether this event is its correlation's ingress root: the recorded request
    /// a replay driver re-drives, which the lookup renderer must therefore skip.
    /// Self-described via [`Self::role`]; falls back to the legacy boundary name
    /// so every tape recorded before `role` existed keeps working unchanged.
    pub fn is_ingress(&self) -> bool {
        self.role.as_deref() == Some(ROLE_INGRESS) || self.boundary == "http_incoming"
    }
}

/// How a [`BoundaryEvent`] entered the artifact.
///
/// `Recorded` is the ordinary capture path (record mode, or a lookup-mode
/// replay that substitutes). `Shadow` marks a shadow event written while an
/// execute-mode dispatch ran the REAL boundary during replay — the post-hoc
/// tally joins recorded ↔ shadow by args-free identity + occurrence to classify
/// value divergences.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Provenance {
    /// Primary capture (record mode or substituted lookup replay).
    #[default]
    Recorded,
    /// Shadow capture from an execute-mode dispatch running the real boundary.
    #[serde(rename = "execute_shadow")]
    Shadow,
    /// An execute-mode dispatch that served this call's own recorded error
    /// instead of re-running it, because the site declared that error
    /// state-neutral (see [`serves_recorded_error`]).
    ServedRecordedError,
}

/// Whether a captured `result` rebuilds as the value it was captured from.
///
/// Measured, not declared: the recorder rebuilds each value it records on a
/// `Substitute` site through that site's own `reconstruct` and compares the two
/// (see [`round_trip`]). Tapes recorded before the check existed say `lossless`
/// on every event without having checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Fidelity {
    /// Rebuilt, and equal to the value captured by the strongest comparison its
    /// type offers (see [`round_trip`]): its own `PartialEq`, or else its serde
    /// image. The second cannot see what serialisation does not carry — a
    /// `#[serde(skip)]` field, a value that serialises masked — so for such a
    /// type this says the serialised form survived, not the whole value.
    Lossless,
    /// Result round-trips structurally but not losslessly.
    Structured,
    /// The capture does not rebuild: a `Substitute` site that declares no
    /// replay codec, or a codec that failed or panicked on a value it recorded.
    Opaque,
    /// Rebuilt, and DIFFERENT from the value captured: replay would hand the
    /// service something the recording never saw.
    Lossy,
    /// Not checked: an `Execute` site, an error arm, or a type that offers
    /// nothing to compare by.
    #[default]
    Unverified,
    /// A verdict this build does not know, written by a newer one. Read so an
    /// event is never dropped for it; never written.
    #[serde(other)]
    Unknown,
}

// ---------------------------------------------------------------------------
// Declarative boundary model — explicit routing plus typed metadata
//
// A boundary author declares the replay decision separately from descriptive
// metadata. The replay decision is still one per-site knob: is it safe to RE-RUN
// this function at replay (`Execute`), or must the recorded result be substituted
// (`Substitute`, the default)? That bit — `replay_strategy` — is the routing
// SOURCE OF TRUTH (design `docs/design/execute-substitute-declaration.md`, task
// #28). Typed declaration metadata (`effect`/`op`/`returns`/`codec`) and explicit
// state capture (`read_set`/`write_set`) feed seed planning/reporting; they never
// override routing.
//
// `kind` is a FREE-TEXT descriptive label ("db"/"http"/"redis") kept for the
// dashboard / provenance only — it never drives routing.
//
// ADDITIVE: a site that declares nothing carries `replay_strategy = Substitute`
// (the safe default — never wrongly re-runs).
// ---------------------------------------------------------------------------

/// The per-site replay knob: is it safe to RE-RUN this boundary at replay?
///
/// This is the whole declarative routing decision (design #28). Default is
/// [`ReplayStrategy::Substitute`] (safe — never re-runs a real boundary).
///
/// - [`ReplayStrategy::Execute`] — reconstruct state from the recorded result
///   (seed by key/PK via the seed plan), then RUN the real function during replay.
///   Maps to [`ExecuteMode::Execute`].
/// - [`ReplayStrategy::Substitute`] *(default)* — DON'T run the function; return
///   the recorded result. Covers entropy (clock/id), egress (http), and anything
///   not opted into `Execute`. Maps to [`ExecuteMode::Lookup`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ReplayStrategy {
    /// Re-run the real boundary at replay (seed from recorded result first).
    Execute,
    /// Substitute the recorded result; never re-run (the default).
    #[default]
    Substitute,
}

/// Coarse effect domain for a declared boundary.
///
/// This is metadata for seeding/reporting, not the replay-routing source of
/// truth. Routing remains [`ReplayStrategy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectKind {
    Db,
    Redis,
    Http,
    /// In-memory (moka) L1 cache lookup (kind tag "imc"; a process-global
    /// read-through cache fronting redis/db — its `Option` outcome is Substituted
    /// per-correlation, see docs/design/cache-isolation.md).
    Imc,
    /// gRPC egress (kind tag "grpc"; transport-layer boundary — see
    /// docs/design/grpc-egress-boundary.md).
    Grpc,
    Entropy,
    Time,
    Function,
}

/// Declarative operation semantics for seed planning and report classification.
///
/// This deliberately does not replace the boundary/trait/method identity tuple;
/// it describes what the operation does to state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Read,
    Write,
    Touch,
    Create,
    Update,
    Delete,
    Upsert,
    CompareAndSet,
    IdempotentDelete,
    ExternalCall,
    Entropy,
    Clock,
}

/// Coarse shape returned by a declared boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReturnSemantics {
    None,
    Unit,
    Value,
    Optional,
    Rows,
    Count,
    Bool,
    PreImage,
    PostImage,
    UpdateReturning,
    DeleteReturning,
    Raw,
}

/// Type-erased reference to the result/state codec a boundary declaration uses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodecRef {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
}

impl CodecRef {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            version: None,
        }
    }

    pub fn versioned(id: impl Into<String>, version: u32) -> Self {
        Self {
            id: id.into(),
            version: Some(version),
        }
    }
}

/// Type-erased reference to a canonical state/reply projection.
///
/// This is Phase F scaffolding only: declarations can name the canonicalization
/// contract they intend, but the runtime kernel does not score or transform
/// values from this metadata yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonRef {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
}

impl CanonRef {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            version: None,
        }
    }

    pub fn versioned(id: impl Into<String>, version: u32) -> Self {
        Self {
            id: id.into(),
            version: Some(version),
        }
    }
}

/// Typed declarative metadata stamped by macros/helpers.
///
/// All fields are optional so old recordings and legacy call sites remain valid.
/// A declaration is intentionally metadata-only today; replay routing continues to
/// use [`ReplayStrategy`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundaryDeclaration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<EffectKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op: Option<OperationKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub returns: Option<ReturnSemantics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<CodecRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_canon: Option<CanonRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_canon: Option<CanonRef>,
}

impl BoundaryDeclaration {
    pub fn effect(mut self, effect: EffectKind) -> Self {
        self.effect = Some(effect);
        self
    }

    pub fn operation(mut self, op: OperationKind) -> Self {
        self.op = Some(op);
        self
    }

    pub fn returns(mut self, returns: ReturnSemantics) -> Self {
        self.returns = Some(returns);
        self
    }

    pub fn codec(mut self, codec: CodecRef) -> Self {
        self.codec = Some(codec);
        self
    }

    pub fn state_canon(mut self, canon: CanonRef) -> Self {
        self.state_canon = Some(canon);
        self
    }

    pub fn reply_canon(mut self, canon: CanonRef) -> Self {
        self.reply_canon = Some(canon);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.effect.is_none()
            && self.op.is_none()
            && self.returns.is_none()
            && self.codec.is_none()
            && self.state_canon.is_none()
            && self.reply_canon.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    Record,
    Replay,
    Disabled,
}

impl RuntimeMode {
    pub const fn is_record(self) -> bool {
        matches!(self, RuntimeMode::Record)
    }

    pub const fn is_replay(self) -> bool {
        matches!(self, RuntimeMode::Replay)
    }

    pub const fn is_disabled(self) -> bool {
        matches!(self, RuntimeMode::Disabled)
    }

    pub const fn consumes_args(self) -> bool {
        matches!(self, RuntimeMode::Record | RuntimeMode::Replay)
    }
}

/// What a boundary should do at the moment it fires — the record-side
/// counterpart to [`RuntimeMode`].
///
/// [`RuntimeMode`] (returned by `process_mode`) answers "what is this process
/// configured for?". `CaptureVerdict` (returned by `capture_verdict`) answers
/// the SEPARATE question "should THIS boundary capture right now?", folding in
/// sink liveness and the per-correlation sampling decision. Splitting the two
/// questions into two types is what prevents the conflation that let an ingress
/// predicate gate itself on a per-request decision it had not pushed yet.
///
/// A verdict never collapses to a bool: a skip carries its reason, so it is
/// observable, countable, and impossible to mistake for a process-level "off".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureVerdict {
    /// Emit a recorded event for this boundary.
    Capture,
    /// The sampler pushed an explicit `Skip` for this correlation.
    SkipSampledOut,
    /// No recording decision exists for this correlation yet (or the boundary is
    /// orphaned with no live correlation). Distinct from an explicit skip.
    SkipNoDecision,
    /// The record sink has died (fail-open degrade); recording is a no-op.
    SkipSinkDown,
    /// The process is not in record mode; boundaries never capture.
    NotRecording,
}

impl CaptureVerdict {
    /// Whether the boundary should emit a recorded event.
    pub const fn should_capture(self) -> bool {
        matches!(self, CaptureVerdict::Capture)
    }
}

/// The declared intrinsic semantics of a boundary, carried alongside the
/// [`BoundarySpec`]. The per-site [`ReplayStrategy`] knob is the routing source
/// of truth; `kind` is a non-routing descriptive label for the dashboard /
/// provenance ("db"/"http"/"redis"). [`BoundaryDeclaration`] carries typed
/// metadata for seed planning/reporting. A site that declares nothing gets the
/// default (`Substitute`, `kind = None`, `declaration = None`), so it is never
/// re-run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundarySemantics {
    /// The per-site replay knob (routing source of truth). Default `Substitute`.
    pub replay_strategy: ReplayStrategy,
    /// Free-text descriptive label ("db"/"http"/"redis") for dashboard /
    /// provenance. NOT routing. `None` when undeclared.
    pub kind: Option<String>,
    /// Typed declarative metadata. Metadata-only; routing remains
    /// `replay_strategy`.
    pub declaration: Option<BoundaryDeclaration>,
}

impl BoundarySemantics {
    /// The default semantics: `Substitute` with no descriptive label or typed
    /// declaration. A site that declares nothing gets these (safe — never
    /// re-runs).
    pub fn undeclared() -> Self {
        Self::default()
    }

    pub fn with_declaration(mut self, declaration: BoundaryDeclaration) -> Self {
        self.declaration = (!declaration.is_empty()).then_some(declaration);
        self
    }
}

// ---------------------------------------------------------------------------
// Per-boundary execute mode
// ---------------------------------------------------------------------------

/// Per-boundary dispatch mode chosen for one replay call.
///
/// [`ExecuteMode::Lookup`] (the default) serves the call from the recorded
/// table; [`ExecuteMode::Execute`] runs the REAL boundary and shadow-records the
/// result. Routing is derived solely from the boundary's [`ReplayStrategy`] when
/// the active hook is in replay mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExecuteMode {
    /// Serve the call from the recorded lookup table (full mock).
    #[default]
    Lookup,
    /// Run the REAL boundary and shadow-record the fresh result.
    Execute,
}

/// Opaque handle returned by [`DejaHook::execute_shadow_peek`] and consumed by
/// [`DejaHook::execute_shadow_observe`].
///
/// The macro's execute-mode arm runs in two steps so the live boundary call can
/// sit BETWEEN them: `execute_shadow_peek` resolves the recorded baseline (and
/// advances the lookup-table stamper / occurrence counters in the SAME lock-step
/// the lookup path does, so numbering never drifts) WITHOUT substituting and
/// WITHOUT emitting a `Recorded` observation; the macro then runs the real
/// `self.$inner.$method()` against the live boundary; finally
/// `execute_shadow_observe` stamps the real result onto the carried
/// [`ObservedCall`] (provenance [`Provenance::Shadow`]) and emits it.
///
/// The token holds the fully-built `ObservedCall` with `observed_result` left
/// `None`; `observe` fills it. It is intentionally opaque to the macro — the
/// macro only moves it from `peek` into `observe`.
pub struct ExecuteShadowToken {
    /// The observation to emit once the real result is known. `observed_result`
    /// is `None` here and filled by [`DejaHook::execute_shadow_observe`]. Taken
    /// when the token is consumed, so a token dropped unconsumed still holds it.
    observed: Option<crate::replay::ObservedCall>,
    /// Where a token dropped unconsumed writes its observation, marked
    /// cancelled; see [`ExecuteShadowToken::written_on_cancel_to`].
    on_cancel: Option<std::sync::Arc<dyn crate::replay::ObservedCallSink>>,
}

/// A resolved-but-unemitted `Substitute` lookup, carried across the seam's
/// decision. The lookup twin of [`ExecuteShadowToken`].
///
/// The Substitute path used to emit its observation inside the lookup, before
/// the seam had decided anything, which is why the miss policy had to be
/// DECLARED on the query and carried forward — the outcome was not yet
/// knowable. Deferring the emission the way the execute path always has makes
/// the outcome observable instead.
///
/// The seam owns the fail-stop: a [`Reconstructed::NoValue`] or
/// [`Reconstructed::Failed`] causes the SEAM to emit and then panic, in that
/// order. But the lookup was already counted, and a future dropped before the
/// seam decides (a sibling's error in a join, a client that went away, a panic
/// elsewhere) would leave it counted and never written. So a token dropped
/// unconsumed writes its observation, marked cancelled, where the hook asked.
pub struct SubstituteToken {
    observed: Option<crate::replay::ObservedCall>,
    on_cancel: Option<std::sync::Arc<dyn crate::replay::ObservedCallSink>>,
}

impl SubstituteToken {
    /// Build a token from a resolved [`ObservedCall`](crate::replay::ObservedCall)
    /// whose outcome fields are not yet stamped.
    pub fn new(observed: crate::replay::ObservedCall) -> Self {
        Self {
            observed: Some(observed),
            on_cancel: None,
        }
    }

    /// Write the observation to `sink`, marked cancelled, if this token is
    /// dropped without being consumed.
    pub fn written_on_cancel_to(
        mut self,
        sink: std::sync::Arc<dyn crate::replay::ObservedCallSink>,
    ) -> Self {
        self.on_cancel = Some(sink);
        self
    }

    /// Consume the token, stamping what the seam ACTUALLY did, and return the
    /// completed observation ready to emit.
    pub fn into_observed(mut self, outcome: SubstituteOutcome) -> crate::replay::ObservedCall {
        let mut observed = self
            .observed
            .take()
            .expect("a token holds its observation until it is consumed");
        observed.stamp_outcome(outcome);
        observed
    }
}

impl Drop for SubstituteToken {
    fn drop(&mut self) {
        write_cancelled(self.observed.take(), self.on_cancel.take());
    }
}

/// A lookup's observation written by the token it was left in, marked
/// cancelled, when the future carrying it was dropped before it finished.
fn write_cancelled(
    observed: Option<crate::replay::ObservedCall>,
    sink: Option<std::sync::Arc<dyn crate::replay::ObservedCallSink>>,
) {
    if let (Some(mut observed), Some(sink)) = (observed, sink) {
        observed.cancelled = true;
        sink.observed(observed);
    }
}

/// Result of [`DejaHook::substitute_peek`]: the recorded value if the lookup
/// hit, plus the observation still waiting on the seam's decision.
pub struct SubstitutePeek {
    /// The recorded baseline, `None` on a miss.
    pub recorded: Option<serde_json::Value>,
    /// The pending observation, or `None` when the hook does not implement the
    /// two-phase lifecycle and has already emitted eagerly.
    pub token: Option<SubstituteToken>,
}

impl ExecuteShadowToken {
    /// Build a token from a pre-resolved [`ObservedCall`]. The call should carry
    /// `provenance = Provenance::Shadow`, the resolved `recorded_result`
    /// (or `None` + `seed_gap = true` when no baseline was found), and a `None`
    /// `observed_result` (filled at observe time).
    pub fn new(observed: crate::replay::ObservedCall) -> Self {
        Self {
            observed: Some(observed),
            on_cancel: None,
        }
    }

    /// Write the observation to `sink`, marked cancelled, if this token is
    /// dropped without being consumed: the real call it waits on may never
    /// return, when the future running it is dropped.
    pub fn written_on_cancel_to(
        mut self,
        sink: std::sync::Arc<dyn crate::replay::ObservedCallSink>,
    ) -> Self {
        self.on_cancel = Some(sink);
        self
    }

    /// Consume the token, attaching the real boundary's `observed_result`, and
    /// return the completed [`ObservedCall`] ready to be emitted.
    pub fn into_observed(
        mut self,
        observed_result: serde_json::Value,
    ) -> crate::replay::ObservedCall {
        let mut observed = self
            .observed
            .take()
            .expect("a token holds its observation until it is consumed");
        observed.observed_result = Some(observed_result);
        observed
    }

    /// The recorded result the peek resolved for THIS call, if it found one.
    pub fn recorded_result(&self) -> Option<&serde_json::Value> {
        self.observed.as_ref()?.recorded_result.as_ref()
    }

    /// The rank the peek resolved this call at, if it resolved.
    fn resolved_rank(&self) -> Option<u8> {
        self.observed.as_ref()?.resolved_rank
    }

    /// Mark the call as served from its recorded result rather than re-run.
    fn served(mut self) -> Self {
        if let Some(observed) = self.observed.as_mut() {
            observed.provenance = Provenance::ServedRecordedError;
        }
        self
    }
}

impl Drop for ExecuteShadowToken {
    fn drop(&mut self) {
        write_cancelled(self.observed.take(), self.on_cancel.take());
    }
}

// ---------------------------------------------------------------------------
// Call-site identity
// ---------------------------------------------------------------------------

/// Source kind for a `CallsiteIdentity`. Indicates how the identity was
/// derived (explicit annotation, syntactic hash, lexical path, operation
/// occurrence index, or legacy file/line/column).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum CallsiteSource {
    /// User-supplied callsite identity (explicit annotation).
    Explicit,
    /// Hash derived from surrounding syntax tokens.
    SyntacticHash,
    /// Stable module path / item path.
    LexicalPath,
    /// Per-operation occurrence index within a correlation scope.
    OperationOccurrence,
    /// Legacy file:line:column captured by `#[track_caller]`.
    LegacyLocation,
}

/// Structured identity describing a call-site for stable replay matching.
///
/// Carries enough metadata to disambiguate distinct logical call sites even
/// when source file/line numbers shift across recordings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallsiteIdentity {
    /// Wire-format version for this `CallsiteIdentity`.
    pub version: u16,
    /// How this identity was derived.
    pub source: CallsiteSource,
    /// Stable identifier (e.g. hash digest or explicit tag).
    pub id: Option<String>,
    /// Logical scope (module path, function path, etc.).
    pub scope: Option<String>,
    /// Per-source occurrence index within `scope`.
    pub occurrence: u32,
    /// Enclosing function name when known.
    pub caller_function: Option<String>,
    /// Lexical path (e.g. `crate::module::function`) when known.
    pub lexical_path: Option<String>,
    /// Syntactic hash of surrounding tokens when known.
    ///
    /// Deserialized leniently (number OR string): a `u64` hash can exceed 2^53,
    /// and JSON transports that route through JS-based tooling (e.g. Vector in the
    /// Kafka→S3 recording path) serialize such values as STRINGS to preserve
    /// precision. Accepting both keeps the recording round-trippable regardless of
    /// which sink wrote it.
    #[serde(default, deserialize_with = "de_u64_opt_lenient")]
    pub syntax_hash: Option<u64>,
    /// Logical span-path (root→leaf `tracing` span names, joined by `>`) the call
    /// fired within — the SOURCE for the rank-2 `Address::SpanPath`. Stable
    /// across benign V2 edits (line shifts, signature tweaks) that leave the span
    /// structure intact, and DISTINCT for concurrent same-callsite calls in
    /// different spans — which is what stops the positional `occurrence` from
    /// swapping under async interleaving. `None` when no span was entered (the call
    /// then degrades to weaker ranks — never worse than before this field existed).
    #[serde(default)]
    #[serde(rename = "logical_context")]
    pub span_path: Option<String>,
    /// `span_path` with same-name sibling span instances told apart by creation
    /// ordinal (`x#1` for the second `x` under one parent). The source for
    /// [`crate::replay::Locus::SpanInstance`], which is rendered only where this
    /// is present: a tape that predates it was numbered by arrival and keeps
    /// exactly that addressing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_instance: Option<String>,
}

/// Deserialize an `Option<u64>` from either a JSON number or a JSON string,
/// tolerating transports that stringify large (>2^53) integers.
fn de_u64_opt_lenient<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    match Option::<serde_json::Value>::deserialize(deserializer)? {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => Ok(n.as_u64()),
        Some(serde_json::Value::String(s)) => {
            s.parse::<u64>().map(Some).map_err(serde::de::Error::custom)
        }
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected u64 number or string, got {other}"
        ))),
    }
}

/// Lookup query carrying replay context (boundary, args, optional callsite
/// identity, optional caller location).
///
/// Hooks that opt into context-aware replay implement
/// [`DejaHook::try_replay_with_context`].
pub struct ReplayLookup<'a> {
    /// Boundary tag (e.g. `"storage"`, `"redis"`, `"http_client"`).
    pub boundary: &'a str,
    /// Trait name at the boundary.
    pub trait_name: &'a str,
    /// Method name being invoked.
    pub method_name: &'a str,
    /// Serialized arguments to match against.
    pub args: &'a serde_json::Value,
    /// Optional structured callsite identity for stable matching.
    pub callsite_identity: Option<&'a CallsiteIdentity>,
    /// Optional caller location for legacy file:line:column matching.
    pub caller_location: Option<&'a std::panic::Location<'a>>,
}

/// How a `Substitute` lookup actually ended — the OBSERVED outcome, decided by
/// the site's reconstruct closure and stamped onto the observation afterwards.
///
/// This replaces the declared `MissPolicy` that shipped in #84. That flag rode
/// the query because the observation was emitted BEFORE the seam reached its
/// miss branch, so the only thing available to stamp was what the boundary had
/// DECLARED it would do. That was tolerable only while a declared `on_miss`
/// always produced a value: declaration and outcome could not disagree.
/// [`Reconstructed::NoValue`] makes them disagree — a site may inspect the query
/// and decline — so the outcome has to be observed. The Substitute lookup is now
/// two-phase (resolve, decide, then emit), mirroring the execute-shadow
/// lifecycle that has always worked this way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubstituteOutcome {
    /// The lookup HIT and the recorded value was rebuilt and returned.
    #[default]
    Substituted,
    /// The lookup MISSED and the site derived a value from the query alone. The
    /// request continued on a value the recording never held; the miss is still
    /// scored, only the continuation changes.
    Synthesized,
    /// The request STOPPED here — either a miss the site declined to answer
    /// ([`Reconstructed::NoValue`]) or a hit whose payload would not rebuild
    /// ([`Reconstructed::Failed`]). The second case used to be invisible: the
    /// observation said `resolved: true` and the seam then panicked, so the
    /// ledger showed a cleanly-served call for a request that died.
    Stopped,
    /// An automatic replace boundary ([`auto`]) ran its body: the recording has no
    /// row for the call, the recorded result does not rebuild, or the call crossed
    /// an effect boundary when it was recorded. The request continued.
    Ran,
}

// ---------------------------------------------------------------------------
// Hook trait
// ---------------------------------------------------------------------------

/// Trait for receiving semantic events from the decorator layer.
///
/// Implementations handle recording (write to file) or replay (match + return).
pub trait DejaHook: Send + Sync {
    /// The PROCESS-level configured mode, independent of per-request state.
    ///
    /// Answers "what is this process configured to do?" — Record, Replay, or
    /// Disabled. It reads no thread-local, task-local, or per-request state, so
    /// it is stable from boot onwards. Ingress predicates and tracing-layer
    /// installation use this.
    ///
    /// The separate per-boundary question "should THIS boundary capture right
    /// now?" — which folds in the sampling decision and sink liveness — is
    /// [`capture_verdict`](Self::capture_verdict), a distinct call with a
    /// distinct return type. Keeping the two as different methods returning
    /// different types is what prevents the conflation that let an ingress
    /// predicate gate itself on a decision it had not pushed yet.
    fn process_mode(&self) -> RuntimeMode {
        RuntimeMode::Disabled
    }

    /// The per-boundary capture verdict: should THIS boundary emit a recorded
    /// event right now? See [`CaptureVerdict`]. This is where the per-correlation
    /// sampling decision and sink liveness are consulted — never in
    /// [`process_mode`](Self::process_mode). Non-recording hooks never capture.
    fn capture_verdict(&self) -> CaptureVerdict {
        CaptureVerdict::NotRecording
    }

    /// Return true when the hook is active (recording or replaying).
    ///
    /// Process-level: true when [`process_mode`](Self::process_mode) is Record
    /// or Replay. This is NOT the per-request capture gate — a recorder is
    /// "active" from boot; whether a given boundary actually captures is
    /// [`capture_verdict`](Self::capture_verdict).
    fn is_active(&self) -> bool {
        !self.process_mode().is_disabled()
    }

    /// Whether this hook REPLAYS recorded results (vs records / no-op).
    fn is_replay(&self) -> bool {
        self.process_mode().is_replay()
    }

    /// Whether this hook should do per-call OBSERVATION prep for a boundary right
    /// now — capture-active (Record AND this correlation sampled in) OR
    /// replay-active. The single per-boundary inertness gate: when false, the
    /// boundary is a pure passthrough (no identity allocs, no args serialization,
    /// no state-key hashing). NOT `is_active`, which is process-level and stays
    /// true for a Record process even on a sampled-out request.
    fn observation_active(&self) -> bool {
        match self.process_mode() {
            RuntimeMode::Replay => true,
            RuntimeMode::Record => self.capture_verdict().should_capture(),
            RuntimeMode::Disabled => false,
        }
    }

    /// [`observation_active`](Self::observation_active) asked about a NAMED
    /// correlation instead of the one this thread is currently serving.
    ///
    /// For callers that know which request a piece of work belongs to before the
    /// correlation becomes ambient. The only such caller today is
    /// [`crate::ExecutionGraphLayer::on_new_span`]: a request's root span is
    /// created one instruction before `DejaCorrelationLayer::on_enter` engages
    /// the correlation it carries, so the ambient answer is `None` for every
    /// recorded request and the root would allocate no state.
    ///
    /// Same three arms as the ambient form, and the Record arm resolves through
    /// [`capture_verdict_for`](Self::capture_verdict_for) so sink-liveness and
    /// the opt-in rule are stated once, not twice.
    fn observation_active_for(&self, correlation_id: &str) -> bool {
        match self.process_mode() {
            RuntimeMode::Replay => true,
            RuntimeMode::Record => self.capture_verdict_for(correlation_id).should_capture(),
            RuntimeMode::Disabled => false,
        }
    }

    /// [`capture_verdict`](Self::capture_verdict) for a NAMED correlation.
    ///
    /// Defaults to the ambient verdict, which is the right answer for every hook
    /// that holds no per-correlation state. [`RecordingHook`] overrides it to ask
    /// the correlation-keyed registry.
    fn capture_verdict_for(&self, _correlation_id: &str) -> CaptureVerdict {
        self.capture_verdict()
    }

    /// Attempt to replay a previously recorded result without calling the
    /// real implementation.
    ///
    /// Returns `Some(result_json)` if a matching recorded event is found.
    /// Returns `None` if no match — the delegation should fall through to
    /// the real implementation.
    ///
    /// Default returns `None`, making this opt-in for replay-enabled hooks.
    fn try_replay(
        &self,
        _boundary: &str,
        _trait_name: &str,
        _method_name: &str,
        _args: &serde_json::Value,
    ) -> Option<serde_json::Value> {
        None
    }

    /// Record a completed semantic event.
    fn record(&self, event: BoundaryEvent);

    /// Allocate the next global sequence number.
    fn next_global_sequence(&self) -> u64;

    /// Allocate the next per-request sequence number for the given correlation ID.
    fn next_request_sequence(&self, correlation_id: Option<&str>) -> u64;

    /// Attempt a context-aware replay lookup.
    ///
    /// Default delegation falls back to [`DejaHook::try_replay`] using the
    /// boundary/trait/method/args carried in `query`. Replay-capable hooks
    /// override this to consult the structured `callsite_identity` and
    /// `caller_location` for stable matching across source-line shifts.
    fn try_replay_with_context(&self, query: ReplayLookup<'_>) -> Option<serde_json::Value> {
        self.try_replay(
            query.boundary,
            query.trait_name,
            query.method_name,
            query.args,
        )
    }

    /// First half of an execute-mode dispatch: resolve the recorded baseline for
    /// this call WITHOUT substituting and WITHOUT emitting a `Recorded`
    /// observation, returning a token the macro carries across the real boundary
    /// call. The token records the resolved `recorded_result` (or a seed gap when
    /// none is found) for the post-hoc value-divergence join.
    ///
    /// Implementations MUST advance the same per-call occurrence / sequence /
    /// stamper state the lookup path advances, so a run that mixes lookup and
    /// execute boundaries keeps identical numbering. The default returns `None`,
    /// meaning the hook does not support shadowing.
    fn execute_shadow_peek(&self, _query: ReplayLookup<'_>) -> Option<ExecuteShadowToken> {
        None
    }

    /// First half of a `Substitute` lookup: resolve the recorded baseline
    /// WITHOUT emitting, returning it alongside the observation the seam will
    /// complete once it knows what it did with the result.
    ///
    /// The default keeps the one-phase behaviour by delegating to
    /// [`DejaHook::try_replay_with_context`], which emits eagerly. Such a hook
    /// returns no token and therefore cannot report the outcome — its
    /// observations carry the default [`SubstituteOutcome::Substituted`]. Hooks
    /// that emit `ObservedCall`s should override BOTH halves.
    fn substitute_peek(&self, query: ReplayLookup<'_>) -> SubstitutePeek {
        SubstitutePeek {
            recorded: self.try_replay_with_context(query),
            token: None,
        }
    }

    /// Second half of a `Substitute` lookup: stamp the observed outcome onto the
    /// pending observation and emit it. Called by the seam after the site's
    /// reconstruct closure has run — including on the paths that then fail-stop,
    /// which is why a stopped request still reports its blocking divergence.
    /// The default is a no-op, matching the default `substitute_peek`.
    fn substitute_observe(&self, _token: SubstituteToken, _outcome: SubstituteOutcome) {}

    /// Second half of an execute-mode dispatch: stamp the REAL boundary's
    /// `observed_result` onto the token's carried observation and emit it
    /// (provenance [`Provenance::Shadow`]). Called by the macro AFTER the
    /// real `self.$inner.$method()` completes. The default is a no-op.
    fn execute_shadow_observe(
        &self,
        _token: ExecuteShadowToken,
        _observed_result: serde_json::Value,
    ) {
    }

    /// Allocate the next per-callsite occurrence index within a correlation
    /// scope.
    ///
    /// Replay/recording hooks use this to disambiguate repeated calls at the
    /// same logical call-site. The default returns `0` for hooks that do not
    /// track occurrences.
    fn next_callsite_occurrence(
        &self,
        _correlation_id: Option<&str>,
        _source: CallsiteSource,
        _scope: Option<&str>,
    ) -> u32 {
        0
    }

    /// Optional stable identifier for the current recording run.
    ///
    /// Recording hooks return `Some(&str)` to attach a stable run id to every
    /// emitted event. Non-recording hooks return `None` (the default).
    fn recording_run_id(&self) -> Option<&str> {
        None
    }

    /// Flush buffered hook output when the implementation owns an async sink.
    ///
    /// Default no-ops for disabled/replay cursor hooks; recording/lookup hooks
    /// override this so late request-boundary finalizers can make their driver
    /// rows durable before harness shutdown.
    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }

    /// Request a flush without blocking (fire-and-forget). Default no-op; the
    /// recording hook overrides it so the per-request finalizer can ask for a
    /// flush without stalling the response on a writer round-trip.
    fn request_flush(&self) {}
}

// ---------------------------------------------------------------------------
// No-op hook — pass-through with zero overhead
// ---------------------------------------------------------------------------

/// A `DejaHook` that does nothing.
///
/// Used when Déjà recording is disabled. The delegation macro's fast-path
/// (`self.hook.is_active()`) avoids even entering the async block that
/// contains this hook, so `DisabledHook` is typically never instantiated at
/// runtime — but it is useful for type-system wiring and tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct DisabledHook;

impl DejaHook for DisabledHook {
    // process_mode() defaults to Disabled and capture_verdict() to NotRecording,
    // so no override is needed — a disabled hook is a no-op by every measure.
    fn record(&self, _event: BoundaryEvent) {}

    fn next_global_sequence(&self) -> u64 {
        0
    }

    fn next_request_sequence(&self, _correlation_id: Option<&str>) -> u64 {
        0
    }

    fn try_replay_with_context(&self, _query: ReplayLookup<'_>) -> Option<serde_json::Value> {
        None
    }

    fn next_callsite_occurrence(
        &self,
        _correlation_id: Option<&str>,
        _source: CallsiteSource,
        _scope: Option<&str>,
    ) -> u32 {
        0
    }

    fn recording_run_id(&self) -> Option<&str> {
        None
    }
}

// ---------------------------------------------------------------------------
// Timestamp helper
// ---------------------------------------------------------------------------

/// Current wall-clock time as nanoseconds since UNIX epoch.
#[inline]
pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos() as u64
}

// ---------------------------------------------------------------------------
// Recording implementation
// ---------------------------------------------------------------------------

/// Records semantic events to a JSONL file with atomic sequencing.
pub struct RecordingHook {
    writer: AsyncRecordWriter<DejaRecord>,
    global_counter: AtomicU64,
    /// Sequence space for tape-carried graph nodes — deliberately separate
    /// from `global_counter` so boundary-event numbering is graph-invariant
    /// (replay lookup addressing mirrors it).
    graph_counter: AtomicU64,
    request_counters: Mutex<HashMap<String, u64>>,
    /// Counter for events with no correlation ID.
    uncorrelated_counter: AtomicU64,
    /// Stable identifier for this recording run, attached to every event.
    recording_run_id: String,
    /// Per-callsite occurrence counters keyed by
    /// `(correlation_id, bucket_id, source, scope)`.
    callsite_occurrence: Mutex<CallsiteOccurrenceMap>,
}

/// Per-callsite occurrence counters keyed by `(correlation_id, bucket_id, source, scope)`.
pub(crate) type CallsiteOccurrenceMap = HashMap<
    (
        Option<String>,
        Option<String>,
        CallsiteSource,
        Option<String>,
    ),
    u32,
>;

impl RecordingHook {
    /// Turn a resolved recording decision into a capture verdict.
    ///
    /// The one place the record-side gate's two rules live: a dead sink degrades
    /// to a no-op rather than failing the application, and recording is opt-in,
    /// so an absent decision skips. `capture_verdict` and `capture_verdict_for`
    /// differ ONLY in which store answered — the thread's own correlation or a
    /// named one — never in what the answer means.
    fn verdict_from(&self, decision: Option<deja_context::RecordDecision>) -> CaptureVerdict {
        if !self.writer.is_active() {
            return CaptureVerdict::SkipSinkDown;
        }
        match decision {
            Some(deja_context::RecordDecision::Record) => CaptureVerdict::Capture,
            Some(deja_context::RecordDecision::Skip) => CaptureVerdict::SkipSampledOut,
            None => CaptureVerdict::SkipNoDecision,
        }
    }

    /// Resolve `recording_run_id` from the environment, falling back to a
    /// time-based id when neither `DEJA_RECORDING_RUN_ID` nor
    /// `DEJA_RUN_ID_ENV_VAR` is set.
    fn resolve_recording_run_id() -> String {
        std::env::var("DEJA_RECORDING_RUN_ID")
            .ok()
            .filter(|value| !value.is_empty())
            .or_else(|| {
                std::env::var(DEJA_RUN_ID_ENV_VAR)
                    .ok()
                    .filter(|value| !value.is_empty())
            })
            .unwrap_or_else(|| format!("run-{}", now_ns()))
    }

    /// Create a new recording hook writing to the given directory.
    ///
    /// Creates `semantic-events.jsonl` in the specified directory with default
    /// writer settings. This is the JSONL-only convenience constructor;
    /// applications with their own transport use [`RecordingHook::with_sink`].
    pub fn new(artifact_dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(artifact_dir)?;
        let path = artifact_dir.join("semantic-events.jsonl");
        let sink = JsonlSink::new(&path)?;
        Ok(Self::with_sink(
            sink,
            Self::resolve_recording_run_id(),
            WriterConfig::default(),
        ))
    }

    /// Create a recording hook backed by a caller-supplied sink and writer
    /// config.
    ///
    /// This is the dependency-inversion entry point: the application owns both
    /// transport choice (JSONL alone, Kafka, S3, a fan-out via
    /// [`crate::writer::CompositeSink`], etc.) and the async writer settings
    /// (`queue_capacity`, `batch_size`, flush interval, flush timeout, and
    /// sink policy). The sink receives [`DejaRecord`]s: boundary events and —
    /// when the execution-graph layer is installed — graph nodes, one
    /// totally-ordered stream.
    ///
    /// `recording_run_id` is the stable identifier attached to every record
    /// emitted through this hook. Callers that want the standard env-var
    /// resolution can pass `RecordingHook::resolve_recording_run_id_default()`.
    pub fn with_sink<S>(sink: S, recording_run_id: String, writer_config: WriterConfig) -> Self
    where
        S: RecordSink<DejaRecord>,
    {
        Self {
            // The seq extractor lets the writer account drops and stamp the
            // sink markers (checkpoint/eof/dropped) with real global sequences.
            writer: AsyncRecordWriter::with_seq_of(
                sink,
                writer_config,
                Some(std::sync::Arc::new(DejaRecord::global_sequence)),
            ),
            global_counter: AtomicU64::new(0),
            graph_counter: AtomicU64::new(0),
            request_counters: Mutex::new(HashMap::new()),
            uncorrelated_counter: AtomicU64::new(0),
            recording_run_id,
            callsite_occurrence: Mutex::new(HashMap::new()),
        }
    }

    /// Convenience wrapper around [`Self::resolve_recording_run_id`] for
    /// callers of [`Self::with_sink`] that want the default env-var
    /// resolution without duplicating logic.
    pub fn resolve_recording_run_id_default() -> String {
        Self::resolve_recording_run_id()
    }

    /// Stable identifier for this recording run, attached to every emitted
    /// event.
    pub fn recording_run_id(&self) -> &str {
        &self.recording_run_id
    }

    /// Flush all queued records through the configured sink.
    ///
    /// Recording errors are intentionally not surfaced to request handlers, but
    /// tests and harnesses can call this to force JSONL visibility before
    /// reading artifact files.
    pub fn flush(&self) -> std::io::Result<()> {
        self.writer.flush()
    }

    /// Request a flush without blocking (fire-and-forget), for the per-request
    /// finalize hot path. See [`crate::writer::AsyncRecordWriter::request_flush`].
    pub fn request_flush(&self) {
        self.writer.request_flush()
    }

    /// Snapshot health counters for the async writer.
    pub fn writer_stats(&self) -> WriterStatsSnapshot {
        self.writer.stats()
    }
}

impl crate::graph::GraphNodeSink for RecordingHook {
    /// Graph nodes ride the recording tape next to boundary events. They get
    /// a DEDICATED sequence space: boundary-event `global_sequence` numbering
    /// must stay identical whether or not graph capture is on, because replay
    /// lookup addressing mirrors the recorder's sequence allocation.
    fn graph_node(&self, mut node: deja_core::ExecutionGraphNode) {
        node.global_sequence = self.graph_counter.fetch_add(1, Ordering::SeqCst);
        node.recording_run_id = Some(self.recording_run_id.clone());
        let _ = self.writer.record(DejaRecord::GraphNode(Box::new(node)));
    }
}

impl DejaHook for RecordingHook {
    /// A `RecordingHook` is only ever constructed by a process configured to
    /// record, so the process-level answer is unconditionally `Record`. The
    /// sink-liveness and per-correlation sampling gates live in
    /// [`capture_verdict`](DejaHook::capture_verdict), NOT here — an ingress
    /// predicate built on those would be self-blocking.
    fn process_mode(&self) -> RuntimeMode {
        RuntimeMode::Record
    }

    fn capture_verdict(&self) -> CaptureVerdict {
        // The record-side gate, split out of the old conflated `mode()`.
        // Recording is OPT-IN: only an explicit `Record` decision pushed for this
        // correlation at ingress captures. `None` — no decision yet (e.g. the
        // sampler's own Superposition read, which runs before the decision is
        // set, so it self-excludes) or an orphan boundary with no live
        // correlation — and an explicit `Skip` both no-op before any sequence
        // number is allocated. A dead sink degrades to a no-op rather than
        // failing the application. Every boundary — db, instrument
        // id/time/crypto/http, redis, and the `RuntimeHook::Recording` delegation
        // — funnels through here.
        self.verdict_from(deja_context::recording_decision_for_current())
    }

    /// The same gate for a correlation named by the caller rather than by the
    /// thread. The decision comes from the correlation-keyed registry, which is
    /// the only store that can answer for a request this thread is not yet
    /// serving — the ingress writes it before the root span exists. Resolving
    /// through the same [`RecordingHook::verdict_from`] keeps sink-liveness and
    /// the opt-in rule single-sourced with [`Self::capture_verdict`].
    fn capture_verdict_for(&self, correlation_id: &str) -> CaptureVerdict {
        self.verdict_from(deja_context::recording_decision(correlation_id))
    }

    fn record(&self, event: BoundaryEvent) {
        let _ = self
            .writer
            .record(DejaRecord::BoundaryEvent(Box::new(event)));
    }

    fn next_global_sequence(&self) -> u64 {
        self.global_counter.fetch_add(1, Ordering::SeqCst)
    }

    fn next_request_sequence(&self, correlation_id: Option<&str>) -> u64 {
        match correlation_id {
            Some(id) => {
                if let Ok(mut map) = self.request_counters.lock() {
                    let counter = map.entry(id.to_string()).or_insert(0);
                    let seq = *counter;
                    *counter += 1;
                    seq
                } else {
                    0
                }
            }
            None => self.uncorrelated_counter.fetch_add(1, Ordering::SeqCst),
        }
    }

    fn next_callsite_occurrence(
        &self,
        correlation_id: Option<&str>,
        source: CallsiteSource,
        scope: Option<&str>,
    ) -> u32 {
        // INERTNESS (A2): a sampled-out recorder (Skip / no decision / dead sink)
        // writes no event, so its occurrence numbering is never consulted — skip
        // the per-call Mutex entirely. Occurrence stays consistent for sampled-IN
        // runs (only they increment); replay hooks are a separate impl that always
        // allocates, so record/replay identity matching is unaffected.
        if !self.capture_verdict().should_capture() {
            return 0;
        }
        let key = (
            correlation_id.map(String::from),
            Some(current_task_lineage().bucket_id),
            source,
            scope.map(String::from),
        );
        // SHADOW GUARANTEE: recover a poisoned lock instead of panicking — a
        // recording-side panic must never propagate into the real request.
        let mut guard = self
            .callsite_occurrence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = guard.entry(key).or_insert(0);
        let value = *entry;
        *entry += 1;
        value
    }

    fn flush(&self) -> std::io::Result<()> {
        RecordingHook::flush(self)
    }

    fn request_flush(&self) {
        RecordingHook::request_flush(self)
    }

    fn recording_run_id(&self) -> Option<&str> {
        Some(&self.recording_run_id)
    }
}

// ---------------------------------------------------------------------------
// Runtime hook enum (record / replay / no-op)
// ---------------------------------------------------------------------------

/// Polymorphic runtime hook that selects between recording, replay, and
/// no-op behavior based on environment configuration.
// One value per process, built at boot — variant size imbalance is irrelevant
// and boxing would churn every constructor.
#[allow(clippy::large_enum_variant)]
pub enum RuntimeHook {
    /// Writes every event to a JSONL artifact.
    ///
    /// Held behind an `Arc` so the SAME recorder is shared between boundaries that
    /// resolve through the runtime hook (e.g. id generation) and those that resolve
    /// through [`global_hook_from_env`] (e.g. db, http, redis) — both read this one
    /// installed cell. A single `RecordingHook` means one `global_sequence` counter
    /// and one sink set across every boundary, so an application-supplied secondary
    /// sink (e.g. Kafka) sees every boundary and the JSONL never tears.
    Recording(Arc<RecordingHook>),
    /// Replays a previously recorded artifact using the in-process cascade.
    Replay(ReplayHook),
    /// Replays from a pre-rendered `LookupTable`. The hot path is O(1) lookup;
    /// divergence detection runs post-hoc by the orchestrator over the emitted
    /// `ObservedCall` stream.
    LookupReplay(crate::replay::LookupTableHook),
    /// No-op pass-through.
    Disabled(DisabledHook),
}

impl RuntimeHook {
    /// Flush any buffered writes. No-op for non-recording variants.
    pub fn flush(&self) -> std::io::Result<()> {
        match self {
            RuntimeHook::Recording(h) => h.flush(),
            RuntimeHook::LookupReplay(h) => h.flush(),
            RuntimeHook::Replay(_) | RuntimeHook::Disabled(_) => Ok(()),
        }
    }

    /// Request a flush without blocking (fire-and-forget). Only the recording
    /// variant has a lazy async writer to flush.
    pub fn request_flush(&self) {
        if let RuntimeHook::Recording(h) = self {
            h.request_flush();
        }
    }

    /// Snapshot writer stats when the underlying hook is a recorder.
    pub fn writer_stats(&self) -> Option<WriterStatsSnapshot> {
        match self {
            RuntimeHook::Recording(h) => Some(h.writer_stats()),
            _ => None,
        }
    }

    /// Returns a stable identifier for the hook variant for logging.
    pub fn variant_name(&self) -> &'static str {
        match self {
            RuntimeHook::Recording(_) => "recording",
            RuntimeHook::Replay(_) => "replay",
            RuntimeHook::LookupReplay(_) => "lookup_replay",
            RuntimeHook::Disabled(_) => "disabled",
        }
    }

    /// The process-level configured mode — see [`DejaHook::process_mode`].
    /// Unlike [`mode`](Self::mode) this never consults per-request state, so it
    /// is safe as an ingress predicate.
    pub fn process_mode(&self) -> RuntimeMode {
        match self {
            RuntimeHook::Recording(h) => DejaHook::process_mode(h.as_ref()),
            RuntimeHook::Replay(h) => DejaHook::process_mode(h),
            RuntimeHook::LookupReplay(h) => DejaHook::process_mode(h),
            RuntimeHook::Disabled(h) => DejaHook::process_mode(h),
        }
    }

    /// The per-boundary capture verdict for this hook — see
    /// [`DejaHook::capture_verdict`].
    pub fn capture_verdict(&self) -> CaptureVerdict {
        match self {
            RuntimeHook::Recording(h) => DejaHook::capture_verdict(h.as_ref()),
            RuntimeHook::Replay(h) => DejaHook::capture_verdict(h),
            RuntimeHook::LookupReplay(h) => DejaHook::capture_verdict(h),
            RuntimeHook::Disabled(h) => DejaHook::capture_verdict(h),
        }
    }

    /// The capture verdict for a NAMED correlation — see
    /// [`DejaHook::capture_verdict_for`].
    ///
    /// This arm-by-arm delegation is not optional. `DejaHook::capture_verdict_for`
    /// carries a default body, and this enum is a hand-written wrapper, so
    /// omitting it compiles cleanly and silently answers with the wrapper's own
    /// AMBIENT verdict — the exact question the named form exists to avoid asking.
    pub fn capture_verdict_for(&self, correlation_id: &str) -> CaptureVerdict {
        match self {
            RuntimeHook::Recording(h) => DejaHook::capture_verdict_for(h.as_ref(), correlation_id),
            RuntimeHook::Replay(h) => DejaHook::capture_verdict_for(h, correlation_id),
            RuntimeHook::LookupReplay(h) => DejaHook::capture_verdict_for(h, correlation_id),
            RuntimeHook::Disabled(h) => DejaHook::capture_verdict_for(h, correlation_id),
        }
    }

    /// Whether this hook is replaying recorded results (either the standalone
    /// `Replay` hook or the harness-driven `LookupReplay` hook).
    pub fn is_replay(&self) -> bool {
        self.process_mode().is_replay()
    }
}

impl DejaHook for RuntimeHook {
    fn process_mode(&self) -> RuntimeMode {
        RuntimeHook::process_mode(self)
    }

    fn capture_verdict(&self) -> CaptureVerdict {
        RuntimeHook::capture_verdict(self)
    }

    fn capture_verdict_for(&self, correlation_id: &str) -> CaptureVerdict {
        RuntimeHook::capture_verdict_for(self, correlation_id)
    }

    fn try_replay(
        &self,
        boundary: &str,
        trait_name: &str,
        method_name: &str,
        args: &serde_json::Value,
    ) -> Option<serde_json::Value> {
        match self {
            RuntimeHook::Recording(h) => h.try_replay(boundary, trait_name, method_name, args),
            RuntimeHook::Replay(h) => h.try_replay(boundary, trait_name, method_name, args),
            RuntimeHook::LookupReplay(h) => h.try_replay(boundary, trait_name, method_name, args),
            RuntimeHook::Disabled(h) => h.try_replay(boundary, trait_name, method_name, args),
        }
    }

    fn try_replay_with_context(&self, query: ReplayLookup<'_>) -> Option<serde_json::Value> {
        match self {
            RuntimeHook::Recording(h) => h.try_replay_with_context(query),
            RuntimeHook::Replay(h) => h.try_replay_with_context(query),
            RuntimeHook::LookupReplay(h) => h.try_replay_with_context(query),
            RuntimeHook::Disabled(h) => h.try_replay_with_context(query),
        }
    }

    fn substitute_peek(&self, query: ReplayLookup<'_>) -> SubstitutePeek {
        match self {
            RuntimeHook::Recording(h) => h.substitute_peek(query),
            RuntimeHook::Replay(h) => h.substitute_peek(query),
            RuntimeHook::LookupReplay(h) => h.substitute_peek(query),
            RuntimeHook::Disabled(h) => h.substitute_peek(query),
        }
    }

    fn substitute_observe(&self, token: SubstituteToken, outcome: SubstituteOutcome) {
        match self {
            RuntimeHook::Recording(h) => h.substitute_observe(token, outcome),
            RuntimeHook::Replay(h) => h.substitute_observe(token, outcome),
            RuntimeHook::LookupReplay(h) => h.substitute_observe(token, outcome),
            RuntimeHook::Disabled(h) => h.substitute_observe(token, outcome),
        }
    }

    fn execute_shadow_peek(&self, query: ReplayLookup<'_>) -> Option<ExecuteShadowToken> {
        match self {
            RuntimeHook::Recording(h) => h.execute_shadow_peek(query),
            RuntimeHook::Replay(h) => h.execute_shadow_peek(query),
            RuntimeHook::LookupReplay(h) => h.execute_shadow_peek(query),
            RuntimeHook::Disabled(h) => h.execute_shadow_peek(query),
        }
    }

    fn execute_shadow_observe(
        &self,
        token: ExecuteShadowToken,
        observed_result: serde_json::Value,
    ) {
        match self {
            RuntimeHook::Recording(h) => h.execute_shadow_observe(token, observed_result),
            RuntimeHook::Replay(h) => h.execute_shadow_observe(token, observed_result),
            RuntimeHook::LookupReplay(h) => h.execute_shadow_observe(token, observed_result),
            RuntimeHook::Disabled(h) => h.execute_shadow_observe(token, observed_result),
        }
    }

    fn record(&self, event: BoundaryEvent) {
        match self {
            RuntimeHook::Recording(h) => h.record(event),
            RuntimeHook::Replay(h) => h.record(event),
            RuntimeHook::LookupReplay(h) => h.record(event),
            RuntimeHook::Disabled(h) => h.record(event),
        }
    }

    fn next_global_sequence(&self) -> u64 {
        match self {
            RuntimeHook::Recording(h) => h.next_global_sequence(),
            RuntimeHook::Replay(h) => h.next_global_sequence(),
            RuntimeHook::LookupReplay(h) => h.next_global_sequence(),
            RuntimeHook::Disabled(h) => h.next_global_sequence(),
        }
    }

    fn next_request_sequence(&self, correlation_id: Option<&str>) -> u64 {
        match self {
            RuntimeHook::Recording(h) => h.next_request_sequence(correlation_id),
            RuntimeHook::Replay(h) => h.next_request_sequence(correlation_id),
            RuntimeHook::LookupReplay(h) => h.next_request_sequence(correlation_id),
            RuntimeHook::Disabled(h) => h.next_request_sequence(correlation_id),
        }
    }

    fn next_callsite_occurrence(
        &self,
        correlation_id: Option<&str>,
        source: CallsiteSource,
        scope: Option<&str>,
    ) -> u32 {
        match self {
            RuntimeHook::Recording(h) => h.next_callsite_occurrence(correlation_id, source, scope),
            RuntimeHook::Replay(h) => h.next_callsite_occurrence(correlation_id, source, scope),
            RuntimeHook::LookupReplay(h) => {
                h.next_callsite_occurrence(correlation_id, source, scope)
            }
            RuntimeHook::Disabled(h) => h.next_callsite_occurrence(correlation_id, source, scope),
        }
    }

    fn flush(&self) -> std::io::Result<()> {
        RuntimeHook::flush(self)
    }

    fn request_flush(&self) {
        RuntimeHook::request_flush(self)
    }

    fn recording_run_id(&self) -> Option<&str> {
        match self {
            RuntimeHook::Recording(h) => Some(h.recording_run_id()),
            RuntimeHook::Replay(h) => DejaHook::recording_run_id(h),
            RuntimeHook::LookupReplay(h) => DejaHook::recording_run_id(h),
            RuntimeHook::Disabled(h) => DejaHook::recording_run_id(h),
        }
    }
}

static GLOBAL_RUNTIME_HOOK: OnceLock<Option<Arc<RuntimeHook>>> = OnceLock::new();

/// Process-wide [`RuntimeHook`], PEEKED (never env-initialized).
///
/// The hook is installed exactly once at boot via [`set_global_runtime_hook`]
/// (the application constructs it — record/replay/disabled — with its own sink).
/// This getter only reads the installed cell; there is no env-derived fallback.
/// Identical to [`installed_runtime_hook`], kept as the name dispatch resolvers
/// and the ingress boundary call through.
pub fn global_runtime_hook_from_env() -> Option<Arc<RuntimeHook>> {
    installed_runtime_hook()
}

/// Install an explicitly-constructed [`RuntimeHook`] as the process-wide hook.
///
/// This is the injection point applications use when they want to construct
/// the hook with a custom sink (typically a [`crate::writer::CompositeSink`]
/// fanning a JSONL primary out to one or more secondaries supplied by the
/// application — e.g. Hyperswitch's Kafka producer). Must be called BEFORE
/// any code path invokes [`global_runtime_hook_from_env`]; returns
/// `Err` if the hook has already been initialized.
pub fn set_global_runtime_hook(hook: Option<RuntimeHook>) -> Result<(), &'static str> {
    GLOBAL_RUNTIME_HOOK
        .set(hook.map(Arc::new))
        .map_err(|_| "global runtime hook already initialized")
}

/// Flush the global [`RuntimeHook`] when one is configured.
pub fn flush_global_runtime_hook() -> std::io::Result<()> {
    if let Some(hook) = global_runtime_hook_from_env() {
        hook.flush()
    } else {
        Ok(())
    }
}

/// Peek the explicitly installed runtime hook WITHOUT initializing anything:
/// `None` both before install and when the installed hook is disabled-by-config.
/// This is the seam logger/layer setup uses to wire the execution-graph layer
/// to the mode's record stream after boot has installed the hook.
pub fn installed_runtime_hook() -> Option<Arc<RuntimeHook>> {
    GLOBAL_RUNTIME_HOOK.get().and_then(Clone::clone)
}

// Graph capture is NOT a separate dial: the execution-graph layer is coupled to
// the runtime mode (installed Record/Replay hook), exactly like the correlation
// layer. It rides whichever record/replay stream is active or it does not exist
// — there is no independent on/off knob to leave silently off.

// ---------------------------------------------------------------------------
// Builder for BoundaryEvent (used by generated delegation code)
// ---------------------------------------------------------------------------

/// The event's declaration: the site's static one, with a per-event reply canon
/// (see [`RecordedOutput::reply_canon`]) appended as a clause. `None` when both
/// are absent, exactly as before the per-event slot existed, so an undeclared
/// site's events are byte-identical to what they were.
///
/// Composition is textual and ordered — `static;derived` — because that is the
/// clause grammar the comparator already parses (`project:!a;bag:$.b[]`), and
/// because a reader of the tape should see the static declaration first, where
/// it always was.
fn declaration_with_reply_canon(
    declaration: Option<BoundaryDeclaration>,
    derived: Option<CanonRef>,
) -> Option<BoundaryDeclaration> {
    let declaration = declaration.filter(|declaration| !declaration.is_empty());
    let Some(derived) = derived else {
        return declaration;
    };
    let mut declaration = declaration.unwrap_or_default();
    declaration.reply_canon = Some(match declaration.reply_canon.take() {
        Some(existing) if !existing.id.trim().is_empty() => CanonRef {
            id: format!("{};{}", existing.id.trim(), derived.id.trim()),
            version: existing.version.or(derived.version),
        },
        _ => derived,
    });
    Some(declaration)
}

/// Captured output of a boundary call.
///
/// Existing extractors that return `(serde_json::Value, bool)` convert into this
/// type unchanged. Boundaries that can explicitly observe state may additionally
/// attach dynamic read/write keys and typed pre/post images; the recorder never
/// infers these from method names, arguments, or result shapes.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedOutput {
    /// The serialized result stored in `BoundaryEvent::result` and sent to replay
    /// shadow observation.
    pub result: serde_json::Value,
    /// Whether `result` represents an error arm.
    pub is_error: bool,
    /// Additional explicit read keys derived by the extractor from the concrete
    /// output.
    pub read_set: Vec<String>,
    /// Additional explicit write keys derived by the extractor from the concrete
    /// output.
    pub write_set: Vec<String>,
    /// Explicit post-image of affected state after the boundary completed.
    pub result_image: Option<serde_json::Value>,
    /// Explicit pre-image of affected state before the boundary completed.
    pub pre_image: Option<serde_json::Value>,
    /// A reply canon the PRODUCER derived for this one event, from evidence it
    /// alone holds at capture time — the statement it ran, the command it sent.
    /// Composed onto the site's static declaration at finish (a clause appended
    /// with `;`), so the comparator reads one declaration and cannot tell which
    /// half was static. This is how a boundary whose CONTRACT says "unordered"
    /// while its Rust type says `Vec` gets its order marked as meaningless
    /// without anyone declaring a path by hand — and marked, never sorted: the
    /// service may legally observe `Vec` order on replay, so the rows are
    /// recorded as they arrived.
    #[allow(clippy::struct_field_names)]
    pub reply_canon: Option<CanonRef>,
}

impl RecordedOutput {
    /// Build a captured output from the recorded result and error flag.
    pub fn new(result: serde_json::Value, is_error: bool) -> Self {
        Self {
            result,
            is_error,
            read_set: Vec::new(),
            write_set: Vec::new(),
            result_image: None,
            pre_image: None,
            reply_canon: None,
        }
    }

    /// Attach a reply canon derived for this event.
    pub fn with_reply_canon(mut self, canon: CanonRef) -> Self {
        self.reply_canon = Some(canon);
        self
    }

    /// Attach additional explicit read keys.
    pub fn with_read_set(mut self, keys: Vec<String>) -> Self {
        self.read_set = keys;
        self
    }

    /// Attach additional explicit write keys.
    pub fn with_write_set(mut self, keys: Vec<String>) -> Self {
        self.write_set = keys;
        self
    }

    /// Append one explicit read key, preserving first occurrence order.
    pub fn with_read_key(mut self, key: impl Into<String>) -> Self {
        push_state_key_once(&mut self.read_set, key.into());
        self
    }

    /// Append one explicit write key, preserving first occurrence order.
    pub fn with_write_key(mut self, key: impl Into<String>) -> Self {
        push_state_key_once(&mut self.write_set, key.into());
        self
    }

    /// Attach an explicit post-image.
    pub fn with_result_image(mut self, image: serde_json::Value) -> Self {
        self.result_image = Some(image);
        self
    }

    /// Attach an explicit pre-image.
    pub fn with_pre_image(mut self, image: serde_json::Value) -> Self {
        self.pre_image = Some(image);
        self
    }
}

impl From<(serde_json::Value, bool)> for RecordedOutput {
    fn from((result, is_error): (serde_json::Value, bool)) -> Self {
        Self::new(result, is_error)
    }
}

impl From<RecordedOutput> for (serde_json::Value, bool) {
    fn from(output: RecordedOutput) -> Self {
        (output.result, output.is_error)
    }
}

fn push_state_key_once(keys: &mut Vec<String>, key: String) {
    if !keys.iter().any(|existing| existing == &key) {
        keys.push(key);
    }
}

/// Builder used by generated delegation macros to construct events.
///
/// Captures the "before" state (call site, args, timestamp), then finalizes
/// with the result after the inner call completes.
pub struct EventBuilder {
    pub global_sequence: u64,
    pub request_sequence: u64,
    pub correlation_id: Option<String>,
    pub start_ns: u64,
    pub boundary: &'static str,
    pub trait_name: &'static str,
    pub method_name: &'static str,
    pub call_file: &'static str,
    pub call_line: u32,
    pub call_column: u32,
    pub graph_node_id: Option<u64>,
    pub tracing_span_id: Option<u64>,
    pub receiver: Option<serde_json::Value>,
    pub args: serde_json::Value,
    explicit_args: Option<serde_json::Value>,
    explicit_read_set: Option<Vec<String>>,
    explicit_write_set: Option<Vec<String>>,
    explicit_output: Option<serde_json::Value>,
    explicit_result_image: Option<serde_json::Value>,
    explicit_pre_image: Option<serde_json::Value>,
    /// See [`RecordedOutput::reply_canon`].
    explicit_reply_canon: Option<CanonRef>,
    /// Optional structured call-site identity attached to the emitted event.
    pub callsite_identity: Option<CallsiteIdentity>,
    /// DECLARED boundary semantics (declarative boundary model). Defaults to
    /// undeclared (all `None`), so a builder constructed without declarations
    /// stamps the same event it did before this slice. Populated from the
    /// [`BoundarySpec`] in `start_boundary_event_lazy` and written into the
    /// emitted [`BoundaryEvent`] by [`Self::finish`].
    pub semantics: BoundarySemantics,
    /// Structural role stamped onto the emitted event (see [`BoundaryEvent::role`]).
    /// `None` by default; ingress recorders opt in via [`Self::with_role`].
    role: Option<&'static str>,
    /// See [`BoundaryEvent::fidelity`].
    fidelity: Fidelity,
}

/// Stable content digest over `(args, result)`, reusing the same canonical
/// hashing as args-pairing so the value is byte-identical across binaries and is
/// never a second hash function. The cheapest dataflow hint — a write whose
/// digest matches an upstream read's is a probable read→write edge.
fn value_digest_of(args: &serde_json::Value, result: &serde_json::Value) -> u64 {
    let a = crate::replay::canonical_args_hash(args);
    let r = crate::replay::canonical_args_hash(result);
    fnv1a_u64(a, r)
}

impl EventBuilder {
    /// Start building an event. Call this before the inner method.
    ///
    /// `caller` must be `'static` — always satisfied by `Location::caller()`
    /// inside a `#[track_caller]` function.
    pub fn start(
        hook: &dyn DejaHook,
        boundary: &'static str,
        trait_name: &'static str,
        method_name: &'static str,
        caller: &'static Location<'static>,
        args: serde_json::Value,
    ) -> Self {
        Self::start_with_receiver(hook, boundary, trait_name, method_name, caller, None, args)
    }

    /// Start building an event with an explicit correlation ID.
    ///
    /// The explicit value is used when present; otherwise the ambient
    /// `deja_context` correlation ID is used.
    pub fn start_with_correlation_id(
        hook: &dyn DejaHook,
        boundary: &'static str,
        trait_name: &'static str,
        method_name: &'static str,
        caller: &'static Location<'static>,
        correlation_id: Option<String>,
        args: serde_json::Value,
    ) -> Self {
        Self::start_with_receiver_and_correlation_id(
            hook,
            boundary,
            trait_name,
            method_name,
            caller,
            None,
            correlation_id,
            args,
        )
    }

    /// Start building an event with receiver/decorator context.
    pub fn start_with_receiver(
        hook: &dyn DejaHook,
        boundary: &'static str,
        trait_name: &'static str,
        method_name: &'static str,
        caller: &'static Location<'static>,
        receiver: Option<serde_json::Value>,
        args: serde_json::Value,
    ) -> Self {
        Self::start_with_receiver_and_correlation_id(
            hook,
            boundary,
            trait_name,
            method_name,
            caller,
            receiver,
            None,
            args,
        )
    }

    /// Start building an event with receiver context and optional explicit correlation.
    #[allow(clippy::too_many_arguments)] // mirrors the macro-generated call shape
    pub fn start_with_receiver_and_correlation_id(
        hook: &dyn DejaHook,
        boundary: &'static str,
        trait_name: &'static str,
        method_name: &'static str,
        caller: &'static Location<'static>,
        receiver: Option<serde_json::Value>,
        explicit_correlation_id: Option<String>,
        args: serde_json::Value,
    ) -> Self {
        let correlation_id = explicit_correlation_id.or_else(deja_context::current_correlation_id);
        let (tracing_span_id, graph_node_id) = current_execution_graph_context();
        let global_sequence = hook.next_global_sequence();
        let request_sequence = hook.next_request_sequence(correlation_id.as_deref());

        Self {
            global_sequence,
            request_sequence,
            correlation_id,
            start_ns: now_ns(),
            boundary,
            trait_name,
            method_name,
            call_file: caller.file(),
            call_line: caller.line(),
            call_column: caller.column(),
            graph_node_id,
            tracing_span_id,
            receiver,
            args,
            explicit_args: None,
            explicit_read_set: None,
            explicit_write_set: None,
            explicit_output: None,
            explicit_result_image: None,
            explicit_reply_canon: None,
            explicit_pre_image: None,
            callsite_identity: None,
            semantics: BoundarySemantics::undeclared(),
            role: None,
            fidelity: Fidelity::default(),
        }
    }

    /// Attach a structured call-site identity to the event under construction.
    pub fn with_callsite_identity(mut self, identity: CallsiteIdentity) -> Self {
        self.callsite_identity = Some(identity);
        self
    }

    /// Attach DECLARED boundary semantics so they are stamped onto the emitted
    /// event. Additive: the default ([`BoundarySemantics::undeclared`]) leaves
    /// every declared field `None`, stamping the same event as before.
    pub fn with_semantics(mut self, semantics: BoundarySemantics) -> Self {
        self.semantics = semantics;
        self
    }

    /// Stamp a structural role onto the emitted event. Ingress recorders pass
    /// [`ROLE_INGRESS`] so their tapes self-describe the correlation root
    /// (see [`BoundaryEvent::role`]); everything else leaves this unset.
    pub fn with_role(mut self, role: &'static str) -> Self {
        self.role = Some(role);
        self
    }

    /// Stamp the measured round-trip fidelity of the result.
    pub fn with_fidelity(mut self, fidelity: Fidelity) -> Self {
        self.fidelity = fidelity;
        self
    }

    /// Replace the emitted call payload before finalization.
    ///
    /// Both `request` and `args` in the emitted event use this value. State-key
    /// capture remains explicit; replacing args never infers read/write keys.
    pub fn record_call_to(mut self, args: serde_json::Value) -> Self {
        self.explicit_args = Some(args);
        self
    }

    /// Mark this boundary crossing as reading one state key.
    ///
    /// This is a convenience for single-key reads. It also makes the write side
    /// explicit empty unless a write set is supplied later.
    pub fn state_read_to(mut self, key: impl Into<String>) -> Self {
        self.explicit_read_set = Some(vec![key.into()]);
        if self.explicit_write_set.is_none() {
            self.explicit_write_set = Some(Vec::new());
        }
        self
    }

    /// Mark this boundary crossing as writing one state key.
    ///
    /// This is a convenience for single-key writes. It also makes the read side
    /// explicit empty unless a read set is supplied later.
    pub fn state_write_to(mut self, key: impl Into<String>) -> Self {
        if self.explicit_read_set.is_none() {
            self.explicit_read_set = Some(Vec::new());
        }
        self.explicit_write_set = Some(vec![key.into()]);
        self
    }

    /// Mark this boundary crossing as both reading and writing one state key.
    pub fn state_touch_to(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.explicit_read_set = Some(vec![key.clone()]);
        self.explicit_write_set = Some(vec![key]);
        self
    }

    /// Replace the emitted read set with an explicit key list.
    /// If no write set was supplied, the write side is made explicitly empty.
    pub fn with_read_set(mut self, keys: Vec<String>) -> Self {
        self.explicit_read_set = Some(keys);
        if self.explicit_write_set.is_none() {
            self.explicit_write_set = Some(Vec::new());
        }
        self
    }

    /// Replace the emitted write set with an explicit key list.
    /// If no read set was supplied, the read side is made explicitly empty.
    pub fn with_write_set(mut self, keys: Vec<String>) -> Self {
        if self.explicit_read_set.is_none() {
            self.explicit_read_set = Some(Vec::new());
        }
        self.explicit_write_set = Some(keys);
        self
    }

    /// Replace the emitted output before finalization.
    ///
    /// Both `response` and `result` in the emitted event use this value, and
    /// `value_digest` is computed from it rather than from the `finish` argument.
    pub fn with_output(mut self, output: serde_json::Value) -> Self {
        self.explicit_output = Some(output);
        self
    }

    /// Attach an explicit post-image to the emitted event.
    pub fn with_result_image(mut self, image: serde_json::Value) -> Self {
        self.explicit_result_image = Some(image);
        self
    }

    /// Attach an explicit pre-image to the emitted event.
    pub fn with_pre_image(mut self, image: serde_json::Value) -> Self {
        self.explicit_pre_image = Some(image);
        self
    }

    /// Finalize with an already-normalized capture payload.
    pub fn finish_recorded(self, hook: &dyn DejaHook, output: RecordedOutput) {
        let mut builder = self;
        for key in output.read_set {
            let read_set = builder.explicit_read_set.get_or_insert_with(Vec::new);
            push_state_key_once(read_set, key);
        }
        for key in output.write_set {
            let write_set = builder.explicit_write_set.get_or_insert_with(Vec::new);
            push_state_key_once(write_set, key);
        }
        if let Some(image) = output.result_image {
            builder.explicit_result_image = Some(image);
        }
        if let Some(image) = output.pre_image {
            builder.explicit_pre_image = Some(image);
        }
        if let Some(canon) = output.reply_canon {
            builder.explicit_reply_canon = Some(canon);
        }
        builder.finish(hook, output.result, output.is_error);
    }

    /// Finalize the event with the result and send it to the hook.
    pub fn finish(self, hook: &dyn DejaHook, result: serde_json::Value, is_error: bool) {
        let EventBuilder {
            global_sequence,
            request_sequence,
            correlation_id,
            start_ns,
            boundary,
            trait_name,
            method_name,
            call_file,
            call_line,
            call_column,
            graph_node_id,
            tracing_span_id,
            receiver,
            args,
            explicit_args,
            explicit_read_set,
            explicit_write_set,
            explicit_output,
            explicit_result_image,
            explicit_pre_image,
            explicit_reply_canon,
            callsite_identity,
            semantics,
            role,
            fidelity,
            ..
        } = self;

        let end_ns = now_ns();
        let duration_us = end_ns.saturating_sub(start_ns) / 1_000;

        let recording_run_id = hook
            .recording_run_id()
            .map(String::from)
            .or_else(current_recording_run_id);

        let args = explicit_args.unwrap_or(args);
        let result = explicit_output.unwrap_or(result);

        let read_set = explicit_read_set.unwrap_or_default();
        let write_set = explicit_write_set.unwrap_or_default();

        let value_digest = Some(value_digest_of(&args, &result));
        // Entropy source: retain the legacy id/time provenance label.
        let entropy_source = match boundary {
            "id" => Some("id".to_string()),
            "time" => Some("time".to_string()),
            _ => None,
        };
        let TaskMetadata {
            task_id,
            parent_task_id,
            task_bucket,
            bucket_id,
            fork_seq,
        } = current_task_metadata(correlation_id.as_deref());

        // `request` and `response` are the same payloads as `args` and `result`
        // under their readable names, so they are built once and shared: a
        // `Payload` clone is a refcount bump, not a second copy of the text.
        let args = Payload::from(args);
        let result = Payload::from(result);

        let event = BoundaryEvent {
            global_sequence,
            request_sequence,
            correlation_id,
            timestamp_ns: start_ns,
            recording_run_id,
            graph_node_id,
            tracing_span_id,
            task_id,
            parent_task_id,
            task_bucket,
            bucket_id,
            fork_seq,
            boundary: boundary.to_string(),
            trait_name: trait_name.to_string(),
            method_name: method_name.to_string(),
            call_file: call_file.to_string(),
            call_line,
            call_column,
            receiver: receiver.map(Payload::from),
            request: args.clone(),
            args,
            response: result.clone(),
            result,
            is_error,
            duration_us,
            event_schema_version: CURRENT_EVENT_SCHEMA_VERSION,
            callsite_identity,
            provenance: Provenance::default(),
            fidelity,
            result_image: (explicit_result_image).map(Payload::from),
            pre_image: (explicit_pre_image).map(Payload::from),
            read_set,
            write_set,
            value_digest,
            entropy_source,
            // The per-site replay knob (#28). Defaults to `Substitute`; populated
            // from the declared `replay_strategy` on opt-in `Execute` sites. `kind`
            // is the non-routing descriptive label.
            replay_strategy: semantics.replay_strategy,
            kind: semantics.kind,
            role: role.map(str::to_owned),
            declaration: declaration_with_reply_canon(semantics.declaration, explicit_reply_canon),
            raw_draw: None,
            end_timestamp_ns: Some(end_ns),
        };

        // Written now, or held for the marked call it happened below.
        crate::auto::record(hook, event);
    }
}

/// Inject captured body bytes into a result JSON object under the
/// `response_body` key.
fn inject_body_json(result: &mut serde_json::Value, bytes: Vec<u8>) {
    let body_json = if bytes.is_empty() {
        serde_json::json!({
            "captured": false,
            "reason": "empty body or stream incomplete",
        })
    } else {
        let bytes_len = bytes.len();
        let text = std::str::from_utf8(&bytes).ok().map(str::to_string);
        let parsed = text
            .as_deref()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(t).ok());
        serde_json::json!({
            "captured": true,
            "bytes_len": bytes_len,
            "utf8": text.is_some(),
            "text": text,
            "json": parsed,
            "raw_bytes": bytes,
        })
    };

    if let serde_json::Value::Object(ref mut map) = result {
        map.insert("response_body".to_string(), body_json);
    }
}

/// A deferred event finalizer for boundaries where the complete result
/// is not known until after an async stream (e.g. HTTP response body)
/// has been fully consumed.
///
/// Typical usage:
/// 1. Start the event with `EventBuilder::start(...)`
/// 2. Create a `LazyEventFinalizer` with the partial result you know
///    at boundary-start time (status code, headers, etc.)
/// 3. Append streamed chunks via `finalizer.capture_chunk(...)`
/// 4. When the stream completes, call `finalizer.finalize()` to emit
///    the event with the full result including the buffered bytes.
pub struct LazyEventFinalizer {
    builder: Option<EventBuilder>,
    hook: Option<Arc<dyn DejaHook>>,
    partial_result: serde_json::Value,
    is_error: bool,
    body: Vec<u8>,
}

impl LazyEventFinalizer {
    /// Create a new lazy finalizer.
    pub fn new(
        builder: EventBuilder,
        hook: Arc<dyn DejaHook>,
        partial_result: serde_json::Value,
        is_error: bool,
    ) -> Self {
        Self {
            builder: Some(builder),
            hook: Some(hook),
            partial_result,
            is_error,
            body: Vec::new(),
        }
    }

    /// Append a response-body chunk to the full-fidelity capture buffer.
    pub fn capture_chunk(&mut self, chunk: &[u8]) {
        self.body.extend_from_slice(chunk);
    }

    /// Return the correlation id this finalizer will stamp, without consuming it.
    pub fn correlation_id(&self) -> Option<&str> {
        self.builder
            .as_ref()
            .and_then(|builder| builder.correlation_id.as_deref())
    }

    /// Consume the finalizer, build the complete result (partial result +
    /// captured body bytes), emit the event, and return the finalized
    /// correlation id for ingress cleanup/bookkeeping.
    pub fn finalize(mut self) -> Option<String> {
        let builder = self.builder.take().expect("already finalized");
        let correlation_id = builder.correlation_id.clone();
        let hook = self.hook.take().expect("already finalized");

        let mut result = self.partial_result.clone();
        inject_body_json(&mut result, std::mem::take(&mut self.body));

        builder.finish(&*hook, result, self.is_error);
        // No per-request flush of any kind: the events are already enqueued
        // (non-blocking) above, and durability is bounded by the writer's own
        // cadence — `flush_after_records` and the periodic timer — plus the
        // shutdown flush. A per-request flush adds control-channel pressure
        // for no durability gain and, behind a saturated sink, stalls the
        // response path.
        // Fork sequences are NOT cleared here. They are discarded when the span
        // that owns the correlation closes, which happens for every request
        // rather than only for the ones that build a finalizer.
        correlation_id
    }
}

impl Drop for LazyEventFinalizer {
    fn drop(&mut self) {
        // SHADOW GUARANTEE: never finalize while the thread is already unwinding.
        // If the real call panicked, this finalizer is dropped mid-unwind; running
        // `finish` (which can itself panic on serialization/locks) during an unwind
        // escalates to `abort()` and kills the whole process. Drop the event instead.
        if std::thread::panicking() {
            return;
        }
        if self.builder.is_some() {
            if let (Some(builder), Some(hook)) = (self.builder.take(), self.hook.take()) {
                let mut result = self.partial_result.clone();
                inject_body_json(&mut result, std::mem::take(&mut self.body));

                // And firewall the normal-path finalize too, so a serialization
                // panic here never escapes into the caller.
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    builder.finish(&*hook, result, self.is_error);
                }));
                // Abort/disconnect path: nudge the writer (advisory, never
                // blocks) so the aborted request's events land promptly. A
                // blocking flush here can wait out the full flush timeout on
                // a saturated sink, stalling teardown.
                hook.request_flush();
            }
        }
    }
}

/// Infer whether a serialized return payload represents an error.
///
/// Serde serializes `Result<T, E>` as `{"Ok": ...}` or `{"Err": ...}`. Using
/// that shape keeps the generated recording path independent of a concrete
/// `Result` return type while preserving error reporting for normal results.
pub fn serialized_result_is_error(result: &serde_json::Value) -> bool {
    matches!(
        result,
        serde_json::Value::Object(map) if map.contains_key("Err")
    )
}

// ---------------------------------------------------------------------------
// Environment-based factory
// ---------------------------------------------------------------------------

/// The installed recording hook, if any.
///
/// Returns the shared [`RecordingHook`] inside the process-wide runtime hook when
/// it was installed as [`RuntimeHook::Recording`] at boot via
/// [`set_global_runtime_hook`] (e.g. Hyperswitch's `deja_boot`, which composes a
/// Kafka secondary onto the JSONL primary). Every caller uses the exact same
/// recorder as callers of [`global_runtime_hook_from_env`] — one `global_sequence`
/// counter and one sink set across every boundary. Non-recording hooks (replay /
/// disabled) and an uninstalled cell return `None`. The cell is only PEEKED
/// (`get`, never `get_or_init`): the hook is installed exactly once at boot.
pub fn global_hook_from_env() -> Option<Arc<RecordingHook>> {
    match GLOBAL_RUNTIME_HOOK.get() {
        Some(Some(hook)) => match hook.as_ref() {
            RuntimeHook::Recording(hook) => Some(Arc::clone(hook)),
            RuntimeHook::Replay(_) | RuntimeHook::LookupReplay(_) | RuntimeHook::Disabled(_) => {
                None
            }
        },
        _ => None,
    }
}

/// Whether a boundary should do per-call OBSERVATION prep — evaluate the args
/// expression, the state-capture key expressions, and allocate the callsite
/// occurrence. True when observation is active: capture-active (Record AND this
/// correlation sampled in) OR replay-active. NOT capture alone — state keys and
/// occurrence are needed in replay too (execute-shadow / seed-gap classification,
/// identity matching). When idle (Disabled) or sampled-out, this is false and the
/// macro skips ALL that prep, so those paths are inert.
///
/// Why eager-when-active rather than a lazy thunk: a lazy args *thunk* and the
/// run *thunk* are handed to `dispatch` simultaneously, so a thunk that borrows
/// a value (e.g. an http boundary whose `args`/`correlation` borrow `&request`)
/// cannot coexist with a run thunk that MOVES that same value (the body sends
/// `request`). Evaluating args to an owned value first ends the borrow before
/// the move. Gating on this keeps the inactive path zero-cost: when nothing is
/// capturing, the macro never runs the args expression at all.
///
/// This is the SINGLE gate for all per-call recording-prep (args, state keys,
/// occurrence): `dispatch` records only when observing, and a sampled-out recorder
/// must not serialize args or hash state keys just to return before
/// `EventBuilder::start`. It is the process_mode-routes / capture_verdict-gates
/// split expressed as one predicate.
pub fn observation_is_active() -> bool {
    // Replay always observes (identity matching / seed-gap need the keys); Record
    // observes only when THIS boundary will actually capture — a sampled-out
    // recorder does no prep at all. See [`DejaHook::observation_active`]. Resolves
    // the SAME installed hook `dispatch` uses, so this predicate can never skip a
    // boundary dispatch would have recorded.
    global_runtime_hook_from_env()
        .map(|hook| hook.observation_active())
        .unwrap_or(false)
}

/// [`observation_is_active`] for a boundary or span that NAMES the correlation
/// it belongs to, rather than inheriting the thread's.
///
/// Use this only where the caller genuinely knows the correlation and the
/// ambient one may not be engaged yet. A request's root span is the motivating
/// case: it carries the `request_id` that establishes the correlation, but it is
/// created before `DejaCorrelationLayer::on_enter` makes that correlation
/// ambient, so [`observation_is_active`] answers `false` for it on every
/// recorded request. Resolves the SAME installed hook, so the two predicates
/// cannot disagree about the process mode or the sink.
pub fn observation_is_active_for(correlation_id: &str) -> bool {
    global_runtime_hook_from_env()
        .map(|hook| hook.observation_active_for(correlation_id))
        .unwrap_or(false)
}

/// The explicit process-wide runtime mode.
///
/// Returns the installed global runtime hook mode, or [`RuntimeMode::Disabled`] when
/// no runtime hook is configured.
pub fn runtime_mode() -> RuntimeMode {
    global_runtime_hook_from_env()
        .map(|hook| hook.process_mode())
        .unwrap_or(RuntimeMode::Disabled)
}

/// The process-level configured mode of the installed hook — the pure
/// counterpart to [`runtime_mode`].
///
/// Two differences, both deliberate:
/// - it reads [`RuntimeHook::process_mode`], so a recorder reports `Record`
///   from boot rather than only while a sampled-in request is in flight;
/// - it PEEKS the installed hook ([`installed_runtime_hook`]) instead of
///   initializing one from the environment, so calling it can never latch the
///   global ahead of the configured install. This mirrors how the
///   execution-graph layer is wired.
///
/// Boot-time wiring that must reflect "what is this process for?" — tracing
/// layer installation above all — belongs here. `Disabled` before install.
pub fn process_runtime_mode() -> RuntimeMode {
    installed_runtime_hook()
        .map(|hook| hook.process_mode())
        .unwrap_or(RuntimeMode::Disabled)
}

/// Whether this process is replaying recorded results.
///
/// Compatibility wrapper around [`runtime_mode`] for call sites that only need
/// the replay/no-replay predicate.
pub fn replay_is_active() -> bool {
    runtime_mode().is_replay()
}

const ROOT_TASK_ID: &str = "root";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskLineage {
    task_id: String,
    parent_task_id: Option<String>,
    bucket_id: String,
    fork_seq: u64,
}

impl TaskLineage {
    fn root() -> Self {
        Self {
            task_id: ROOT_TASK_ID.to_string(),
            parent_task_id: None,
            bucket_id: ROOT_TASK_ID.to_string(),
            fork_seq: 0,
        }
    }

    /// Lineage for a spawned-task fork: a fresh bucket under the parent, numbered
    /// by a sequence local to `fork_path` — the fork span's own logical path.
    /// Called by the correlation layer when it sees a `deja.fork`-marked span,
    /// which is the sole creator of these buckets.
    ///
    /// The sequence is per-PATH and not per-correlation, and that is the whole
    /// point. Numbering forks by their arrival order within a correlation made
    /// the bucket positional: a candidate that spawned one extra task early
    /// renumbered every later fork, moved each one's occurrence partition, and
    /// re-addressed everything beneath them — so a single behavioural difference
    /// arrived as a cascade of unrelated-looking divergences. Numbering within a
    /// path keeps a change local to the callsite that made it.
    fn forked_child_of(parent: Self, correlation_id: Option<&str>, fork_path: &str) -> Self {
        let fork_seq = next_fork_seq(correlation_id, fork_path);
        // The path goes in the id, not just in the counter. Numbering per path is
        // what keeps a fork elsewhere in the request from renumbering this one,
        // but composing the id from the sequence alone made two paths collide,
        // because every path's sequence starts at 1. A bucket says "this work is
        // an unordered region", so two sites sharing one tells the scorer they
        // are ordered with respect to each other and a real race between them
        // reads as a divergence.
        //
        // FNV-1a, the same stable hash the callsite addresses use: deterministic
        // across runs and across toolchains, which a `DefaultHasher` is not, so
        // a recording and a candidate agree on it.
        let site = stable_callsite_hash(fork_path);
        Self {
            task_id: format!("{}::fork-{site:x}-{fork_seq}", parent.task_id),
            parent_task_id: Some(parent.task_id),
            bucket_id: format!("{}::fork-{site:x}-{fork_seq}", parent.bucket_id),
            fork_seq,
        }
    }
}

/// Fork sequences, grouped by correlation so a correlation's whole set is
/// discarded in one removal when its span closes.
///
/// Nested rather than keyed by a `(correlation, path)` pair because the eviction
/// has to be complete. The flat shape could only remove the one key it was told
/// about, so every other key a correlation created outlived it: nested forks
/// unconditionally, and every fork of a sampled-out request, since those never
/// build the response finalizer that did the clearing. In a process that does not
/// restart that is unbounded.
/// Fork sequences for one correlation, keyed by the fork span's logical path.
type ForkSequences = HashMap<String, u64>;

static FORK_COUNTERS: LazyLock<Mutex<HashMap<Option<String>, ForkSequences>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn next_fork_seq(correlation_id: Option<&str>, fork_path: &str) -> u64 {
    let mut counters = FORK_COUNTERS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let next = counters
        .entry(correlation_id.map(str::to_owned))
        .or_default()
        .entry(fork_path.to_owned())
        .or_insert(1);
    let fork_seq = *next;
    *next += 1;
    fork_seq
}

/// How many distinct fork paths `correlation_id` currently holds sequences for.
/// Tests only: eviction is otherwise unobservable, and an eviction nobody can see
/// is an eviction nobody can prove.
#[cfg(test)]
pub(crate) fn fork_counter_paths_for(correlation_id: Option<&str>) -> usize {
    FORK_COUNTERS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&correlation_id.map(str::to_owned))
        .map_or(0, ForkSequences::len)
}

/// Discard every fork sequence belonging to `correlation_id`.
///
/// Called from the correlation layer when the span that owns the correlation
/// closes, which is the moment no further fork can be created under it. Span
/// lifetime is the right clock here and the response is not: a sampled-out
/// request builds no finalizer, so clearing from there left its counters behind
/// forever, and the overwhelming majority of requests are sampled out.
pub(crate) fn clear_fork_counters_for_correlation(correlation_id: Option<&str>) {
    if let Ok(mut counters) = FORK_COUNTERS.lock() {
        counters.remove(&correlation_id.map(str::to_owned));
    }
}

/// The task lineage active on this thread, derived from the entered `tracing`
/// span tree by [`crate::correlation_layer`] — the span-based replacement for the
/// former `CURRENT_TASK_LINEAGE` task-local and its `spawn_detached` writer.
///
/// A boundary that fires with NO span entered owns no bucket, and this is the one
/// place that decides what to call it. The root region is the right answer and the
/// only safe one: it says the call belongs to no fork, so the scorer orders it
/// against other root traffic instead of excusing it. The unsafe answer is some
/// other span's bucket, which is what the cursors used to hand out between polls —
/// `divergence::unordered_distinct_lineage` treats two differing buckets as an
/// unordered race, so a borrowed bucket turned a real regression into an excused
/// one. Naming the fallback here rather than inside the accessor keeps the
/// substitution visible to the next reader.
pub(crate) fn current_task_lineage() -> TaskLineage {
    crate::correlation_layer::current_span_lineage().unwrap_or_else(TaskLineage::root)
}

/// Lineage facts stamped on every event, named so call sites cannot swap the
/// two bucket-labelled fields (`task_bucket` is the legacy wire label,
/// `bucket_id` the lineage cell).
pub(crate) struct TaskMetadata {
    pub task_id: Option<String>,
    pub parent_task_id: Option<String>,
    pub task_bucket: Option<String>,
    pub bucket_id: Option<String>,
    pub fork_seq: Option<u64>,
}

pub(crate) fn current_task_metadata(_correlation_id: Option<&str>) -> TaskMetadata {
    let lineage = current_task_lineage();
    let bucket_id = lineage.bucket_id;
    TaskMetadata {
        task_id: Some(lineage.task_id),
        parent_task_id: lineage.parent_task_id,
        task_bucket: Some(bucket_id.clone()),
        bucket_id: Some(bucket_id),
        fork_seq: Some(lineage.fork_seq),
    }
}

/// Spawn a fork boundary for fire-and-forget work: `tokio::spawn` the future
/// instrumented with [`fork_span`], so the execution-graph/correlation layer sees
/// a `deja.fork`-marked span, opens a fresh lineage bucket for the child, and
/// derives its `task_id`/`bucket_id`/`fork_seq` from the span tree — no captured
/// task-locals. Boundary events inside the child inherit the request correlation
/// via the same layer.
///
/// **This is where a detached task stops belonging to nobody.** A bare
/// `tokio::spawn` hands the child neither the span nor the deja context, so every
/// boundary it crosses resolves no correlation and the opt-in capture gate
/// answers `SkipNoDecision` — the work is simply absent from the tape, while a
/// replayed candidate still makes the same calls and has them written off as
/// environmental. That is not a race: the correlation is lost at spawn,
/// unconditionally.
///
/// Two things must travel for the child to stay attributable, and the span alone
/// carries only the first:
///
/// * the **correlation and lineage**, which ride the instrumented span — the
///   child inherits its parent's correlation and opens its own bucket; and
/// * the **recording decision**, which does not. Ingress clears the
///   correlation-keyed registry entry when the response returns, and a detached
///   child routinely outlives that. `DejaCorrelationLayer::on_enter` would then
///   re-resolve the decision from an entry that no longer exists, and a child
///   with a correlation but no decision still fails the gate.
///
/// So the context is captured HERE, at spawn, while the request is still live,
/// and re-entered on every poll. Capturing goes through
/// [`deja_context::capture_current`], which resolves the decision by the one
/// ownership rule, so the pair frozen into the child can never name one request
/// and carry another's verdict. An explicit `Skip` travels exactly as faithfully
/// as a `Record`.
///
/// Ordering is deliberate: the context is entered OUTSIDE the span, so when the
/// layer engages the correlation on enter it re-derives the decision from a
/// thread-local that already agrees with it, instead of from a registry entry
/// that may be gone. Reversing the two would leave the decision transiently
/// absent for exactly the window the layer runs in.
///
/// This does not make anything wait. Nothing here awaits or joins; the handle is
/// still dropped, child errors still do not reach the response, and response
/// completion is still uncoupled from the child's. The cost is capture-only: one
/// context clone per poll on top of the span the fork already carried.
///
/// A bare `tokio::spawn(fut.instrument(deja::fork_span()))` is therefore NO
/// LONGER equivalent — it is the version that loses the decision. Fork through
/// this function.
pub fn spawn_fork<F, T>(future: F)
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let context = deja_context::capture_current();
    // Dropping the JoinHandle is deliberate — fire-and-forget by contract.
    drop(tokio::spawn(deja_context::scope_snapshot(
        context,
        async move {
            let _ = future.await;
        }
        .instrument(fork_span()),
    )));
}

/// The span that marks a spawned-task fork boundary for the correlation/graph
/// layer (`deja.fork = true`). Instrument a spawned future with it —
/// `tokio::spawn(fut.instrument(deja::fork_span()))` — to open a fresh lineage
/// bucket for that task.
#[must_use]
pub fn fork_span() -> tracing::Span {
    tracing::info_span!("deja.fork", deja.fork = true)
}

/// Flush the global recording hook, when one is installed.
///
/// The recorder lives inside `GLOBAL_RUNTIME_HOOK` as `RuntimeHook::Recording`
/// (installed once at boot); flush it so events are not silently left unflushed.
pub fn flush_global_hook() -> std::io::Result<()> {
    if let Some(Some(runtime)) = GLOBAL_RUNTIME_HOOK.get() {
        if let RuntimeHook::Recording(hook) = runtime.as_ref() {
            return hook.flush();
        }
    }
    Ok(())
}

/// Record a completed semantic event from hand-written boundary hooks.
#[track_caller]
pub fn record_semantic_event(
    boundary: &'static str,
    trait_name: &'static str,
    method_name: &'static str,
    request: serde_json::Value,
    response: serde_json::Value,
    is_error: bool,
) {
    let Some(hook) = global_hook_from_env() else {
        return;
    };

    record_semantic_event_with_hook(
        hook,
        boundary,
        trait_name,
        method_name,
        request,
        response,
        is_error,
        Location::caller(),
    );
}

#[allow(clippy::too_many_arguments)]
fn record_semantic_event_with_hook(
    hook: Arc<RecordingHook>,
    boundary: &'static str,
    trait_name: &'static str,
    method_name: &'static str,
    request: serde_json::Value,
    response: serde_json::Value,
    is_error: bool,
    caller: &'static Location<'static>,
) {
    if !hook.capture_verdict().should_capture() {
        return;
    }

    let builder = EventBuilder::start(&*hook, boundary, trait_name, method_name, caller, request);
    builder.finish(&*hook, response, is_error);
}

/// Static semantic boundary metadata used by generated boundary wrappers.
///
/// Carries the matching tuple (boundary/trait/method), the per-site
/// [`ReplayStrategy`] knob (+ a non-routing `kind` label), and optional typed
/// declaration metadata for seed planning/reporting. [`Self::new`] gives the
/// default (`Substitute`, no label/declaration) so every legacy call site keeps
/// the safe never-re-run behavior; [`Self::with_semantics`] carries declared
/// metadata.
#[derive(Debug, Clone)]
pub struct BoundarySpec {
    pub boundary: &'static str,
    pub trait_name: &'static str,
    pub method_name: &'static str,
    /// The per-site replay knob (routing source of truth). Default `Substitute`.
    pub replay_strategy: ReplayStrategy,
    /// Free-text descriptive label ("db"/"http"/"redis") for dashboard /
    /// provenance. NOT routing. `None` when undeclared.
    pub kind: Option<String>,
    /// Typed declarative metadata for seed planning/reporting.
    pub declaration: Option<BoundaryDeclaration>,
}

impl BoundarySpec {
    /// Construct a boundary spec with the DEFAULT knob (`Substitute`, no label).
    /// Kept identical to the pre-declarative signature so every existing call site
    /// compiles unchanged and behaves safely (the boundary is never re-run).
    pub const fn new(
        boundary: &'static str,
        trait_name: &'static str,
        method_name: &'static str,
    ) -> Self {
        Self {
            boundary,
            trait_name,
            method_name,
            replay_strategy: ReplayStrategy::Substitute,
            kind: None,
            declaration: None,
        }
    }

    /// Construct a boundary spec carrying declared [`BoundarySemantics`] (the
    /// per-site knob + optional descriptive/typed metadata). Used by the declarative macro path.
    pub fn with_semantics(
        boundary: &'static str,
        trait_name: &'static str,
        method_name: &'static str,
        semantics: BoundarySemantics,
    ) -> Self {
        Self {
            boundary,
            trait_name,
            method_name,
            replay_strategy: semantics.replay_strategy,
            kind: semantics.kind,
            declaration: semantics.declaration,
        }
    }

    /// The declared semantics carried by this spec, as a [`BoundarySemantics`].
    pub fn semantics(&self) -> BoundarySemantics {
        BoundarySemantics {
            replay_strategy: self.replay_strategy,
            kind: self.kind.clone(),
            declaration: self.declaration.clone(),
        }
    }
}

/// Record an async function boundary without changing the function body.
pub async fn record_boundary_async<F, T, R, O>(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: serde_json::Value,
    future: F,
    result: R,
) -> T
where
    F: Future<Output = T>,
    R: FnOnce(&T) -> O,
    O: Into<RecordedOutput>,
{
    let event = start_boundary_event(caller, spec, correlation_id, args, None);
    let output = future.await;
    finish_boundary_event(event, &output, result);
    output
}

/// Record an async function boundary while constructing args only when active.
pub async fn record_boundary_async_lazy<F, T, A, R, O>(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: A,
    future: F,
    result: R,
) -> T
where
    F: Future<Output = T>,
    A: FnOnce() -> serde_json::Value,
    R: FnOnce(&T) -> O,
    O: Into<RecordedOutput>,
{
    let event = start_boundary_event_lazy(caller, spec, correlation_id, args, None);
    let output = future.await;
    finish_boundary_event(event, &output, result);
    output
}

/// Record a synchronous function boundary without changing the function body.
pub fn record_boundary_sync<F, T, R, O>(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: serde_json::Value,
    function: F,
    result: R,
) -> T
where
    F: FnOnce() -> T,
    R: FnOnce(&T) -> O,
    O: Into<RecordedOutput>,
{
    let event = start_boundary_event(caller, spec, correlation_id, args, None);
    let output = function();
    finish_boundary_event(event, &output, result);
    output
}

/// Record a synchronous function boundary while constructing args only when active.
pub fn record_boundary_sync_lazy<F, T, A, R, O>(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: A,
    function: F,
    result: R,
) -> T
where
    F: FnOnce() -> T,
    A: FnOnce() -> serde_json::Value,
    R: FnOnce(&T) -> O,
    O: Into<RecordedOutput>,
{
    let event = start_boundary_event_lazy(caller, spec, correlation_id, args, None);
    let output = function();
    finish_boundary_event(event, &output, result);
    output
}

/// Allocate the next per-callsite occurrence index for a boundary invocation.
///
/// Resolves the process-wide runtime hook (which uniformly implements
/// [`DejaHook::next_callsite_occurrence`] across record / replay / lookup
/// modes) and bumps the counter keyed by `(correlation_id, source, scope)`.
/// In record mode the runtime hook shares the SAME `RecordingHook` the
/// recording path uses, so a single call here yields one consistent occurrence
/// for both the replay-lookup key and the recorded event. Returns `0` when no
/// hook is configured (inactive / no-op), which is harmless because nothing is
/// recorded or replayed in that state.
///
/// MUST be called EXACTLY ONCE per boundary invocation; the result is reused
/// for both the replay prelude and the recording path to keep record/replay
/// occurrence numbering aligned (rank-4 `Address::LexicalPath`).
pub fn next_boundary_occurrence(
    correlation_id: Option<&str>,
    source: CallsiteSource,
    scope: Option<&str>,
) -> u32 {
    match global_runtime_hook_from_env() {
        Some(hook) => hook.next_callsite_occurrence(correlation_id, source, scope),
        None => 0,
    }
}

/// Replay substitution for an instrumented boundary (the macro `replay` flag).
///
/// Resolves the process runtime hook and asks it to replay this call from the
/// recorded lookup table. In replay mode (a lookup-table hook) this returns
/// `Some(result_json)` — the macro deserializes it into the function's return
/// type and skips the live call. In record / no-op mode the hook does not
/// replay, so this returns `None` and the caller executes + records as usual.
/// The correlation id is read from the ambient `deja_context` inside the hook,
/// so only the structured args + call site are passed here.
/// `identity` is the structured [`CallsiteIdentity`] computed ONCE by the
/// boundary macro (or hand-built caller) for this invocation. It is threaded
/// into the [`ReplayLookup`] so the candidate hook can resolve at the stable
/// content/identity ranks (logical-context / syntactic-hash / lexical-path)
/// rather than the rank-6 positional fallback.
/// The SAME identity value must be reused for the recording path so the
/// renderer and the hook stamp identical occurrence keys.
///
/// Deprecated: replay branching now lives behind [`dispatch`], which calls this
/// internally. Direct callers (the pre-`dispatch` macro shape) are being
/// removed; new code routes through [`dispatch`] so the macro names no
/// replay-only operation.
#[deprecated(
    since = "0.1.0",
    note = "internal replay seam; route boundary instrumentation through `dispatch` instead"
)]
#[track_caller]
pub fn replay_boundary(
    caller: &'static Location<'static>,
    spec: &BoundarySpec,
    args: &serde_json::Value,
    identity: Option<&CallsiteIdentity>,
) -> Option<serde_json::Value> {
    let hook = global_runtime_hook_from_env()?;
    if !hook.is_active() {
        return None;
    }
    hook.try_replay_with_context(ReplayLookup {
        boundary: spec.boundary,
        trait_name: spec.trait_name,
        method_name: spec.method_name,
        args,
        callsite_identity: identity,
        caller_location: Some(caller),
    })
}

/// Resolve whether an instrumented boundary should run in execute mode.
///
/// Returns [`ExecuteMode::Lookup`] when no hook is configured, when the hook is
/// inactive, or when the active hook is not in replay mode. In replay mode the
/// decision comes solely from the boundary's declared [`ReplayStrategy`] via
/// [`crate::replay::boundary_execute_mode_for`].
///
/// Deprecated: the execute/shadow lifecycle now lives inside [`dispatch`].
#[deprecated(
    since = "0.1.0",
    note = "internal execute-mode seam; route boundary instrumentation through `dispatch` instead"
)]
pub fn boundary_execute_mode(spec: &BoundarySpec) -> ExecuteMode {
    match global_runtime_hook_from_env() {
        Some(hook) if hook.is_active() => crate::replay::boundary_execute_mode_for(&*hook, spec),
        _ => ExecuteMode::Lookup,
    }
}

/// First half of an execute-mode dispatch for an instrumented boundary: peek the
/// recorded baseline WITHOUT substituting and WITHOUT emitting a `Recorded`
/// observation, returning a token to carry across the live block. Mirrors
/// [`DejaHook::execute_shadow_peek`]; returns `None` when no hook is configured,
/// the hook is inactive, or the hook does not support shadowing (so the macro
/// falls back to lookup behavior).
///
/// Deprecated: the execute/shadow lifecycle now lives inside [`dispatch`].
#[deprecated(
    since = "0.1.0",
    note = "internal execute-shadow seam; route boundary instrumentation through `dispatch` instead"
)]
#[track_caller]
pub fn execute_shadow_peek_boundary(
    caller: &'static Location<'static>,
    spec: &BoundarySpec,
    args: &serde_json::Value,
    identity: Option<&CallsiteIdentity>,
) -> Option<ExecuteShadowToken> {
    let hook = global_runtime_hook_from_env()?;
    if !hook.is_active() {
        return None;
    }
    hook.execute_shadow_peek(ReplayLookup {
        boundary: spec.boundary,
        trait_name: spec.trait_name,
        method_name: spec.method_name,
        args,
        callsite_identity: identity,
        caller_location: Some(caller),
    })
}

/// First half of a `Substitute` lookup for an instrumented boundary: resolve the
/// recorded baseline WITHOUT emitting the observation, so the seam can stamp
/// what it actually did before the observation goes out.
///
/// With no hook configured, or an inactive one, this reports a MISS with no
/// pending observation — the same continuation the one-phase seam produced when
/// `replay_boundary` returned `None`.
#[track_caller]
pub fn substitute_peek_boundary(
    caller: &'static Location<'static>,
    spec: &BoundarySpec,
    args: &serde_json::Value,
    identity: Option<&CallsiteIdentity>,
) -> SubstitutePeek {
    let inactive = SubstitutePeek {
        recorded: None,
        token: None,
    };
    let Some(hook) = global_runtime_hook_from_env() else {
        return inactive;
    };
    if !hook.is_active() {
        return inactive;
    }
    hook.substitute_peek(ReplayLookup {
        boundary: spec.boundary,
        trait_name: spec.trait_name,
        method_name: spec.method_name,
        args,
        callsite_identity: identity,
        caller_location: Some(caller),
    })
}

/// Second half of a `Substitute` lookup: stamp the seam's outcome onto the
/// pending observation and emit it. Called on EVERY outcome, including the two
/// that then fail-stop.
pub fn substitute_observe_boundary(token: SubstituteToken, outcome: SubstituteOutcome) {
    if let Some(hook) = global_runtime_hook_from_env() {
        hook.substitute_observe(token, outcome);
    }
}

/// Second half of an execute-mode dispatch for an instrumented boundary: emit
/// the shadow observation with the real block's `observed_result`. Mirrors
/// [`DejaHook::execute_shadow_observe`]. No-op when no hook is configured.
///
/// Deprecated: the execute/shadow lifecycle now lives inside [`dispatch`].
#[deprecated(
    since = "0.1.0",
    note = "internal execute-shadow seam; route boundary instrumentation through `dispatch` instead"
)]
pub fn execute_shadow_observe_boundary(
    token: ExecuteShadowToken,
    observed_result: serde_json::Value,
) {
    if let Some(hook) = global_runtime_hook_from_env() {
        hook.execute_shadow_observe(token, observed_result);
    }
}

// ---------------------------------------------------------------------------
// The single boundary-crossing seam (`dispatch`)
// ---------------------------------------------------------------------------

/// Explicit state keys captured by an instrumented boundary crossing.
///
/// Empty captures are authoritative: absent explicit read/write keys emit empty
/// event sets. The recorder does not infer state from boundary or method names.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StateCapture {
    pub read_set: Vec<String>,
    pub write_set: Vec<String>,
    pub result_image: Option<serde_json::Value>,
    pub pre_image: Option<serde_json::Value>,
}

impl StateCapture {
    /// Empty explicit state capture.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Replace the explicit read-set.
    pub fn with_read_set(mut self, keys: Vec<String>) -> Self {
        self.read_set = keys;
        self
    }

    /// Replace the explicit write-set.
    pub fn with_write_set(mut self, keys: Vec<String>) -> Self {
        self.write_set = keys;
        self
    }

    /// Attach an explicit post-image.
    pub fn with_result_image(mut self, image: serde_json::Value) -> Self {
        self.result_image = Some(image);
        self
    }

    /// Attach an explicit pre-image.
    pub fn with_pre_image(mut self, image: serde_json::Value) -> Self {
        self.pre_image = Some(image);
        self
    }

    /// Capture a single state key read.
    pub fn state_read_to(mut self, key: impl Into<String>) -> Self {
        self.read_set = vec![key.into()];
        self.write_set.clear();
        self
    }

    /// Capture a single state key write.
    pub fn state_write_to(mut self, key: impl Into<String>) -> Self {
        self.read_set.clear();
        self.write_set = vec![key.into()];
        self
    }

    /// Capture a single state key that was both read and written.
    pub fn state_touch_to(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.read_set = vec![key.clone()];
        self.write_set = vec![key];
        self
    }

    fn apply_to(self, event: EventBuilder) -> EventBuilder {
        let mut event = event
            .with_read_set(self.read_set)
            .with_write_set(self.write_set);
        if let Some(image) = self.result_image {
            event = event.with_result_image(image);
        }
        if let Some(image) = self.pre_image {
            event = event.with_pre_image(image);
        }
        event
    }
}

/// Matching inputs and optional recording state capture the boundary macro hands
/// to [`dispatch`].
///
/// This carries what is needed to ADDRESS / MATCH a crossing against a
/// recording: the boundary tuple ([`BoundarySpec`]), the call-site
/// [`CallsiteIdentity`] (with its `occurrence` allocated exactly once by the
/// caller), and the `#[track_caller]` invocation [`Location`]. Optional
/// [`StateCapture`] is recording metadata only: it stamps the emitted event, but
/// is never a replay routing verdict.
pub struct CrossingObservation {
    /// Boundary tuple (boundary / trait / method) — to match a recording.
    pub spec: BoundarySpec,
    /// Structured call-site identity; `occurrence` allocated ONCE by the caller
    /// and reused for both the replay lookup and the recorded event.
    ///
    /// Held BY VALUE (not borrowed): the boxed-future macro shape returns the
    /// `dispatch_async` future from a sync fn, so the future — and everything it
    /// captures, including `obs` — must own its data rather than borrow a local.
    /// The internal seams that want `Option<&CallsiteIdentity>` borrow it from
    /// here; nothing is cloned on the hot lookup/execute paths.
    pub identity: CallsiteIdentity,
    /// `#[track_caller]` invocation address for legacy file:line:column matching.
    pub caller: &'static Location<'static>,
    /// Explicit correlation id for the recorded event, when the call site set
    /// one (`correlation = ...`). `None` falls back to the ambient
    /// `deja_context` correlation inside the record seam — the same fallback the
    /// pre-`dispatch` macro used. This is a recording address, not a replay
    /// verdict (it is the test-case isolation key, project memory).
    pub correlation_id: Option<String>,
    /// Explicit state capture to stamp on a recorded event. `None` and
    /// `Some(StateCapture::empty())` both emit empty sets unless keys are added.
    state_capture: Option<StateCapture>,
    // Phase C compatibility note: `fall_through_silent()` is retained as a
    // source-compatible no-op, but no field is carried because Substitute
    // HIT-but-unreconstructable replay always fail-stops before live execution.
}

impl CrossingObservation {
    /// Build a crossing observation from its matching inputs (no explicit
    /// correlation — the record seam falls back to the ambient one).
    pub fn new(
        spec: BoundarySpec,
        identity: CallsiteIdentity,
        caller: &'static Location<'static>,
    ) -> Self {
        Self {
            spec,
            identity,
            caller,
            correlation_id: None,
            state_capture: None,
        }
    }

    /// Build a crossing observation with an explicit correlation id.
    pub fn with_correlation(
        spec: BoundarySpec,
        identity: CallsiteIdentity,
        caller: &'static Location<'static>,
        correlation_id: Option<String>,
    ) -> Self {
        Self {
            spec,
            identity,
            caller,
            correlation_id,
            state_capture: None,
        }
    }

    /// Source-compatible no-op retained for legacy call sites.
    ///
    /// In Phase C, a Substitute lookup HIT whose recorded value cannot be
    /// reconstructed fail-stops before live execution. This method no longer
    /// grants a silent live fallback; declaring [`ReplayStrategy::Execute`] is the
    /// only replay path that may run the real boundary.
    pub fn fall_through_silent(self) -> Self {
        self
    }

    /// Attach an explicit read-set to the event recorded for this crossing.
    pub fn with_read_set(mut self, keys: Vec<String>) -> Self {
        self.state_capture = Some(self.state_capture.unwrap_or_default().with_read_set(keys));
        self
    }

    /// Attach an explicit write-set to the event recorded for this crossing.
    pub fn with_write_set(mut self, keys: Vec<String>) -> Self {
        self.state_capture = Some(self.state_capture.unwrap_or_default().with_write_set(keys));
        self
    }

    /// Attach an explicit post-image to the event recorded for this crossing.
    pub fn with_result_image(mut self, image: serde_json::Value) -> Self {
        self.state_capture = Some(
            self.state_capture
                .unwrap_or_default()
                .with_result_image(image),
        );
        self
    }

    /// Attach an explicit pre-image to the event recorded for this crossing.
    pub fn with_pre_image(mut self, image: serde_json::Value) -> Self {
        self.state_capture = Some(self.state_capture.unwrap_or_default().with_pre_image(image));
        self
    }

    /// Mark this crossing as reading one state key.
    pub fn state_read_to(mut self, key: impl Into<String>) -> Self {
        self.state_capture = Some(self.state_capture.unwrap_or_default().state_read_to(key));
        self
    }

    /// Mark this crossing as writing one state key.
    pub fn state_write_to(mut self, key: impl Into<String>) -> Self {
        self.state_capture = Some(self.state_capture.unwrap_or_default().state_write_to(key));
        self
    }

    /// Mark this crossing as both reading and writing one state key.
    pub fn state_touch_to(mut self, key: impl Into<String>) -> Self {
        self.state_capture = Some(self.state_capture.unwrap_or_default().state_touch_to(key));
        self
    }
}

// NOTE: no `#[track_caller]` — the authoritative invocation address is
// `obs.caller`, captured by the macro at its own `#[track_caller]` entry and
// threaded through `CrossingObservation`. The internal seams receive it
// explicitly, so their own `Location::caller()` is never consulted.
///
/// Result of rebuilding a typed return value from a recorded replay payload.
///
/// `Failed` carries WHY. It used to be a unit variant, and the reason — the
/// serde error and the concrete type it failed on — was discarded at the codec
/// seam. Since an unreconstructable Substitute hit fail-stops, an operator saw
/// only `server closed the connection without writing a response`: a codec
/// incompatibility that looks exactly like a network fault. That anonymity cost
/// three debugging cycles (`DirValue::Connector`'s `skip_deserializing`, twice,
/// then `Encryptable`'s two-halves change). The reason is built only on the
/// failure path, which is cold and terminal.
///
/// The four variants are the product of two independent questions: did the
/// lookup HIT, and does the site have a usable value? A hit that rebuilds is
/// `Value`; a hit that will not rebuild is `Failed`. A miss the site can answer
/// deterministically is `Synthesized`; a miss it cannot is `NoValue`. Only the
/// first two were reachable before per-site synthesis existed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reconstructed<T> {
    /// Lookup HIT; the recorded payload rebuilt cleanly. Provenance: recorded.
    Value(T),
    /// Lookup MISSED; the site derived this value from the query ALONE.
    ///
    /// The value must be a pure function of the [`SubstituteMiss`] handed to the
    /// closure. That is the load-bearing property and it is not honesty — it is
    /// determinism. Two replays of one candidate against one tape must agree
    /// with each other, or "the candidate changed" cannot be separated from
    /// "the fabrication changed" and self-replay never comes out clean. It is
    /// also what keeps two DIFFERENT candidates comparable past the edge of the
    /// tape: same query, same synthesized value, so the region the recording
    /// does not cover still compares.
    ///
    /// Answering a miss by running the real computation is the most honest
    /// option available and the worst one: a fresh uuid at a `deja::id` seam
    /// reintroduces exactly the nondeterminism the seam exists to remove, on
    /// precisely the calls the seam failed to cover.
    Synthesized(T),
    /// Lookup HIT but the recorded payload could not be rebuilt. Carries WHY.
    ///
    /// The reason used to be discarded at the codec seam, leaving an operator
    /// with only `server closed the connection without writing a response` — a
    /// codec incompatibility that reads exactly like a network fault. That
    /// anonymity cost three debugging cycles (`DirValue::Connector`'s
    /// `skip_deserializing`, twice, then `Encryptable`'s two-halves change).
    /// Built only on the failure path, which is cold and terminal.
    Failed(String),
    /// Lookup MISSED and the site has nothing deterministic to offer, so the
    /// request stops.
    ///
    /// The right answer wherever no value is honest AND none is derivable:
    /// egress (no function of the query yields a plausible gateway reply), and
    /// anything whose fabrication would be a lie with consequences — the
    /// enumeration's standing example being `get_temp_password`, where a
    /// content-addressed value is by construction a value anyone who knows the
    /// query can predict.
    NoValue,
}

/// What a `Substitute` lookup handed the site's reconstruct closure.
///
/// One closure now answers both halves of the lookup. The two arms are made
/// exclusive BY TYPE rather than by convention: a `(Option<Value>, &Miss)` pair
/// would let a miss arm read a recorded value that is not there and a hit arm
/// consult a query it should not need, and neither mistake would be caught.
///
/// It is also what keeps the marker off the hot path — `Miss` borrows a
/// [`SubstituteMiss`] the seam builds only when the lookup actually missed.
pub enum ReconstructInput<'a> {
    /// The lookup HIT; here is the recorded payload to rebuild.
    Hit(serde_json::Value),
    /// The lookup MISSED; here are the facts about the call that missed.
    ///
    /// Anything returned from this arm must be a function of THIS value and
    /// nothing else. The signature is the whole enforcement — reaching past it
    /// for a clock or an RNG is easy to write and meant to look wrong — but it
    /// is not a proof: a closure can still capture its environment. See
    /// [`Reconstructed::Synthesized`] for why determinism is the property that
    /// matters more than honesty.
    Miss(&'a SubstituteMiss),
}

/// Replay fail-stop on a Substitute-miss (the partial-function model).
///
/// A `Substitute` (Lookup-mode) boundary whose lookup MISSED has no honest value
/// to serve — the recording holds a result for DIFFERENT args, or none at all.
/// Serving the stale value would lie to every downstream boundary (deja
/// substitutes results, never args, so a stale value flows into downstream args
/// and poisons the subtree); running the real boundary would hit prod / mutate the
/// shared store. So the only faithful continuation is to STOP. The blocking
/// divergence (an unresolved `ObservedCall` → NovelCall) was already emitted by
/// `replay_boundary` / `try_replay` before this point; this panics to unwind the
/// one request, discarding its in-process downstream subtree by construction.
/// Declare `replay_strategy = Execute` on the boundary to recompute the new value
/// instead of stopping.
///
/// The panic is type-erased: a true miss never constructs the boundary's return
/// type `T`, so this works for any return type (no `Err` synthesis, no `Default`).
///
/// # The host does NOT isolate this panic for you
///
/// This doc comment used to claim that "each request is an isolated test case, so
/// the host's per-request panic isolation scopes the stop to the one
/// correlation". That was never true of actix, and believing it cost a sandbox
/// run: there is no `catch_unwind` anywhere in actix-web 4.11 / actix-http 3.11 /
/// actix-server 2.6, so the panic unwinds out of the connection task and the
/// worker answers with NOTHING. The kernel then reports `server closed the
/// connection without writing a response (0 bytes read)` — a deliberate replay
/// stop, already diagnosed and already scored as a divergence, arriving dressed
/// as a network fault. The host must wrap its request boundary in
/// [`catch_fail_stop_async`] for the scope this comment once assumed.
#[cold]
#[inline(never)]
pub fn fail_stop_substitute_miss(boundary: &str, method: &str) -> ! {
    panic!(
        "{FAIL_STOP_SENTINEL} Substitute boundary `{boundary}::{method}` missed \
         the recording (args diverged or novel call). No recorded value for these \
         args and re-running is unsafe; halting this request. Declare \
         `replay_strategy = Execute` to recompute instead of stopping."
    );
}

/// What a Substitute boundary missed, as a value the HOST can carry.
///
/// The fail-stop is type-erased on purpose (see [`fail_stop_substitute_miss`]):
/// deja cannot construct the boundary's `E`, because a `replay_ok` site never
/// names it. `on_miss` inverts that — the DECLARATION SITE builds the value,
/// where the concrete type is known — and this marker is what deja contributes
/// to it. It names the miss so a degraded continuation stays attributable: a
/// host error enum takes it with `#[from]` and the resulting error says which
/// boundary, which method and which args had no recorded answer, instead of an
/// ad-hoc string that reads like an ordinary application failure.
///
/// Deja defines what a miss IS. Which of the host's types can represent one is
/// the host's decision, made at the boundary declaration — no host error type
/// appears anywhere in deja.
///
/// The blocking NovelCall divergence was ALREADY emitted before this value is
/// built; the marker is for the caller's error path, never a substitute for
/// scoring the miss.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubstituteMiss {
    /// The boundary tag (`"imc"`, `"http_outgoing"`, …).
    pub boundary: &'static str,
    /// The declaring component (`component = ...`, or `module_path!()`).
    pub component: &'static str,
    /// The boundary method / operation name.
    pub method: &'static str,
    /// The structured args image that found no recorded answer — the same value
    /// the lookup was keyed on, so a miss can be matched against the tape.
    pub args: serde_json::Value,
    /// Which call to this site within the correlation this was (0 for the first).
    ///
    /// Carried so [`crate::synth`] can separate two misses that are otherwise
    /// identical — same site, same args — and so a site with an advancing value
    /// (a clock, a sequence) has something to advance ON. Zero when the seam had
    /// no identity to read it from.
    pub occurrence: u32,
    /// The correlation the call fired under, when there was one.
    ///
    /// Part of the synthesis digest, and safe to be: the orchestrator replays the
    /// SAME correlation ids to every candidate, so including it separates two
    /// requests from each other without separating two candidates from each other
    /// — which is the property that keeps them comparable past the edge of the
    /// tape.
    pub correlation_id: Option<String>,
}

impl SubstituteMiss {
    /// Build the marker. Called by the boundary macro's `on_miss` shape; a
    /// hand-written seam that owns the same four facts may call it directly.
    pub const fn new(
        boundary: &'static str,
        component: &'static str,
        method: &'static str,
        args: serde_json::Value,
    ) -> Self {
        Self {
            boundary,
            component,
            method,
            args,
            occurrence: 0,
            correlation_id: None,
        }
    }

    /// Attach the call context synthesis needs. Kept off [`Self::new`] so a
    /// hand-written seam that only wants attribution is unaffected.
    pub fn with_call_context(mut self, occurrence: u32, correlation_id: Option<String>) -> Self {
        self.occurrence = occurrence;
        self.correlation_id = correlation_id;
        self
    }
}

impl std::fmt::Display for SubstituteMiss {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "deja replay: Substitute boundary `{}::{}` ({}) has no recorded value for these args: {}",
            self.component, self.method, self.boundary, self.args
        )
    }
}

impl std::error::Error for SubstituteMiss {}

/// The stable prefix EVERY deja replay fail-stop panic message carries.
///
/// This is the in-band channel between a fail-stop and [`catch_fail_stop`]: the
/// guard classifies a caught payload by this prefix and re-raises anything else,
/// so a genuine bug panic is never laundered into a replay verdict. It is a
/// `const` rather than three copies of a literal because the guard's correctness
/// depends on the panic and the catcher agreeing on it — the exact
/// producer/consumer split this repo keeps being bitten by. `fail_stop.rs`
/// asserts the message carries it; [`catch_fail_stop`]'s own test asserts the
/// round trip.
///
/// The payload stays a plain `String` deliberately. A structured payload
/// (`panic_any(FailStop)`) would be tidier to match on, but the default panic
/// hook renders a non-string payload as `Box<Any>` — it would delete the reason
/// from the pod's stderr, which is the anonymity that already cost three
/// debugging cycles (see [`Reconstructed`]).
pub const FAIL_STOP_SENTINEL: &str = "deja replay fail-stop:";

/// Replay fail-stop on a Substitute lookup hit whose recorded result cannot be reconstructed.
///
/// A `Substitute` boundary has already matched the recording, so running the live
/// boundary because the typed return could not be rebuilt would silently convert a
/// replay/capture incompatibility into production I/O. Stop before the real
/// boundary starts; callers that need to recompute must declare
/// [`ReplayStrategy::Execute`].
#[cold]
#[inline(never)]
pub fn fail_stop_substitute_unreconstructable(boundary: &str, method: &str, reason: &str) -> ! {
    panic!(
        "{FAIL_STOP_SENTINEL} Substitute boundary `{boundary}::{method}` hit \
         the recording, but the recorded result could not be reconstructed into \
         the boundary return type: {reason}. This is a capture/replay codec \
         incompatibility, not a transport fault — the recording holds a shape \
         this build cannot read, so re-record after any change to a captured \
         type or its codec. Re-running is unsafe; halting this request. Declare \
         `replay_strategy = Execute` to recompute instead of substituting."
    );
}

/// Replay fail-stop on a Substitute boundary that has no executor beneath it.
///
/// Some boundaries are constructed for substitution only — nothing is wired
/// underneath them to run, because the deployment that built them never meant to
/// reach the real thing. A miss there is not the ordinary Substitute miss that
/// [`fail_stop_substitute_miss`] describes, and that stop's remedy does not
/// apply: declaring `replay_strategy = Execute` prescribes running a boundary
/// which does not exist. What this stop has to say instead is that the recording
/// is short an entry, and that the candidate cannot be blamed for a request that
/// never reached it.
///
/// `target` is the only host-specific part — whatever the absent executor would
/// have addressed, named so an operator reading the stop knows which call went
/// unanswered.
#[cold]
#[inline(never)]
pub fn fail_stop_absent_executor(boundary: &str, method: &str, target: &str) -> ! {
    panic!(
        "{FAIL_STOP_SENTINEL} Substitute boundary `{boundary}::{method}` was \
         constructed for substitution only and has no executor for `{target}`. \
         The recording holds no entry for these args, so there is nothing to \
         substitute and nothing this boundary could have executed; halting this \
         request. The miss is a gap in the recording, and establishes nothing \
         about the candidate either way."
    );
}

/// Fail-stop when an Execute replay cannot acquire the shadow-observation token.
///
/// Execute mode must observe the live boundary against reconstructed state. If
/// no token is available, running the real boundary would silently escape replay
/// accounting, so the boundary halts before the real operation starts.
#[cold]
#[inline(never)]
pub fn fail_stop_execute_shadow_unavailable(boundary: &str, method: &str) -> ! {
    panic!(
        "{FAIL_STOP_SENTINEL} Execute boundary `{boundary}::{method}` could \
         not acquire an execute-shadow token before running the real boundary; \
         halting this request."
    );
}

/// A replay fail-stop caught at the request boundary by [`catch_fail_stop`] /
/// [`catch_fail_stop_async`].
///
/// Carries the operator-facing message the fail-stop panicked with, so the host
/// can put the REASON in the response it returns. That matters more than it
/// sounds: replay pods drop their logs, so the response body is the only channel
/// that reliably reaches the scorer and the human reading the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailStop {
    message: String,
}

impl FailStop {
    /// The fail-stop's full panic message, sentinel prefix included.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Consume the fail-stop for its message (response bodies take it by value).
    pub fn into_message(self) -> String {
        self.message
    }
}

impl std::fmt::Display for FailStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FailStop {}

/// Classify a caught panic payload: a deja fail-stop, or somebody else's panic.
///
/// `Err` hands the payload BACK so the caller can `resume_unwind` it unchanged.
/// A guard that swallowed every panic would convert a genuine candidate bug into
/// a deja verdict — the same laundering the fail-stop model exists to prevent.
fn classify_fail_stop(
    payload: Box<dyn std::any::Any + Send>,
) -> Result<FailStop, Box<dyn std::any::Any + Send>> {
    // A formatted `panic!` yields `String`; a literal one yields `&'static str`.
    // Accept both so the classification cannot depend on how a message is built.
    let message = payload.downcast_ref::<String>().cloned().or_else(|| {
        payload
            .downcast_ref::<&'static str>()
            .map(|s| (*s).to_owned())
    });
    match message {
        Some(message) if message.starts_with(FAIL_STOP_SENTINEL) => Ok(FailStop { message }),
        _ => Err(payload),
    }
}

/// Contain a replay fail-stop at the REQUEST boundary (sync bodies).
///
/// # Why this exists
///
/// The partial-function model fail-stops by panic-unwind precisely because a
/// boundary's return type is an arbitrary `T`: a true miss never constructs `T`,
/// so the panic is the only type-erased "stop" available (see
/// [`fail_stop_substitute_miss`], and `docs/design/partial-function-replay.md`
/// for why a synthesized `Err` or a `Default` is rejected). That reasoning is
/// intact and unchanged — the panic still discards the request's entire
/// in-process downstream subtree by construction, so nothing corrupt is
/// computed, served, or written.
///
/// What was wrong was the SCOPE the model assumed: "the host's per-request panic
/// isolation scopes the stop to the one correlation". actix has no such
/// isolation — there is no `catch_unwind` anywhere in actix-web 4.11 /
/// actix-http 3.11 / actix-server 2.6. The panic unwinds out of the connection
/// task, the worker writes NO response, and the kernel records `server closed
/// the connection without writing a response (0 bytes read)`. So a deliberate,
/// well-diagnosed replay stop arrived at the scorer wearing the costume of a
/// network fault, and its correlation scored as a transport failure instead of
/// as the boundary divergence that was already emitted before the panic.
/// Measured on `rp-sbx-bb148328f7-…-0812141147885`: 8 of 73 correlations, and
/// 178 of that run's 182 omitted calls.
///
/// Wrapping the request in this guard converts that into a response the scorer
/// can read. The blocking divergence (`ObservedCall` → `NovelCall`) was ALREADY
/// emitted by `replay_boundary` / `try_replay` before the fail-stop, so the
/// correlation keeps its real verdict and merely gains a named response instead
/// of an anonymous hangup.
///
/// # What it deliberately does NOT do
///
/// It does not resume the request. The remaining boundaries of a fail-stopped
/// request stay unexecuted and their calls stay omitted — that is the model's
/// point, not a gap in this guard. Continuing past a miss would need a fabricated
/// value, which is the rejected serve-stale/`Default` lie.
///
/// # Safety of the containment
///
/// - Only panics carrying [`FAIL_STOP_SENTINEL`] are contained; every other
///   payload is `resume_unwind`-ed untouched, so a real candidate panic still
///   behaves exactly as it does today.
/// - Outside replay the guard is a PURE passthrough: no `catch_unwind` is
///   installed at all, so record-mode and deja-off builds keep byte-identical
///   panic behaviour. A fail-stop cannot occur outside replay anyway.
/// - The arming predicate is [`replay_is_active`] — deliberately the SAME
///   resolver `dispatch` consults to decide it may fail-stop, reading the same
///   boot-installed `OnceLock`. A cheaper-looking peek could answer `Disabled`
///   for a request whose boundaries then fail-stop, leaving the guard unarmed
///   exactly when it is needed: the producer/consumer split that fails as a
///   silent drop. Agreement here is structural, not coincidental.
///
/// # Host wiring
///
/// One call site, the ingress middleware's replay branch (hyperswitch:
/// `crates/router_env/src/request_id.rs`, the `service.call(request)` arm taken
/// when deja is active but not recording), which turns `Err(FailStop)` into a
/// 5xx whose body is [`FailStop::message`]. Until that call site exists the
/// fail-stop keeps escaping to actix — this crate cannot wrap a request it does
/// not own.
pub fn catch_fail_stop<T, F>(body: F) -> Result<T, FailStop>
where
    F: FnOnce() -> T,
{
    if !replay_is_active() {
        return Ok(body());
    }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        Ok(value) => Ok(value),
        Err(payload) => match classify_fail_stop(payload) {
            Ok(stop) => Err(stop),
            Err(payload) => std::panic::resume_unwind(payload),
        },
    }
}

/// Contain a replay fail-stop at the REQUEST boundary (async bodies).
///
/// The async twin of [`catch_fail_stop`] — see it for the full rationale — and
/// the one the HTTP ingress needs, since a request is a future. A panic escapes a
/// future through `poll`, so the guard wraps each `poll` rather than the whole
/// await: `catch_unwind` around an `.await` would not see it.
///
/// After a fail-stop is contained the inner future is dropped without being
/// polled again (this returns `Ready`), which runs exactly the destructors an
/// ordinary unwind would have run.
pub async fn catch_fail_stop_async<Fut>(body: Fut) -> Result<Fut::Output, FailStop>
where
    Fut: std::future::Future,
{
    // Pure passthrough outside replay: no pinning dance, no `catch_unwind`, and
    // no behaviour change for a recording or deja-off process.
    if !replay_is_active() {
        return Ok(body.await);
    }
    let mut body = std::pin::pin!(body);
    std::future::poll_fn(move |cx| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body.as_mut().poll(cx))) {
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Ok(std::task::Poll::Ready(value)) => std::task::Poll::Ready(Ok(value)),
            Err(payload) => match classify_fail_stop(payload) {
                Ok(stop) => std::task::Poll::Ready(Err(stop)),
                Err(payload) => std::panic::resume_unwind(payload),
            },
        }
    })
    .await
}

#[allow(deprecated)] // implemented in terms of the deprecated seams it subsumes
/// Run the execute-shadow OBSERVER under a firewall that is loud, never silent.
///
/// The firewall guards ONLY the observer internals (token bookkeeping, sink
/// I/O): if they panic, the panic is re-raised after a diagnostic naming the
/// boundary — an execute-shadow call that produced live output but recorded no
/// observation would silently under-report divergence, which fail-stop replay
/// must never do. The caller serializes the live output BEFORE calling this,
/// unguarded: a panicking serializer is a code bug and propagates unchanged.
fn shadow_observe_loud<F: FnOnce()>(boundary: &str, method: &str, observe: F) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(observe)) {
        eprintln!(
            "deja: PANIC in execute-shadow observer at `{boundary}::{method}` — \
             observation lost; re-raising instead of silently continuing (a live \
             result without an observation under-reports divergence)"
        );
        std::panic::resume_unwind(payload);
    }
}

/// The ONE Substitute-lookup arm, shared by [`dispatch`] and [`dispatch_async`].
///
/// Sequenced as resolve → decide → EMIT → (maybe) stop. The emit must precede
/// the stop: both `Stopped` arms below diverge, and an observation that never
/// reached the sink would make a request the miss killed indistinguishable from
/// one that never made the call at all.
///
/// That ordering is what removed the declared `MissPolicy`. The lookup used to
/// emit its own observation, so the seam's decision arrived too late to be
/// recorded and the boundary's DECLARATION had to stand in for it. Holding the
/// observation across the decision — which the execute-shadow path has always
/// done — makes the outcome an observed fact. The seam owns both fail-stops and
/// consumes the token before it panics; a future dropped before the seam
/// decides leaves the token to write the call as cancelled.
fn substitute_lookup<T, C>(
    caller: &'static Location<'static>,
    spec: &BoundarySpec,
    identity: &CallsiteIdentity,
    correlation: Option<&str>,
    boundary_args: serde_json::Value,
    reconstruct: C,
) -> T
where
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
{
    let peek = substitute_peek_boundary(caller, spec, &boundary_args, Some(identity));
    substitute_decide(
        spec,
        identity,
        correlation,
        peek,
        boundary_args,
        reconstruct,
        substitute_observe_boundary,
    )
}

/// The decision half of a `Substitute` lookup, parameterized on how to emit.
///
/// The delegate seams replay through a hook INJECTED into the wrapper rather
/// than the process-global one, so they cannot share
/// [`substitute_observe_boundary`]. They share this instead — which is the
/// point: the emit-before-stop ordering lives in exactly ONE place, and a seam
/// that forgot it would have to be written by hand to do so.
fn substitute_decide<T, C, E>(
    spec: &BoundarySpec,
    identity: &CallsiteIdentity,
    correlation: Option<&str>,
    peek: SubstitutePeek,
    boundary_args: serde_json::Value,
    reconstruct: C,
    observe: E,
) -> T
where
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    E: FnOnce(SubstituteToken, SubstituteOutcome),
{
    let SubstitutePeek { recorded, token } = peek;

    // Built ONLY on the miss branch. `SubstituteMiss` owns its args image, so
    // constructing it eagerly costs a clone on every active call at every
    // boundary with a miss arm — which is what the previous shape paid, because
    // the macro had to hand the marker to a thunk before the outcome was known.
    // The seam can build it from the spec alone (`trait_name` IS the declared
    // component), so the cold path pays and the hot path does not.
    let miss;
    let rebuilt = match recorded {
        Some(value) => {
            let _rebuilding = crate::auto::Rebuilding::enter();
            reconstruct(ReconstructInput::Hit(value))
        }
        None => {
            miss = SubstituteMiss::new(
                spec.boundary,
                spec.trait_name,
                spec.method_name,
                boundary_args,
            )
            .with_call_context(
                identity.occurrence,
                // Same fallback the record seam uses: explicit if the site set
                // one, else ambient. Read HERE and not earlier, so an active call
                // that hits pays nothing for it.
                correlation
                    .map(ToOwned::to_owned)
                    .or_else(deja_context::current_correlation_id),
            );
            reconstruct(ReconstructInput::Miss(&miss))
        }
    };

    let outcome = match &rebuilt {
        Reconstructed::Value(_) => SubstituteOutcome::Substituted,
        Reconstructed::Synthesized(_) => SubstituteOutcome::Synthesized,
        Reconstructed::Failed(_) | Reconstructed::NoValue => SubstituteOutcome::Stopped,
    };
    if let Some(token) = token {
        observe(token, outcome);
    }

    match rebuilt {
        Reconstructed::Value(replayed) | Reconstructed::Synthesized(replayed) => replayed,
        // A hit whose payload will not rebuild is a capture/codec incompatibility,
        // not graceful degradation: running the live boundary here would convert
        // it into production I/O. Stop. Unlike before, the observation this
        // request leaves behind now says it stopped, rather than reporting a
        // cleanly-served call for a request that died.
        Reconstructed::Failed(reason) => {
            fail_stop_substitute_unreconstructable(spec.boundary, spec.method_name, &reason)
        }
        Reconstructed::NoValue => fail_stop_substitute_miss(spec.boundary, spec.method_name),
    }
}

/// The ONE replay-facing seam the boundary macro calls.
///
/// Recording captures raw observations; replay performs all interpretation
/// (design §1). This function owns ALL of the run/skip/shadow/record control
/// flow internally, so the macro emits a single mode-agnostic shape and names
/// ZERO replay-only operations. Removing every replay hook would leave this a
/// plain "run + (maybe) record" function and change the macro's emitted tokens
/// by zero.
///
/// The four closures the macro supplies:
/// - `args` — LAZY structured-args serialization. NOT evaluated when the hook
///   is inactive, preserving the zero-overhead fast path
///   (`start_boundary_event_lazy`'s laziness, design §3 / major #5).
/// - `run` — the real boundary block.
/// - `reconstruct` — answers BOTH halves of a Substitute lookup, taking a
///   [`ReconstructInput`]. On a HIT it rebuilds `T` from the recorded JSON,
///   returning [`Reconstructed::Value`] or [`Reconstructed::Failed`]. On a MISS
///   it either derives a value from the query ([`Reconstructed::Synthesized`])
///   or declines ([`Reconstructed::NoValue`]). Both `Failed` and `NoValue`
///   fail-stop, AFTER the observation is emitted.
/// - `extract` — the lossless result image AND the `is_error` flag, as the
///   existing record/shadow seams expect. Fidelity is fixed by the macro, not
///   chosen by a replay flag.
///
/// There is no separate `on_miss` parameter and no `_or_miss` twin. The miss
/// continuation is something the site RETURNS rather than a policy it declares
/// alongside, which is what lets the emitted observation record what actually
/// happened — see [`SubstituteOutcome`].
///
/// Internally this is implemented in terms of the recording event seam, the
/// two-phase substitute lifecycle, and the deprecated `execute_shadow_*` seams.
/// The outer branch is always the explicit [`RuntimeMode`], so record/no-op never
/// ask replay helpers for a verdict.
///
/// Control flow (all owned here, never named by the macro):
/// - **NoOp** → call the lazy record-only path, which runs `run()` and evaluates
///   `args` only if a standalone recorder is actually active.
/// - **Record** → call the same lazy record-only path; no replay lookup and no
///   execute-shadow lookup run in record mode.
/// - **Replay + Execute** → run `run()` only after an execute-shadow token is
///   returned, shadow-observe `extract(&out)`, and suppress the normal record.
/// - **Replay + Substitute** → resolve the baseline WITHOUT emitting, ask
///   `reconstruct`, emit the observation stamped with what it said, and only
///   then return the value or stop. `run()` is never called: live replay
///   execution is reserved for declared `Execute`.
///
/// This doc block used to sit two items away from the function it describes — a
/// plain `//` note between it and the code left it attached to
/// [`Reconstructed`], so `dispatch` rendered undocumented and the enum rendered
/// with the seam's control flow on top of its own.
/// The ONE replay-facing seam for sync boundaries.
///
/// `reconstruct` answers BOTH halves of a Substitute lookup — see
/// [`ReconstructInput`]. There is no separate `on_miss` parameter and no
/// `dispatch_or_miss` twin: a boundary that declares a miss value returns
/// [`Reconstructed::Synthesized`] from the miss arm, one that does not returns
/// [`Reconstructed::NoValue`], and the seam stops on the latter exactly as the
/// old default did.
///
/// `neutral` is the site's declaration that an error it recorded changed no
/// state, as a predicate over the rebuilt value. When it is `Some` and this
/// call's own recorded result is such an error, an `Execute` site returns that
/// error instead of re-running (see [`serves_recorded_error`]). The recorded
/// run's statement failed and wrote nothing; re-running it here could succeed
/// and write a row the recording never had, so serving the error is what keeps
/// the replay's state the recording's. `Substitute` sites ignore it.
pub fn dispatch_serving<T, A, F, C, R, O, S, P>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
    neutral: Option<P>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    F: FnOnce() -> T,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
    P: FnOnce(&T) -> bool,
{
    match runtime_mode() {
        RuntimeMode::Disabled | RuntimeMode::Record => {
            record_only_path(obs, args, run, reconstruct, extract, check)
        }
        RuntimeMode::Replay => {
            // Bind the structured args ONCE in replay mode. The same value feeds
            // the execute peek and the substitute lookup.
            let boundary_args: serde_json::Value = args();

            match crate::replay::replay_strategy_to_execute_mode(obs.spec.replay_strategy) {
                ExecuteMode::Execute => {
                    #[allow(deprecated)]
                    if let Some(token) = execute_shadow_peek_boundary(
                        obs.caller,
                        &obs.spec,
                        &boundary_args,
                        Some(&obs.identity),
                    ) {
                        let token =
                            match serve_or_run(token, neutral, reconstruct, |token, served| {
                                shadow_observe_loud(
                                    obs.spec.boundary,
                                    obs.spec.method_name,
                                    || {
                                        #[allow(deprecated)]
                                        execute_shadow_observe_boundary(token, served);
                                    },
                                );
                            }) {
                                Ok(served) => return served,
                                Err(token) => token,
                            };
                        let out = run();
                        // Serialization of the live output runs UNGUARDED: a
                        // panicking `extract` is a code bug and must propagate —
                        // returning live output without an observation would
                        // silently under-report divergence. The unwind drops
                        // the token, which writes the call as cancelled.
                        let result_json = extract(&out).into().result;
                        shadow_observe_loud(obs.spec.boundary, obs.spec.method_name, || {
                            #[allow(deprecated)]
                            execute_shadow_observe_boundary(token, result_json);
                        });
                        return out;
                    }
                    fail_stop_execute_shadow_unavailable(obs.spec.boundary, obs.spec.method_name);
                }
                ExecuteMode::Lookup => substitute_lookup(
                    obs.caller,
                    &obs.spec,
                    &obs.identity,
                    obs.correlation_id.as_deref(),
                    boundary_args,
                    reconstruct,
                ),
            }
        }
    }
}

/// [`dispatch_serving`] for a site that declares no state-neutral error: it
/// always runs the boundary in execute mode.
pub fn dispatch<T, A, F, C, R, O, S>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    F: FnOnce() -> T,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    dispatch_serving(
        obs,
        args,
        run,
        reconstruct,
        extract,
        check,
        None::<fn(&T) -> bool>,
    )
}

/// What the round-trip check needs to know about a site, taken before the
/// record path consumes its spec.
#[derive(Clone, Copy)]
struct RoundTripSite {
    substitutes: bool,
    boundary: &'static str,
    method_name: &'static str,
}

impl RoundTripSite {
    fn of(spec: &BoundarySpec) -> Self {
        Self {
            substitutes: crate::replay::replay_strategy_to_execute_mode(spec.replay_strategy)
                == ExecuteMode::Lookup,
            boundary: spec.boundary,
            method_name: spec.method_name,
        }
    }
}

/// Rebuild the value this call just recorded, through the site's own
/// `reconstruct`, and compare it with the original — the property replay
/// depends on and nothing else checks.
///
/// The rebuild reads the capture back from its JSON TEXT, as replay reads it
/// from the tape: rebuilding from the in-memory value would hold, for example,
/// an `f64` that the text form does not reproduce. A capture whose text runs
/// past [`round_trip::MAX_CHECKED_BYTES`] is not checked: the serialisation
/// stops there, so the check's cost on the recording path is bounded.
fn round_trip_fidelity<T, C, S>(
    site: RoundTripSite,
    out: &T,
    output: &RecordedOutput,
    reconstruct: C,
    check: round_trip::RoundTrip<S>,
) -> Fidelity
where
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    if !site.substitutes || output.is_error {
        return Fidelity::Unverified;
    }
    let compare = match check {
        round_trip::RoundTrip::RecordOnly => return Fidelity::Opaque,
        round_trip::RoundTrip::Unverifiable => return Fidelity::Unverified,
        round_trip::RoundTrip::Check(compare) => compare,
    };
    let mut text = round_trip::BoundedText::new(round_trip::MAX_CHECKED_BYTES);
    if serde_json::to_writer(&mut text, &output.result).is_err() {
        return if text.overflowed() {
            Fidelity::Unverified
        } else {
            Fidelity::Opaque
        };
    }
    let Ok(as_read) = serde_json::from_slice::<serde_json::Value>(text.bytes()) else {
        return Fidelity::Opaque;
    };
    let rebuilt = {
        let _rebuilding = crate::auto::Rebuilding::enter();
        reconstruct(ReconstructInput::Hit(as_read))
    };
    match rebuilt {
        Reconstructed::Value(rebuilt) => match compare(out, &rebuilt) {
            round_trip::Comparison::Same => Fidelity::Lossless,
            round_trip::Comparison::Different => Fidelity::Lossy,
            round_trip::Comparison::Incomparable => Fidelity::Unverified,
        },
        Reconstructed::Synthesized(_) | Reconstructed::Failed(_) | Reconstructed::NoValue => {
            Fidelity::Opaque
        }
    }
}

/// Capture `out`, measure its round trip, and hand both to `emit`, inside the
/// recorder's panic firewall.
///
/// The measurement has a firewall of its own: a `reconstruct` or comparison
/// that panics is a site that does not rebuild, so it reads as opaque and the
/// event is still written, rather than taking the event with it.
///
/// A site that declares a codec and does not round-trip through it is a codec
/// bug. A debug build panics on it, outside the firewall, so every test that
/// records through it fails; that includes a debug-built service with
/// recording on. A release recorder only stamps it on the event: recording
/// never fails the service.
fn finish_round_tripped<T, R, O, C, S>(
    site: RoundTripSite,
    out: &T,
    extract: R,
    reconstruct: C,
    check: round_trip::RoundTrip<S>,
    emit: impl FnOnce(RecordedOutput, Fidelity),
) where
    R: FnOnce(&T) -> O,
    O: Into<RecordedOutput>,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    let checks = matches!(check, round_trip::RoundTrip::Check(_));
    let fidelity = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let output = extract(out).into();
        let fidelity = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            round_trip_fidelity(site, out, &output, reconstruct, check)
        }))
        .unwrap_or(Fidelity::Opaque);
        emit(output, fidelity);
        fidelity
    }))
    .ok();
    if cfg!(debug_assertions)
        && checks
        && matches!(fidelity, Some(Fidelity::Lossy | Fidelity::Opaque))
    {
        panic!(
            "deja: `{}::{}` does not round-trip through its own codec ({:?}): replay would \
             return a different value from the one this recording saw",
            site.boundary, site.method_name, fidelity
        );
    }
}

/// Whether an execute-shadow boundary should SERVE a recorded result instead of
/// re-running its statement.
///
/// An execute boundary re-runs so the replay's state evolves as the recording's
/// did. A recorded `Err` that changed no state has nothing to evolve, so
/// re-running it is not "evolving like the recording" — it is evolving
/// DIFFERENTLY from it. Measured on one self-replay: 40 origins where an INSERT
/// recorded as a unique-constraint violation replayed `Ok`, because the
/// per-correlation schema was seeded without the row that made it collide. The
/// reported divergence is the visible half; the damaging half is that the
/// replay then WROTE a row the recording never wrote, so every later statement
/// in that correlation ran against a different database.
///
/// Two conditions, and deja owns only the first.
///
/// The recorded envelope must say `Err`. That is `ResultCodec`'s own
/// discriminator, a shape deja defined, so reading it is not deja learning an
/// error taxonomy. A boundary whose codec writes no discriminator has no
/// opinion here and is left alone.
///
/// And the SITE must have declared that error class state-neutral. A unique
/// violation wrote nothing; a partially-applied statement did; a timeout or a
/// deadlock says nothing about state at all and re-running it is how a candidate
/// that no longer fails that way gets to show it. Only the site can tell these
/// apart — `UniqueViolation` is a driver concept — so the predicate is the
/// vendor's over its own error type and deja never inspects the error itself.
pub fn serves_recorded_error(recorded: &serde_json::Value, site_declares_neutral: bool) -> bool {
    site_declares_neutral
        && recorded.get("result").and_then(serde_json::Value::as_str) == Some("Err")
}

/// The resolution ranks a recorded error may be served from: a site the author
/// declared (1) or the call's span path (2). Both find this call by where it
/// is. An unlocated match (3) can hand one call another call's recorded value,
/// and a served error is never compared afterwards, so a wrong one would go
/// unseen. Anything else, no resolution included, runs the boundary.
const SERVING_RANKS: [u8; 2] = [1, 2];

/// Serve this call's own recorded error instead of running the boundary, when
/// the site declared it state-neutral; otherwise hand the token back to run.
///
/// Reads only the row the execute peek already resolved for THIS call through
/// its correlation, so nothing is borrowed from another request, and only when
/// the peek found it by the call's site ([`SERVING_RANKS`]). A recorded value
/// that does not rebuild, or that the site's predicate does not accept, falls
/// through to running the boundary, never to a fail-stop.
// The token already moved by value into the observer; handing it back moves it
// once more, where boxing it would allocate on every executed call.
#[allow(clippy::result_large_err)]
fn serve_or_run<T, C, P>(
    token: ExecuteShadowToken,
    neutral: Option<P>,
    reconstruct: C,
    emit: impl FnOnce(ExecuteShadowToken, serde_json::Value),
) -> Result<T, ExecuteShadowToken>
where
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    P: FnOnce(&T) -> bool,
{
    if !matches!(token.resolved_rank(), Some(rank) if SERVING_RANKS.contains(&rank)) {
        return Err(token);
    }
    let recorded = match token.recorded_result() {
        Some(recorded) if serves_recorded_error(recorded, neutral.is_some()) => recorded.clone(),
        _ => return Err(token),
    };
    let Some(neutral) = neutral else {
        return Err(token);
    };
    let rebuilt = {
        let _rebuilding = crate::auto::Rebuilding::enter();
        reconstruct(ReconstructInput::Hit(recorded.clone()))
    };
    match rebuilt {
        Reconstructed::Value(value) if neutral(&value) => {
            emit(token.served(), recorded);
            Ok(value)
        }
        _ => Err(token),
    }
}

/// The inactive / pure-record branch of [`dispatch`].
///
/// Split out so the inactive fast path stays trivially the same shape as the
/// pre-`dispatch` lazy record seam: `args` is handed to
/// `start_boundary_event_lazy`, which evaluates it ONLY when the recording hook
/// is active. When nothing is recording, the hook short-circuits before `args`
/// runs, so the inactive path serializes no arguments.
fn record_only_path<T, A, F, C, R, O, S>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    F: FnOnce() -> T,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    let site = RoundTripSite::of(&obs.spec);
    let event = start_boundary_event_lazy_with_state(
        obs.caller,
        obs.spec,
        obs.correlation_id,
        args,
        Some(obs.identity),
        obs.state_capture,
    );
    let out = run();
    if let Some((hook, event)) = event {
        finish_round_tripped(
            site,
            &out,
            &extract,
            reconstruct,
            check,
            |output, fidelity| {
                event
                    .with_fidelity(fidelity)
                    .finish_recorded(&*hook, output);
            },
        );
    }
    out
}

async fn record_only_path_async<T, A, Fut, F, C, R, O, S>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    Fut: std::future::Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    let site = RoundTripSite::of(&obs.spec);
    let event = start_boundary_event_lazy_with_state(
        obs.caller,
        obs.spec,
        obs.correlation_id,
        args,
        Some(obs.identity),
        obs.state_capture,
    );
    let out = run().await;
    if let Some((hook, event)) = event {
        finish_round_tripped(
            site,
            &out,
            &extract,
            reconstruct,
            check,
            |output, fidelity| {
                event
                    .with_fidelity(fidelity)
                    .finish_recorded(&*hook, output);
            },
        );
    }
    out
}

/// Async twin of [`dispatch`] for `async fn` (and boxed-future) boundaries.
///
/// Identical control flow to [`dispatch`]; the only difference is that `run`
/// yields a future that is awaited to produce `T`, so the recording / shadow
/// observation happens AFTER the real future resolves. The boundary macro emits
/// this for `async fn` bodies and for `future = "boxed"` bodies (wrapping the
/// returned `T` in `Box::pin`). See [`dispatch`] for the full rationale.
///
/// The Substitute arm is shared verbatim with the sync seam
/// (`substitute_lookup`): it never awaits, so there is exactly ONE copy of the
/// emit-before-stop ordering the observation's honesty depends on.
#[allow(deprecated)] // implemented in terms of the deprecated seams it subsumes
pub async fn dispatch_async_serving<T, A, Fut, F, C, R, O, S, P>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
    neutral: Option<P>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    Fut: Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
    P: FnOnce(&T) -> bool,
{
    match runtime_mode() {
        RuntimeMode::Disabled | RuntimeMode::Record => {
            record_only_path_async(obs, args, run, reconstruct, extract, check).await
        }
        RuntimeMode::Replay => {
            let boundary_args: serde_json::Value = args();

            match crate::replay::replay_strategy_to_execute_mode(obs.spec.replay_strategy) {
                ExecuteMode::Execute => {
                    if let Some(token) = execute_shadow_peek_boundary(
                        obs.caller,
                        &obs.spec,
                        &boundary_args,
                        Some(&obs.identity),
                    ) {
                        let token =
                            match serve_or_run(token, neutral, reconstruct, |token, served| {
                                shadow_observe_loud(
                                    obs.spec.boundary,
                                    obs.spec.method_name,
                                    || {
                                        #[allow(deprecated)]
                                        execute_shadow_observe_boundary(token, served);
                                    },
                                );
                            }) {
                                Ok(served) => return served,
                                Err(token) => token,
                            };
                        let out = run().await;
                        // Serialization of the live output runs UNGUARDED: a
                        // panicking `extract` is a code bug and must propagate —
                        // returning live output without an observation would
                        // silently under-report divergence. The unwind drops
                        // the token, which writes the call as cancelled.
                        let result_json = extract(&out).into().result;
                        shadow_observe_loud(obs.spec.boundary, obs.spec.method_name, || {
                            #[allow(deprecated)]
                            execute_shadow_observe_boundary(token, result_json);
                        });
                        return out;
                    }
                    fail_stop_execute_shadow_unavailable(obs.spec.boundary, obs.spec.method_name);
                }
                ExecuteMode::Lookup => substitute_lookup(
                    obs.caller,
                    &obs.spec,
                    &obs.identity,
                    obs.correlation_id.as_deref(),
                    boundary_args,
                    reconstruct,
                ),
            }
        }
    }
}

/// [`dispatch_async_serving`] for a site that declares no state-neutral error: it
/// always runs the boundary in execute mode.
pub async fn dispatch_async<T, A, Fut, F, C, R, O, S>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    Fut: Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    dispatch_async_serving(
        obs,
        args,
        run,
        reconstruct,
        extract,
        check,
        None::<fn(&T) -> bool>,
    )
    .await
}

/// [`dispatch_async_serving`] for a site whose return value can only be read by
/// consuming it (an HTTP response body).
///
/// `read` consumes the value and hands it back rebuilt, with what it read or
/// why reading failed; it is the one step outside the recorder's panic
/// firewall, because a panic there has already consumed the value. `record`
/// turns what was read into tape JSON inside the firewall, so a panic there
/// drops the event, not the request. Both run only when this call is recorded
/// or shadow-observed in replay; an inactive or sampled-out call returns the
/// value untouched.
#[allow(deprecated)] // implemented in terms of the deprecated seams it subsumes
#[allow(clippy::too_many_arguments)]
pub async fn owned_dispatch_async<T, A, Fut, F, C, K, KF, Rd, W, S, P>(
    obs: CrossingObservation,
    args: A,
    run: F,
    reconstruct: C,
    read: K,
    record: W,
    check: round_trip::RoundTrip<S>,
    neutral: Option<P>,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    Fut: Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    K: FnOnce(T) -> KF,
    KF: Future<Output = (T, Result<Rd, String>)>,
    W: FnOnce(Rd, &T) -> (serde_json::Value, bool),
    S: FnOnce(&T, &T) -> round_trip::Comparison,
    P: FnOnce(&T) -> bool,
{
    match runtime_mode() {
        RuntimeMode::Disabled | RuntimeMode::Record => {
            let site = RoundTripSite::of(&obs.spec);
            let event = start_boundary_event_lazy_with_state(
                obs.caller,
                obs.spec,
                obs.correlation_id,
                args,
                Some(obs.identity),
                obs.state_capture,
            );
            let out = run().await;
            let Some((hook, event)) = event else {
                return out;
            };
            let (value, read) = read(out).await;
            match read {
                Ok(read) => finish_round_tripped(
                    site,
                    &value,
                    move |value: &T| record(read, value),
                    reconstruct,
                    check,
                    |output, fidelity| {
                        event
                            .with_fidelity(fidelity)
                            .finish_recorded(&*hook, output);
                    },
                ),
                Err(reason) => {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        event.with_fidelity(Fidelity::Opaque).finish_recorded(
                            &*hook,
                            RecordedOutput::from((unreadable_capture(&reason), false)),
                        );
                    }));
                }
            }
            value
        }
        RuntimeMode::Replay => {
            let boundary_args: serde_json::Value = args();

            match crate::replay::replay_strategy_to_execute_mode(obs.spec.replay_strategy) {
                ExecuteMode::Execute => {
                    if let Some(token) = execute_shadow_peek_boundary(
                        obs.caller,
                        &obs.spec,
                        &boundary_args,
                        Some(&obs.identity),
                    ) {
                        let token =
                            match serve_or_run(token, neutral, reconstruct, |token, served| {
                                shadow_observe_loud(
                                    obs.spec.boundary,
                                    obs.spec.method_name,
                                    || {
                                        #[allow(deprecated)]
                                        execute_shadow_observe_boundary(token, served);
                                    },
                                );
                            }) {
                                Ok(served) => return served,
                                Err(token) => token,
                            };
                        let out = run().await;
                        // Unguarded, as in `dispatch_async_serving`.
                        let (out, read) = read(out).await;
                        let result_json = match read {
                            Ok(read) => record(read, &out).0,
                            Err(reason) => unreadable_capture(&reason),
                        };
                        shadow_observe_loud(obs.spec.boundary, obs.spec.method_name, || {
                            #[allow(deprecated)]
                            execute_shadow_observe_boundary(token, result_json);
                        });
                        return out;
                    }
                    fail_stop_execute_shadow_unavailable(obs.spec.boundary, obs.spec.method_name);
                }
                ExecuteMode::Lookup => substitute_lookup(
                    obs.caller,
                    &obs.spec,
                    &obs.identity,
                    obs.correlation_id.as_deref(),
                    boundary_args,
                    reconstruct,
                ),
            }
        }
    }
}

fn unreadable_capture(reason: &str) -> serde_json::Value {
    serde_json::json!({ "captured": false, "reason": reason })
}

/// The reason a row whose value could not be read carries, so a replay hit on
/// it names that cause instead of reading as a codec bug.
pub fn unreadable_capture_reason(recorded: &serde_json::Value) -> Option<&str> {
    if recorded.get("captured") != Some(&serde_json::Value::Bool(false)) {
        return None;
    }
    recorded.get("reason").and_then(serde_json::Value::as_str)
}

// ---------------------------------------------------------------------------
// Hook-parameterized seam (`dispatch_with_hook` / `_async`) for the delegate path
// ---------------------------------------------------------------------------

/// Matching inputs for the per-instance delegate seam.
///
/// The delegate path (the `delegate_<trait>!` macros) records against a hook
/// INJECTED into the wrapper (`self.$hook`), not the process-global hook the
/// boundary macro's [`dispatch`] uses. So the delegate's seam carries an
/// explicit `&dyn DejaHook` plus the full [`BoundarySpec`] that describes both
/// the matching tuple and any declared replay semantics. Like
/// [`CrossingObservation`], this carries no replay verdict — replay still reads
/// the spec under the active hook's runtime mode.
pub struct DelegateObservation<'a> {
    /// The injected hook to record / replay through.
    pub hook: &'a dyn DejaHook,
    /// Boundary identity plus declared replay semantics.
    pub spec: BoundarySpec,
    /// `#[track_caller]` invocation address.
    pub caller: &'static Location<'static>,
    /// Call-site identity; `occurrence` allocated ONCE by the caller.
    pub identity: CallsiteIdentity,
    /// Decorator `self`/inner type context recorded on the event.
    pub receiver: Option<serde_json::Value>,
}

/// Sync per-instance delegate seam. Collapses the delegate macro's three
/// duplicated arms (execute / replay / record) into ONE call that owns all of
/// the run/skip/shadow/record control flow, so the delegate macro names no
/// replay-only operation.
///
/// Identical semantics to the pre-`dispatch` delegate expansion, but routed
/// through the injected `obs.hook` rather than the global hook. See [`dispatch`]
/// for the control-flow contract; the only difference is the hook source and
/// that the record path goes through [`EventBuilder`] directly (to attach the
/// `receiver`) inside a panic firewall.
///
/// `args` is the ALREADY-SERIALIZED args image. Unlike [`dispatch`], the delegate
/// keeps its `if !is_active` fast path in the macro (so args are still NOT
/// serialized when the hook is inactive — the delegate's async methods desugar to
/// a returned `Box::pin` future into which both args and the run block would have
/// to be moved, which forbids a borrowing args thunk; the macro therefore
/// computes args eagerly only on the active path, exactly as before). Once called,
/// this seam branches solely on the injected hook's [`RuntimeMode`].
pub fn dispatch_with_hook_serving<T, F, C, R, O, S, P>(
    obs: DelegateObservation<'_>,
    args: serde_json::Value,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
    neutral: Option<P>,
) -> T
where
    F: FnOnce() -> T,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
    P: FnOnce(&T) -> bool,
{
    match obs.hook.process_mode() {
        RuntimeMode::Disabled => run(),
        // process_mode ROUTES; capture_verdict GATES the emit. A sampled-out
        // recorder (no/Skip decision, or a dead sink) runs live without recording
        // — the per-request gate lives here, never in process_mode.
        RuntimeMode::Record => {
            if obs.hook.capture_verdict().should_capture() {
                delegate_record_path(obs, args, run, reconstruct, extract, check)
            } else {
                run()
            }
        }
        RuntimeMode::Replay => {
            let boundary_args = args;
            match crate::replay::replay_strategy_to_execute_mode(obs.spec.replay_strategy) {
                ExecuteMode::Execute => {
                    if let Some(token) = obs.hook.execute_shadow_peek(ReplayLookup {
                        boundary: obs.spec.boundary,
                        trait_name: obs.spec.trait_name,
                        method_name: obs.spec.method_name,
                        args: &boundary_args,
                        callsite_identity: Some(&obs.identity),
                        caller_location: Some(obs.caller),
                    }) {
                        let token =
                            match serve_or_run(token, neutral, reconstruct, |token, served| {
                                shadow_observe_loud(
                                    obs.spec.boundary,
                                    obs.spec.method_name,
                                    || {
                                        obs.hook.execute_shadow_observe(token, served);
                                    },
                                );
                            }) {
                                Ok(served) => return served,
                                Err(token) => token,
                            };
                        let out = run();
                        // Serialization runs UNGUARDED (a panicking `extract` is a
                        // code bug and must propagate); only the delegate observer
                        // is firewalled, loudly — same invariant as `dispatch`:
                        // no live return without an observation.
                        let result_json = extract(&out).into().result;
                        shadow_observe_loud(obs.spec.boundary, obs.spec.method_name, || {
                            obs.hook.execute_shadow_observe(token, result_json);
                        });
                        return out;
                    }
                    fail_stop_execute_shadow_unavailable(obs.spec.boundary, obs.spec.method_name);
                }
                ExecuteMode::Lookup => {
                    // Two-phase against the INJECTED hook, then the shared
                    // decision: the delegate path gets the same observed outcome
                    // and the same emit-before-stop ordering as the global seam.
                    let peek = obs.hook.substitute_peek(ReplayLookup {
                        boundary: obs.spec.boundary,
                        trait_name: obs.spec.trait_name,
                        method_name: obs.spec.method_name,
                        args: &boundary_args,
                        callsite_identity: Some(&obs.identity),
                        caller_location: Some(obs.caller),
                    });
                    substitute_decide(
                        &obs.spec,
                        &obs.identity,
                        // The delegate observation carries no explicit
                        // correlation; the ambient fallback inside applies.
                        None,
                        peek,
                        boundary_args,
                        reconstruct,
                        |token, outcome| obs.hook.substitute_observe(token, outcome),
                    )
                }
            }
        }
    }
}

/// [`dispatch_with_hook_serving`] for a site that declares no state-neutral error: it
/// always runs the boundary in execute mode.
pub fn dispatch_with_hook<T, F, C, R, O, S>(
    obs: DelegateObservation<'_>,
    args: serde_json::Value,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    F: FnOnce() -> T,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    dispatch_with_hook_serving(
        obs,
        args,
        run,
        reconstruct,
        extract,
        check,
        None::<fn(&T) -> bool>,
    )
}

/// Async twin of [`dispatch_with_hook`] for `async` delegate methods (which the
/// macro returns as `Pin<Box<dyn Future>>`). The `run` thunk yields the inner
/// future; the macro wraps the whole call in `Box::pin`. `args` is the
/// already-serialized image (see [`dispatch_with_hook`] for why the delegate
/// computes it eagerly on the active path).
pub async fn dispatch_async_with_hook_serving<T, Fut, F, C, R, O, S, P>(
    obs: DelegateObservation<'_>,
    args: serde_json::Value,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
    neutral: Option<P>,
) -> T
where
    Fut: Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
    P: FnOnce(&T) -> bool,
{
    match obs.hook.process_mode() {
        RuntimeMode::Disabled => run().await,
        // process_mode ROUTES; capture_verdict GATES the emit (see the sync path).
        RuntimeMode::Record => {
            if obs.hook.capture_verdict().should_capture() {
                delegate_record_path_async(obs, args, run, reconstruct, extract, check).await
            } else {
                run().await
            }
        }
        RuntimeMode::Replay => {
            let boundary_args = args;
            match crate::replay::replay_strategy_to_execute_mode(obs.spec.replay_strategy) {
                ExecuteMode::Execute => {
                    if let Some(token) = obs.hook.execute_shadow_peek(ReplayLookup {
                        boundary: obs.spec.boundary,
                        trait_name: obs.spec.trait_name,
                        method_name: obs.spec.method_name,
                        args: &boundary_args,
                        callsite_identity: Some(&obs.identity),
                        caller_location: Some(obs.caller),
                    }) {
                        let token =
                            match serve_or_run(token, neutral, reconstruct, |token, served| {
                                shadow_observe_loud(
                                    obs.spec.boundary,
                                    obs.spec.method_name,
                                    || {
                                        obs.hook.execute_shadow_observe(token, served);
                                    },
                                );
                            }) {
                                Ok(served) => return served,
                                Err(token) => token,
                            };
                        let out = run().await;
                        // Serialization runs UNGUARDED (a panicking `extract` is a
                        // code bug and must propagate); only the delegate observer
                        // is firewalled, loudly — same invariant as `dispatch`:
                        // no live return without an observation.
                        let result_json = extract(&out).into().result;
                        shadow_observe_loud(obs.spec.boundary, obs.spec.method_name, || {
                            obs.hook.execute_shadow_observe(token, result_json);
                        });
                        return out;
                    }
                    fail_stop_execute_shadow_unavailable(obs.spec.boundary, obs.spec.method_name);
                }
                ExecuteMode::Lookup => {
                    // Two-phase against the INJECTED hook, then the shared
                    // decision: the delegate path gets the same observed outcome
                    // and the same emit-before-stop ordering as the global seam.
                    let peek = obs.hook.substitute_peek(ReplayLookup {
                        boundary: obs.spec.boundary,
                        trait_name: obs.spec.trait_name,
                        method_name: obs.spec.method_name,
                        args: &boundary_args,
                        callsite_identity: Some(&obs.identity),
                        caller_location: Some(obs.caller),
                    });
                    substitute_decide(
                        &obs.spec,
                        &obs.identity,
                        // The delegate observation carries no explicit
                        // correlation; the ambient fallback inside applies.
                        None,
                        peek,
                        boundary_args,
                        reconstruct,
                        |token, outcome| obs.hook.substitute_observe(token, outcome),
                    )
                }
            }
        }
    }
}

/// [`dispatch_async_with_hook_serving`] for a site that declares no state-neutral error: it
/// always runs the boundary in execute mode.
pub async fn dispatch_async_with_hook<T, Fut, F, C, R, O, S>(
    obs: DelegateObservation<'_>,
    args: serde_json::Value,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    Fut: Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    dispatch_async_with_hook_serving(
        obs,
        args,
        run,
        reconstruct,
        extract,
        check,
        None::<fn(&T) -> bool>,
    )
    .await
}

fn delegate_record_path<T, F, C, R, O, S>(
    obs: DelegateObservation<'_>,
    boundary_args: serde_json::Value,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    F: FnOnce() -> T,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    let site = RoundTripSite::of(&obs.spec);
    let builder = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        EventBuilder::start_with_receiver(
            obs.hook,
            obs.spec.boundary,
            obs.spec.trait_name,
            obs.spec.method_name,
            obs.caller,
            obs.receiver,
            boundary_args,
        )
        .with_semantics(obs.spec.semantics())
        .with_callsite_identity(obs.identity)
    }))
    .ok();
    let out = run();
    if let Some(builder) = builder {
        finish_round_tripped(
            site,
            &out,
            &extract,
            reconstruct,
            check,
            |output, fidelity| {
                builder
                    .with_fidelity(fidelity)
                    .finish_recorded(obs.hook, output);
            },
        );
    }
    out
}

async fn delegate_record_path_async<T, Fut, F, C, R, O, S>(
    obs: DelegateObservation<'_>,
    boundary_args: serde_json::Value,
    run: F,
    reconstruct: C,
    extract: R,
    check: round_trip::RoundTrip<S>,
) -> T
where
    Fut: std::future::Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(ReconstructInput<'_>) -> Reconstructed<T>,
    R: Fn(&T) -> O,
    O: Into<RecordedOutput>,
    S: FnOnce(&T, &T) -> round_trip::Comparison,
{
    let site = RoundTripSite::of(&obs.spec);
    let builder = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        EventBuilder::start_with_receiver(
            obs.hook,
            obs.spec.boundary,
            obs.spec.trait_name,
            obs.spec.method_name,
            obs.caller,
            obs.receiver,
            boundary_args,
        )
        .with_semantics(obs.spec.semantics())
        .with_callsite_identity(obs.identity)
    }))
    .ok();
    let out = run().await;
    if let Some(builder) = builder {
        finish_round_tripped(
            site,
            &out,
            &extract,
            reconstruct,
            check,
            |output, fidelity| {
                builder
                    .with_fidelity(fidelity)
                    .finish_recorded(obs.hook, output);
            },
        );
    }
    out
}

fn start_boundary_event(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: serde_json::Value,
    identity: Option<CallsiteIdentity>,
) -> Option<(Arc<RecordingHook>, EventBuilder)> {
    start_boundary_event_lazy_with_state(caller, spec, correlation_id, || args, identity, None)
}

pub fn start_boundary_event_lazy<A>(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: A,
    identity: Option<CallsiteIdentity>,
) -> Option<(Arc<RecordingHook>, EventBuilder)>
where
    A: FnOnce() -> serde_json::Value,
{
    start_boundary_event_lazy_with_state(caller, spec, correlation_id, args, identity, None)
}

fn start_boundary_event_lazy_with_state<A>(
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: A,
    identity: Option<CallsiteIdentity>,
    state_capture: Option<StateCapture>,
) -> Option<(Arc<RecordingHook>, EventBuilder)>
where
    A: FnOnce() -> serde_json::Value,
{
    let hook = global_hook_from_env()?;
    start_boundary_event_lazy_with_hook(
        hook,
        caller,
        spec,
        correlation_id,
        args,
        identity,
        state_capture,
    )
}

fn start_boundary_event_lazy_with_hook<A>(
    hook: Arc<RecordingHook>,
    caller: &'static Location<'static>,
    spec: BoundarySpec,
    correlation_id: Option<String>,
    args: A,
    identity: Option<CallsiteIdentity>,
    state_capture: Option<StateCapture>,
) -> Option<(Arc<RecordingHook>, EventBuilder)>
where
    A: FnOnce() -> serde_json::Value,
{
    if !hook.capture_verdict().should_capture() {
        return None;
    }
    // SHADOW GUARANTEE: `args()` invokes the caller's args thunk. On the
    // attribute-macro path that thunk just returns a value already materialized
    // eagerly at the call site (under the macro's own A3 `catch_unwind` firewall),
    // so the user `Serialize`/`Debug` impls have already run there; other callers
    // may pass a lazy serializer that runs those impls here. Either way the builder
    // setup may touch poisoned locks, so still catch any panic so a recording panic
    // can NEVER unwind into the real request; on panic we simply skip recording
    // this boundary and the caller proceeds with the real call.
    let semantics = spec.semantics();
    let event = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut event = EventBuilder::start_with_correlation_id(
            &*hook,
            spec.boundary,
            spec.trait_name,
            spec.method_name,
            caller,
            correlation_id,
            args(),
        )
        .with_semantics(semantics);
        if let Some(identity) = identity {
            event = event.with_callsite_identity(identity);
        }
        if let Some(state_capture) = state_capture {
            event = state_capture.apply_to(event);
        }
        event
    }))
    .ok()?;
    Some((hook, event))
}

pub fn finish_boundary_event<T, R, O>(
    event: Option<(Arc<RecordingHook>, EventBuilder)>,
    output: &T,
    result: R,
) where
    R: FnOnce(&T) -> O,
    O: Into<RecordedOutput>,
{
    // SHADOW GUARANTEE: result serialization + the sink enqueue run AFTER the real
    // call already produced `output`. Catch any panic so a recording failure can
    // never turn a successful request into a failed one — it just drops the event.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if let Some((hook, event)) = event {
            let output = result(output).into();
            event.finish_recorded(&*hook, output);
        }
    }));
}

/// Path to the semantic events file within an artifact directory.
pub fn semantic_events_path(artifact_dir: &Path) -> PathBuf {
    artifact_dir.join("semantic-events.jsonl")
}

// ---------------------------------------------------------------------------
// Artifact reader (for analysis and future replay)
// ---------------------------------------------------------------------------

/// Read all semantic events from a JSONL file.
pub fn read_events(artifact_dir: &Path) -> std::io::Result<Vec<BoundaryEvent>> {
    let path = semantic_events_path(artifact_dir);
    let content = std::fs::read_to_string(path)?;
    let mut events = Vec::new();
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }
        // The stream is tagged DejaRecords; other kinds (graph nodes) and
        // non-record lines (sink markers) are someone else's to read.
        if let Ok(DejaRecord::BoundaryEvent(event)) = serde_json::from_str::<DejaRecord>(line) {
            events.push(*event);
        }
    }
    Ok(events)
}

// ---------------------------------------------------------------------------
// Replay/deviation lookup
// ---------------------------------------------------------------------------

/// Replay match strictness for a recorded semantic event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplayConfidence {
    /// Same boundary, trait, method, call file, call line, and args.
    Exact,
    /// Same boundary, trait, method, call file, and args, but a different line.
    LineShifted,
    /// Same boundary, trait, method, call file, and line, but different args.
    ArgsChanged,
}

/// Query used to find a recorded semantic operation during replay analysis.
#[derive(Debug, Clone, Copy)]
pub struct ReplayQuery<'a> {
    pub correlation_id: Option<&'a str>,
    pub boundary: &'a str,
    pub trait_name: &'a str,
    pub method_name: &'a str,
    pub call_file: &'a str,
    pub call_line: u32,
    pub args: &'a serde_json::Value,
}

/// A replay/deviation match against a recorded event.
#[derive(Debug, Clone, Copy)]
pub struct ReplayMatch<'a> {
    pub event: &'a BoundaryEvent,
    pub confidence: ReplayConfidence,
    pub reason: &'static str,
}

/// In-memory index over recorded semantic events.
///
/// This is a diagnostic and matching primitive. It deliberately does not
/// implement `DejaHook` because returning typed application values from JSON is
/// boundary-specific work, not something the generic recorder can do safely.
#[derive(Debug, Clone)]
pub struct ReplayIndex {
    events: Vec<BoundaryEvent>,
}

impl ReplayIndex {
    pub fn new(events: Vec<BoundaryEvent>) -> Self {
        Self { events }
    }

    pub fn from_artifact_dir(artifact_dir: &Path) -> std::io::Result<Self> {
        read_events(artifact_dir).map(Self::new)
    }

    pub fn events(&self) -> &[BoundaryEvent] {
        &self.events
    }

    /// Find the best match for a replay query using a strict-to-loose cascade.
    pub fn find(&self, query: ReplayQuery<'_>) -> Option<ReplayMatch<'_>> {
        self.find_by(query, |event| {
            event.call_file == query.call_file
                && event.call_line == query.call_line
                && event.args == *query.args
        })
        .map(|event| ReplayMatch {
            event,
            confidence: ReplayConfidence::Exact,
            reason: "exact call-site and args match",
        })
        .or_else(|| {
            self.find_by(query, |event| {
                event.call_file == query.call_file && event.args == *query.args
            })
            .map(|event| ReplayMatch {
                event,
                confidence: ReplayConfidence::LineShifted,
                reason: "same call file and args, line shifted",
            })
        })
        .or_else(|| {
            self.find_by(query, |event| {
                event.call_file == query.call_file && event.call_line == query.call_line
            })
            .map(|event| ReplayMatch {
                event,
                confidence: ReplayConfidence::ArgsChanged,
                reason: "same call-site, args changed",
            })
        })
    }

    fn find_by(
        &self,
        query: ReplayQuery<'_>,
        predicate: impl Fn(&BoundaryEvent) -> bool,
    ) -> Option<&BoundaryEvent> {
        self.events.iter().find(|event| {
            correlation_matches(event, query.correlation_id)
                && event.boundary == query.boundary
                && event.trait_name == query.trait_name
                && event.method_name == query.method_name
                && predicate(event)
        })
    }

    /// Deterministic call-graph fingerprint for one correlation scope.
    ///
    /// The hash includes operation order, boundary, trait/method name, and call
    /// location. It is intended for change detection, not cryptographic use.
    pub fn call_graph_fingerprint(&self, correlation_id: Option<&str>) -> u64 {
        let mut hash = FNV_OFFSET_BASIS;
        for event in self
            .events
            .iter()
            .filter(|event| correlation_matches(event, correlation_id))
        {
            hash = fnv1a_u64(hash, event.request_sequence);
            hash = fnv1a_str(hash, &event.boundary);
            hash = fnv1a_str(hash, &event.trait_name);
            hash = fnv1a_str(hash, &event.method_name);
            hash = fnv1a_str(hash, &event.call_file);
            hash = fnv1a_u64(hash, event.call_line as u64);
            hash = fnv1a_u64(hash, event.call_column as u64);
        }
        hash
    }
}

fn correlation_matches(event: &BoundaryEvent, correlation_id: Option<&str>) -> bool {
    match correlation_id {
        Some(id) => event.correlation_id.as_deref() == Some(id),
        None => event.correlation_id.is_none(),
    }
}

pub(crate) const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

pub(crate) fn fnv1a_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

pub(crate) fn fnv1a_str(hash: u64, value: &str) -> u64 {
    let hash = fnv1a_bytes(hash, value.as_bytes());
    fnv1a_bytes(hash, &[0xff])
}

fn fnv1a_u64(hash: u64, value: u64) -> u64 {
    fnv1a_bytes(hash, &value.to_le_bytes())
}

/// Deterministic FNV-1a hash of a string, used to derive a stable
/// `CallsiteIdentity::syntax_hash` (rank-3 `Address::SyntacticHash`).
///
/// The boundary proc-macro replicates this exact algorithm at expansion time
/// to emit a `syntax_hash` literal from the boundary/component/operation
/// tuple; the hand-written DB boundary calls this at runtime. Using one shared,
/// version-stable algorithm guarantees the same input string always yields the
/// same hash regardless of rustc/syn version, so record and replay agree.
pub fn stable_callsite_hash(input: &str) -> u64 {
    fnv1a_str(FNV_OFFSET_BASIS, input)
}

// ---------------------------------------------------------------------------
// Metrics summary
// ---------------------------------------------------------------------------

/// Summary metrics from a recording session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordingMetrics {
    pub total_events: u64,
    pub correlated_events: u64,
    pub uncorrelated_events: u64,
    pub unique_correlation_ids: u64,
    pub unique_traits: u64,
    pub unique_methods: u64,
    pub unique_call_sites: u64,
    pub error_events: u64,
    pub boundaries: HashMap<String, u64>,
}

/// Compute metrics from a set of recorded events.
pub fn compute_metrics(events: &[BoundaryEvent]) -> RecordingMetrics {
    use std::collections::HashSet;

    let mut correlation_ids = HashSet::new();
    let mut traits = HashSet::new();
    let mut methods = HashSet::new();
    let mut call_sites = HashSet::new();
    let mut boundaries: HashMap<String, u64> = HashMap::new();
    let mut correlated = 0u64;
    let mut uncorrelated = 0u64;
    let mut errors = 0u64;

    for event in events {
        if let Some(ref id) = event.correlation_id {
            correlation_ids.insert(id.clone());
            correlated += 1;
        } else {
            uncorrelated += 1;
        }
        traits.insert(event.trait_name.clone());
        methods.insert(format!("{}::{}", event.trait_name, event.method_name));
        call_sites.insert(format!(
            "{}:{}:{}",
            event.call_file, event.call_line, event.call_column
        ));
        *boundaries.entry(event.boundary.clone()).or_insert(0) += 1;
        if event.is_error {
            errors += 1;
        }
    }

    RecordingMetrics {
        total_events: events.len() as u64,
        correlated_events: correlated,
        uncorrelated_events: uncorrelated,
        unique_correlation_ids: correlation_ids.len() as u64,
        unique_traits: traits.len() as u64,
        unique_methods: methods.len() as u64,
        unique_call_sites: call_sites.len() as u64,
        error_events: errors,
        boundaries,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use std::panic::Location;

    /// The round-trip comparator for a test about routing, not codecs.
    fn unchecked<T>() -> crate::round_trip::RoundTrip<fn(&T, &T) -> crate::round_trip::Comparison> {
        crate::round_trip::RoundTrip::Unverifiable
    }

    // -----------------------------------------------------------------------
    // DejaRecord — the one-stream wire shape (tag routes, fields stay flat).
    // -----------------------------------------------------------------------

    #[test]
    fn deja_record_wire_shape_is_flat_and_tagged() {
        let node = deja_core::ExecutionGraphNode {
            node_id: 7,
            global_sequence: 42,
            parent_id: Some(3),
            causal_parent_ids: vec![1],
            sequence: 5,
            correlation_id: Some("corr-x".to_owned()),
            recording_run_id: Some("run-x".to_owned()),
            span_name: "payment.request".to_owned(),
            target: "router".to_owned(),
            level: "INFO".to_owned(),
            fields: std::collections::BTreeMap::new(),
            started_ns: 10,
            closed_ns: Some(20),
        };
        let json = serde_json::to_value(DejaRecord::GraphNode(Box::new(node.clone()))).unwrap();
        // One flat object: the tag sits beside the node's own fields.
        assert_eq!(json["record_kind"], "graph_node");
        assert_eq!(json["node_id"], 7);
        assert_eq!(json["global_sequence"], 42);
        // A node states its own case, so scoping a graph is a filter on the key
        // everything else partitions by, not a join through an event that
        // happens to name the node.
        assert_eq!(json["correlation_id"], "corr-x");

        let back: DejaRecord = serde_json::from_value(json).unwrap();
        assert_eq!(back.global_sequence(), 42);
        match back {
            DejaRecord::GraphNode(n) => assert_eq!(*n, node),
            other => panic!("expected GraphNode, got {other:?}"),
        }
    }

    #[test]
    fn deja_record_boundary_event_round_trips_with_tag() {
        let event: BoundaryEvent = serde_json::from_value(serde_json::json!({
            "global_sequence": 9,
            "request_sequence": 1,
            "correlation_id": "c1",
            "timestamp_ns": 1,
            "boundary": "db",
            "trait_name": "T",
            "method_name": "m",
            "request": {}, "args": {},
            "response": {"ok": true}, "result": {"ok": true},
            "is_error": false,
            "duration_us": 5,
            "event_schema_version": CURRENT_EVENT_SCHEMA_VERSION,
            "provenance": "recorded",
            "recon": "lossless",
            "replay_strategy": "substitute",
            "call_file": "lib.rs",
            "call_line": 1,
            "call_column": 1,
        }))
        .expect("minimal boundary event");
        let json = serde_json::to_value(DejaRecord::BoundaryEvent(Box::new(event))).unwrap();
        assert_eq!(json["record_kind"], "boundary_event");
        assert_eq!(json["boundary"], "db");
        let back: DejaRecord = serde_json::from_value(json).unwrap();
        assert_eq!(back.global_sequence(), 9);
    }

    // -----------------------------------------------------------------------
    // Declarative boundary model (#28) — the `replay_strategy` knob serde + spec.
    // -----------------------------------------------------------------------

    #[test]
    fn replay_strategy_round_trips_through_serde() {
        for s in [ReplayStrategy::Execute, ReplayStrategy::Substitute] {
            let json = serde_json::to_string(&s).expect("ser");
            let back: ReplayStrategy = serde_json::from_str(&json).expect("de");
            assert_eq!(s, back, "ReplayStrategy round-trip for {s:?}");
        }
        // Wire spelling is snake_case.
        assert_eq!(
            serde_json::to_string(&ReplayStrategy::Execute).unwrap(),
            "\"execute\""
        );
        assert_eq!(
            serde_json::to_string(&ReplayStrategy::Substitute).unwrap(),
            "\"substitute\""
        );
    }

    /// Current event JSON must carry the replay knob; it round-trips with the
    /// dashboard-only label.
    #[test]
    fn semantic_event_carries_replay_strategy_on_current_wire() {
        let current = serde_json::json!({
            "global_sequence": 0, "request_sequence": 0, "correlation_id": null,
            "timestamp_ns": 0, "boundary": "redis", "trait_name": "T", "method_name": "get",
            "call_file": "x.rs", "call_line": 1, "call_column": 1,
            "request": [], "args": [], "response": null, "result": null,
            "is_error": false, "duration_us": 0,
            "event_schema_version": CURRENT_EVENT_SCHEMA_VERSION,
            "provenance": "recorded",
            "recon": "lossless",
            "replay_strategy": "execute",
            "kind": "redis"
        });
        let ev: BoundaryEvent = serde_json::from_value(current).expect("de current event");
        assert_eq!(ev.replay_strategy, ReplayStrategy::Execute);
        assert_eq!(ev.kind.as_deref(), Some("redis"));

        let json = serde_json::to_string(&ev).expect("ser");
        let back: BoundaryEvent = serde_json::from_str(&json).expect("de");
        assert_eq!(back.replay_strategy, ReplayStrategy::Execute);
        assert_eq!(back.kind.as_deref(), Some("redis"));
    }

    /// `BoundarySpec::new` is the default (`Substitute`, no label);
    /// `with_semantics` carries the knob and `semantics()` reflects it.
    #[test]
    fn boundary_spec_new_defaults_and_with_semantics_carries() {
        let plain = BoundarySpec::new("redis", "T", "get");
        assert_eq!(plain.semantics().kind, None);
        assert_eq!(plain.replay_strategy, ReplayStrategy::Substitute);

        let declared = BoundarySpec::with_semantics(
            "redis",
            "T",
            "get_key",
            BoundarySemantics {
                replay_strategy: ReplayStrategy::Execute,
                kind: Some("redis".to_string()),
                declaration: Some(BoundaryDeclaration::default().effect(EffectKind::Redis)),
            },
        );
        let s = declared.semantics();
        assert_eq!(s.kind.as_deref(), Some("redis"));
        assert_eq!(s.replay_strategy, ReplayStrategy::Execute);
        assert_eq!(
            s.declaration.as_ref().and_then(|d| d.effect),
            Some(EffectKind::Redis)
        );
    }

    #[test]
    fn now_ns_returns_reasonable_value() {
        let ts = now_ns();
        // Should be after 2024-01-01 (in nanoseconds)
        assert!(ts > 1_704_067_200_000_000_000);
    }

    #[test]
    fn recording_hook_sequences_atomically() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("hook");

        assert_eq!(hook.next_global_sequence(), 0);
        assert_eq!(hook.next_global_sequence(), 1);
        assert_eq!(hook.next_global_sequence(), 2);

        assert_eq!(hook.next_request_sequence(Some("req-1")), 0);
        assert_eq!(hook.next_request_sequence(Some("req-1")), 1);
        assert_eq!(hook.next_request_sequence(Some("req-2")), 0);
        assert_eq!(hook.next_request_sequence(Some("req-1")), 2);
    }

    #[test]
    fn recording_hook_mode_obeys_scoped_false_decision() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("hook");
        let correlation_id = "req-recording-hook-mode-off";

        deja_context::set_recording_decision(correlation_id, false);
        {
            let _guard = deja_context::enter_correlation_id(correlation_id);
            assert_eq!(hook.capture_verdict(), CaptureVerdict::SkipSampledOut);
        }
        deja_context::clear_recording_decision(correlation_id);
    }

    #[test]
    fn manual_record_helpers_skip_allocation_when_sampled_out() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = std::sync::Arc::new(RecordingHook::new(dir.path()).expect("hook"));
        let correlation_id = "req-boundary-helper-sampled-out";

        deja_context::set_recording_decision(correlation_id, false);
        {
            let _guard = deja_context::enter_correlation_id(correlation_id);
            let args_evaluated = std::cell::Cell::new(false);
            let event = start_boundary_event_lazy_with_hook(
                std::sync::Arc::clone(&hook),
                Location::caller(),
                BoundarySpec::new("unit", "T", "m"),
                Some(correlation_id.to_string()),
                || {
                    args_evaluated.set(true);
                    serde_json::json!({"unexpected": true})
                },
                None,
                None,
            );

            assert!(event.is_none());
            assert!(!args_evaluated.get());
            assert_eq!(hook.capture_verdict(), CaptureVerdict::SkipSampledOut);
            record_semantic_event_with_hook(
                std::sync::Arc::clone(&hook),
                "manual",
                "T",
                "record",
                serde_json::json!({"request": true}),
                serde_json::json!({"response": true}),
                false,
                Location::caller(),
            );
        }
        deja_context::clear_recording_decision(correlation_id);

        assert_eq!(hook.next_global_sequence(), 0);
        assert_eq!(hook.next_request_sequence(Some(correlation_id)), 0);
    }

    #[test]
    fn event_builder_roundtrip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("hook");

        // Simulate what generated delegation code does
        #[track_caller]
        fn simulate_call(hook: &RecordingHook) {
            let caller = Location::caller();
            let builder = EventBuilder::start(
                hook,
                "storage",
                "AddressInterface",
                "find_address_by_address_id",
                caller,
                serde_json::json!({"address_id": "addr_123"}),
            );
            builder.finish(
                hook,
                serde_json::json!({"id": "addr_123", "city": "Mumbai"}),
                false,
            );
        }

        simulate_call(&hook);
        simulate_call(&hook);

        // Flush and read back
        drop(hook);
        let events = read_events(dir.path()).expect("read");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].global_sequence, 0);
        assert_eq!(events[1].global_sequence, 1);
        assert_eq!(events[0].trait_name, "AddressInterface");
        assert_eq!(events[0].method_name, "find_address_by_address_id");
        assert_eq!(events[0].boundary, "storage");
        assert!(!events[0].is_error);
        assert!(events[0].call_file.contains("lib.rs"));
        // No role declared → none stamped, and a non-ingress boundary is not
        // an ingress root.
        assert_eq!(events[0].role, None);
        assert!(!events[0].is_ingress());
    }

    #[test]
    fn with_role_stamps_ingress_and_is_ingress_keeps_the_legacy_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("hook");
        let caller = Location::caller();
        EventBuilder::start(
            &hook,
            "grpc_incoming",
            "GrpcServer",
            "call",
            caller,
            serde_json::json!({"rpc": "/types.PaymentService/Authorize"}),
        )
        .with_role(ROLE_INGRESS)
        .finish(&hook, serde_json::json!({}), false);
        drop(hook);
        let events = read_events(dir.path()).expect("read");
        assert_eq!(events[0].role.as_deref(), Some("ingress"));
        assert!(events[0].is_ingress(), "self-described role marks ingress");

        // The legacy name keeps working with NO role — every pre-`role` tape.
        let legacy: BoundaryEvent = serde_json::from_str(
            r#"{"global_sequence":0,"request_sequence":0,"correlation_id":"c","timestamp_ns":1,
                "boundary":"http_incoming","trait_name":"RequestIdMiddleware","method_name":"call",
                "call_file":"request_id.rs","call_line":1,"call_column":1,"request":{},"args":{},
                "response":{},"result":{},"is_error":false,"duration_us":1,
                "event_schema_version":8,"provenance":"recorded","recon":"lossless",
                "replay_strategy":"substitute"}"#,
        )
        .expect("legacy event parses");
        assert_eq!(legacy.role, None);
        assert!(legacy.is_ingress(), "legacy http_incoming stays ingress");
    }

    #[test]
    fn finish_prefers_explicit_builder_captures_without_db_inference() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("hook");
        let caller = Location::caller();
        let explicit_args = serde_json::json!({
            "operation": "generic_find_one_core",
            "table": "users",
            "sql": "SELECT * FROM \"users\" WHERE \"user_id\" = $1",
            "inputs": ["inferred_user"]
        });
        let explicit_output = serde_json::json!({
            "version": 1,
            "result": "Ok",
            "value": {
                "user_id": "inferred_user",
                "merchant_id": "merch_ignored"
            },
            "type_name": "User"
        });
        let explicit_read = crate::replay::StateKey::DbRow {
            table: "users".to_owned(),
            key: vec![("user_id".to_owned(), "explicit_read_user".to_owned())],
        }
        .to_wire();
        let explicit_write = crate::replay::StateKey::DbRow {
            table: "users".to_owned(),
            key: vec![("user_id".to_owned(), "explicit_write_user".to_owned())],
        }
        .to_wire();
        let result_image = serde_json::json!({"image": "post"});
        let pre_image = serde_json::json!({"image": "pre"});

        EventBuilder::start(
            &hook,
            "db",
            "Execute",
            "generic_find_one_core",
            caller,
            serde_json::json!({"unused": true}),
        )
        .record_call_to(explicit_args.clone())
        .with_read_set(vec![explicit_read.clone()])
        .with_write_set(vec![explicit_write.clone()])
        .with_output(explicit_output.clone())
        .with_result_image(result_image.clone())
        .with_pre_image(pre_image.clone())
        .finish(&hook, serde_json::json!({ "value": "ignored" }), false);

        drop(hook);
        let events = read_events(dir.path()).expect("read");
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.request, explicit_args);
        assert_eq!(event.args, explicit_args);
        assert_eq!(event.response, explicit_output);
        assert_eq!(event.result, explicit_output);
        assert_eq!(
            event.read_set,
            vec![explicit_read],
            "DB-shaped args/result must not add inferred row keys"
        );
        assert_eq!(
            event.write_set,
            vec![explicit_write],
            "DB-shaped args/result must not add inferred row keys"
        );
        assert_eq!(event.result_image, Some(Payload::from(result_image)));
        assert_eq!(event.pre_image, Some(Payload::from(pre_image)));
        assert_eq!(
            event.value_digest,
            Some(value_digest_of(
                &event.args.to_value(),
                &event.result.to_value(),
            ))
        );
    }

    #[test]
    fn state_single_key_helpers_set_only_the_requested_side() {
        fn record_with(
            boundary: &'static str,
            method: &'static str,
            builder: impl FnOnce(EventBuilder) -> EventBuilder,
        ) -> BoundaryEvent {
            let dir = tempfile::tempdir().expect("tempdir");
            let hook = RecordingHook::new(dir.path()).expect("hook");
            let event = EventBuilder::start(
                &hook,
                boundary,
                "State",
                method,
                Location::caller(),
                serde_json::json!(["unused-call-key"]),
            );
            builder(event).finish(&hook, serde_json::json!("result"), false);
            drop(hook);
            read_events(dir.path())
                .expect("read")
                .into_iter()
                .next()
                .expect("event")
        }

        let read = record_with("db", "select_one", |event| {
            event.state_read_to("explicit-read")
        });
        assert_eq!(read.read_set, vec!["explicit-read"]);
        assert!(read.write_set.is_empty());

        let write = record_with("redis", "get_key", |event| {
            event.state_write_to("explicit-write")
        });
        assert!(write.read_set.is_empty());
        assert_eq!(write.write_set, vec!["explicit-write"]);
    }

    #[test]
    fn crossing_observation_state_capture_is_authoritative() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("hook");
        let obs = CrossingObservation::new(
            BoundarySpec::new("redis", "Redis", "get_key"),
            test_identity(),
            Location::caller(),
        )
        .state_write_to("explicit-write");

        let builder = EventBuilder::start(
            &hook,
            obs.spec.boundary,
            obs.spec.trait_name,
            obs.spec.method_name,
            obs.caller,
            serde_json::json!(["unused-read-key"]),
        );
        let builder = obs
            .state_capture
            .expect("observation state capture")
            .apply_to(builder);
        builder.finish(&hook, serde_json::json!("result"), false);

        drop(hook);
        let event = read_events(dir.path())
            .expect("read")
            .into_iter()
            .next()
            .expect("event");
        assert!(event.read_set.is_empty());
        assert_eq!(event.write_set, vec!["explicit-write"]);
    }

    /// `EventBuilder::finish` with no explicit builder captures stamps empty
    /// read/write sets while preserving the declared replay knob, kind, and
    /// entropy provenance.
    #[test]
    fn finish_stamps_empty_sets_and_the_replay_knob_without_explicit_capture() {
        fn record_one(
            dir: &std::path::Path,
            boundary: &'static str,
            method: &'static str,
            args: serde_json::Value,
            semantics: Option<BoundarySemantics>,
        ) -> BoundaryEvent {
            let hook = RecordingHook::new(dir).expect("hook");
            let caller = Location::caller();
            let mut b = EventBuilder::start(&hook, boundary, "T", method, caller, args);
            if let Some(s) = semantics {
                b = b.with_semantics(s);
            }
            b.finish(&hook, serde_json::json!("0.10"), false);
            drop(hook);
            let events = read_events(dir).expect("read");
            assert_eq!(events.len(), 1);
            events.into_iter().next().unwrap()
        }

        let d1 = tempfile::tempdir().unwrap();
        let declared = record_one(
            d1.path(),
            "redis",
            "get_key",
            serde_json::json!(["settlement_rate_default"]),
            Some(BoundarySemantics {
                replay_strategy: ReplayStrategy::Execute,
                kind: Some("redis".to_string()),
                declaration: Some(BoundaryDeclaration::default().effect(EffectKind::Redis)),
            }),
        );
        assert_eq!(declared.replay_strategy, ReplayStrategy::Execute);
        assert_eq!(declared.kind.as_deref(), Some("redis"));
        assert_eq!(
            declared.declaration.as_ref().and_then(|d| d.effect),
            Some(EffectKind::Redis)
        );
        assert!(declared.read_set.is_empty());
        assert!(declared.write_set.is_empty());

        let d2 = tempfile::tempdir().unwrap();
        let undeclared = record_one(
            d2.path(),
            "db",
            "select_one",
            serde_json::json!({ "operation": "select_one" }),
            None,
        );
        assert_eq!(undeclared.replay_strategy, ReplayStrategy::Substitute);
        assert_eq!(undeclared.kind, None);
        assert!(undeclared.read_set.is_empty());
        assert!(undeclared.write_set.is_empty());

        let d3 = tempfile::tempdir().unwrap();
        let id_ev = record_one(d3.path(), "id", "nonce", serde_json::json!([]), None);
        assert_eq!(id_ev.entropy_source.as_deref(), Some("id"));
        assert!(id_ev.read_set.is_empty() && id_ev.write_set.is_empty());

        let d4 = tempfile::tempdir().unwrap();
        let clock_ev = record_one(d4.path(), "time", "now", serde_json::json!([]), None);
        assert_eq!(clock_ev.entropy_source.as_deref(), Some("time"));
        assert!(clock_ev.read_set.is_empty() && clock_ev.write_set.is_empty());
    }

    #[test]
    fn finish_boundary_event_firewall_contains_a_panicking_serializer() {
        // SHADOW GUARANTEE: result serialization runs AFTER the real call, inside
        // the firewall in `finish_boundary_event`. A serializer that panics must be
        // contained — never allowed to turn a successful request into a failure.
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = std::sync::Arc::new(RecordingHook::new(dir.path()).expect("hook"));
        let event = EventBuilder::start(
            &*hook,
            "storage",
            "T",
            "m",
            Location::caller(),
            serde_json::json!({}),
        );
        // If the firewall were missing, this would unwind and fail the test.
        finish_boundary_event(
            Some((std::sync::Arc::clone(&hook), event)),
            &(),
            |_: &()| -> (serde_json::Value, bool) { panic!("serializer blew up") },
        );
        // Reached only because the panic was swallowed (the event is simply
        // dropped). The hook remains usable afterwards.
        assert!(hook.flush().is_ok());
    }

    #[test]
    fn value_digest_is_stable_and_folds_in_the_result() {
        let args = serde_json::json!(["settlement_rate_premium"]);
        let r1 = serde_json::json!("0.10");
        let r2 = serde_json::json!("0.20");
        // deterministic for the same (args, result)
        assert_eq!(value_digest_of(&args, &r1), value_digest_of(&args, &r1));
        // a changed RESULT changes the digest (so a value divergence is visible
        // even when args match) — this is the dataflow-hint property
        assert_ne!(value_digest_of(&args, &r1), value_digest_of(&args, &r2));
    }

    #[test]
    fn current_schema_events_round_trip_v8_fields_and_wire_names() {
        let event = BoundaryEvent {
            global_sequence: 1,
            request_sequence: 1,
            correlation_id: Some("c1".to_string()),
            timestamp_ns: 1_780_000_000_000_000_000u64,
            recording_run_id: Some("run-1".to_string()),
            graph_node_id: Some(7),
            tracing_span_id: Some(9),
            task_id: Some("detached-1".to_string()),
            parent_task_id: Some("root".to_string()),
            task_bucket: Some("detached-bucket-1".to_string()),
            bucket_id: Some("detached-bucket-1".to_string()),
            fork_seq: Some(1),
            boundary: "redis".to_string(),
            trait_name: "T".to_string(),
            method_name: "eu_settlement_read".to_string(),
            call_file: "x.rs".to_string(),
            call_line: 1,
            call_column: 1,
            receiver: None,
            request: serde_json::json!({"key": "settlement_rate_default"}).into(),
            args: serde_json::json!(["settlement_rate_default"]).into(),
            response: serde_json::json!("0.10").into(),
            result: serde_json::json!("0.10").into(),
            is_error: false,
            duration_us: 1,
            event_schema_version: CURRENT_EVENT_SCHEMA_VERSION,
            callsite_identity: None,
            provenance: Provenance::default(),
            fidelity: Fidelity::Structured,
            result_image: None,
            pre_image: None,
            read_set: vec!["settlement_rate_premium".to_string()],
            write_set: Vec::new(),
            value_digest: None,
            entropy_source: Some("id".to_string()),
            replay_strategy: ReplayStrategy::Execute,
            kind: Some("redis".to_string()),
            role: None,
            declaration: Some(
                BoundaryDeclaration::default()
                    .effect(EffectKind::Redis)
                    .operation(OperationKind::Read)
                    .returns(ReturnSemantics::Raw)
                    .codec(CodecRef::new("redis_raw_value")),
            ),
            raw_draw: None,
            end_timestamp_ns: Some(1_780_000_000_000_000_123u64),
        };

        let round: BoundaryEvent =
            serde_json::from_value(serde_json::to_value(&event).unwrap()).unwrap();
        assert_eq!(round.event_schema_version, CURRENT_EVENT_SCHEMA_VERSION);
        assert_eq!(round.read_set, vec!["settlement_rate_premium".to_string()]);
        assert_eq!(round.declaration, event.declaration);
        assert_eq!(round.entropy_source.as_deref(), Some("id"));
        assert_eq!(round.timestamp_ns, 1_780_000_000_000_000_000u64);
        assert_eq!(round.end_timestamp_ns, Some(1_780_000_000_000_000_123u64));
        assert_eq!(round.fidelity, Fidelity::Structured);
        assert_eq!(round.task_id.as_deref(), Some("detached-1"));
        assert_eq!(round.parent_task_id.as_deref(), Some("root"));
        assert_eq!(round.task_bucket.as_deref(), Some("detached-bucket-1"));
        assert_eq!(round.bucket_id.as_deref(), Some("detached-bucket-1"));
        assert_eq!(round.fork_seq, Some(1));

        let round_wire = serde_json::to_value(&round).unwrap();
        assert_eq!(
            round_wire.get("recon"),
            Some(&serde_json::json!("structured")),
            "fidelity wire name stays pinned to `recon`"
        );
        assert!(
            round_wire.get("fidelity").is_none(),
            "the Rust field name is not a wire alias"
        );
    }

    /// A verdict from a newer build reads as `Unknown` rather than failing the
    /// event, so the next verdict added never drops a tape's events on a
    /// reader that predates it.
    #[test]
    fn a_fidelity_this_build_does_not_know_still_reads() {
        let unknown: Fidelity =
            serde_json::from_value(serde_json::json!("a_verdict_from_the_future")).expect("reads");
        assert_eq!(unknown, Fidelity::Unknown);
        assert_eq!(
            serde_json::from_value::<Fidelity>(serde_json::json!("lossy")).expect("reads"),
            Fidelity::Lossy
        );
    }

    #[test]
    fn value_digest_parses_from_vector_stringified_u64() {
        // The Kafka→Vector→MinIO record pipeline stringifies u64 > i64::MAX (a
        // value_digest is an FNV-1a hash that routinely exceeds it). Such an
        // event MUST still deserialize — otherwise the renderer/kernel drop it
        // and replay coverage silently collapses (the bug that 401'd /payments).
        let big = 15_482_056_560_522_895_781u64; // > i64::MAX, as seen on disk
        let json = serde_json::json!({
            "global_sequence": 1, "request_sequence": 1, "correlation_id": "c1",
            "timestamp_ns": 1_780_000_000_000_000_000u64,
            "boundary": "db", "trait_name": "T", "method_name": "generic_filter",
            "call_file": "x.rs", "call_line": 1, "call_column": 1,
            "request": {}, "args": {}, "response": {}, "result": {},
            "is_error": false, "duration_us": 1,
            "event_schema_version": CURRENT_EVENT_SCHEMA_VERSION,
            "provenance": "recorded",
            "recon": "lossless",
            "replay_strategy": "substitute",
            "value_digest": big.to_string()  // STRINGIFIED, as Vector emits it
        });
        let ev: BoundaryEvent =
            serde_json::from_value(json).expect("stringified value_digest must parse");
        assert_eq!(ev.value_digest, Some(big));
        // and the bare-number form still works
        let ev2: BoundaryEvent = serde_json::from_value(serde_json::json!({
            "global_sequence": 2, "request_sequence": 1,
            "timestamp_ns": 0, "boundary": "db", "trait_name": "T",
            "method_name": "m", "call_file": "x", "call_line": 1, "call_column": 1,
            "request": {}, "args": {}, "response": {}, "result": {},
            "is_error": false, "duration_us": 0,
            "event_schema_version": CURRENT_EVENT_SCHEMA_VERSION,
            "provenance": "recorded",
            "recon": "lossless",
            "replay_strategy": "substitute",
            "value_digest": 42
        }))
        .unwrap();
        assert_eq!(ev2.value_digest, Some(42));
    }

    #[test]
    fn compute_metrics_from_events() {
        let events = vec![
            BoundaryEvent {
                global_sequence: 0,
                request_sequence: 0,
                correlation_id: Some("req-1".into()),
                timestamp_ns: now_ns(),
                recording_run_id: None,
                graph_node_id: None,
                tracing_span_id: None,
                task_id: Some(ROOT_TASK_ID.to_string()),
                parent_task_id: None,
                task_bucket: Some(ROOT_TASK_ID.to_string()),
                bucket_id: Some(ROOT_TASK_ID.to_string()),
                fork_seq: Some(0),
                boundary: "storage".into(),
                trait_name: "PaymentIntentInterface".into(),
                method_name: "find".into(),
                call_file: "payments.rs".into(),
                call_line: 42,
                call_column: 9,
                receiver: None,
                request: serde_json::json!({}).into(),
                args: serde_json::json!({}).into(),
                response: serde_json::json!({}).into(),
                result: serde_json::json!({}).into(),
                is_error: false,
                duration_us: 100,
                event_schema_version: CURRENT_EVENT_SCHEMA_VERSION,
                callsite_identity: None,
                provenance: Provenance::default(),
                fidelity: Fidelity::default(),
                result_image: None,
                pre_image: None,
                read_set: Vec::new(),
                write_set: Vec::new(),
                value_digest: None,
                entropy_source: None,
                replay_strategy: ReplayStrategy::default(),
                kind: None,
                role: None,
                declaration: None,
                raw_draw: None,
                end_timestamp_ns: None,
            },
            BoundaryEvent {
                global_sequence: 1,
                request_sequence: 0,
                correlation_id: None,
                timestamp_ns: now_ns(),
                recording_run_id: None,
                graph_node_id: None,
                tracing_span_id: None,
                task_id: Some(ROOT_TASK_ID.to_string()),
                parent_task_id: None,
                task_bucket: Some(ROOT_TASK_ID.to_string()),
                bucket_id: Some(ROOT_TASK_ID.to_string()),
                fork_seq: Some(0),
                boundary: "redis".into(),
                trait_name: "RedisPool".into(),
                method_name: "get_key".into(),
                call_file: "cache.rs".into(),
                call_line: 10,
                call_column: 5,
                receiver: None,
                request: serde_json::json!({}).into(),
                args: serde_json::json!({}).into(),
                response: serde_json::json!({"error": "not found"}).into(),
                result: serde_json::json!({"error": "not found"}).into(),
                is_error: true,
                duration_us: 50,
                event_schema_version: CURRENT_EVENT_SCHEMA_VERSION,
                callsite_identity: None,
                provenance: Provenance::default(),
                fidelity: Fidelity::default(),
                result_image: None,
                pre_image: None,
                read_set: Vec::new(),
                write_set: Vec::new(),
                value_digest: None,
                entropy_source: None,
                replay_strategy: ReplayStrategy::default(),
                kind: None,
                role: None,
                declaration: None,
                raw_draw: None,
                end_timestamp_ns: None,
            },
        ];

        let metrics = compute_metrics(&events);
        assert_eq!(metrics.total_events, 2);
        assert_eq!(metrics.correlated_events, 1);
        assert_eq!(metrics.uncorrelated_events, 1);
        assert_eq!(metrics.unique_correlation_ids, 1);
        assert_eq!(metrics.unique_traits, 2);
        assert_eq!(metrics.error_events, 1);
        assert_eq!(metrics.boundaries.get("storage"), Some(&1));
        assert_eq!(metrics.boundaries.get("redis"), Some(&1));
    }

    #[test]
    fn replay_index_uses_strict_to_loose_matching() {
        let events = vec![
            BoundaryEvent {
                global_sequence: 0,
                request_sequence: 0,
                correlation_id: Some("req-1".into()),
                timestamp_ns: now_ns(),
                recording_run_id: None,
                graph_node_id: None,
                tracing_span_id: None,
                task_id: Some(ROOT_TASK_ID.to_string()),
                parent_task_id: None,
                task_bucket: Some(ROOT_TASK_ID.to_string()),
                bucket_id: Some(ROOT_TASK_ID.to_string()),
                fork_seq: Some(0),
                boundary: "storage".into(),
                trait_name: "AddressInterface".into(),
                method_name: "find_address_by_address_id".into(),
                call_file: "payments.rs".into(),
                call_line: 42,
                call_column: 9,
                receiver: None,
                request: serde_json::json!({"address_id": "addr_1"}).into(),
                args: serde_json::json!({"address_id": "addr_1"}).into(),
                response: serde_json::json!({"ok": true}).into(),
                result: serde_json::json!({"ok": true}).into(),
                is_error: false,
                duration_us: 100,
                event_schema_version: CURRENT_EVENT_SCHEMA_VERSION,
                callsite_identity: None,
                provenance: Provenance::default(),
                fidelity: Fidelity::default(),
                result_image: None,
                pre_image: None,
                read_set: Vec::new(),
                write_set: Vec::new(),
                value_digest: None,
                entropy_source: None,
                replay_strategy: ReplayStrategy::default(),
                kind: None,
                role: None,
                declaration: None,
                raw_draw: None,
                end_timestamp_ns: None,
            },
            BoundaryEvent {
                global_sequence: 1,
                request_sequence: 1,
                correlation_id: Some("req-1".into()),
                timestamp_ns: now_ns(),
                recording_run_id: None,
                graph_node_id: None,
                tracing_span_id: None,
                task_id: Some(ROOT_TASK_ID.to_string()),
                parent_task_id: None,
                task_bucket: Some(ROOT_TASK_ID.to_string()),
                bucket_id: Some(ROOT_TASK_ID.to_string()),
                fork_seq: Some(0),
                boundary: "storage".into(),
                trait_name: "AddressInterface".into(),
                method_name: "find_address_by_address_id".into(),
                call_file: "payments.rs".into(),
                call_line: 50,
                call_column: 9,
                receiver: None,
                request: serde_json::json!({"address_id": "addr_2"}).into(),
                args: serde_json::json!({"address_id": "addr_2"}).into(),
                response: serde_json::json!({"ok": true}).into(),
                result: serde_json::json!({"ok": true}).into(),
                is_error: false,
                duration_us: 100,
                event_schema_version: CURRENT_EVENT_SCHEMA_VERSION,
                callsite_identity: None,
                provenance: Provenance::default(),
                fidelity: Fidelity::default(),
                result_image: None,
                pre_image: None,
                read_set: Vec::new(),
                write_set: Vec::new(),
                value_digest: None,
                entropy_source: None,
                replay_strategy: ReplayStrategy::default(),
                kind: None,
                role: None,
                declaration: None,
                raw_draw: None,
                end_timestamp_ns: None,
            },
        ];
        let index = ReplayIndex::new(events);

        let exact_args = serde_json::json!({"address_id": "addr_1"});
        let exact = index
            .find(ReplayQuery {
                correlation_id: Some("req-1"),
                boundary: "storage",
                trait_name: "AddressInterface",
                method_name: "find_address_by_address_id",
                call_file: "payments.rs",
                call_line: 42,
                args: &exact_args,
            })
            .expect("exact match");
        assert_eq!(exact.confidence, ReplayConfidence::Exact);

        let shifted = index
            .find(ReplayQuery {
                correlation_id: Some("req-1"),
                boundary: "storage",
                trait_name: "AddressInterface",
                method_name: "find_address_by_address_id",
                call_file: "payments.rs",
                call_line: 43,
                args: &exact_args,
            })
            .expect("line-shifted match");
        assert_eq!(shifted.confidence, ReplayConfidence::LineShifted);

        let changed_args = serde_json::json!({"address_id": "addr_changed"});
        let changed = index
            .find(ReplayQuery {
                correlation_id: Some("req-1"),
                boundary: "storage",
                trait_name: "AddressInterface",
                method_name: "find_address_by_address_id",
                call_file: "payments.rs",
                call_line: 42,
                args: &changed_args,
            })
            .expect("args-changed match");
        assert_eq!(changed.confidence, ReplayConfidence::ArgsChanged);

        assert_ne!(
            index.call_graph_fingerprint(Some("req-1")),
            FNV_OFFSET_BASIS
        );
    }

    // -----------------------------------------------------------------------
    // `dispatch` seam tests (all four cases via the hook-parameterized twin)
    //
    // The four control-flow cases live identically in `dispatch` (global hook)
    // and `dispatch_with_hook` (injected hook). The injected variant is what the
    // delegate path uses and is fully deterministic (no process-global OnceLock /
    // env state), so the four cases are exercised against it with an in-memory
    // fake `DejaHook`. A separate test covers the global `dispatch` inactive
    // fast-path (the one global case that needs no env mutation).
    // -----------------------------------------------------------------------

    /// In-memory fake hook with knobs to drive each `dispatch` case.
    /// Adapt a HIT-only reconstruct closure to the two-armed seam signature.
    ///
    /// `NoValue` on a miss reproduces the pre-synthesis default exactly (the
    /// seam fail-stops), so a fixture written before the miss arm existed keeps
    /// asserting what it always asserted.
    fn hit_only<T>(
        f: impl FnOnce(serde_json::Value) -> Reconstructed<T>,
    ) -> impl FnOnce(ReconstructInput<'_>) -> Reconstructed<T> {
        move |input| match input {
            ReconstructInput::Hit(recorded) => f(recorded),
            ReconstructInput::Miss(_) => Reconstructed::NoValue,
        }
    }

    // -----------------------------------------------------------------------
    // The Substitute outcome is OBSERVED, not declared
    //
    // These are the assertions the pre-synthesis tests structurally could not
    // make. While a declared `on_miss` always produced a value, declaration and
    // outcome could not disagree, so "the miss was stamped absorbed" passed
    // whichever of the two the seam read. `Reconstructed::NoValue` makes them
    // disagree, and every test below turns on that difference.
    // -----------------------------------------------------------------------

    /// A minimal pending observation, so a test can drive the decision half
    /// without a lookup table behind it.
    fn pending_observation(resolved: bool) -> crate::replay::ObservedCall {
        crate::replay::ObservedCall {
            correlation_id: None,
            boundary: "imc".to_string(),
            role: None,
            trait_name: "Comp".to_string(),
            method_name: "op".to_string(),
            args: serde_json::json!({"k": 1}),
            resolved,
            resolved_rank: None,
            resolved_locus: None,
            source_event_global_sequence: None,
            timestamp_ns: now_ns(),
            end_timestamp_ns: None,
            task_id: None,
            parent_task_id: None,
            task_bucket: None,
            bucket_id: None,
            fork_seq: 0,
            call_file: None,
            call_line: None,
            call_column: None,
            span_path: None,
            graph_node_id: None,
            synthesized: false,
            real_impl_will_fail: false,
            recorded_result: None,
            observed_result: None,
            provenance: Provenance::Recorded,
            seed_gap: false,
            absorbed: false,
            outcome: SubstituteOutcome::default(),
            arg_divergent: false,
            served_event_global_sequence: None,
            lookup_ordinal: None,
            cancelled: false,
        }
    }

    /// Run one Substitute decision and report what was emitted and what the
    /// seam returned. `None` for the value means the seam fail-stopped.
    fn drive(
        recorded: Option<serde_json::Value>,
        produce: impl FnOnce(ReconstructInput<'_>) -> Reconstructed<u64>,
    ) -> (Option<crate::replay::ObservedCall>, Option<u64>) {
        let emitted = std::sync::Arc::new(std::sync::Mutex::new(None));
        let sink = std::sync::Arc::clone(&emitted);
        let spec = BoundarySpec::new("imc", "Comp", "op");
        let identity = CallsiteIdentity {
            version: 1,
            source: CallsiteSource::SyntacticHash,
            id: None,
            scope: None,
            occurrence: 0,
            caller_function: None,
            lexical_path: None,
            syntax_hash: None,
            span_path: None,
            span_instance: None,
        };
        let peek = SubstitutePeek {
            token: Some(SubstituteToken::new(pending_observation(
                recorded.is_some(),
            ))),
            recorded,
        };

        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let returned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            substitute_decide(
                &spec,
                &identity,
                None,
                peek,
                serde_json::json!({"k": 1}),
                produce,
                move |token, outcome| {
                    *sink.lock().expect("emit lock") = Some(token.into_observed(outcome));
                },
            )
        }))
        .ok();
        std::panic::set_hook(previous);

        let observed = emitted.lock().expect("emit lock").clone();
        (observed, returned)
    }

    /// The stamped outcome is whatever the site's closure RETURNED.
    #[test]
    fn the_stamped_outcome_follows_the_reconstruct_return() {
        let hit = Some(serde_json::json!(7u64));

        let (observed, value) = drive(hit.clone(), |_| Reconstructed::Value(7));
        assert_eq!(value, Some(7), "a clean hit must return its rebuilt value");
        assert_eq!(
            observed.expect("emitted").outcome,
            SubstituteOutcome::Substituted
        );

        let (observed, value) = drive(None, |_| Reconstructed::Synthesized(42));
        assert_eq!(value, Some(42), "a synthesized miss must return its value");
        assert_eq!(
            observed.expect("emitted").outcome,
            SubstituteOutcome::Synthesized
        );

        let (observed, value) = drive(None, |_| Reconstructed::NoValue);
        assert_eq!(value, None, "a declined miss must stop the request");
        assert_eq!(
            observed.expect("emitted").outcome,
            SubstituteOutcome::Stopped
        );

        let (observed, value) = drive(hit, |_| Reconstructed::Failed("bad codec".into()));
        assert_eq!(
            value, None,
            "an unreconstructable hit must stop the request"
        );
        assert_eq!(
            observed.expect("emitted").outcome,
            SubstituteOutcome::Stopped
        );
    }

    /// THE ORDERING. A lookup that stops the request still emits its
    /// observation.
    ///
    /// This is the property that made it safe to defer the emission at all. The
    /// old seam emitted inside the lookup precisely because the two stopping
    /// arms below diverge, and an observation lost to the unwind would leave a
    /// killed request looking like one that never made the call — under-reporting
    /// divergence, which fail-stop replay must never do. Deferral is safe only
    /// because the SEAM owns both fail-stops and can emit before it panics; if
    /// anyone reorders those two statements, this test is what catches it.
    #[test]
    fn a_stopped_lookup_still_emits_its_observation() {
        for (label, recorded, produce) in [
            (
                "declined miss",
                None,
                Box::new(|_: ReconstructInput<'_>| Reconstructed::<u64>::NoValue)
                    as Box<dyn FnOnce(ReconstructInput<'_>) -> Reconstructed<u64>>,
            ),
            (
                "unreconstructable hit",
                Some(serde_json::json!(7u64)),
                Box::new(|_: ReconstructInput<'_>| Reconstructed::Failed("bad codec".into())),
            ),
        ] {
            let (observed, value) = drive(recorded, produce);
            assert_eq!(value, None, "{label}: precondition — this must fail-stop");
            let observed = observed.unwrap_or_else(|| {
                panic!(
                    "{label}: the observation must reach the sink BEFORE the seam \
                     panics, or a request the miss killed is indistinguishable from \
                     one that never made the call"
                )
            });
            assert_eq!(observed.outcome, SubstituteOutcome::Stopped, "{label}");
        }
    }

    /// A hit that stopped the request is now distinguishable from one that
    /// served it — which the two booleans structurally cannot say.
    ///
    /// Before this change the seam emitted `resolved: true, Provenance::Recorded`
    /// and only THEN panicked on `Failed`, so the ledger showed a cleanly-served
    /// call for a request that died. Both bools are false here (nothing was
    /// absorbed, nothing was synthesized) and both are RIGHT; only `outcome`
    /// carries the fact.
    #[test]
    fn an_unreconstructable_hit_is_recorded_as_resolved_and_stopped() {
        let (observed, value) = drive(Some(serde_json::json!(7u64)), |_| {
            Reconstructed::<u64>::Failed("bad codec".into())
        });
        assert_eq!(value, None, "precondition: this must fail-stop");

        let observed = observed.expect("emitted");
        assert!(
            observed.resolved,
            "precondition: the lookup HIT — this is not a novel call"
        );
        assert_eq!(
            observed.outcome,
            SubstituteOutcome::Stopped,
            "a hit whose payload would not rebuild must be recorded as having \
             stopped the request, not as a call that was served"
        );
        assert!(!observed.absorbed && !observed.synthesized);
    }

    /// The three representations of one fact must never disagree.
    ///
    /// `absorbed` (what the scorer reads), `synthesized` (the V2 scaffold field)
    /// and `outcome` are all stamped in one place for exactly this reason. Two
    /// of them are derived views kept for the wire; a record where they drifted
    /// apart would tell two different stories about the same call.
    #[test]
    fn the_derived_flags_never_disagree_with_the_outcome() {
        for (label, recorded, produce) in [
            (
                "substituted",
                Some(serde_json::json!(7u64)),
                Box::new(|_: ReconstructInput<'_>| Reconstructed::Value(7u64))
                    as Box<dyn FnOnce(ReconstructInput<'_>) -> Reconstructed<u64>>,
            ),
            (
                "synthesized",
                None,
                Box::new(|_: ReconstructInput<'_>| Reconstructed::Synthesized(42u64)),
            ),
            (
                "stopped",
                None,
                Box::new(|_: ReconstructInput<'_>| Reconstructed::NoValue),
            ),
        ] {
            let (observed, _) = drive(recorded, produce);
            let observed = observed.expect("emitted");
            let synthesized = observed.outcome == SubstituteOutcome::Synthesized;
            assert_eq!(observed.absorbed, synthesized, "{label}: absorbed drifted");
            assert_eq!(
                observed.synthesized, synthesized,
                "{label}: synthesized drifted"
            );
        }
    }

    /// The miss marker is built ONLY on the miss branch, and carries the call.
    ///
    /// Two facts in one: a hit never constructs it (the args clone stays off the
    /// hot path, which is what moving construction into the seam bought), and a
    /// miss gets one describing the call that actually missed.
    #[test]
    fn the_miss_marker_is_built_only_on_the_miss_branch() {
        let (_, value) = drive(Some(serde_json::json!(7u64)), |input| match input {
            ReconstructInput::Hit(v) => Reconstructed::Value(v.as_u64().unwrap_or(0)),
            ReconstructInput::Miss(_) => panic!("a HIT must never reach the miss arm"),
        });
        assert_eq!(value, Some(7));

        let (_, value) = drive(None, |input| match input {
            ReconstructInput::Hit(_) => panic!("a MISS must never reach the hit arm"),
            ReconstructInput::Miss(miss) => {
                assert_eq!(miss.boundary, "imc");
                assert_eq!(miss.component, "Comp");
                assert_eq!(miss.method, "op");
                assert_eq!(
                    miss.args,
                    serde_json::json!({"k": 1}),
                    "the marker must carry the args the lookup was keyed on, so a \
                     miss can be matched back against the tape"
                );
                Reconstructed::Synthesized(1)
            }
        });
        assert_eq!(value, Some(1));
    }

    /// The security argument for synthesized values, asserted structurally.
    ///
    /// A seed (or any other value) synthesized on a miss is derived from the
    /// query, so anyone holding the query can predict it. That is safe only
    /// because the miss arm is UNREACHABLE outside replay: record and disabled
    /// modes never perform a lookup, so they never miss. The claim is worth a
    /// test rather than a doc sentence, because it is the whole reason
    /// predictable values are acceptable at all — if a future mode change let
    /// record-mode traffic reach this arm, predictable hash seeds would be
    /// serving real requests.
    #[test]
    fn record_and_disabled_modes_never_reach_the_miss_arm() {
        for (label, active) in [("record", true), ("disabled", false)] {
            let hook = FakeHook::new(active);
            assert_ne!(
                hook.process_mode(),
                RuntimeMode::Replay,
                "{label}: precondition — this hook must not be in replay mode"
            );
            let out = dispatch_with_hook(
                delegate_obs(&hook),
                serde_json::json!({"k": "v"}),
                || 5u64,
                |input| match input {
                    ReconstructInput::Hit(_) => {
                        panic!("{label}: a non-replay mode must not reconstruct a hit")
                    }
                    ReconstructInput::Miss(_) => panic!(
                        "{label}: a non-replay mode reached the MISS arm — synthesized \
                         values are only safe because this cannot happen"
                    ),
                },
                |v: &u64| (serde_json::json!(v), false),
                unchecked(),
            );
            assert_eq!(out, 5, "{label}: the real block must have run");
        }
    }

    struct FakeHook {
        active: bool,
        /// When `Some`, `try_replay_with_context` returns it (a lookup hit).
        replay_value: Option<serde_json::Value>,
        /// When true, the fake reports replay mode and can hand back an
        /// execute-shadow token if the caller supplies an Execute boundary spec.
        execute: bool,
        // Observations the test asserts on.
        recorded: Mutex<Vec<BoundaryEvent>>,
        shadow_observed: Mutex<Vec<serde_json::Value>>,
        /// What the execute peek resolves as this call's recorded result.
        shadow_recorded: Option<serde_json::Value>,
        /// The rank that resolution was found at.
        shadow_rank: Option<u8>,
        /// The provenance of each observation the seam emitted.
        shadow_provenance: Mutex<Vec<crate::Provenance>>,
    }

    impl FakeHook {
        fn new(active: bool) -> Self {
            Self {
                active,
                replay_value: None,
                execute: false,
                recorded: Mutex::new(Vec::new()),
                shadow_observed: Mutex::new(Vec::new()),
                shadow_recorded: None,
                shadow_rank: None,
                shadow_provenance: Mutex::new(Vec::new()),
            }
        }
    }

    impl DejaHook for FakeHook {
        fn process_mode(&self) -> RuntimeMode {
            if !self.active {
                RuntimeMode::Disabled
            } else if self.replay_value.is_some() || self.execute {
                RuntimeMode::Replay
            } else {
                RuntimeMode::Record
            }
        }

        fn capture_verdict(&self) -> CaptureVerdict {
            // Test double: capture whenever it is configured as a live recorder.
            if matches!(self.process_mode(), RuntimeMode::Record) {
                CaptureVerdict::Capture
            } else {
                CaptureVerdict::NotRecording
            }
        }
        fn record(&self, event: BoundaryEvent) {
            self.recorded.lock().unwrap().push(event);
        }
        fn next_global_sequence(&self) -> u64 {
            0
        }
        fn next_request_sequence(&self, _correlation_id: Option<&str>) -> u64 {
            0
        }
        fn try_replay_with_context(&self, _query: ReplayLookup<'_>) -> Option<serde_json::Value> {
            self.replay_value.clone()
        }
        fn execute_shadow_peek(&self, query: ReplayLookup<'_>) -> Option<ExecuteShadowToken> {
            if !self.execute {
                return None;
            }
            // Minimal observation; `execute_shadow_observe` fills the result.
            Some(ExecuteShadowToken::new(crate::replay::ObservedCall {
                outcome: crate::SubstituteOutcome::default(),
                arg_divergent: false,
                served_event_global_sequence: None,
                lookup_ordinal: None,
                cancelled: false,
                correlation_id: None,
                boundary: query.boundary.to_string(),
                role: None,
                trait_name: query.trait_name.to_string(),
                method_name: query.method_name.to_string(),
                args: query.args.clone(),
                resolved: false,
                resolved_rank: self.shadow_rank,
                resolved_locus: None,
                source_event_global_sequence: None,
                timestamp_ns: now_ns(),
                end_timestamp_ns: None,
                task_id: Some(ROOT_TASK_ID.to_string()),
                parent_task_id: None,
                task_bucket: Some(ROOT_TASK_ID.to_string()),
                bucket_id: Some(ROOT_TASK_ID.to_string()),
                fork_seq: 0,
                call_file: None,
                call_line: None,
                call_column: None,
                span_path: None,
                graph_node_id: None,
                synthesized: false,
                real_impl_will_fail: false,
                recorded_result: self.shadow_recorded.clone(),
                observed_result: None,
                provenance: crate::Provenance::Shadow,
                seed_gap: false,
                absorbed: false,
            }))
        }
        fn execute_shadow_observe(
            &self,
            token: ExecuteShadowToken,
            observed_result: serde_json::Value,
        ) {
            let call = token.into_observed(observed_result.clone());
            self.shadow_provenance.lock().unwrap().push(call.provenance);
            self.shadow_observed.lock().unwrap().push(observed_result);
        }
    }

    fn test_identity() -> CallsiteIdentity {
        CallsiteIdentity {
            version: 1,
            source: CallsiteSource::SyntacticHash,
            id: None,
            scope: Some("T::m".to_string()),
            occurrence: 0,
            caller_function: None,
            lexical_path: Some("crate::m".to_string()),
            syntax_hash: Some(123),
            span_path: None,
            span_instance: None,
        }
    }

    fn delegate_obs<'a>(hook: &'a FakeHook) -> DelegateObservation<'a> {
        delegate_obs_with_spec(hook, BoundarySpec::new("unit", "T", "m"))
    }

    fn delegate_obs_with_spec<'a>(
        hook: &'a FakeHook,
        spec: BoundarySpec,
    ) -> DelegateObservation<'a> {
        DelegateObservation {
            hook,
            spec,
            caller: Location::caller(),
            identity: test_identity(),
            receiver: None,
        }
    }

    /// An execute-mode hook whose peek resolves `recorded` for the call.
    fn executing_with(recorded: serde_json::Value) -> FakeHook {
        let mut hook = FakeHook::new(true);
        hook.execute = true;
        hook.shadow_recorded = Some(recorded);
        hook.shadow_rank = Some(2);
        hook
    }

    fn execute_spec() -> BoundarySpec {
        let mut spec = BoundarySpec::new("db", "T", "m");
        spec.replay_strategy = ReplayStrategy::Execute;
        spec
    }

    fn unique_violation() -> serde_json::Value {
        serde_json::json!({ "kind": "UniqueViolation", "result": "Err", "version": 1 })
    }

    fn rebuild_kind(input: ReconstructInput<'_>) -> Reconstructed<Result<u64, String>> {
        match input {
            ReconstructInput::Hit(v) if v["result"] == "Err" => {
                Reconstructed::Value(Err(v["kind"].as_str().unwrap().to_owned()))
            }
            _ => Reconstructed::NoValue,
        }
    }

    fn is_unique(out: &Result<u64, String>) -> bool {
        matches!(out, Err(kind) if kind == "UniqueViolation")
    }

    /// The delegate seam serves a declared-neutral recorded error without
    /// running the boundary, and says so in what it emits.
    #[test]
    fn the_delegate_seam_serves_a_declared_neutral_recorded_error() {
        let hook = executing_with(unique_violation());
        let ran = std::cell::Cell::new(false);
        let out = dispatch_with_hook_serving(
            delegate_obs_with_spec(&hook, execute_spec()),
            serde_json::json!({}),
            || {
                ran.set(true);
                Ok(1u64)
            },
            rebuild_kind,
            |r: &Result<u64, String>| (serde_json::json!(format!("{r:?}")), r.is_err()),
            unchecked(),
            Some(is_unique),
        );
        assert_eq!(out, Err("UniqueViolation".to_owned()));
        assert!(!ran.get(), "the boundary did not run");
        assert_eq!(
            *hook.shadow_provenance.lock().unwrap(),
            vec![crate::Provenance::ServedRecordedError]
        );
        assert_eq!(
            *hook.shadow_observed.lock().unwrap(),
            vec![unique_violation()]
        );
    }

    /// The async delegate seam does the same.
    #[test]
    fn the_async_delegate_seam_serves_a_declared_neutral_recorded_error() {
        let hook = executing_with(unique_violation());
        let ran = std::cell::Cell::new(false);
        let out = block_on_ready(dispatch_async_with_hook_serving(
            delegate_obs_with_spec(&hook, execute_spec()),
            serde_json::json!({}),
            || {
                ran.set(true);
                async { Ok(1u64) }
            },
            rebuild_kind,
            |r: &Result<u64, String>| (serde_json::json!(format!("{r:?}")), r.is_err()),
            unchecked(),
            Some(is_unique),
        ));
        assert_eq!(out, Err("UniqueViolation".to_owned()));
        assert!(!ran.get(), "the boundary did not run");
        assert_eq!(
            *hook.shadow_provenance.lock().unwrap(),
            vec![crate::Provenance::ServedRecordedError]
        );
    }

    /// Without a declaration the same recorded error is re-run, as today.
    #[test]
    fn the_delegate_seam_without_a_declaration_runs_the_boundary() {
        let hook = executing_with(unique_violation());
        let out = dispatch_with_hook(
            delegate_obs_with_spec(&hook, execute_spec()),
            serde_json::json!({}),
            || Ok::<u64, String>(1),
            rebuild_kind,
            |r: &Result<u64, String>| (serde_json::json!(format!("{r:?}")), r.is_err()),
            unchecked(),
        );
        assert_eq!(out, Ok(1));
        assert_eq!(
            *hook.shadow_provenance.lock().unwrap(),
            vec![crate::Provenance::Shadow]
        );
    }

    /// Poll a future that never waits to completion.
    fn block_on_ready<F: std::future::Future>(fut: F) -> F::Output {
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut fut = std::pin::pin!(fut);
        match fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(v) => v,
            std::task::Poll::Pending => panic!("the seam awaited something in a test"),
        }
    }

    /// Case 1 — INACTIVE hook is handled by the GLOBAL `dispatch` fast path and by
    /// the delegate MACRO's `if !is_active` gate (the seam itself assumes the
    /// caller has gated activity). The authoritative inactive-laziness proof for
    /// the boundary path is `dispatch_global_inactive_runs_without_evaluating_args_thunk`
    /// below; for the delegate path it is the integration test
    /// `fast_path_skips_recording_when_inactive`. Here we only assert the seam
    /// contract: `run` always executes and returns its value.
    #[test]
    fn dispatch_with_hook_always_runs_the_block() {
        let hook = FakeHook::new(true);
        let out = dispatch_with_hook(
            delegate_obs(&hook),
            serde_json::json!({"k": "v"}),
            || 7u64,
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        );
        assert_eq!(out, 7);
    }

    /// Case 2 — RECORD (active, no replay hit, lookup mode): a legacy extractor
    /// returning `(Value, bool)` still records exactly that result and no images.
    #[test]
    fn dispatch_with_hook_legacy_tuple_extractor_records_result_and_empty_images() {
        let hook = FakeHook::new(true);
        let out = dispatch_with_hook(
            delegate_obs(&hook),
            serde_json::json!({"k": "v"}),
            || 42u64,
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        );
        assert_eq!(out, 42);
        let recorded = hook
            .recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].result, serde_json::json!(42));
        assert_eq!(recorded[0].args, serde_json::json!({"k": "v"}));
        assert!(recorded[0].read_set.is_empty());
        assert!(recorded[0].write_set.is_empty());
        assert_eq!(recorded[0].result_image, None);
        assert_eq!(recorded[0].pre_image, None);
        assert!(hook
            .shadow_observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty());
    }

    #[test]
    fn dispatch_with_hook_recorded_output_stamps_explicit_keys_images_without_db_inference() {
        let hook = FakeHook::new(true);
        let explicit_read = crate::replay::StateKey::DbRow {
            table: "users".to_owned(),
            key: vec![("user_id".to_owned(), "explicit_read_user".to_owned())],
        }
        .to_wire();
        let explicit_write = crate::replay::StateKey::DbRow {
            table: "users".to_owned(),
            key: vec![("user_id".to_owned(), "explicit_write_user".to_owned())],
        }
        .to_wire();
        let pre_image = serde_json::json!({"phase": "pre", "user_id": "explicit_read_user"});
        let result_image = serde_json::json!({"phase": "post", "user_id": "explicit_write_user"});
        let live_result = serde_json::json!({
            "version": 1,
            "result": "Ok",
            "value": {
                "user_id": "inferred_user",
                "merchant_id": "merch_ignored"
            },
            "type_name": "User"
        });

        let out = dispatch_with_hook(
            delegate_obs_with_spec(
                &hook,
                BoundarySpec::new("db", "Execute", "generic_update_with_results"),
            ),
            serde_json::json!({
                "operation": "generic_update_with_results",
                "table": "users",
                "sql": "UPDATE \"users\" SET \"merchant_id\" = $1 WHERE \"user_id\" = $2 RETURNING *",
                "inputs": ["merch_ignored", "inferred_user"]
            }),
            || live_result.clone(),
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            |_| {
                RecordedOutput::new(live_result.clone(), false)
                    .with_read_set(vec![explicit_read.clone()])
                    .with_write_set(vec![explicit_write.clone()])
                    .with_result_image(result_image.clone())
                    .with_pre_image(pre_image.clone())
            },
            unchecked(),
        );
        assert_eq!(out, live_result);

        let recorded = hook
            .recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(recorded.len(), 1);
        let event = &recorded[0];
        assert_eq!(event.result, live_result);
        assert_eq!(
            event.read_set,
            vec![explicit_read],
            "DB-shaped args/result must not infer any read key beyond the extractor payload"
        );
        assert_eq!(
            event.write_set,
            vec![explicit_write],
            "DB-shaped args/result must not infer any write key beyond the extractor payload"
        );
        assert_eq!(event.pre_image, Some(Payload::from(pre_image)));
        assert_eq!(event.result_image, Some(Payload::from(result_image)));
    }

    /// Case 3a — LOOKUP HIT that reconstructs: `run` is NEVER called, the recorded
    /// value is returned, nothing new is recorded.
    #[test]
    fn dispatch_with_hook_lookup_hit_skips_run() {
        let mut hook = FakeHook::new(true);
        hook.replay_value = Some(serde_json::json!(99));
        let ran = std::cell::Cell::new(false);
        let out = dispatch_with_hook(
            delegate_obs(&hook),
            serde_json::json!({"k": "v"}),
            || {
                ran.set(true);
                7u64
            },
            hit_only(|v| match serde_json::from_value::<u64>(v) {
                Ok(value) => Reconstructed::Value(value),
                Err(_) => {
                    Reconstructed::Failed(String::from("test fixture: no replay representation"))
                }
            }),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        );
        assert_eq!(out, 99, "returned the reconstructed recorded value");
        assert!(!ran.get(), "the real block must NOT run on a lookup hit");
        assert!(hook.recorded.lock().unwrap().is_empty());
    }

    /// Case 3b — LOOKUP HIT containing the ResultOk error sentinel: fail-stops
    /// instead of rerunning and re-recording the live boundary.
    #[test]
    fn dispatch_with_hook_lookup_hit_result_ok_error_sentinel_fail_stops_before_run() {
        let mut hook = FakeHook::new(true);
        hook.replay_value = Some(serde_json::json!({"deja_err": "boom"}));
        let ran = std::cell::Cell::new(false);

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            dispatch_with_hook(
                delegate_obs(&hook),
                serde_json::json!({"k": "v"}),
                || {
                    ran.set(true);
                    5u64
                },
                hit_only(|v| {
                    if v.as_object()
                        .is_some_and(|map| map.contains_key("deja_err"))
                    {
                        return Reconstructed::Failed(String::from(
                            "test fixture: no replay representation",
                        ));
                    }
                    match serde_json::from_value::<u64>(v) {
                        Ok(value) => Reconstructed::Value(value),
                        Err(_) => Reconstructed::Failed(String::from(
                            "test fixture: no replay representation",
                        )),
                    }
                }),
                |r: &u64| (serde_json::json!(*r), false),
                unchecked(),
            )
        }));

        assert!(
            result.is_err(),
            "ResultOk error sentinels must fail-stop instead of falling through"
        );
        assert!(
            !ran.get(),
            "fail-stop must happen before the real delegate closure is called"
        );
        assert!(
            hook.recorded.lock().unwrap().is_empty(),
            "fail-stop must not emit a replacement recording"
        );
    }

    #[test]
    fn dispatch_with_hook_lookup_hit_unreconstructable_fail_stops_before_run() {
        let mut hook = FakeHook::new(true);
        hook.replay_value = Some(serde_json::json!("not-a-u64"));
        let ran = std::cell::Cell::new(false);

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            dispatch_with_hook(
                delegate_obs(&hook),
                serde_json::json!({"k": "v"}),
                || {
                    ran.set(true);
                    5u64
                },
                |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
                |r: &u64| (serde_json::json!(*r), false),
                unchecked(),
            )
        }));

        assert!(
            result.is_err(),
            "malformed Substitute lookup hits must fail-stop instead of falling through"
        );
        assert!(
            !ran.get(),
            "fail-stop must happen before the real delegate closure is called"
        );
        assert!(
            hook.recorded.lock().unwrap().is_empty(),
            "fail-stopped replay must not record a live fall-through result"
        );
    }

    #[test]
    fn dispatch_with_hook_delegate_observation_execute_semantics_runs_real_and_observes_shadow() {
        let mut hook = FakeHook::new(true);
        hook.execute = true;
        let ran = std::cell::Cell::new(false);

        let out = dispatch_with_hook(
            delegate_obs_with_spec(
                &hook,
                BoundarySpec::with_semantics(
                    "unit",
                    "T",
                    "m",
                    BoundarySemantics {
                        replay_strategy: ReplayStrategy::Execute,
                        kind: Some("unit".to_string()),
                        declaration: None,
                    },
                ),
            ),
            serde_json::json!({"k": "v"}),
            || {
                ran.set(true);
                7u64
            },
            hit_only(|v| match serde_json::from_value::<u64>(v) {
                Ok(value) => Reconstructed::Value(value),
                Err(_) => {
                    Reconstructed::Failed(String::from("test fixture: no replay representation"))
                }
            }),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        );

        assert_eq!(out, 7);
        assert!(
            ran.get(),
            "Execute replay semantics must run the real delegate closure"
        );
        assert!(hook.recorded.lock().unwrap().is_empty());
        assert_eq!(
            hook.shadow_observed.lock().unwrap().as_slice(),
            [serde_json::json!(7)],
            "Execute replay semantics must observe the live result through the shadow path"
        );
    }

    #[test]
    fn dispatch_with_hook_record_and_execute_shadow_use_same_result_extractor() {
        #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
        enum RedisLikeValue {
            Null,
            // Present so the serde shape mirrors fred's RedisValue (the Null
            // unit variant must NOT serialize like the tagged String form —
            // the exact Gate-3 asymmetry this test pins).
            #[allow(dead_code)]
            String(String),
        }

        fn capture_redis_like(value: &Result<RedisLikeValue, ()>) -> (serde_json::Value, bool) {
            match value {
                Ok(value) => (serde_json::to_value(value).unwrap(), false),
                Err(()) => (serde_json::json!({"deja_err": "()"}), true),
            }
        }

        let record_hook = FakeHook::new(true);
        let recorded_out = dispatch_with_hook(
            delegate_obs(&record_hook),
            serde_json::json!({"key": "merchant_key_store_default"}),
            || Ok(RedisLikeValue::Null),
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            capture_redis_like,
            unchecked(),
        );
        assert_eq!(recorded_out, Ok(RedisLikeValue::Null));
        let recorded_result = {
            let recorded = record_hook.recorded.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            recorded[0].result.clone()
        };
        assert_eq!(
            recorded_result,
            serde_json::json!("Null"),
            "the Redis raw nil unit variant serializes as the current bare string shape"
        );

        let mut shadow_hook = FakeHook::new(true);
        shadow_hook.execute = true;
        let shadow_out = dispatch_with_hook(
            delegate_obs_with_spec(
                &shadow_hook,
                BoundarySpec::with_semantics(
                    "redis",
                    "RedisStore",
                    "get_key",
                    BoundarySemantics {
                        replay_strategy: ReplayStrategy::Execute,
                        kind: Some("redis".to_string()),
                        declaration: Some(BoundaryDeclaration::default().effect(EffectKind::Redis)),
                    },
                ),
            ),
            serde_json::json!({"key": "merchant_key_store_default"}),
            || Ok(RedisLikeValue::Null),
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            capture_redis_like,
            unchecked(),
        );
        assert_eq!(shadow_out, Ok(RedisLikeValue::Null));
        assert_eq!(
            shadow_hook.shadow_observed.lock().unwrap().as_slice(),
            [recorded_result],
            "recorded and execute-shadow provenances must serialize the same value through the same extractor"
        );
    }

    #[test]
    fn dispatch_with_hook_delegate_observation_default_spec_uses_lookup_substitute() {
        let mut hook = FakeHook::new(true);
        hook.replay_value = Some(serde_json::json!(99));
        let ran = std::cell::Cell::new(false);

        let out = dispatch_with_hook(
            delegate_obs_with_spec(&hook, BoundarySpec::new("unit", "T", "m")),
            serde_json::json!({"k": "v"}),
            || {
                ran.set(true);
                7u64
            },
            hit_only(|v| match serde_json::from_value::<u64>(v) {
                Ok(value) => Reconstructed::Value(value),
                Err(_) => {
                    Reconstructed::Failed(String::from("test fixture: no replay representation"))
                }
            }),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        );

        assert_eq!(
            out, 99,
            "default Substitute semantics must replay lookup hits"
        );
        assert!(
            !ran.get(),
            "default Substitute semantics must not run the real delegate closure on a lookup hit"
        );
        assert!(hook.recorded.lock().unwrap().is_empty());
        assert!(
            hook.shadow_observed.lock().unwrap().is_empty(),
            "default Substitute semantics must not enter execute-shadow observation"
        );
    }

    /// The async twin routes the same four-case control flow; smoke-test the
    /// record and lookup-hit cases through `dispatch_async_with_hook`.
    #[tokio::test]
    async fn dispatch_async_with_hook_records_and_replays() {
        // record
        let hook = FakeHook::new(true);
        let out = dispatch_async_with_hook(
            delegate_obs(&hook),
            serde_json::json!({"k": "v"}),
            || async { 21u64 },
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        )
        .await;
        assert_eq!(out, 21);
        assert_eq!(hook.recorded.lock().unwrap().len(), 1);

        // lookup hit
        let mut hook = FakeHook::new(true);
        hook.replay_value = Some(serde_json::json!(100));
        let out = dispatch_async_with_hook(
            delegate_obs(&hook),
            serde_json::json!({"k": "v"}),
            || async { 0u64 },
            hit_only(|v| match serde_json::from_value::<u64>(v) {
                Ok(value) => Reconstructed::Value(value),
                Err(_) => {
                    Reconstructed::Failed(String::from("test fixture: no replay representation"))
                }
            }),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        )
        .await;
        assert_eq!(out, 100);
        assert!(hook.recorded.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn dispatch_async_with_hook_delegate_observation_execute_semantics_runs_real_and_observes_shadow(
    ) {
        let mut hook = FakeHook::new(true);
        hook.execute = true;
        let ran = std::cell::Cell::new(false);

        let out = dispatch_async_with_hook(
            delegate_obs_with_spec(
                &hook,
                BoundarySpec::with_semantics(
                    "unit",
                    "T",
                    "m",
                    BoundarySemantics {
                        replay_strategy: ReplayStrategy::Execute,
                        kind: Some("unit".to_string()),
                        declaration: None,
                    },
                ),
            ),
            serde_json::json!({"k": "v"}),
            || async {
                ran.set(true);
                11u64
            },
            hit_only(|v| match serde_json::from_value::<u64>(v) {
                Ok(value) => Reconstructed::Value(value),
                Err(_) => {
                    Reconstructed::Failed(String::from("test fixture: no replay representation"))
                }
            }),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        )
        .await;

        assert_eq!(out, 11);
        assert!(
            ran.get(),
            "Execute replay semantics must run the real async delegate closure"
        );
        assert!(hook.recorded.lock().unwrap().is_empty());
        assert_eq!(
            hook.shadow_observed.lock().unwrap().as_slice(),
            [serde_json::json!(11)],
            "Execute replay semantics must observe the async live result through the shadow path"
        );
    }

    /// The global `dispatch` inactive fast-path: with no runtime hook AND no
    /// recording hook configured for this process, `dispatch` runs `run`, returns
    /// the value, and NEVER evaluates the `args` thunk (zero-overhead inactive
    /// path). This is the only global-`dispatch` case testable without mutating
    /// the process-wide env/OnceLock state.
    #[test]
    fn dispatch_global_inactive_runs_without_evaluating_args_thunk() {
        // No DEJA_MODE / DEJA_ARTIFACT_DIR set in this unit-test binary, so both
        // the runtime hook and the recording hook resolve to None.
        if global_runtime_hook_from_env().is_some() || global_hook_from_env().is_some() {
            // A sibling test installed a hook; skip rather than assert on shared
            // global state.
            return;
        }
        let identity = test_identity();
        let args_evaluated = std::cell::Cell::new(false);
        let out = dispatch(
            CrossingObservation::new(
                BoundarySpec::new("unit", "T", "m"),
                identity,
                Location::caller(),
            ),
            || {
                args_evaluated.set(true);
                serde_json::json!({"k": "v"})
            },
            || 55u64,
            |_v| Reconstructed::Failed(String::from("test fixture: no replay representation")),
            |r: &u64| (serde_json::json!(*r), false),
            unchecked(),
        );
        assert_eq!(out, 55);
        assert!(
            !args_evaluated.get(),
            "inactive `dispatch` must NOT evaluate the args thunk"
        );
    }

    /// `fall_through_silent` remains source-compatible for legacy call sites, but
    /// Phase C makes it a no-op: Substitute HIT-but-unreconstructable replay
    /// fail-stops instead of authorizing any live fallback.
    #[test]
    fn crossing_observation_fall_through_silent_is_source_compatible_noop() {
        let obs = CrossingObservation::with_correlation(
            BoundarySpec::new("unit", "T", "m"),
            test_identity(),
            Location::caller(),
            Some("req-1".to_string()),
        )
        .fall_through_silent();

        assert_eq!(obs.correlation_id.as_deref(), Some("req-1"));
    }

    /// An absent-executor stop is only useful if the guard can classify it, so
    /// it must carry the sentinel; and it is only readable if it names the
    /// target the missing executor would have addressed. Both are the halves of
    /// a contract that lives in two places, so both are asserted here.
    #[test]
    fn fail_stop_absent_executor_carries_sentinel_and_names_target() {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result = std::panic::catch_unwind(|| {
            fail_stop_absent_executor("grpc", "decide_gateway", "dynamo:8000")
        });
        std::panic::set_hook(prev);

        let payload = result.expect_err("a boundary with no executor must fail-stop");
        let msg = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default();
        assert!(
            msg.starts_with(FAIL_STOP_SENTINEL),
            "the stop must carry the sentinel or `catch_fail_stop` re-raises it as a bug \
             panic instead of scoring it (got: {msg:?})"
        );
        assert!(
            msg.contains("dynamo:8000"),
            "the stop must name the target the absent executor would have addressed \
             (got: {msg:?})"
        );
        assert!(
            msg.contains("grpc") && msg.contains("decide_gateway"),
            "the stop must identify the boundary (got: {msg:?})"
        );
    }

    /// The execute-shadow observer firewall is loud, never silent: a
    /// non-panicking observer runs exactly once, and a panicking observer
    /// RE-RAISES (after a diagnostic) instead of letting the dispatch arm
    /// return live output with no observation (silent divergence
    /// under-reporting).
    #[test]
    fn shadow_observe_loud_runs_observer_and_repropagates_panics() {
        use std::cell::Cell;

        let ran = Cell::new(0u32);
        shadow_observe_loud("db", "generic_insert", || ran.set(ran.get() + 1));
        assert_eq!(ran.get(), 1, "non-panicking observer runs exactly once");

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            shadow_observe_loud("db", "generic_insert", || panic!("observer sink broke"));
        }));
        let payload = result.expect_err("observer panic must propagate, never be swallowed");
        let msg = payload
            .downcast_ref::<&str>()
            .copied()
            .map(str::to_owned)
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(
            msg.contains("observer sink broke"),
            "the ORIGINAL panic payload is re-raised (got: {msg:?})"
        );
    }

    /// Same invariant for the DELEGATE dispatch variants
    /// (`dispatch_with_hook`/`dispatch_async_with_hook`): their Execute arms
    /// route `obs.hook.execute_shadow_observe(...)` through the same
    /// `shadow_observe_loud` firewall, so a panicking hook observer propagates
    /// (loudly) instead of the arm returning live output with no observation.
    /// Mirrors the delegate call shape: a method call on a captured receiver.
    #[test]
    fn shadow_observe_loud_propagates_delegate_hook_observer_panics() {
        struct PanickyHook;
        impl PanickyHook {
            fn execute_shadow_observe(&self, _token: u32, _observed: serde_json::Value) {
                panic!("delegate hook observer broke");
            }
        }
        let hook = PanickyHook;
        let token = 7u32;
        let result_json = serde_json::json!({"ok": true});
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            shadow_observe_loud("redis", "set_key", || {
                hook.execute_shadow_observe(token, result_json);
            });
        }));
        assert!(
            result.is_err(),
            "delegate hook observer panic must propagate, never be swallowed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spawn_fork_always_spawns_immediately() {
        let (tx, rx) = std::sync::mpsc::channel();

        spawn_fork(async move {
            tx.send(()).expect("test receiver alive");
        });

        rx.recv_timeout(std::time::Duration::from_secs(1))
            .expect("fork spawn did not run immediately like tokio::spawn");
    }
}

#[cfg(test)]
mod reply_canon_merge_tests {
    use super::*;

    fn canon(id: &str) -> CanonRef {
        CanonRef::new(id)
    }

    /// PROPERTY: an undeclared site whose output derives nothing records exactly
    /// what it did before the per-event slot existed — `None`, not an empty
    /// declaration.
    #[test]
    fn nothing_derived_leaves_the_declaration_untouched() {
        assert_eq!(declaration_with_reply_canon(None, None), None);
        let empty = BoundaryDeclaration::default();
        assert_eq!(declaration_with_reply_canon(Some(empty), None), None);
        let declared = BoundaryDeclaration::default().effect(EffectKind::Redis);
        assert_eq!(
            declaration_with_reply_canon(Some(declared.clone()), None),
            Some(declared)
        );
    }

    /// A site that declared nothing gets a declaration carrying only the
    /// derived clause.
    #[test]
    fn a_derived_canon_on_an_undeclared_site_becomes_the_declaration() {
        let got = declaration_with_reply_canon(None, Some(canon("bag:$.value[]")))
            .expect("a declaration");
        assert_eq!(
            got.reply_canon.as_ref().map(|c| c.id.as_str()),
            Some("bag:$.value[]")
        );
        assert!(got.effect.is_none() && got.state_canon.is_none());
    }

    /// The static clause comes first, the derived one is appended — the clause
    /// grammar the comparator parses, and the reader sees the static declaration
    /// where it always was.
    #[test]
    fn a_derived_canon_is_appended_to_the_sites_static_clause() {
        let site = BoundaryDeclaration::default()
            .effect(EffectKind::Redis)
            .reply_canon(canon("project:!created_at"));
        let got = declaration_with_reply_canon(Some(site), Some(canon("bag:$.value[]")))
            .expect("a declaration");
        assert_eq!(
            got.reply_canon.as_ref().map(|c| c.id.as_str()),
            Some("project:!created_at;bag:$.value[]")
        );
        assert_eq!(
            got.effect,
            Some(EffectKind::Redis),
            "the rest of the static declaration survives"
        );
    }

    /// A blank static canon is not a clause; appending to it would produce a
    /// leading `;`, which the parser would skip but a reader would not.
    #[test]
    fn a_blank_static_canon_is_replaced_not_appended_to() {
        let site = BoundaryDeclaration::default().reply_canon(canon("   "));
        let got = declaration_with_reply_canon(Some(site), Some(canon("bag:$.value[]")))
            .expect("a declaration");
        assert_eq!(
            got.reply_canon.as_ref().map(|c| c.id.as_str()),
            Some("bag:$.value[]")
        );
    }

    /// The whole path: a RecordedOutput carrying a canon reaches the event's
    /// declaration through `finish_recorded`, composed with the site's own.
    #[test]
    fn finish_recorded_stamps_the_output_canon_onto_the_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hook = RecordingHook::new(dir.path()).expect("recording hook");
        let builder = EventBuilder::start(
            &hook,
            "db",
            "T",
            "filter",
            std::panic::Location::caller(),
            serde_json::json!({ "sql": "SELECT 1" }),
        )
        .with_semantics(BoundarySemantics {
            replay_strategy: ReplayStrategy::Execute,
            kind: None,
            declaration: Some(BoundaryDeclaration::default().effect(EffectKind::Db)),
        });
        let output = RecordedOutput::new(serde_json::json!({ "value": [2, 1] }), false)
            .with_reply_canon(canon("bag:$.value[]"));
        builder.finish_recorded(&hook, output);
        hook.flush().expect("flush");

        let events = read_events(dir.path()).expect("events");
        assert_eq!(events.len(), 1);
        let declaration = events[0].declaration.as_ref().expect("declared");
        assert_eq!(
            declaration.effect,
            Some(EffectKind::Db),
            "the static half survives"
        );
        assert_eq!(
            declaration.reply_canon.as_ref().map(|c| c.id.as_str()),
            Some("bag:$.value[]")
        );
        // Marked, never sorted.
        assert_eq!(events[0].result, serde_json::json!({ "value": [2, 1] }));
    }
}

#[cfg(test)]
mod payload_tests {
    use super::Payload;

    fn payload(text: &str) -> Payload {
        serde_json::from_str::<Payload>(text).expect("test payload is valid JSON")
    }

    /// The property the type exists to preserve: it must compare the way the
    /// `serde_json::Value` it replaced compared, or swapping the representation
    /// silently changes what this harness calls a divergence.
    #[test]
    fn payload_equality_matches_value_equality() {
        let cases = [
            (r#"{"a":1,"b":2}"#, r#"{"b":2,"a":1}"#, true, "key order"),
            (
                r#"{"a": 1}"#,
                r#"{"a":1}"#,
                true,
                "insignificant whitespace",
            ),
            ("1.0", "1.00", true, "float spelling"),
            ("1", "1.0", false, "integer is not a float"),
            ("1", "1e0", false, "integer is not an exponent"),
            (r#"{"a":1}"#, r#"{"a":2}"#, false, "different values"),
            (r#"{"a":1}"#, r#"{"a":1,"b":2}"#, false, "different shape"),
        ];
        for (left, right, expected, what) in cases {
            assert_eq!(
                payload(left) == payload(right),
                expected,
                "Payload disagreed with expectation on {what}: {left} vs {right}"
            );
            // And it agrees with the comparison it replaced, so the two can
            // never drift apart without this failing.
            let (lv, rv) = (payload(left).to_value(), payload(right).to_value());
            assert_eq!(
                lv == rv,
                expected,
                "serde_json::Value disagreed on {what}: {left} vs {right}"
            );
        }
    }

    /// The wire content must not move: the recorder writes these payloads and a
    /// reader parses them, and a representation change that altered what they
    /// SAY would strand every tape already on disk.
    ///
    /// The assertion is structural rather than textual, and the difference is
    /// worth stating. This type serializes by rendering its text back through a
    /// `Value`, so the bytes it emits are whatever `serde_json` renders — which
    /// is exactly what the `Value` field it replaced emitted, since that field
    /// was rendered from a `Value` by the same build. Key order therefore
    /// follows the build's `Map`, as it always has.
    /// The duplicated pairs must end up on ONE allocation after a bulk read.
    ///
    /// `request` is recorded as a clone of `args` and `response` as a clone of
    /// `result`, so an event read back off a tape holds each of those payloads
    /// twice — the two fields are captured independently from the JSON. The
    /// saving is invisible to any assertion about what the event SAYS, which is
    /// why this reaches for the pointer: content equality would pass just as
    /// happily with the duplication still there.
    /// An event parsed from a tape line, which is the only way to get one whose
    /// duplicated fields sit in separate allocations — constructing one in
    /// memory shares them already.
    fn event_from_tape(
        request: serde_json::Value,
        args: serde_json::Value,
        response: serde_json::Value,
        result: serde_json::Value,
    ) -> crate::BoundaryEvent {
        let line = serde_json::to_string(&serde_json::json!({
            "record_kind": "boundary_event",
            "global_sequence": 1, "request_sequence": 1, "correlation_id": "c1",
            "timestamp_ns": 0, "boundary": "redis", "trait_name": "T",
            "method_name": "m", "call_file": "f.rs", "call_line": 1, "call_column": 1,
            "request": request, "args": args, "response": response, "result": result,
            "is_error": false, "duration_us": 1, "event_schema_version": 3,
            "provenance": "recorded", "recon": "lossless", "replay_strategy": "substitute",
        }))
        .expect("fixture serializes");
        match serde_json::from_str::<crate::DejaRecord>(&line).expect("fixture parses") {
            crate::DejaRecord::BoundaryEvent(event) => *event,
            other => panic!("fixture is a boundary event, got {other:?}"),
        }
    }

    #[test]
    fn sharing_collapses_the_duplicated_pairs_onto_one_allocation() {
        let mut event = event_from_tape(
            serde_json::json!({"a": 1}),
            serde_json::json!({"a": 1}),
            serde_json::json!({"b": 2}),
            serde_json::json!({"b": 2}),
        );

        assert!(
            !std::sync::Arc::ptr_eq(&event.request.text, &event.args.text),
            "a freshly parsed event holds the duplicate separately — otherwise \
             this test cannot show that sharing did anything"
        );

        event.share_duplicate_payloads();

        assert!(
            std::sync::Arc::ptr_eq(&event.request.text, &event.args.text),
            "request must share the allocation it duplicates"
        );
        assert!(
            std::sync::Arc::ptr_eq(&event.response.text, &event.result.text),
            "response must share the allocation it duplicates"
        );
        assert_eq!(event.request, event.args, "and still say the same thing");
        assert_eq!(event.response, event.result);
    }

    /// Sharing is by exact bytes, so a tape whose fields genuinely differ keeps
    /// both — the optimization must never be able to change what an event says.
    #[test]
    fn sharing_leaves_genuinely_different_payloads_alone() {
        let mut event = event_from_tape(
            serde_json::json!({"a": 1}),
            serde_json::json!({"a": 2}),
            serde_json::json!({"b": 1}),
            serde_json::json!({"b": 2}),
        );
        event.share_duplicate_payloads();
        assert_ne!(
            event.request, event.args,
            "different payloads must survive sharing unchanged"
        );
        assert_eq!(event.request, payload(r#"{"a":1}"#));
        assert_eq!(event.args, payload(r#"{"a":2}"#));
    }

    #[test]
    fn payload_round_trips_its_content() {
        let text = r#"{"b":2,"a":[1,{"c":null}],"d":"x"}"#;
        let carried = serde_json::to_string(&payload(text)).expect("payload serializes");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&carried).expect("carried is JSON"),
            serde_json::from_str::<serde_json::Value>(text).expect("source is JSON"),
            "a payload must come back saying the same thing it was given"
        );
        assert_eq!(
            payload(&carried),
            payload(text),
            "and must compare equal to what it was built from"
        );
    }

    /// A payload has to survive the envelope it actually travels in.
    ///
    /// Every event is written inside `DejaRecord`, which is internally tagged,
    /// and serde replays an internally-tagged body through a buffer a
    /// `serde_json` `RawValue` cannot be read back out of. An earlier version
    /// of this type deserialized as a `RawValue`: it passed every direct test
    /// here while making every recorded event unparseable, because testing the
    /// type alone never puts it inside the tag. This does.
    #[test]
    fn payload_survives_the_internally_tagged_envelope() {
        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
        #[serde(tag = "record_kind", rename_all = "snake_case")]
        enum Envelope {
            Carrying { payload: Payload },
        }
        let original = Envelope::Carrying {
            payload: payload(r#"{"a":[1,2],"b":{"c":"d"}}"#),
        };
        let line = serde_json::to_string(&original).expect("envelope serializes");
        let back: Envelope = serde_json::from_str(&line).expect("envelope round-trips");
        assert_eq!(back, original, "the payload came back unchanged");
    }

    #[test]
    fn null_is_the_default_and_reads_as_null() {
        assert!(Payload::default().is_null());
        assert_eq!(Payload::default().to_value(), serde_json::Value::Null);
        assert!(!payload(r#"{"a":1}"#).is_null());
    }
}

#[cfg(test)]
mod serves_recorded_error_tests {
    use super::serves_recorded_error;

    /// `ResultCodec`'s own envelope shape, which is the only thing deja reads
    /// here — not the error inside it.
    fn envelope(result: &str) -> serde_json::Value {
        serde_json::json!({ "result": result, "value": [] })
    }

    /// The case this exists for: a recorded constraint violation the site has
    /// declared state-neutral is served, not re-run.
    #[test]
    fn a_declared_neutral_recorded_error_is_served() {
        assert!(serves_recorded_error(&envelope("Err"), true));
    }

    /// Undeclared is today's behaviour, unchanged. The whole design rests on the
    /// site opting in, so a site that says nothing must execute exactly as it
    /// does now.
    #[test]
    fn an_undeclared_recorded_error_still_executes() {
        assert!(!serves_recorded_error(&envelope("Err"), false));
    }

    /// A recorded `Ok` executes even where the site declared neutrality.
    ///
    /// Neutrality is a claim about an ERROR — that it wrote nothing. A recorded
    /// success wrote something, and serving it instead of re-running it would
    /// skip exactly the state change the execute boundary exists to reproduce.
    #[test]
    fn a_recorded_ok_executes_even_when_the_site_declares_neutrality() {
        assert!(!serves_recorded_error(&envelope("Ok"), true));
    }

    /// A boundary whose codec writes no discriminator is left alone.
    ///
    /// Only `ResultCodec` stamps `result`. Without it deja cannot tell a failure
    /// from a value, and guessing would serve a recorded SUCCESS as though it
    /// were an error — the inverse of the bug, at a boundary that never asked.
    #[test]
    fn an_envelope_without_a_discriminator_is_not_served() {
        assert!(!serves_recorded_error(
            &serde_json::json!({ "value": [1, 2] }),
            true
        ));
        assert!(!serves_recorded_error(&serde_json::json!("Err"), true));
        assert!(!serves_recorded_error(&serde_json::Value::Null, true));
    }

    /// The discriminator is matched exactly, not by prefix or case. `ResultCodec`
    /// writes `Ok` and `Err` and nothing else, so anything adjacent is a codec
    /// deja does not own.
    #[test]
    fn the_discriminator_is_matched_exactly() {
        for other in ["err", "ERR", "Error", "Err2", ""] {
            assert!(
                !serves_recorded_error(&envelope(other), true),
                "{other:?} must not be read as Err"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // tests panic on failure by design
mod serve_or_run_tests {
    use std::cell::{Cell, RefCell};

    use super::{serve_or_run, ExecuteShadowToken, Provenance, ReconstructInput, Reconstructed};

    /// The envelope a `process_tracker` insert recorded on 2026-09-23 when the
    /// row already existed: `ResultCodec`'s discriminator plus the error kind.
    fn unique_violation() -> serde_json::Value {
        serde_json::json!({
            "kind": "UniqueViolation",
            "message": "duplicate key value violates unique constraint \"process_tracker_pkey\"",
            "result": "Err",
            "version": 1
        })
    }

    fn recorded_ok() -> serde_json::Value {
        serde_json::json!({ "result": "Ok", "value": 7, "version": 1 })
    }

    /// A token as the execute peek hands it over, carrying `recorded`, found
    /// at the call's span path.
    fn token(recorded: Option<serde_json::Value>) -> ExecuteShadowToken {
        let rank = recorded.as_ref().map(|_| 2);
        token_at(recorded, rank)
    }

    fn token_at(recorded: Option<serde_json::Value>, rank: Option<u8>) -> ExecuteShadowToken {
        ExecuteShadowToken::new(crate::replay::ObservedCall {
            outcome: crate::SubstituteOutcome::default(),
            arg_divergent: false,
            served_event_global_sequence: None,
            lookup_ordinal: None,
            cancelled: false,
            correlation_id: Some("c-1".to_owned()),
            boundary: "db".to_owned(),
            role: None,
            trait_name: "diesel_models::query::generics".to_owned(),
            method_name: "generic_insert".to_owned(),
            args: serde_json::json!({}),
            resolved: recorded.is_some(),
            resolved_rank: rank,
            resolved_locus: None,
            source_event_global_sequence: Some(2972),
            timestamp_ns: 0,
            end_timestamp_ns: None,
            task_id: None,
            parent_task_id: None,
            task_bucket: None,
            bucket_id: None,
            fork_seq: 0,
            call_file: None,
            call_line: None,
            call_column: None,
            span_path: None,
            graph_node_id: None,
            synthesized: false,
            real_impl_will_fail: false,
            seed_gap: recorded.is_none(),
            recorded_result: recorded,
            observed_result: None,
            provenance: Provenance::Shadow,
            absorbed: false,
        })
    }

    /// How the site's codec rebuilds an envelope: the error arm keeps the kind.
    fn rebuild(input: ReconstructInput<'_>) -> Reconstructed<Result<u64, String>> {
        match input {
            ReconstructInput::Hit(v) if v["result"] == "Err" => {
                Reconstructed::Value(Err(v["kind"].as_str().unwrap().to_owned()))
            }
            ReconstructInput::Hit(v) => Reconstructed::Value(Ok(v["value"].as_u64().unwrap())),
            ReconstructInput::Miss(_) => Reconstructed::NoValue,
        }
    }

    fn unique(out: &Result<u64, String>) -> bool {
        matches!(out, Err(kind) if kind == "UniqueViolation")
    }

    /// What was emitted, and with which provenance.
    type Emitted = RefCell<Vec<(Provenance, serde_json::Value)>>;

    fn emit_into(emitted: &Emitted) -> impl FnOnce(ExecuteShadowToken, serde_json::Value) + '_ {
        move |token, value| {
            let call = token.into_observed(value.clone());
            emitted.borrow_mut().push((call.provenance, value));
        }
    }

    /// The case this exists for: a recorded unique violation the site declares
    /// state-neutral is served, and the observation says it was served, with
    /// the recorded value as what the candidate returned.
    #[test]
    fn a_declared_neutral_recorded_error_is_served_and_named() {
        let emitted = Emitted::default();
        let served = serve_or_run(
            token(Some(unique_violation())),
            Some(unique),
            rebuild,
            emit_into(&emitted),
        );
        assert_eq!(served.ok(), Some(Err("UniqueViolation".to_owned())));
        assert_eq!(
            emitted.into_inner(),
            vec![(Provenance::ServedRecordedError, unique_violation())]
        );
    }

    /// An error the site's predicate does not accept runs: re-running it is
    /// how a candidate that no longer fails that way shows it.
    #[test]
    fn an_error_the_site_does_not_declare_neutral_runs() {
        let emitted = Emitted::default();
        let mut other = unique_violation();
        other["kind"] = serde_json::json!("SerializationFailure");
        let ran = serve_or_run(
            token(Some(other)),
            Some(unique),
            rebuild,
            emit_into(&emitted),
        );
        assert!(ran.is_err(), "handed back to run");
        assert!(
            emitted.into_inner().is_empty(),
            "nothing emitted before running"
        );
    }

    /// A site that declares nothing runs, and does no extra work: the recorded
    /// value is not even rebuilt.
    #[test]
    fn an_undeclared_site_runs_without_rebuilding() {
        let rebuilt = Cell::new(0);
        let ran = serve_or_run(
            token(Some(unique_violation())),
            None::<fn(&Result<u64, String>) -> bool>,
            |input| {
                rebuilt.set(rebuilt.get() + 1);
                rebuild(input)
            },
            |_, _| panic!("nothing is emitted for a call that runs"),
        );
        assert!(ran.is_err());
        assert_eq!(rebuilt.get(), 0);
    }

    /// A recorded success runs, even at a site that declared an error neutral,
    /// and its predicate is never asked.
    #[test]
    fn a_recorded_success_runs() {
        let asked = Cell::new(0);
        let ran = serve_or_run(
            token(Some(recorded_ok())),
            Some(|out: &Result<u64, String>| {
                asked.set(asked.get() + 1);
                unique(out)
            }),
            rebuild,
            |_, _| panic!("a recorded success is not served"),
        );
        assert!(ran.is_err());
        assert_eq!(asked.get(), 0);
    }

    /// A recorded error that does not rebuild runs rather than stopping.
    #[test]
    fn a_recorded_error_that_does_not_rebuild_runs() {
        let ran = serve_or_run(
            token(Some(unique_violation())),
            Some(unique),
            |_| Reconstructed::Failed("codec refused".to_owned()),
            |_, _| panic!("nothing is emitted for a call that runs"),
        );
        assert!(ran.is_err());
    }

    /// A recorded error found only by the unlocated rank runs: that rank can
    /// hand this call another call's recorded value.
    #[test]
    fn an_error_found_only_unlocated_runs() {
        let ran = serve_or_run(
            token_at(Some(unique_violation()), Some(3)),
            Some(unique),
            rebuild,
            |_, _| panic!("nothing is emitted for a call that runs"),
        );
        assert!(ran.is_err());
    }

    /// A recorded error with no resolution rank at all runs: nothing says
    /// whose row it is.
    #[test]
    fn an_error_with_no_resolution_rank_runs() {
        let ran = serve_or_run(
            token_at(Some(unique_violation()), None),
            Some(unique),
            rebuild,
            |_, _| panic!("nothing is emitted for a call that runs"),
        );
        assert!(ran.is_err());
    }

    /// A declared site's own recorded error is served.
    #[test]
    fn an_error_found_at_a_declared_site_is_served() {
        let emitted = Emitted::default();
        let served = serve_or_run(
            token_at(Some(unique_violation()), Some(1)),
            Some(unique),
            rebuild,
            emit_into(&emitted),
        );
        assert!(served.is_ok());
        assert_eq!(emitted.into_inner().len(), 1);
    }

    /// With no recorded row for this call there is nothing of its own to
    /// serve, so it runs.
    #[test]
    fn a_call_with_no_recorded_row_runs() {
        let ran = serve_or_run(token(None), Some(unique), rebuild, |_, _| {
            panic!("nothing is emitted for a call that runs")
        });
        assert!(ran.is_err());
    }
}
