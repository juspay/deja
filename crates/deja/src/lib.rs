//! Déjà — deterministic record/replay for service boundaries.
//!
//! Annotate a boundary with one of the feature-gated attribute macros
//! (`deja::redis`, `deja::id`, `deja::time`, `deja::http`, `deja::boundary`,
//! the `#[deja::recordable]` trait decorator, or framework-specific helper
//! modules such as [`db`]): on record, every call emits a [`BoundaryEvent`]
//! (args, result, correlation id, callsite identity) through the installed
//! [`RuntimeHook`];
//! on replay (`DEJA_MODE=replay`), the recorded result is substituted in
//! place of the live call and an `ObservedCall` is emitted for divergence
//! scoring.
//!
//! This crate is the facade: it re-exports the macros (`deja-derive`), the
//! recording/replay runtime (`deja-record`), correlation context helpers
//! (`deja-context`), and provides the payload-normalization helpers macros
//! expand against ([`value`], [`http`], [`db`]). Generated code reaches the
//! runtime through [`__private`].

pub use deja_derive::recordable;
pub use deja_derive::{auto, boundary, http, id, instrument, redis, time};

/// Re-export the per-request recording sampling gate. The host (e.g. Hyperswitch)
/// resolves *whether* to record from Superposition at ingress and pushes the
/// decision here; Déjà only consumes it — `Skip` makes the recording hook a
/// no-op for the request, `Record` records as usual. Recording is opt-in: absent
/// an explicit `Record` decision the gate skips, so the sampler's own
/// Superposition read (which runs before the decision is pushed) self-excludes.
pub use deja_context::{
    clear_recording_decision, recording_decision, recording_decision_for_current,
    set_recording_decision, RecordDecision,
};
pub use deja_runtime::replay::{boundary_execute_mode_for, replay_strategy_to_execute_mode};
pub use deja_runtime::replay::{
    build_seed_plan, build_write_target_tables, AmbientTemplate, NotPreconditionReason,
    PresencePredicate, ReadClassification, SeedEntry, SeedOrigin, SeedPlan,
};
/// Re-export lookup-table replay primitives (hybrid architecture: in-process
/// lookup with per-site ReplayStrategy selecting Execute vs Substitute).
pub use deja_runtime::replay::{
    canonical_args_hash, loci_for, CallIdentity, FileObservedSink, InMemoryObservedSink,
    KeyStamper, LocalFileLookupSource, Locus, LookupEntry, LookupKey, LookupTable, LookupTableHook,
    LookupTableSource, LookupTally, ObservedCall, ObservedCallSink, StateKey, StateKeyParseError,
    POLICY_VERSION, SHARED_RESULTS_POLICY_VERSION,
};
pub use deja_runtime::replay::{
    shared_results_path, LegacyDigest, SharedResultsEntry, SharedResultsTable,
};
/// Re-export the generic seed-plan pipeline (pure builder, diverged-read
/// classification, ambient template) so the harness materializes seeds from
/// explicit event read/write captures.
/// Whether observation is off entirely (feature on, deja idle). Lets a caller
/// skip boot-time work that only recording or replay needs.
pub fn runtime_mode_is_disabled() -> bool {
    deja_runtime::runtime_mode().is_disabled()
}

/// Explicit, per-collection hash seeding: draw a `BuildHasher` whose keys are
/// recorded and replayed, so a `HashMap`/`HashSet` iterates the same way on
/// replay as it did when recorded. There is deliberately no `Default` — a
/// collection cannot become seeded by accident.
pub use deja_runtime::hash_seed::{
    hash_seed, DejaBuildHasher, DejaHasher, HashKeys, SeededHashMap, SeededHashSet,
};
/// What makes two calls the same call: one order-free identity for the
/// lookup address and the args diff.
pub use deja_runtime::identity;
/// Row identity is read from the schema that owns it, never listed here: the
/// statement, the registry it feeds, and the lookup consumers use.
pub use deja_runtime::replay::{
    register_table_identity, table_identity_columns, table_identity_is_registered,
    TABLE_IDENTITY_SQL,
};
/// Deterministic values derived from a Substitute miss — the sanctioned way to
/// total the recording's partial function without invalidating the experiment.
/// See the module docs for the property ordering (determinism first, honesty
/// last) and why non-collision is the one that is easy to skip and expensive to.
pub use deja_runtime::synth;
/// Re-export the correlation-propagation tracing layer, which mirrors the ingress
/// `request_id` span field into deja-context so spawned-task boundary events
/// inherit the request correlation.
pub use deja_runtime::DejaCorrelationLayer;
/// Convenience re-export for the hook trait (needed by generated delegation).
pub use deja_runtime::DejaHook;
/// Re-export the execution graph tracing layer for framework logger setup.
pub use deja_runtime::ExecutionGraphLayer;
/// What a `Substitute` boundary missed — the value a boundary's `on_miss`
/// expression turns into the host's own error. Deja names the miss; the host
/// decides which of its types can represent one.
pub use deja_runtime::SubstituteMiss;
/// How a `Substitute` lookup actually ended — substituted, synthesized, or
/// stopped. Observed by the seam after the site's reconstruct closure has run,
/// and stamped onto the emitted observation. Replaces the declared `MissPolicy`,
/// which could only report what the boundary said it would do.
pub use deja_runtime::SubstituteOutcome;
/// Re-export the request-boundary fail-stop guard. A `Substitute` miss stops the
/// request by panic-unwind (the only type-erased stop available for an arbitrary
/// return type); actix has no per-request panic isolation, so without this guard
/// the connection closes with no response and the correlation scores as a
/// transport fault instead of the boundary divergence it is. The host wraps its
/// request future in [`catch_fail_stop_async`] and renders `Err(FailStop)` as a
/// 5xx carrying [`FailStop::message`].
pub use deja_runtime::{catch_fail_stop, catch_fail_stop_async, FailStop, FAIL_STOP_SENTINEL};
/// Re-export semantic recording primitives so downstream crates only need
/// one `deja` dependency.
pub use deja_runtime::{
    flush_global_hook, fork_span, global_hook_from_env, installed_runtime_hook, spawn_fork,
    AsyncRecordWriter, BoundaryEvent, CompositeSink, DejaRecord, DisabledHook, EventBuilder,
    Fidelity, GraphNodeSink, JsonlSink, LazyEventFinalizer, MarkerKind, Payload, Provenance,
    RecordSink, RecordedOutput, RecordingHook, SinkPolicy, WriterConfig, WriterStatsSnapshot,
    CURRENT_EVENT_SCHEMA_VERSION, ROLE_INGRESS,
};
/// Re-export callsite identity and runtime hook primitives for the
/// `DEJA_MODE=record|replay` foundation.
pub use deja_runtime::{
    flush_global_runtime_hook, global_runtime_hook_from_env, process_runtime_mode,
    replay_is_active, runtime_mode, set_global_runtime_hook, stable_callsite_hash,
    CallsiteIdentity, CallsiteSource, CaptureVerdict, ExecuteMode, ExecuteShadowToken,
    ReplayLookup, RuntimeHook, RuntimeMode,
};
/// Re-export replay primitives so `deja::*` consumers get the full replay API.
pub use deja_runtime::{
    is_pure_boundary, ArgMismatchPolicy, Divergence, DivergenceKind, ReplayConfig, ReplayHook,
    ReplayReport,
};
/// Re-export the declarative boundary primitives: the per-site
/// [`ReplayStrategy`] enum selects Execute or Substitute behavior, while
/// [`BoundarySemantics`] carries that declaration and the replay helpers map it
/// to the runtime `ExecuteMode`. [`BoundaryDeclaration`] and its enums are
/// metadata-only today; seed planning/reporting will consume them as the DSL
/// grows.
pub use deja_runtime::{
    BoundaryDeclaration, BoundarySemantics, CanonRef, CodecRef, EffectKind, OperationKind,
    Reconstructed, ReplayStrategy, ReturnSemantics,
};

/// Re-export the diesel connection wrapper that captures result rows' binary
/// wire values for wire-faithful DB seeding (issue #35). The vendor swap is
/// one type change at pool construction
/// (`async_bb8_diesel::ConnectionManager<deja::DejaLoadConnection<PgConnection>>`)
/// plus calling the paired query helpers ([`db::get_result_captured`] and
/// friends) at result-returning sites. There is nothing else to wire: no slot
/// to install per checkout, no scope to wrap around a request — the capture
/// rides the query's own return path.
#[cfg(feature = "diesel-pg")]
pub use deja_diesel::DejaLoadConnection;

/// The deja library version, for sinks that stamp provenance on the wire
/// (the recording envelope's `code.deja_version`).
pub const PKG_VERSION: &str = env!("CARGO_PKG_VERSION");

/// During REPLAY only, the per-correlation namespace used to isolate each test
/// case's store (R1: per-correlation key-prefix). Returns `Some(correlation_id)`
/// iff replay is active AND a correlation is in scope; `None` during record/no-op
/// or when no correlation is set, so callers leave physical keys untouched outside
/// replay. A stateful boundary (e.g. the redis seam's `add_prefix`) prepends this
/// to the physical key so each correlation's seeded store stays isolated — no
/// cross-case collisions and no read-modify-write double-apply. The harness seeds
/// each correlation under the SAME `{correlation}:{physical}` namespace.
pub fn replay_key_namespace() -> Option<String> {
    if replay_is_active() {
        deja_context::current_correlation_id()
    } else {
        None
    }
}

/// The ambient correlation id (request / test-case identity) currently in scope,
/// or `None` outside any correlation. UNCONDITIONAL — unlike
/// [`replay_key_namespace`] it is not replay-gated. Instrumented boundaries call
/// this ONCE at boundary-build time to CAPTURE the correlation and thread it
/// explicitly (stamped into the `QuerySpec`, and used to derive the isolation
/// schema) instead of re-reading the ambient thread-local at query-execution
/// time — which can be stale on write paths that run off the request's span.
#[must_use]
pub fn current_correlation_id() -> Option<String> {
    deja_context::current_correlation_id()
}

/// The current correlation ID, or `None` if this thread cannot answer.
///
/// The teardown-safe twin of [`current_correlation_id`]. Use this one from any
/// path that can run inside a destructor; see
/// [`deja_context::try_current_correlation_id`] for why.
pub fn try_current_correlation_id() -> Option<String> {
    deja_context::try_current_correlation_id()
}

/// The per-correlation **pg schema** name used for DB isolation during replay
/// (R1: schema-per-correlation + per-checkout `SET search_path`). A pure,
/// deterministic transform of a correlation id into a valid Postgres identifier:
/// `deja_` + a sanitized prefix + a 16-hex FNV-1a suffix of the full id, so it is
/// always ≤ 63 chars and distinct correlations never collide even after
/// truncation. BOTH sides must agree: the harness creates + seeds
/// `db_schema_for(correlation)`, and the router sets `search_path` to
/// `db_schema_for(current correlation)` on each connection lease.
pub fn db_schema_for(correlation: &str) -> String {
    let mut name = String::from("deja_");
    for ch in correlation.chars().take(40) {
        if ch.is_ascii_alphanumeric() {
            name.push(ch.to_ascii_lowercase());
        } else {
            name.push('_');
        }
    }
    // FNV-1a of the full correlation → collision-resistant suffix.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in correlation.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    name.push('_');
    name.push_str(&format!("{hash:016x}"));
    name
}

/// The `SET search_path` statement that routes a leased pg connection to the
/// active correlation's schema during replay (R1: schema-per-correlation DB
/// isolation). `Some(sql)` iff replay is active with a correlation in scope; the
/// router runs it on every connection checkout (the only vendor-side DB change).
///
/// Uses `"<schema>", public` so the (fully cloned) per-correlation tables resolve
/// FIRST — keeping writes isolated — while shared sequences / functions /
/// extensions still resolve via `public`. When the harness has NOT created the
/// schema (a run without DB isolation), the path simply falls back to `public`,
/// so it is always safe to emit during replay — no env gate, no behavior change.
pub fn replay_search_path_sql() -> Option<String> {
    let correlation = replay_key_namespace()?;
    Some(format!(
        "SET search_path TO \"{}\", public",
        db_schema_for(&correlation)
    ))
}

/// The `SET search_path` statement for an EXPLICIT correlation (R1 replay DB
/// isolation). Unlike [`replay_search_path_sql`], this does NOT read the ambient
/// thread-local — the caller supplies the correlation from a reliable, request-
/// scoped source (e.g. the store's `request_id`), which avoids the checkout-time
/// bleed when connection acquisition resumes off the request's correlation span.
/// The library owns the SQL shape; the vendor routing hook just applies it.
#[must_use]
pub fn replay_search_path_sql_for(correlation: &str) -> String {
    format!(
        "SET search_path TO \"{}\", public",
        db_schema_for(correlation)
    )
}

/// Type-directed capture canonicalisation: a collection whose static Rust type
/// says its order carries no information is recorded in a canonical order, so an
/// order difference in a tape means somebody changed it. Lives in `deja-runtime`
/// because macro-generated code names that crate directly; re-exported here
/// because this facade is the surface a vendor writes against.
pub use deja_runtime::canonical;

/// Small JSON helpers shared by framework-specific boundary hooks.
/// Capture any value for the tape with graceful degradation, resolved at
/// compile time via autoref specialization:
///
/// 1. `Serialize` → structured serde JSON (lossless, the preferred shape);
/// 2. else `Debug`  → `{"debug": "…"}` (lossy, tagged as such);
/// 3. else          → `{"deja_opaque_type": "…"}` (type name only).
///
/// This is the ONE calling convention for argument capture — the boundary
/// macros emit it for every inferred argument and `fields(...)` expression, so
/// instrumenting a boundary never fails to compile because of a non-serde
/// argument, and a hand-written `args = { … }` block is never needed just to
/// dodge a `Serialize` bound.
#[macro_export]
macro_rules! capture {
    ($value:expr) => {{
        #[allow(unused_imports)]
        use $crate::value::{CaptureDebug as _, CaptureOpaque as _, CaptureSerde as _};
        (&&$crate::value::Capture(&$value)).deja_capture()
    }};
}

pub mod value {
    use std::fmt::Debug;

    /// Receiver wrapper for the autoref-specialization capture below. Never
    /// constructed directly — use the [`crate::capture!`] macro, which is the
    /// single calling convention shared by hand-written sites and the code the
    /// boundary macros emit.
    pub struct Capture<'a, T: ?Sized>(pub &'a T);

    // Manual Copy/Clone: a derive would demand `T: Clone`, but `Capture` only
    // holds a reference and must stay `Copy` for ANY `T` (the last-resort
    // by-value arm below moves it out from behind the macro's `&&` receiver).
    impl<T: ?Sized> Clone for Capture<'_, T> {
        fn clone(&self) -> Self {
            *self
        }
    }
    impl<T: ?Sized> Copy for Capture<'_, T> {}

    /// Highest-priority capture: structured serde JSON. Selected whenever the
    /// value implements `Serialize`. A runtime serialization failure (e.g. a
    /// map with non-string keys) records a tagged marker instead of a silent
    /// `null`, so an unserializable arg is distinguishable on the tape.
    pub trait CaptureSerde {
        fn deja_capture(&self) -> serde_json::Value;
    }
    impl<T: serde::Serialize + ?Sized> CaptureSerde for &Capture<'_, T> {
        fn deja_capture(&self) -> serde_json::Value {
            crate::canonical::to_value(self.0).unwrap_or_else(|_| {
                serde_json::json!({
                    "deja_unserializable": std::any::type_name::<T>(),
                })
            })
        }
    }

    /// Middle-priority capture: the value is not `Serialize` but is `Debug`.
    /// Records the tagged Debug rendering — lossy but honest about being so
    /// (the `{"debug": …}` shape is what fidelity reporting keys on).
    pub trait CaptureDebug {
        fn deja_capture(&self) -> serde_json::Value;
    }
    impl<T: Debug + ?Sized> CaptureDebug for Capture<'_, T> {
        fn deja_capture(&self) -> serde_json::Value {
            serde_json::json!({
                "debug": format!("{:?}", self.0),
            })
        }
    }

    /// Last-resort capture: neither `Serialize` nor `Debug`. Records only the
    /// type name (same marker shape the `recordable(opaque)` delegate uses), so
    /// instrumenting a boundary can never be blocked by an opaque argument.
    pub trait CaptureOpaque {
        fn deja_capture(self) -> serde_json::Value;
    }
    impl<T: ?Sized> CaptureOpaque for Capture<'_, T> {
        fn deja_capture(self) -> serde_json::Value {
            serde_json::json!({
                "deja_opaque_type": std::any::type_name::<T>(),
            })
        }
    }

    /// Capture the full Rust debug representation of a value.
    pub fn debug<T: Debug + ?Sized>(value: &T) -> serde_json::Value {
        serde_json::json!({
            "debug": format!("{value:?}"),
        })
    }

    /// Capture a value as structured serde JSON (the v1 "args via serde"
    /// contract). Used by the boundary macro to record inferred arguments as
    /// structured data instead of a lossy Rust Debug string. Falls back to
    /// JSON-null if the value cannot be serialized (it never panics, so a
    /// serialize failure can't take down an instrumented call site).
    pub fn serialize<T: serde::Serialize + ?Sized>(value: &T) -> serde_json::Value {
        crate::canonical::to_value_or_null(value)
    }

    /// Capture the full Rust debug representation of an error.
    pub fn error_debug<T: Debug + ?Sized>(error: &T) -> serde_json::Value {
        serde_json::json!({
            "debug": format!("{error:?}"),
        })
    }

    /// Capture a generic function return value as debug JSON and infer whether
    /// a `Result`-like value is an error from its standard debug shape.
    pub fn result_debug<T: Debug + ?Sized>(value: &T) -> (serde_json::Value, bool) {
        let debug = format!("{value:?}");
        let is_error = debug.starts_with("Err(") || debug.starts_with("Err {");
        (
            serde_json::json!({
                "debug": debug,
                "kind": if is_error { "error" } else { "value" },
            }),
            is_error,
        )
    }

    /// Capture a function return value LOSSLESSLY via `serde` for replay
    /// substitution. Unlike [`result_debug`] (which captures an unrecoverable
    /// Debug string), the produced JSON round-trips: replay can
    /// `serde_json::from_value` it back into the original type and return it
    /// without executing the real call. The boolean marks `Result::Err` using
    /// serde's `{"Err": …}` shape; non-`Result` values are never errors.
    ///
    /// Requires the value to implement `serde::Serialize`; the macro only emits
    /// a call to this for boundaries opted into replay (`#[deja::…(replay)]`).
    pub fn result_serialize<T: serde::Serialize + ?Sized>(value: &T) -> (serde_json::Value, bool) {
        let json = crate::canonical::to_value_or_null(value);
        let is_error = matches!(&json, serde_json::Value::Object(map) if map.contains_key("Err"));
        (json, is_error)
    }

    /// Lossless **Ok-only** recording for `Result`-returning boundaries whose
    /// error type is NOT serde-serializable (e.g. `error_stack::Report`). The
    /// OK value is recorded via `to_value` so replay can reconstruct it; an
    /// `Err` is recorded as a non-reconstructable sentinel (`{"deja_err": …}`)
    /// and marked `is_error`. On replay, `ResultOkCodec` treats that sentinel as
    /// reconstruction failure, so `Substitute` fail-stops instead of falling
    /// through to a live boundary.
    pub fn result_serialize_ok<T: serde::Serialize, E: std::fmt::Debug>(
        result: &Result<T, E>,
    ) -> (serde_json::Value, bool) {
        match result {
            Ok(value) => (crate::canonical::to_value_or_null(value), false),
            Err(error) => (
                serde_json::json!({ "deja_err": format!("{error:?}") }),
                true,
            ),
        }
    }

    /// Versioned, structured record of a database boundary `Result`.
    ///
    /// Unlike [`result_serialize_ok`] (which records errors as an unrecoverable
    /// Debug-string sentinel, `{"deja_err": …}`), this captures the error in a
    /// STRUCTURED form: a stable `kind` discriminant (e.g. `"NotFound"`,
    /// `"UniqueViolation"`, `"Other"`) plus the human-readable `message`. Replay
    /// then matches on the `kind` discriminant rather than string-scanning a
    /// Debug blob, which is robust to message-text drift.
    ///
    /// IMPORTANT: the `Ok` payload is held as a raw `serde_json::Value` (NOT a
    /// typed generic) on purpose. The Kafka→Vector→MinIO transport serializes
    /// integers larger than `i64::MAX` as JSON STRINGS; a bare `u64` struct
    /// field would fail to round-trip through that path. A `serde_json::Value`
    /// tolerates a number that arrives back as either a number or a string.
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
    #[serde(tag = "result")]
    pub enum DejaDatabaseResultPayload {
        Ok {
            value: serde_json::Value,
            type_name: String,
        },
        Err {
            kind: String,
            message: String,
        },
    }

    /// The canonical redis boundary value, shared by the record side (via the
    /// codec), replay, and the seeder — the redis analogue of
    /// [`DejaDatabaseResultPayload`], which the DB path already shares.
    ///
    /// # Why this exists
    ///
    /// The router records a redis result as an externally-tagged enum, so the
    /// wire JSON is a single-key object naming the variant (`{"BulkString":[…]}`).
    /// That enum is defined PRIVATELY in the vendor's `redis_interface`, and in
    /// TWO backend dialects — `redis_rs` (`BulkString`/`SimpleString`/`Int`) and
    /// `fred` (`Bytes`/`String`/`Integer`) — for the same concepts. Consumers
    /// outside that crate (the seeder, replay tooling) otherwise have to re-parse
    /// the JSON by string-matching those tags, which silently rots the moment a
    /// variant is added. This is the one canonical, exhaustively-matchable type;
    /// `#[serde(alias)]` folds the two dialects into one, so a single
    /// `serde_json::from_value::<RedisWireValue>` decodes either backend.
    ///
    /// # Scope
    ///
    /// The full union of what either client's value enum can observably carry
    /// (#45): the scalar variants a plain redis string read (GET-family)
    /// returns, the structured families the seeder can write back natively
    /// (`Array` → `RPUSH`/`ZADD`, `Map` → `HSET`, `Set` → `SADD`, per #39),
    /// and the protocol shapes with no faithful write command (status replies,
    /// push, verbatim, attribute, plus the loud
    /// [`UnsupportedSuccessfulValue`](Self::UnsupportedSuccessfulValue)
    /// catch). The latter group exists because the client adapters below must
    /// be TOTAL — `From<client::Value>` cannot fail — and because tapes the
    /// vendor twins already wrote contain those tags. The refusal to seed them
    /// did not disappear; it moved from "deserializing fails" to the seeder's
    /// exhaustive match, which answers every variant with either a write
    /// command or a named, logged skip. The compiler enforces that (no
    /// wildcard), so adding a variant is a build error, not a 2am corruption.
    // No `Eq`: the `Double(f64)` variant is only `PartialEq`.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    pub enum RedisWireValue {
        /// A cache miss / nil. Filtered upstream by the miss check, never seeded.
        Null,
        /// A signed integer, returned as its decimal ASCII form.
        /// (`fred` names this variant `Integer`.)
        #[serde(alias = "Integer")]
        Int(i64),
        /// A byte string — the dominant redis GET hit. The bytes ARE the value
        /// redis holds (UUIDs, tokens, serialized configs). (`fred`: `Bytes`.)
        #[serde(alias = "Bytes")]
        BulkString(Vec<u8>),
        /// An inline UTF-8 string. (`fred` names this variant `String`.)
        #[serde(alias = "String")]
        SimpleString(String),
        /// A floating-point number, returned in its recorded textual form.
        Double(f64),
        /// A boolean.
        Boolean(bool),
        /// An ordered sequence — a list range read, or a sorted-set range read
        /// (the recorded method name disambiguates; the wire shape is the same).
        /// Both backend dialects name this variant `Array`.
        Array(Vec<RedisWireValue>),
        /// Field/value pairs in wire order — a hash read (HGETALL-family).
        /// Both backend dialects name this variant `Map`.
        Map(Vec<(RedisWireValue, RedisWireValue)>),
        /// An unordered member collection — a set read (`redis_rs` dialect;
        /// `fred` returns sets as `Array`).
        Set(Vec<RedisWireValue>),
        /// The `+OK` status reply (`redis_rs` dialect; `fred` decodes the same
        /// frame as `String("OK")`). A command acknowledgement, not stored
        /// state — the seeder refuses it with a named skip.
        Okay,
        /// The MULTI-queued acknowledgement (`fred` dialect; `redis_rs`
        /// decodes the same `+QUEUED` frame as `SimpleString("QUEUED")`).
        /// Not stored state — the seeder refuses it with a named skip.
        Queued,
        /// A RESP3 attribute-decorated reply (`redis_rs` dialect): the actual
        /// `data` plus out-of-band `attributes` metadata pairs.
        Attribute {
            data: Box<RedisWireValue>,
            attributes: Vec<(RedisWireValue, RedisWireValue)>,
        },
        /// A RESP3 verbatim string (`redis_rs` dialect): a `format` marker
        /// (`"txt"`, `"mkd"`, …) plus the text.
        VerbatimString { format: String, text: String },
        /// A RESP3 push frame (`redis_rs` dialect): the push `kind`
        /// (`"message"`, `"invalidate"`, …) plus its payload values.
        Push {
            kind: String,
            data: Vec<RedisWireValue>,
        },
        /// The loud catch for client values with no faithful wire mapping:
        /// `redis_rs`'s `BigNumber` and `ServerError`, and — required by
        /// `#[non_exhaustive]` on `redis::Value` — any variant a future client
        /// version adds. Recording it named (instead of dropping or guessing)
        /// keeps the tape honest; replaying it back into a client is an error,
        /// and seeding it is a named skip.
        UnsupportedSuccessfulValue { variant: String },
    }

    impl RedisWireValue {
        /// The raw string redis returns for this value, i.e. what a seed
        /// `SET key <value>` must write so the replayed router reads it back
        /// unchanged.
        ///
        /// `BulkString` bytes are decoded lossily to UTF-8: real payment values
        /// (UUIDs, tokens, JSON configs) are UTF-8, and the seed transport is a
        /// string-argument `redis-cli SET`; a genuinely binary value is a
        /// pre-existing limitation of that transport, not this decode. `Null`
        /// yields `None` (nothing to seed), as do the structured families
        /// (`Array`/`Map`/`Set`) — those are not one string, and the seeder
        /// maps them to their own write commands instead (#39) — and the
        /// non-value shapes (status replies, attribute/verbatim/push frames,
        /// the unsupported catch), which no `SET` can faithfully reproduce.
        /// The exact bytes `SET key <value>` must write, for the families that
        /// are one value.
        ///
        /// Prefer this over [`to_redis_string`](Self::to_redis_string) on any
        /// path that writes to redis. A recorded value is frequently NOT UTF-8:
        /// the locker holds encrypted payment-method payloads, and one of them
        /// is what showed this up — `BulkString([171, 143, 136, 250, …])`, which
        /// `from_utf8_lossy` rewrites into replacement characters before the
        /// seeder ever sees it. The lossy form is the right answer for a log
        /// line or a certificate field a human reads; it is the wrong answer for
        /// the write itself, because the value the candidate reads back is then
        /// not the value the recording captured.
        ///
        /// `None` means the same as it does for the string form: nothing to
        /// write, or not one value.
        pub fn to_redis_bytes(&self) -> Option<Vec<u8>> {
            match self {
                Self::BulkString(bytes) => Some(bytes.clone()),
                // The remaining single-value families are textual by
                // construction, so their byte form is their string form.
                Self::Int(_) | Self::SimpleString(_) | Self::Double(_) | Self::Boolean(_) => {
                    self.to_redis_string().map(String::into_bytes)
                }
                Self::Null
                | Self::Array(_)
                | Self::Map(_)
                | Self::Set(_)
                | Self::Okay
                | Self::Queued
                | Self::Attribute { .. }
                | Self::VerbatimString { .. }
                | Self::Push { .. }
                | Self::UnsupportedSuccessfulValue { .. } => None,
            }
        }

        pub fn to_redis_string(&self) -> Option<String> {
            match self {
                Self::Null => None,
                Self::Int(n) => Some(n.to_string()),
                Self::BulkString(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
                Self::SimpleString(s) => Some(s.clone()),
                Self::Double(d) => Some(d.to_string()),
                Self::Boolean(b) => Some(if *b { "1" } else { "0" }.to_owned()),
                Self::Array(_) | Self::Map(_) | Self::Set(_) => None,
                Self::Okay
                | Self::Queued
                | Self::Attribute { .. }
                | Self::VerbatimString { .. }
                | Self::Push { .. }
                | Self::UnsupportedSuccessfulValue { .. } => None,
            }
        }
    }

    // ─── Client adapters (#45) ──────────────────────────────────────────────
    //
    // One definition, adapters at the edges: capture converts client →
    // protocol-shaped tape value, replay converts tape value → client and lets
    // the client write it. These impls live NEXT TO the wire type (the orphan
    // rule permits it — the target type is ours) behind optional features, so
    // a vendor's capture/replay path is `.into()` / `.try_into()` and the
    // whole chain — client enum → tape → seeder → client write — is checked by
    // one compiler run instead of two repos agreeing on serde variant names.
    //
    // Drift policy: NO wildcard arms in these conversions (a `_` here is a bug
    // per docs/design/wire-faithful-seeding.md) — an exhaustive match is the
    // compile-time drift detector when a client upgrade changes its enum. The
    // single exception is the wildcard `#[non_exhaustive]` forces (see the
    // `redis::Value` impl), which maps to the loud
    // [`RedisWireValue::UnsupportedSuccessfulValue`], never to a silent guess.

    /// Capture-side adapter: total — every fred value has a wire form.
    #[cfg(feature = "fred")]
    impl From<fred::types::RedisValue> for RedisWireValue {
        fn from(value: fred::types::RedisValue) -> Self {
            use fred::types::RedisValue as R;
            match value {
                R::Null => Self::Null,
                R::Boolean(b) => Self::Boolean(b),
                R::Integer(i) => Self::Int(i),
                R::Double(d) => Self::Double(d),
                R::String(s) => Self::SimpleString(s.to_string()),
                R::Bytes(b) => Self::BulkString(b.to_vec()),
                R::Queued => Self::Queued,
                R::Array(a) => Self::Array(a.into_iter().map(Self::from).collect()),
                // Map keys are `RedisKey` (bytes): route them through fred's
                // own key→value conversion (`RedisValue::Bytes`) and recurse,
                // so a key takes the same wire form a value with those bytes
                // would.
                R::Map(m) => Self::Map(
                    m.inner()
                        .into_iter()
                        .map(|(k, v)| (Self::from(R::from(k)), Self::from(v)))
                        .collect(),
                ),
            }
        }
    }

    /// Replay-side adapter: fallible — the wire type is the UNION of both
    /// clients' shapes, and fred cannot represent all of them.
    ///
    /// Cross-dialect variants are mapped exactly where fred itself would have
    /// decoded the same RESP frame to a known shape (`Okay` → `String("OK")`,
    /// `Set` → `Array` — fred returns sets as arrays); everything fred has no
    /// representation for is a loud error naming the variant, never a guess.
    #[cfg(feature = "fred")]
    impl TryFrom<RedisWireValue> for fred::types::RedisValue {
        type Error = fred::error::RedisError;

        fn try_from(value: RedisWireValue) -> Result<Self, Self::Error> {
            use RedisWireValue as W;
            match value {
                W::Null => Ok(Self::Null),
                W::Boolean(b) => Ok(Self::Boolean(b)),
                W::Int(i) => Ok(Self::Integer(i)),
                W::Double(d) => Ok(Self::Double(d)),
                W::SimpleString(s) => Ok(Self::String(s.into())),
                W::BulkString(b) => Ok(Self::Bytes(b.into())),
                W::Queued => Ok(Self::Queued),
                W::Array(a) => Ok(Self::Array(
                    a.into_iter()
                        .map(Self::try_from)
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                W::Map(m) => {
                    let pairs = m
                        .into_iter()
                        .map(|(k, v)| Ok((Self::try_from(k)?, Self::try_from(v)?)))
                        .collect::<Result<Vec<_>, Self::Error>>()?;
                    pairs.try_into().map(Self::Map)
                }
                // `redis_rs` dialect, protocol-equivalent in fred: the `+OK`
                // status frame decodes to `String("OK")` in fred, and fred
                // returns RESP set replies as `Array`.
                W::Okay => Ok(Self::String("OK".into())),
                W::Set(items) => Ok(Self::Array(
                    items
                        .into_iter()
                        .map(Self::try_from)
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                // No fred representation: refuse loudly rather than invent one.
                W::Attribute { .. } => Err(fred::error::RedisError::new(
                    fred::error::RedisErrorKind::InvalidArgument,
                    "recorded redis value `Attribute` has no fred representation",
                )),
                W::VerbatimString { .. } => Err(fred::error::RedisError::new(
                    fred::error::RedisErrorKind::InvalidArgument,
                    "recorded redis value `VerbatimString` has no fred representation",
                )),
                W::Push { .. } => Err(fred::error::RedisError::new(
                    fred::error::RedisErrorKind::InvalidArgument,
                    "recorded redis value `Push` has no fred representation",
                )),
                W::UnsupportedSuccessfulValue { variant } => Err(fred::error::RedisError::new(
                    fred::error::RedisErrorKind::InvalidArgument,
                    format!("unsupported redis value variant recorded on the tape: {variant}"),
                )),
            }
        }
    }

    /// Capture-side adapter: total — every redis-rs value has a wire form.
    #[cfg(feature = "redis-rs")]
    impl From<redis::Value> for RedisWireValue {
        fn from(value: redis::Value) -> Self {
            match value {
                redis::Value::Nil => Self::Null,
                redis::Value::Int(i) => Self::Int(i),
                redis::Value::BulkString(bytes) => Self::BulkString(bytes),
                redis::Value::Array(values) => {
                    Self::Array(values.into_iter().map(Self::from).collect())
                }
                redis::Value::SimpleString(s) => Self::SimpleString(s),
                redis::Value::Okay => Self::Okay,
                redis::Value::Map(pairs) => Self::Map(
                    pairs
                        .into_iter()
                        .map(|(k, v)| (Self::from(k), Self::from(v)))
                        .collect(),
                ),
                redis::Value::Attribute { data, attributes } => Self::Attribute {
                    data: Box::new(Self::from(*data)),
                    attributes: attributes
                        .into_iter()
                        .map(|(k, v)| (Self::from(k), Self::from(v)))
                        .collect(),
                },
                redis::Value::Set(values) => {
                    Self::Set(values.into_iter().map(Self::from).collect())
                }
                redis::Value::Double(d) => Self::Double(d),
                redis::Value::Boolean(b) => Self::Boolean(b),
                redis::Value::VerbatimString { format, text } => Self::VerbatimString {
                    format: format.to_string(),
                    text,
                },
                redis::Value::Push { kind, data } => Self::Push {
                    kind: kind.to_string(),
                    data: data.into_iter().map(Self::from).collect(),
                },
                // Carried named, not dropped: these decode from real server
                // frames but have no faithful wire mapping (a big number does
                // not fit `Int`; an in-array server error is not a value).
                redis::Value::BigNumber(_) => Self::UnsupportedSuccessfulValue {
                    variant: "BigNumber".to_owned(),
                },
                redis::Value::ServerError(error) => Self::UnsupportedSuccessfulValue {
                    variant: match error.details() {
                        Some(details) => format!("ServerError({}: {details})", error.code()),
                        None => format!("ServerError({})", error.code()),
                    },
                },
                // `redis::Value` is #[non_exhaustive], so the compiler REQUIRES
                // this wildcard even with every variant of the pinned version
                // matched above — the one arm the "no `_` in adapter
                // conversions" rule cannot delete. The trade-off: a client
                // upgrade that adds a variant is caught at RUNTIME (as this
                // loud tape value, refused by the seeder and erroring on
                // replay-back) instead of at compile time. It must therefore
                // never be silent and never guess.
                _ => Self::UnsupportedSuccessfulValue {
                    variant: "unknown non-exhaustive redis::Value variant".to_owned(),
                },
            }
        }
    }

    /// Replay-side adapter: fallible — an
    /// [`UnsupportedSuccessfulValue`](RedisWireValue::UnsupportedSuccessfulValue)
    /// cannot be handed back to the client and is a loud error naming what was
    /// recorded.
    ///
    /// The fred-dialect `Queued` maps to `SimpleString("QUEUED")` — exactly how
    /// redis-rs decodes the `+QUEUED` status frame (only `+OK` gets `Okay`).
    #[cfg(feature = "redis-rs")]
    impl TryFrom<RedisWireValue> for redis::Value {
        type Error = redis::RedisError;

        fn try_from(value: RedisWireValue) -> Result<Self, Self::Error> {
            use RedisWireValue as W;
            match value {
                W::Null => Ok(Self::Nil),
                W::Int(i) => Ok(Self::Int(i)),
                W::BulkString(bytes) => Ok(Self::BulkString(bytes)),
                W::Array(values) => Ok(Self::Array(
                    values
                        .into_iter()
                        .map(Self::try_from)
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                W::SimpleString(s) => Ok(Self::SimpleString(s)),
                W::Okay => Ok(Self::Okay),
                W::Map(pairs) => Ok(Self::Map(
                    pairs
                        .into_iter()
                        .map(|(k, v)| Ok((Self::try_from(k)?, Self::try_from(v)?)))
                        .collect::<Result<Vec<_>, Self::Error>>()?,
                )),
                W::Attribute { data, attributes } => Ok(Self::Attribute {
                    data: Box::new(Self::try_from(*data)?),
                    attributes: attributes
                        .into_iter()
                        .map(|(k, v)| Ok((Self::try_from(k)?, Self::try_from(v)?)))
                        .collect::<Result<Vec<_>, Self::Error>>()?,
                }),
                W::Set(values) => Ok(Self::Set(
                    values
                        .into_iter()
                        .map(Self::try_from)
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                W::Double(d) => Ok(Self::Double(d)),
                W::Boolean(b) => Ok(Self::Boolean(b)),
                W::VerbatimString { format, text } => Ok(Self::VerbatimString {
                    format: match format.as_str() {
                        "mkd" => redis::VerbatimFormat::Markdown,
                        "txt" => redis::VerbatimFormat::Text,
                        other => redis::VerbatimFormat::Unknown(other.to_owned()),
                    },
                    text,
                }),
                W::Push { kind, data } => Ok(Self::Push {
                    kind: match kind.as_str() {
                        "disconnection" => redis::PushKind::Disconnection,
                        "invalidate" => redis::PushKind::Invalidate,
                        "message" => redis::PushKind::Message,
                        "pmessage" => redis::PushKind::PMessage,
                        "smessage" => redis::PushKind::SMessage,
                        "unsubscribe" => redis::PushKind::Unsubscribe,
                        "punsubscribe" => redis::PushKind::PUnsubscribe,
                        "sunsubscribe" => redis::PushKind::SUnsubscribe,
                        "subscribe" => redis::PushKind::Subscribe,
                        "psubscribe" => redis::PushKind::PSubscribe,
                        "ssubscribe" => redis::PushKind::SSubscribe,
                        other => redis::PushKind::Other(other.to_owned()),
                    },
                    data: data
                        .into_iter()
                        .map(Self::try_from)
                        .collect::<Result<Vec<_>, _>>()?,
                }),
                // `fred` dialect, protocol-equivalent in redis-rs: `+QUEUED`
                // is a plain status string here (only `+OK` gets `Okay`).
                W::Queued => Ok(Self::SimpleString("QUEUED".to_owned())),
                W::UnsupportedSuccessfulValue { variant } => Err((
                    redis::ErrorKind::UnexpectedReturnType,
                    "unsupported redis value variant recorded on the tape",
                    variant,
                )
                    .into()),
            }
        }
    }

    /// A versioned envelope around [`DejaDatabaseResultPayload`].
    ///
    /// Keeping `version` separate lets the recorded shape evolve without
    /// breaking older recordings; replay can branch on `version` if/when the
    /// payload layout changes.
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
    pub struct DejaDatabaseResult {
        pub version: u8,
        #[serde(flatten)]
        pub payload: DejaDatabaseResultPayload,
    }

    impl DejaDatabaseResult {
        /// Current on-disk format version.
        pub const VERSION: u8 = 1;

        pub fn ok(value: serde_json::Value, type_name: impl Into<String>) -> Self {
            Self {
                version: Self::VERSION,
                payload: DejaDatabaseResultPayload::Ok {
                    value,
                    type_name: type_name.into(),
                },
            }
        }

        pub fn err(kind: impl Into<String>, message: impl Into<String>) -> Self {
            Self {
                version: Self::VERSION,
                payload: DejaDatabaseResultPayload::Err {
                    kind: kind.into(),
                    message: message.into(),
                },
            }
        }
    }

    /// Lossless, STRUCTURED recording for database boundaries.
    ///
    /// Emits the [`DejaDatabaseResult`] shape: an `Ok` records the value via
    /// `to_value` (so replay reconstructs it) tagged with its Rust `type_name`;
    /// an `Err` records a structured `{kind, message}` derived by the caller's
    /// `extract_kind` closure (which knows the concrete error type and can map
    /// it to a stable discriminant). The returned bool marks `Result::Err`.
    ///
    /// This replaces [`result_serialize_ok`] for the DB boundary ONLY; non-DB
    /// `replay_ok` boundaries (e.g. redis) keep using `result_serialize_ok`.
    pub fn result_serialize_db<T, E>(
        result: &Result<T, E>,
        extract_kind: impl Fn(&E) -> (String, String),
    ) -> (serde_json::Value, bool)
    where
        T: serde::Serialize,
    {
        let record = match result {
            Ok(value) => DejaDatabaseResult::ok(
                crate::canonical::to_value_or_null(value),
                std::any::type_name::<T>(),
            ),
            Err(error) => {
                let (kind, message) = extract_kind(error);
                DejaDatabaseResult::err(kind, message)
            }
        };
        let json = serde_json::to_value(&record).unwrap_or(serde_json::Value::Null);
        (json, result.is_err())
    }

    /// Capture raw bytes without redaction or truncation.
    pub fn bytes(bytes: &[u8]) -> serde_json::Value {
        let text = std::str::from_utf8(bytes).ok();
        let json = text.and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok());

        serde_json::json!({
            "captured": true,
            "bytes_len": bytes.len(),
            "utf8": text.is_some(),
            "text": text,
            "json": json,
            "raw_bytes": bytes.to_vec(),
        })
    }

    /// Capture optional bytes while preserving why capture was unavailable.
    pub fn optional_bytes(bytes: Option<&[u8]>, missing_reason: &'static str) -> serde_json::Value {
        bytes.map_or_else(
            || {
                serde_json::json!({
                    "captured": false,
                    "reason": missing_reason,
                })
            },
            self::bytes,
        )
    }
}

/// Result-type codecs (#27 / G2): how a boundary's return value is CAPTURED to the
/// tape and RECONSTRUCTED on replay. The two methods map exactly onto the dispatch
/// seam's `extract` (capture) and `reconstruct` closures, so the boundary macro can
/// emit `<C as ReplayCodec>::capture` / `::reconstruct` in place of the ad-hoc
/// `replay` / `replay_ok` / `replay_with` flags.
///
/// A boundary selects a codec via the macro's `codec = <Codec>` knob (or a kit
/// default). The two built-in names `SerdeCodec` and `ResultOkCodec` are
/// recognized by the macro and expand to the proven whole-value / Ok-only serde
/// codegen, so they need no generic arguments at the call site. Any OTHER
/// `codec = path` is a custom `ReplayCodec` impl whose `Value` must equal the
/// boundary's return type — this is how non-serde results (an HTTP response,
/// the DB result envelope) plug in without the bespoke `replay_with` flag.
pub mod codec {
    use std::marker::PhantomData;

    /// The reply canon a protocol codec stamps on a result whose members carry
    /// no order BY THE BOUNDARY'S OWN CONTRACT while the Rust type says `Vec`:
    /// rows of a `SELECT` with no `ORDER BY`, keys from a redis `SCAN`. Names the
    /// `value` array of the `ResultCodec` envelope. Marked, never sorted — the
    /// rows are recorded as they arrived, so a service that (legally, wrongly)
    /// takes `.first()` of an unordered result gets on replay exactly what it
    /// got in the recording.
    pub const UNORDERED_VALUE_ROWS_CANON: &str = "bag:$.value[]";

    /// The capture/reconstruct contract for one boundary return type.
    pub trait ReplayCodec {
        /// The boundary's return type (what `dispatch` resolves `T` to).
        type Value;
        /// Record side: serialize the value to tape JSON and flag `Result::Err`.
        fn capture(value: &Self::Value) -> (serde_json::Value, bool);
        /// Replay side: rebuild the value from recorded JSON. `None` means the
        /// capture could not be reconstructed; the macro maps it to
        /// `Reconstructed::Failed`.
        fn reconstruct(recorded: serde_json::Value) -> Option<Self::Value>;
    }

    /// Whole-value serde codec — the canonical lossless codec for any return type
    /// that round-trips through serde. The macro maps the bare name `SerdeCodec` to
    /// this (no generic argument needed); it can also be named explicitly via
    /// `replay_codec = ::deja::codec::SerdeCodec<MyType>` for a custom site.
    pub struct SerdeCodec<R>(PhantomData<fn() -> R>);

    impl<R> ReplayCodec for SerdeCodec<R>
    where
        R: serde::Serialize + serde::de::DeserializeOwned,
    {
        type Value = R;

        fn capture(value: &R) -> (serde_json::Value, bool) {
            crate::value::result_serialize(value)
        }

        fn reconstruct(recorded: serde_json::Value) -> Option<R> {
            crate::canonical::from_value::<R>(recorded).ok()
        }
    }

    /// Typed `Result` codec — the uniform "recording threw ⇒ replay throws"
    /// contract. Captures the `Ok` arm losslessly OR the error **context** (the
    /// `error_stack::Report`'s current context — the value recovery code
    /// branches on), and reconstructs either arm: a recorded error replays as
    /// `Err(report!(E))` carrying the SAME typed context the recording threw.
    /// Report attachments/backtraces are diagnostics and do not round-trip.
    ///
    /// The wire envelope is byte-compatible with [`crate::value::DejaDatabaseResult`]
    /// (`{version, result: "Ok"|"Err", value/type_name | kind/message}`), so
    /// existing envelope consumers (seed planner, `db::row_state_keys`' visitor)
    /// keep parsing without change; for a fieldless error enum the serialized
    /// `kind` is the variant name string, exactly as the hand-rolled DB mapping
    /// produced.
    ///
    /// Requires the `error-stack` cargo feature.
    #[cfg(feature = "error-stack")]
    pub struct ResultCodec<T, E>(PhantomData<fn() -> (T, E)>);

    #[cfg(feature = "error-stack")]
    impl<T, E> ResultCodec<T, E>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        E: serde::Serialize + serde::de::DeserializeOwned + error_stack::Context,
    {
        /// The `Ok` arm's envelope, for a codec that holds the arm by reference.
        pub fn ok_envelope(inner: &T) -> serde_json::Value {
            serde_json::json!({
                "version": crate::value::DejaDatabaseResult::VERSION,
                "result": "Ok",
                "value": crate::canonical::to_value_or_null(inner),
                "type_name": std::any::type_name::<T>(),
            })
        }

        /// The `Err` arm's envelope, for a codec that holds the report by
        /// reference.
        pub fn err_envelope(report: &error_stack::Report<E>) -> serde_json::Value {
            serde_json::json!({
                "version": crate::value::DejaDatabaseResult::VERSION,
                "result": "Err",
                // For a fieldless enum this serializes to the bare
                // variant-name string ("NotFound"), keeping the wire
                // `kind` identical to the legacy hand-rolled mapping.
                "kind": crate::canonical::to_value_or_null(report.current_context()),
                "message": format!("{report:?}"),
            })
        }
    }

    #[cfg(feature = "error-stack")]
    impl<T, E> ReplayCodec for ResultCodec<T, E>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        E: serde::Serialize + serde::de::DeserializeOwned + error_stack::Context,
    {
        type Value = Result<T, error_stack::Report<E>>;

        fn capture(value: &Self::Value) -> (serde_json::Value, bool) {
            match value {
                Ok(inner) => (Self::ok_envelope(inner), false),
                Err(report) => (Self::err_envelope(report), true),
            }
        }

        fn reconstruct(recorded: serde_json::Value) -> Option<Self::Value> {
            let object = recorded.as_object()?;
            match object.get("result").and_then(serde_json::Value::as_str) {
                Some("Ok") => {
                    let value = object.get("value")?;
                    let inner: T = crate::canonical::from_value(value.clone()).ok()?;
                    Some(Ok(inner))
                }
                Some("Err") => {
                    let kind = object.get("kind")?;
                    // A `kind` that no longer names a variant of the candidate's
                    // error type is a reconstruction FAILURE (never a silent
                    // fabrication) — the seam fail-stops on it.
                    let context: E = crate::canonical::from_value(kind.clone()).ok()?;
                    Some(Err(error_stack::report!(context)))
                }
                _ => None,
            }
        }
    }

    /// Codec adapter for boundaries whose return value is the IN-BAND
    /// wire-capture pair `(value, Option<Vec<WireRow>>)` — a db query result
    /// carrying the physical rows its own connection captured
    /// (`deja::db::get_result_captured` and friends). The tape shape is the
    /// inner codec's, unchanged: the wire rows travel on the event's row image
    /// (attached by `deja::db::recorded_output_with_wire`), never in the
    /// result envelope. Substitution reconstructs the inner value with `None`
    /// wire rows — a physical image is a record-side artifact, meaningless to
    /// fabricate on replay.
    pub struct WithWireCodec<C>(PhantomData<fn() -> C>);

    impl<C> ReplayCodec for WithWireCodec<C>
    where
        C: ReplayCodec,
    {
        type Value = (C::Value, Option<Vec<crate::db::WireRow>>);

        fn capture(value: &Self::Value) -> (serde_json::Value, bool) {
            C::capture(&value.0)
        }

        fn reconstruct(recorded: serde_json::Value) -> Option<Self::Value> {
            C::reconstruct(recorded).map(|value| (value, None))
        }
    }

    /// The [`ReplayCodec`] contract for a return value that can only be read by
    /// consuming it (opensearch's `Response`, `reqwest::Response`). Selected
    /// with `owned_codec = <Codec>` on an `async fn` or a `future = "boxed"`
    /// boundary, and used only while the call is recorded (or shadow-observed
    /// in replay); an inactive build never touches the value.
    ///
    /// Recording must not change what the caller sees, so the work splits in
    /// two. [`Self::read`] consumes the value and returns it rebuilt; its
    /// signature hands the value back whether or not the read worked, and it
    /// runs outside the recorder's panic firewall, so it should do nothing but
    /// read and rebuild. [`Self::record`] turns what was read into tape JSON
    /// inside the firewall, where a panic drops the event and not the request.
    pub trait OwnedReplayCodec {
        /// The boundary's return type.
        type Value;
        /// What [`Self::read`] read, before it becomes tape JSON.
        type Read;
        /// Consume the value and rebuild it for the caller as it was. `Err`
        /// is why it could not be read; the rebuilt value then carries that
        /// failure, and the tape records `{"captured": false, "reason"}`.
        fn read(
            value: Self::Value,
        ) -> impl std::future::Future<Output = (Self::Value, Result<Self::Read, String>)> + Send;
        /// Tape JSON for what was read, and whether it is an error arm. Also
        /// handed the rebuilt value, for what `read` left in it (an error arm).
        fn record(read: Self::Read, value: &Self::Value) -> (serde_json::Value, bool);
        /// Replay side, as [`ReplayCodec::reconstruct`].
        fn reconstruct(recorded: serde_json::Value) -> Option<Self::Value>;
    }
}

/// Helpers for HTTP request/response boundary payloads.
pub mod http {
    /// Normalize headers as a map of header name to all observed values.
    pub fn headers<I, K, V>(headers: I) -> serde_json::Value
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut output = serde_json::Map::new();
        for (name, value) in headers {
            // SHADOW GUARANTEE: this only ever inserts arrays, so the downcast
            // cannot realistically fail — but never panic on a recording path.
            // Skip a malformed entry rather than unwinding into the request.
            if let Some(array) = output
                .entry(name.into())
                .or_insert_with(|| serde_json::Value::Array(Vec::new()))
                .as_array_mut()
            {
                array.push(serde_json::Value::String(value.into()));
            }
        }
        serde_json::Value::Object(output)
    }

    /// Capture an HTTP body as text, parsed JSON when possible, and raw bytes.
    pub fn body(bytes: &[u8]) -> serde_json::Value {
        crate::value::bytes(bytes)
    }

    /// Capture a missing HTTP body with a reason.
    pub fn missing_body(reason: &'static str) -> serde_json::Value {
        serde_json::json!({
            "captured": false,
            "reason": reason,
        })
    }
}

/// The automatic replace boundary (`#[deja::auto]`): what the attribute's expansion calls.
///
/// The host says how a value is captured and rebuilt by naming a [`Host`](auto::Host) in the
/// attribute. Which functions carry the attribute is the host's rule; nothing here knows it.
pub mod auto {
    use std::marker::PhantomData;

    pub use deja_runtime::auto::{
        busy, dispatch_auto, dispatch_auto_async, rebuilding, Capturing, BOUNDARY,
    };
    use serde::{de::DeserializeOwned, Serialize};
    /// For the attribute's expansion, so a crate with marked functions need not depend on it.
    #[doc(hidden)]
    pub use serde_json;
    use serde_json::Value;

    /// How the host captures and rebuilds the values of its marked functions.
    pub trait Host {
        /// `value` as a recording holds it.
        fn capture<T: Serialize>(value: &T) -> Value;

        /// The value a recording holds as `recorded`, or `None` when it does not rebuild.
        fn rebuild<T: DeserializeOwned>(recorded: Value) -> Option<T>;

        /// One argument as a recording holds it. The host may note in `given` what the
        /// argument holds that is protected, for [`Host::capture_result`].
        fn capture_arg<T: Serialize>(value: &T, _given: &mut Vec<Value>) -> Value {
            Self::capture(value)
        }

        /// A result as a recording holds it. `given` is what the host noted about the call's
        /// arguments: a result can hand back, as plain data, something it was given protected.
        fn capture_result<T: Serialize>(value: &T, _given: &[Value]) -> Value {
            Self::capture(value)
        }

        /// For a function that makes a protected value out of plain input: `args` hold that
        /// input in the clear. `result` is what the function made of it, or `None` when it
        /// made nothing that can be captured. Replaces in `args` what must not be recorded.
        fn conceal_input<T: Serialize>(args: &mut Value, result: Option<&T>);
    }

    /// One argument of a marked call.
    pub struct Arg<'a, H, T>(pub &'a T, pub PhantomData<H>);

    impl<'a, H, T> Arg<'a, H, T> {
        pub fn new(value: &'a T) -> Self {
            Self(value, PhantomData)
        }
    }

    /// An argument that serializes is captured by the host.
    pub trait ArgBySerde {
        fn deja_auto_arg(&self, given: &mut Vec<Value>) -> Value;
    }

    impl<H: Host, T: Serialize> ArgBySerde for &Arg<'_, H, T> {
        fn deja_auto_arg(&self, given: &mut Vec<Value>) -> Value {
            H::capture_arg(self.0, given)
        }
    }

    /// Any other argument is recorded as its type. Its `Debug` form is never used: a masked
    /// value prints differently for a value and for its stand-in.
    pub trait ArgByType {
        fn deja_auto_arg(&self, given: &mut Vec<Value>) -> Value;
    }

    impl<H, T> ArgByType for Arg<'_, H, T> {
        fn deja_auto_arg(&self, _given: &mut Vec<Value>) -> Value {
            serde_json::json!({ "deja_type": std::any::type_name::<T>() })
        }
    }

    /// The result type of a marked function.
    pub struct Out<H, T>(PhantomData<(H, fn() -> T)>);

    impl<H, T> Out<H, T> {
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            Self(PhantomData)
        }
    }

    /// A result that serializes and deserializes is rebuilt whole.
    pub trait OutWhole<T> {
        fn deja_auto_capture(
            &self,
            out: &T,
            args: &mut Value,
            makes: bool,
            given: &[Value],
        ) -> Option<Value>;
        fn deja_auto_rebuild(&self, recorded: Value) -> Option<T>;
    }

    impl<H: Host, T: Serialize + DeserializeOwned> OutWhole<T> for &&Out<H, T> {
        fn deja_auto_capture(
            &self,
            out: &T,
            args: &mut Value,
            makes: bool,
            given: &[Value],
        ) -> Option<Value> {
            if makes {
                H::conceal_input(args, Some(out));
            }
            Some(serde_json::json!({ "v": H::capture_result(out, given) }))
        }

        fn deja_auto_rebuild(&self, mut recorded: Value) -> Option<T> {
            H::rebuild(recorded.get_mut("v")?.take())
        }
    }

    /// A `Result` whose `Ok` value serializes and deserializes is rebuilt when it was `Ok`.
    /// A recorded `Err` is not rebuilt: the function runs.
    pub trait OutOk<T, E> {
        fn deja_auto_capture(
            &self,
            out: &Result<T, E>,
            args: &mut Value,
            makes: bool,
            given: &[Value],
        ) -> Option<Value>;
        fn deja_auto_rebuild(&self, recorded: Value) -> Option<Result<T, E>>;
    }

    impl<H: Host, T: Serialize + DeserializeOwned, E> OutOk<T, E> for &Out<H, Result<T, E>> {
        fn deja_auto_capture(
            &self,
            out: &Result<T, E>,
            args: &mut Value,
            makes: bool,
            given: &[Value],
        ) -> Option<Value> {
            match out {
                Ok(value) => {
                    if makes {
                        H::conceal_input(args, Some(value));
                    }
                    Some(serde_json::json!({ "ok": H::capture_result(value, given) }))
                }
                Err(_) => {
                    if makes {
                        H::conceal_input::<()>(args, None);
                    }
                    None
                }
            }
        }

        fn deja_auto_rebuild(&self, mut recorded: Value) -> Option<Result<T, E>> {
            H::rebuild(recorded.get_mut("ok")?.take()).map(Ok)
        }
    }

    /// Any other result cannot be rebuilt: the function runs on replay.
    pub trait OutNever<T> {
        fn deja_auto_capture(
            &self,
            out: &T,
            args: &mut Value,
            makes: bool,
            given: &[Value],
        ) -> Option<Value>;
        fn deja_auto_rebuild(&self, recorded: Value) -> Option<T>;
    }

    impl<H: Host, T> OutNever<T> for Out<H, T> {
        fn deja_auto_capture(
            &self,
            _out: &T,
            args: &mut Value,
            makes: bool,
            _given: &[Value],
        ) -> Option<Value> {
            if makes {
                H::conceal_input::<()>(args, None);
            }
            None
        }

        fn deja_auto_rebuild(&self, _recorded: Value) -> Option<T> {
            None
        }
    }
}

/// Helpers for database boundary payloads.
pub mod db {
    use std::{collections::HashMap, fmt::Debug};

    /// The wire-capture value types: one captured result row / column, binary
    /// wire bytes + type OID verbatim. Produced by the `deja-diesel` wrapper,
    /// carried to the boundary IN-BAND as the second half of the pair the
    /// captured query helpers return.
    pub use deja_runtime::wire_capture::{WireColumn, WireRow};

    /// The in-band captured query helpers: each runs the query through
    /// async-bb8-diesel's `run` closure and takes the wire rows from the SAME
    /// connection in the SAME lexical scope, returning `(result, wire rows)`.
    /// The pair rides the future to the boundary — no ambient state pairs a
    /// capture with a statement, so misattachment is unrepresentable. Call
    /// these instead of `get_result_async` / `get_results_async` /
    /// `first_async` at result-returning sites on an instrumented pool.
    #[cfg(feature = "diesel-pg")]
    pub use deja_diesel::{
        first_captured, get_result_captured, get_results_captured, TableIdentityRow,
    };

    /// Capture a query as its statement plus its bind values as plain JSON,
    /// keyed by placeholder, instead of diesel's `-- binds: [...]` debug
    /// rendering, which printed a map in its iteration order.
    #[cfg(feature = "diesel-pg")]
    pub use deja_diesel::{capture_query, CapturedQuery};

    /// Build the database request payload common to Diesel helpers. Borrows
    /// its inputs so boundary-attribute exprs can evaluate it eagerly while the
    /// same values remain available to the later capture closures.
    pub fn args(
        operation: &'static str,
        table: &str,
        sql: &str,
        inputs: &serde_json::Value,
    ) -> serde_json::Value {
        serde_json::json!({
            "operation": operation,
            "table": table,
            "sql": sql,
            "inputs": inputs,
        })
    }

    /// Build the typed v1 DB query fallback state key wire string.
    pub fn query_state_key(
        operation: &str,
        table: &str,
        sql: &str,
        inputs: &serde_json::Value,
    ) -> String {
        deja_runtime::replay::db_query_state_key(operation, table, sql, inputs).to_wire()
    }

    /// Return the DB table from a structured DB args/request envelope.
    pub fn table_from_event_args(args: &serde_json::Value) -> Option<&str> {
        deja_runtime::replay::db_table_from_event_args(args)
    }

    /// Metadata known by a producer for one database column. Matching is by
    /// [`name`](Self::name); absent fields are left unknown on row images.
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
    pub struct DbColumnMetadata {
        pub name: String,
        pub type_oid: Option<u32>,
        pub type_name: Option<String>,
        pub nullable: Option<bool>,
    }

    /// One typed database column image. Metadata is optional because a producer
    /// may know only names/values; consumers must prefer present metadata and may
    /// fill gaps from a catalog.
    ///
    /// `value` is the SEMANTIC representation (serde projection of the row
    /// type) — what identity, diffing, and Substitute consume. `wire` is the
    /// PHYSICAL representation: the hex-encoded binary wire bytes (`typsend`
    /// output) postgres sent for this column, captured verbatim by the
    /// `deja-diesel` connection wrapper before `FromSql` consumed them.
    /// Physical is seeding-only — never diffed, never substituted (design:
    /// docs/design/wire-faithful-seeding.md, "two representations, one escape
    /// hatch"). `wire: None` on a row whose [`DbRowImage::wire_format`] is
    /// `"binary"` means SQL NULL; on any other row it means "not captured"
    /// (old tape / no wrapper).
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
    pub struct DbColumnImage {
        pub name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub type_oid: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub type_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub nullable: Option<bool>,
        pub value: serde_json::Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub wire: Option<String>,
    }

    type MetadataByName<'a> = HashMap<&'a str, &'a DbColumnMetadata>;

    fn metadata_lookup(metadata: &[DbColumnMetadata]) -> MetadataByName<'_> {
        metadata
            .iter()
            .map(|column| (column.name.as_str(), column))
            .collect()
    }

    fn column_image_from_value(
        name: &str,
        value: &serde_json::Value,
        metadata: Option<&DbColumnMetadata>,
    ) -> DbColumnImage {
        DbColumnImage {
            name: name.to_owned(),
            type_oid: metadata.and_then(|column| column.type_oid),
            type_name: metadata.and_then(|column| column.type_name.clone()),
            nullable: metadata.and_then(|column| column.nullable),
            value: value.clone(),
            wire: None,
        }
    }

    fn row_image_from_json_object_with_lookup(
        table: &str,
        row: &serde_json::Map<String, serde_json::Value>,
        metadata_by_name: &MetadataByName<'_>,
    ) -> Option<DbRowImage> {
        if row.is_empty() {
            return None;
        }
        let columns = row
            .iter()
            .map(|(name, value)| {
                column_image_from_value(name, value, metadata_by_name.get(name.as_str()).copied())
            })
            .collect();
        Some(DbRowImage::new(table, columns))
    }

    /// Typed database row image carried by `RecordedOutput::{result_image,pre_image}`.
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
    pub struct DbRowImage {
        pub deja_image: String,
        pub version: u8,
        pub table: String,
        pub columns: Vec<DbColumnImage>,
        /// `Some("binary")` when EVERY column of this row carries its physical
        /// wire image ([`DbColumnImage::wire`]; `wire: None` under this flag
        /// is SQL NULL). Absent on old tapes and on rows whose capture could
        /// not be joined — consumers fall back to the semantic path then.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub wire_format: Option<String>,
    }

    impl DbRowImage {
        pub const KIND: &'static str = "db_row";
        pub const VERSION: u8 = 1;
        /// The one wire format the capture produces: verbatim binary
        /// (`typsend`) bytes. Diesel receives results in binary format,
        /// always — see the design doc's binary-format decision.
        pub const WIRE_FORMAT_BINARY: &'static str = "binary";

        pub fn new(table: impl Into<String>, columns: Vec<DbColumnImage>) -> Self {
            Self {
                deja_image: Self::KIND.to_string(),
                version: Self::VERSION,
                table: table.into(),
                columns,
                wire_format: None,
            }
        }

        pub fn from_json_object(
            table: &str,
            row: &serde_json::Map<String, serde_json::Value>,
        ) -> Option<Self> {
            Self::from_json_object_with_metadata(table, row, &[])
        }

        pub fn from_json_object_with_metadata(
            table: &str,
            row: &serde_json::Map<String, serde_json::Value>,
            metadata: &[DbColumnMetadata],
        ) -> Option<Self> {
            let metadata_by_name = metadata_lookup(metadata);
            row_image_from_json_object_with_lookup(table, row, &metadata_by_name)
        }

        pub fn to_value(&self) -> serde_json::Value {
            serde_json::to_value(self).unwrap_or(serde_json::Value::Null)
        }
    }

    /// Build typed row images from one row object or an array of row objects.
    ///
    /// Existing callers use this compatibility helper and therefore continue to
    /// emit column names and values with metadata left as `None`.
    pub fn row_images(table: &str, value: &serde_json::Value) -> Vec<DbRowImage> {
        row_images_with_metadata(table, value, &[])
    }

    /// Build typed row images from one row object or an array of row objects,
    /// copying producer-supplied metadata into columns with matching names.
    pub fn row_images_with_metadata(
        table: &str,
        value: &serde_json::Value,
        metadata: &[DbColumnMetadata],
    ) -> Vec<DbRowImage> {
        let metadata_by_name = metadata_lookup(metadata);
        match value {
            serde_json::Value::Object(map) => {
                row_image_from_json_object_with_lookup(table, map, &metadata_by_name)
                    .into_iter()
                    .collect()
            }
            serde_json::Value::Array(items) => items
                .iter()
                .filter_map(|value| {
                    value.as_object().and_then(|map| {
                        row_image_from_json_object_with_lookup(table, map, &metadata_by_name)
                    })
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Register schema identity from `(table, column)` rows in key order — the
    /// shape [`crate::TABLE_IDENTITY_SQL`] returns. Groups the rows and hands
    /// them to the registry, so every populator folds them the same way.
    pub fn register_table_identity_rows(rows: impl IntoIterator<Item = (String, String)>) {
        let mut by_table: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        for (table, column) in rows {
            by_table.entry(table).or_default().push(column);
        }
        crate::register_table_identity(by_table);
    }

    /// Convert row images into the compact event image payload.
    pub fn row_image_payload(table: &str, value: &serde_json::Value) -> Option<serde_json::Value> {
        row_image_payload_with_metadata(table, value, &[])
    }

    /// Convert metadata-backed row images into the compact event image payload.
    pub fn row_image_payload_with_metadata(
        table: &str,
        value: &serde_json::Value,
        metadata: &[DbColumnMetadata],
    ) -> Option<serde_json::Value> {
        let mut images = row_images_with_metadata(table, value, metadata);
        match images.len() {
            0 => None,
            1 => images.pop().map(|image| image.to_value()),
            _ => Some(serde_json::Value::Array(
                images.into_iter().map(|image| image.to_value()).collect(),
            )),
        }
    }

    fn to_hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            use std::fmt::Write as _;
            // Writing to a String cannot fail.
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    /// Attach wrapper-captured physical wire rows
    /// ([`WireRow`]) to the serde row images and
    /// render the compact event image payload. This is the producer side of
    /// the two-representation split: the serde value stays the semantic
    /// record; each column additionally carries its verbatim binary wire
    /// bytes + type OID for seeding.
    ///
    /// The join is validated before anything is attached — ALL of:
    /// - at least as many captured rows as serde rows, paired by index
    ///   (result-set order on both sides; `get_result` consumes only the
    ///   first row of a wider set, hence prefix pairing);
    /// - every serde column name present exactly once among the captured
    ///   columns of its row;
    /// - NULL alignment per column (serde `null` ⇔ captured SQL NULL).
    ///
    /// Any violation drops the ENTIRE physical attachment and returns the
    /// plain semantic payload — a capture that cannot be joined with
    /// confidence is discarded, never misattached. Note what is deliberately
    /// NOT compared: the semantic value's content against the wire bytes.
    /// The two are independent projections of the row type and their
    /// disagreement (e.g. `{"TxnId": …}` in a varchar column, issue #35) is
    /// the reason the physical image exists.
    pub fn row_image_payload_with_wire(
        table: &str,
        value: &serde_json::Value,
        wire_rows: &[WireRow],
    ) -> Option<serde_json::Value> {
        let mut images = row_images_with_metadata(table, value, &[]);
        if images.is_empty() {
            return None;
        }
        if !wire_rows.is_empty()
            && wire_rows.len() >= images.len()
            && wire_join_is_sound(&images, wire_rows)
        {
            for (image, wire_row) in images.iter_mut().zip(wire_rows) {
                attach_wire_row(image, wire_row);
            }
        }
        match images.len() {
            1 => images.pop().map(|image| image.to_value()),
            _ => Some(serde_json::Value::Array(
                images.into_iter().map(|image| image.to_value()).collect(),
            )),
        }
    }

    /// Validate the serde-row ↔ wire-row pairing described on
    /// [`row_image_payload_with_wire`]. Pure check, attaches nothing.
    fn wire_join_is_sound(images: &[DbRowImage], wire_rows: &[WireRow]) -> bool {
        images.iter().zip(wire_rows).all(|(image, wire_row)| {
            image.columns.iter().all(|column| {
                let mut matches = wire_row
                    .columns
                    .iter()
                    .filter(|wire| wire.name == column.name);
                match (matches.next(), matches.next()) {
                    // Exactly one captured column with this name, and NULLs
                    // line up on both sides.
                    (Some(wire), None) => column.value.is_null() == wire.bytes.is_none(),
                    // Missing or ambiguous (duplicate name): unsound.
                    _ => false,
                }
            })
        })
    }

    fn attach_wire_row(image: &mut DbRowImage, wire_row: &WireRow) {
        for column in &mut image.columns {
            // Soundness was checked: exactly one wire column matches.
            if let Some(wire) = wire_row
                .columns
                .iter()
                .find(|wire| wire.name == column.name)
            {
                column.wire = wire.bytes.as_deref().map(to_hex);
                if column.type_oid.is_none() {
                    column.type_oid = wire.type_oid;
                }
            }
        }
        image.wire_format = Some(DbRowImage::WIRE_FORMAT_BINARY.to_string());
    }

    /// Build a typed DB row key from one structured row/object when a pragmatic
    /// primary-key column is present.
    pub fn row_state_key(table: &str, row: &serde_json::Value) -> Option<crate::StateKey> {
        deja_runtime::replay::db_row_state_key(table, row)
    }

    /// Extract all typed DB row keys from a structured DB Ok value or row array.
    pub fn row_state_keys(table: &str, value: &serde_json::Value) -> Vec<crate::StateKey> {
        deja_runtime::replay::db_row_state_keys(table, value)
    }

    /// Which side(s) of state one DB operation touches. Mirrors the event
    /// builder's `state_read_to`/`state_write_to`/`state_touch_to` axes; each
    /// generic query helper declares its axis as a compile-time constant.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum StateAxis {
        /// Row-returning or scalar read (`find*`, `filter`, `count`).
        Read,
        /// Pure write (`insert`, `update`, `delete`).
        Write,
        /// Read-then-write (`update_with_results`, `update_by_id`,
        /// `delete_one_with_result`).
        Touch,
    }

    /// Derive row-exact READ keys from the rendered SQL's trailing bind list
    /// (diesel `debug_query` emits `… -- binds: [...]`). This is the explicit
    /// producer for reads whose RESULT carries no row — most importantly a
    /// NotFound read, which otherwise records an empty read set and starves
    /// seed planning of the read's identity.
    ///
    /// Conservative by construction: a key is produced only when EVERY column
    /// of the table's schema key is bound by equality in this statement — a
    /// partial key does not identify a row — and any bind list that does not
    /// parse yields no keys (never a guess).
    pub fn binds_read_keys(table: &str, sql: &str) -> Vec<String> {
        let Some(binds_at) = sql.rfind(" -- binds: ") else {
            return Vec::new();
        };
        let (query, binds_raw) = sql.split_at(binds_at);
        let binds_raw = binds_raw.trim_start_matches(" -- binds: ").trim();
        // Diesel debug-prints binds as a bracketed list; strings/numbers/bools
        // are JSON-compatible. Anything richer fails the parse and yields no
        // keys rather than a fabricated one.
        let Ok(binds) = serde_json::from_str::<Vec<serde_json::Value>>(binds_raw) else {
            return Vec::new();
        };

        deja_runtime::replay::row_keys_for_binds(table, query, &binds)
            .into_iter()
            .map(|key| key.to_wire())
            .fold(Vec::new(), |mut keys, wire| {
                if !keys.contains(&wire) {
                    keys.push(wire);
                }
                keys
            })
    }

    /// Explicit producer API for one DB query result: the full
    /// [`crate::RecordedOutput`] — codec envelope + typed row state keys +
    /// row image — routed by the operation's [`StateAxis`].
    ///
    /// This is the fold replacement for the hand-rolled per-op capture
    /// closures: the boundary macro's `result = …` escape hatch calls it with
    /// the fn's own `table`/`sql` args. The recorder itself never infers state
    /// (`finish` stamps only explicit captures); this helper IS the explicit
    /// producer, and improving its derivation (e.g. the binds parser) is a
    /// deja-side change needing no vendor edit.
    ///
    /// Attaches NO physical wire image: use this for writes, scalar results,
    /// and any path without an in-band capture. A result-returning read whose
    /// query ran through the captured helpers hands its wire rows to
    /// [`recorded_output_with_wire`] instead — there is no ambient channel a
    /// capture could arrive through.
    ///
    /// Requires the `error-stack` cargo feature.
    #[cfg(feature = "error-stack")]
    pub fn recorded_output<T, E>(
        axis: StateAxis,
        table: &str,
        sql: &str,
        result: &Result<T, error_stack::Report<E>>,
    ) -> crate::RecordedOutput
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        E: serde::Serialize + serde::de::DeserializeOwned + error_stack::Context,
    {
        recorded_output_with_wire(axis, table, sql, result, None)
    }

    /// [`recorded_output`] with the physical wire rows the query's own
    /// connection captured, passed IN-BAND by the caller: the boundary fn
    /// returns the `(result, wire)` pair the captured query helpers produce
    /// (`get_result_captured` and friends), and its `result = …` expression
    /// hands both halves here. The rows are attached to the serde row images
    /// via the same validated join as ever
    /// ([`row_image_payload_with_wire`]) — an unjoinable capture is dropped,
    /// never misattached — and `wire: None` yields exactly
    /// [`recorded_output`]'s payload.
    ///
    /// Requires the `error-stack` cargo feature.
    #[cfg(feature = "error-stack")]
    pub fn recorded_output_with_wire<T, E>(
        axis: StateAxis,
        table: &str,
        sql: &str,
        result: &Result<T, error_stack::Report<E>>,
        wire: Option<&[WireRow]>,
    ) -> crate::RecordedOutput
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        E: serde::Serialize + serde::de::DeserializeOwned + error_stack::Context,
    {
        use crate::codec::{ReplayCodec, ResultCodec};

        let (envelope, is_error) = ResultCodec::<T, E>::capture(result);
        let ok_value = (!is_error)
            .then(|| envelope.get("value").cloned())
            .flatten();
        let mut output = crate::RecordedOutput::new(envelope, is_error);

        // Row-exact keys from rows the result actually carried.
        let row_keys: Vec<String> = ok_value
            .as_ref()
            .map(|value| {
                row_state_keys(table, value)
                    .into_iter()
                    .map(|key| key.to_wire())
                    .collect()
            })
            .unwrap_or_default();
        // Row-exact keys from the query's own binds — covers reads whose
        // result carries no row (NotFound) and writes addressed by PK.
        let bind_keys = binds_read_keys(table, sql);

        for key in row_keys.iter().chain(bind_keys.iter()) {
            output = match axis {
                StateAxis::Read => output.with_read_key(key.clone()),
                StateAxis::Write => output.with_write_key(key.clone()),
                StateAxis::Touch => output
                    .with_read_key(key.clone())
                    .with_write_key(key.clone()),
            };
        }

        if let Some(value) = ok_value {
            let image = match wire {
                Some(rows) => row_image_payload_with_wire(table, &value, rows),
                None => row_image_payload(table, &value),
            };
            if let Some(image) = image {
                output = output.with_result_image(image);
            }
            // A multi-row result is a set of rows unless the statement said
            // otherwise. Derived here, from the statement this boundary ran,
            // because this is the one place both the rows and the SQL are in
            // hand; nobody declares a path.
            if value.is_array() && !sql_has_top_level_order_by(sql) {
                output = output.with_reply_canon(crate::CanonRef::new(
                    crate::codec::UNORDERED_VALUE_ROWS_CANON,
                ));
            }
        }
        output
    }

    /// Does this statement impose an order on its rows at the top level?
    ///
    /// `ORDER BY` inside a subquery orders the subquery, not the rows this
    /// boundary returns, so nesting depth is tracked. String literals are
    /// skipped so a bound value containing the words does not count, and
    /// diesel's trailing `-- binds: [...]` list is cut off for the same reason.
    /// Conservative on anything it cannot follow — unbalanced parentheses, an
    /// unterminated quote — it answers `true`, i.e. "ordered", which leaves the
    /// result exactly as it was recorded before this existed.
    #[must_use]
    pub fn sql_has_top_level_order_by(sql: &str) -> bool {
        let statement = sql.split(" -- binds: ").next().unwrap_or(sql);
        let bytes = statement.as_bytes();
        let mut depth: usize = 0;
        let mut index = 0;
        while index < bytes.len() {
            match bytes[index] {
                b'(' => depth += 1,
                b')' => match depth.checked_sub(1) {
                    Some(next) => depth = next,
                    None => return true,
                },
                quote @ (b'\'' | b'"') => {
                    // Skip to the closing quote; a doubled quote is an escape.
                    let mut close = index + 1;
                    loop {
                        match bytes.get(close) {
                            None => return true,
                            Some(&byte) if byte == quote => {
                                if bytes.get(close + 1) == Some(&quote) {
                                    close += 2;
                                    continue;
                                }
                                break;
                            }
                            Some(_) => close += 1,
                        }
                    }
                    index = close;
                }
                _ if depth == 0
                    && statement.is_char_boundary(index)
                    && statement[index..]
                        .get(..8)
                        .is_some_and(|word| word.eq_ignore_ascii_case("ORDER BY"))
                    && (index == 0 || bytes[index - 1].is_ascii_whitespace()) =>
                {
                    return true;
                }
                _ => {}
            }
            index += 1;
        }
        // Parentheses still open at the end: a statement this cannot follow.
        depth != 0
    }

    /// Metadata for a database query boundary.
    #[derive(Debug, Clone)]
    pub struct QuerySpec {
        pub boundary: &'static str,
        pub component: &'static str,
        pub operation: &'static str,
        pub table: String,
        pub sql: String,
        pub inputs: serde_json::Value,
        pub correlation_id: Option<String>,
        pub read_set: Vec<String>,
        pub write_set: Vec<String>,
        pub declaration: crate::BoundaryDeclaration,
    }

    impl QuerySpec {
        pub fn new(
            operation: &'static str,
            table: impl Into<String>,
            sql: impl Into<String>,
            inputs: serde_json::Value,
        ) -> Self {
            Self {
                boundary: "db",
                component: "db",
                operation,
                table: table.into(),
                sql: sql.into(),
                inputs,
                correlation_id: None,
                read_set: Vec::new(),
                write_set: Vec::new(),
                declaration: crate::BoundaryDeclaration::default().effect(crate::EffectKind::Db),
            }
        }

        pub fn component(mut self, component: &'static str) -> Self {
            self.component = component;
            self
        }

        pub fn boundary(mut self, boundary: &'static str) -> Self {
            self.boundary = boundary;
            self
        }

        pub fn correlation_id(mut self, correlation_id: Option<String>) -> Self {
            self.correlation_id = correlation_id;
            self
        }

        pub fn declaration(mut self, declaration: crate::BoundaryDeclaration) -> Self {
            self.declaration = declaration;
            self
        }

        pub fn operation_kind(mut self, op: crate::OperationKind) -> Self {
            self.declaration = self.declaration.operation(op);
            self
        }

        pub fn return_semantics(mut self, returns: crate::ReturnSemantics) -> Self {
            self.declaration = self.declaration.returns(returns);
            self
        }

        pub fn codec(mut self, codec: crate::CodecRef) -> Self {
            self.declaration = self.declaration.codec(codec);
            self
        }

        pub fn with_read_set(mut self, keys: Vec<String>) -> Self {
            self.read_set = keys;
            self
        }

        pub fn with_write_set(mut self, keys: Vec<String>) -> Self {
            self.write_set = keys;
            self
        }

        pub fn state_read_to(mut self, key: impl Into<String>) -> Self {
            self.read_set = vec![key.into()];
            self.write_set.clear();
            self
        }

        pub fn state_write_to(mut self, key: impl Into<String>) -> Self {
            self.read_set.clear();
            self.write_set = vec![key.into()];
            self
        }

        pub fn state_touch_to(mut self, key: impl Into<String>) -> Self {
            let key = key.into();
            self.read_set = vec![key.clone()];
            self.write_set = vec![key];
            self
        }
    }

    /// Coarse result shape to record for a generic database helper.
    #[derive(Debug, Clone, Copy)]
    pub enum QueryResultKind {
        Value,
        Rows,
        Optional,
        Count,
        Bool,
        Unit,
    }
}

/// Private implementation details used by the macro-generated code.
/// Not part of the public API — the `deja::*` attribute macros call these.
/// Support for hosts that need to drive their own boundaries from a test.
///
/// Recording is gated on a correlation being CURRENT on the thread, not merely
/// on a decision having been registered for one — [`set_recording_decision`]
/// alone records nothing. Entering a correlation needs `deja_context::enter`
/// and `ContextSnapshot`, and a host that only depends on this facade cannot
/// reach them; it has to add `deja-context` as a second dependency purely to
/// write a test. This module is the one thing such a test actually needs.
///
/// This is NOT [`__private`], which exists for macro expansion and may widen or
/// change without notice. This surface is small and deliberate: one function,
/// returning an opaque guard the caller binds and never names.
///
/// # Which door this is
///
/// Every way of making a correlation current writes the same thread-local pair
/// through `deja_context::set_current_context`, in one of two shapes:
///
/// - **scoped** — `enter` / `enter_correlation_id` return a `ContextGuard` that
///   restores the previous context on drop. This function is one of these.
/// - **unscoped** — `set_current_correlation` and
///   `set_current_correlation_with_decision` return nothing; the caller owns
///   restoration. The correlation layer uses these for an on-change model where
///   the span tree restores the previous value, which is why they hand back no
///   guard.
///
/// A test wants the scoped shape: the context must come back down, or it leaks
/// into whatever runs next in the same binary. So this delegates to `enter`
/// rather than to the unscoped installers — the alternative would be
/// reimplementing `ContextGuard` above the facade.
///
/// The decision is not ambiguous here, which is the other half of the question:
/// this always installs `Record`. The unscoped installers can leave a
/// correlation current with *no* decision — resolved from a registry entry that
/// may already be gone, or passed as `None` — and the capture gate reads that as
/// "no decision" and skips, silently. This function has no such state.
///
/// ```no_run
/// let _recording = deja::test_support::recording_correlation("req-under-test");
/// // boundaries called from here until `_recording` drops are recorded
/// ```
/// The Redis protocol's own statements about order, applied by the
/// `#[deja::redis]` kit to the reply of every redis boundary. Redis, not any
/// service: which commands return an unordered collection is a property of the
/// protocol, read off the `command` the site already records in its args.
pub mod redis {
    /// Commands whose reply is a SET or a scan page by Redis's contract — the
    /// members arrive in whatever order the server's hash table held them.
    /// `LRANGE`, `ZRANGE`, `XRANGE` and every list/stream/sorted-set read are
    /// deliberately absent: their order is the value.
    pub const UNORDERED_REPLY_COMMANDS: &[&str] = &[
        "SCAN",
        "SSCAN",
        "HSCAN",
        "SMEMBERS",
        "SINTER",
        "SUNION",
        "SDIFF",
        "KEYS",
        "HKEYS",
        "HVALS",
        "SRANDMEMBER",
    ];

    /// Shape the recorded reply of a redis boundary: the codec's capture, with
    /// the reply canon stamped when the recorded `command` is one whose reply
    /// carries no order. `args` is the site's own args object; a site that
    /// records no `command` gets no mark.
    #[must_use]
    pub fn recorded_reply(
        capture: (serde_json::Value, bool),
        args: &serde_json::Value,
    ) -> crate::RecordedOutput {
        let output = crate::RecordedOutput::from(capture);
        if output.is_error {
            return output;
        }
        let unordered = args
            .get("command")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|command| {
                UNORDERED_REPLY_COMMANDS
                    .iter()
                    .any(|known| known.eq_ignore_ascii_case(command))
            });
        if unordered {
            output.with_reply_canon(crate::CanonRef::new(
                crate::codec::UNORDERED_VALUE_ROWS_CANON,
            ))
        } else {
            output
        }
    }
}

pub mod test_support {
    /// Make `correlation_id` the current correlation, recording every boundary
    /// crossed while the returned guard is alive.
    ///
    /// Bind the guard — dropping it immediately (`let _ = ...`) restores the
    /// previous context before any boundary runs, which records nothing and is
    /// the mistake this function exists to make hard.
    #[must_use = "the correlation is only current while the guard is alive"]
    pub fn recording_correlation(correlation_id: impl Into<String>) -> deja_context::ContextGuard {
        deja_context::enter(
            deja_context::ContextSnapshot::new(correlation_id).with_recording_decision(true),
        )
    }
}

pub mod __private {
    pub use deja_context::current_correlation_id;
    // The single boundary-crossing seam the `#[deja::boundary]` family emits.
    // `dispatch` owns ALL replay/record/execute control flow internally, so the
    // macro names no replay-only operation. The older `replay_boundary` /
    // `boundary_execute_mode` / `execute_shadow_*` seams are re-exported only for
    // backward compatibility (they are `#[deprecated]` in deja-record and are
    // subsumed by `dispatch`).
    #[allow(deprecated)]
    pub use deja_runtime::{
        boundary_execute_mode, current_span_instance, current_span_path, dispatch, dispatch_async,
        dispatch_async_serving, dispatch_serving, execute_shadow_observe_boundary,
        execute_shadow_peek_boundary, fail_stop_absent_executor,
        fail_stop_execute_shadow_unavailable, fail_stop_substitute_miss, finish_boundary_event,
        next_boundary_occurrence, observation_is_active, owned_dispatch_async,
        record_boundary_async, record_boundary_async_lazy, record_boundary_sync,
        record_boundary_sync_lazy, replay_boundary, replay_is_active, runtime_mode,
        stable_callsite_hash, substitute_observe_boundary, substitute_peek_boundary,
        unreadable_capture_reason, BoundarySpec, CallsiteIdentity, CallsiteSource,
        CrossingObservation, ExecuteMode, ExecuteShadowToken, ReconstructInput, Reconstructed,
        RecordedOutput, RuntimeMode, SubstituteOutcome, SubstitutePeek, SubstituteToken,
    };
    // The round-trip comparator every dispatch call passes: the recorder
    // compares each recorded value with its rebuilt copy.
    pub use deja_runtime::{
        compare, round_trip,
        round_trip::{Comparison, RoundTrip, MAX_CHECKED_BYTES},
    };
    // Declarative boundary model: the per-site `ReplayStrategy` enum selects
    // Execute or Substitute behavior, and `BoundarySemantics` is the descriptor
    pub use deja_runtime::{
        BoundaryDeclaration, BoundarySemantics, CanonRef, CodecRef, EffectKind, OperationKind,
        ReplayStrategy, ReturnSemantics,
    };
}

#[cfg(test)]
mod capture_tests {
    //! Compile-time proof of the autoref-specialization priority order:
    //! Serialize beats Debug beats opaque, decided per concrete type.

    /// `Serialize` but NOT `Debug` → structured serde JSON.
    #[derive(serde::Serialize)]
    struct SerdeOnly {
        amount: u32,
    }

    /// `Debug` but NOT `Serialize` → tagged Debug rendering.
    #[derive(Debug)]
    struct DebugOnly {
        // Read only through the derived Debug rendering the test asserts on.
        #[allow(dead_code)]
        amount: u32,
    }

    /// Both → serde wins (the higher-priority arm).
    #[derive(serde::Serialize, Debug)]
    struct Both {
        amount: u32,
    }

    /// Neither → opaque type-name marker.
    struct Opaque;

    #[test]
    fn serialize_only_captures_structured_json() {
        let captured = crate::capture!(SerdeOnly { amount: 7 });
        assert_eq!(captured, serde_json::json!({"amount": 7}));
    }

    #[test]
    fn debug_only_captures_tagged_debug_string() {
        let captured = crate::capture!(DebugOnly { amount: 7 });
        assert_eq!(
            captured,
            serde_json::json!({"debug": "DebugOnly { amount: 7 }"})
        );
    }

    #[test]
    fn serialize_beats_debug_when_both_available() {
        let captured = crate::capture!(Both { amount: 7 });
        assert_eq!(captured, serde_json::json!({"amount": 7}));
    }

    #[test]
    fn opaque_captures_type_name_marker() {
        let captured = crate::capture!(Opaque);
        let marker = captured
            .get("deja_opaque_type")
            .and_then(|v| v.as_str())
            .expect("opaque marker present");
        assert!(marker.ends_with("Opaque"), "marker names the type");
    }

    #[test]
    fn references_capture_through_to_the_value() {
        let value = Both { amount: 9 };
        let by_ref = crate::capture!(&value);
        assert_eq!(by_ref, serde_json::json!({"amount": 9}));
    }

    #[test]
    fn runtime_serialize_failure_records_tagged_marker_not_null() {
        // A map with non-string keys serializes to an Err in serde_json.
        let bad: std::collections::HashMap<Vec<u8>, u32> =
            std::collections::HashMap::from([(vec![1u8], 1u32)]);
        let captured = crate::capture!(bad);
        assert!(
            captured.get("deja_unserializable").is_some(),
            "runtime to_value failure must be tagged, never a silent null: {captured}"
        );
    }
}

#[cfg(test)]
mod db_row_image_tests {
    use crate::db::{
        row_image_payload, row_image_payload_with_metadata, row_images, row_images_with_metadata,
        DbColumnImage, DbColumnMetadata, DbRowImage,
    };

    fn column<'a>(columns: &'a [DbColumnImage], name: &str) -> &'a DbColumnImage {
        columns
            .iter()
            .find(|column| column.name == name)
            .unwrap_or_else(|| panic!("missing column {name}"))
    }

    #[test]
    fn row_images_with_metadata_attach_matching_columns_only() {
        let value = serde_json::json!({
            "id": 42,
            "customer": "Ada",
        });
        let metadata = vec![
            DbColumnMetadata {
                name: "id".to_string(),
                type_oid: Some(23),
                type_name: Some("int4".to_string()),
                nullable: Some(false),
            },
            DbColumnMetadata {
                name: "not_in_row".to_string(),
                type_oid: Some(25),
                type_name: Some("text".to_string()),
                nullable: Some(true),
            },
        ];

        let images = row_images_with_metadata("users", &value, &metadata);

        assert_eq!(images.len(), 1);
        let image = &images[0];
        assert_eq!(image.deja_image, "db_row");
        assert_eq!(image.version, 1);
        assert_eq!(image.table, "users");
        assert_eq!(image.columns.len(), 2);

        let id = column(&image.columns, "id");
        assert_eq!(id.value, serde_json::json!(42));
        assert_eq!(id.type_oid, Some(23));
        assert_eq!(id.type_name.as_deref(), Some("int4"));
        assert_eq!(id.nullable, Some(false));

        let customer = column(&image.columns, "customer");
        assert_eq!(customer.value, serde_json::json!("Ada"));
        assert_eq!(customer.type_oid, None);
        assert_eq!(customer.type_name, None);
        assert_eq!(customer.nullable, None);
    }

    #[test]
    fn row_image_compatibility_helpers_leave_metadata_unknown() {
        let value = serde_json::json!({
            "id": "pay_123",
            "amount": 1200,
        });

        let images = row_images("payments", &value);

        assert_eq!(images.len(), 1);
        let image = &images[0];
        assert_eq!(image.table, "payments");
        assert_eq!(image.columns.len(), 2);
        for expected_name in ["id", "amount"] {
            let column = column(&image.columns, expected_name);
            assert_eq!(column.type_oid, None);
            assert_eq!(column.type_name, None);
            assert_eq!(column.nullable, None);
        }
        assert_eq!(
            column(&image.columns, "id").value,
            serde_json::json!("pay_123")
        );
        assert_eq!(
            column(&image.columns, "amount").value,
            serde_json::json!(1200)
        );

        let payload = row_image_payload("payments", &value).expect("single row payload");
        let payload_image: DbRowImage =
            serde_json::from_value(payload.clone()).expect("payload decodes to a row image");
        assert_eq!(payload_image.table, "payments");
        assert_eq!(
            column(&payload_image.columns, "id").value,
            serde_json::json!("pay_123")
        );
        assert_eq!(
            column(&payload_image.columns, "amount").value,
            serde_json::json!(1200)
        );

        let payload_columns = payload["columns"]
            .as_array()
            .expect("row image payload has columns");
        for raw_column in payload_columns {
            let raw_column = raw_column.as_object().expect("column payload is an object");
            assert!(!raw_column.contains_key("type_oid"));
            assert!(!raw_column.contains_key("type_name"));
            assert!(!raw_column.contains_key("nullable"));
        }
    }

    #[test]
    fn row_image_payload_with_metadata_keeps_only_object_array_items() {
        let value = serde_json::json!([
            { "id": 1, "status": "created" },
            null,
            "ignored",
            [],
            { "id": 2, "status": "captured" },
        ]);
        let metadata = vec![DbColumnMetadata {
            name: "status".to_string(),
            type_oid: Some(25),
            type_name: Some("text".to_string()),
            nullable: Some(false),
        }];

        let payload = row_image_payload_with_metadata("payments", &value, &metadata)
            .expect("object items produce row images");
        let rows: Vec<DbRowImage> =
            serde_json::from_value(payload).expect("multiple rows decode from payload array");

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].table, "payments");
        assert_eq!(rows[1].table, "payments");

        let first_id = column(&rows[0].columns, "id");
        assert_eq!(first_id.value, serde_json::json!(1));
        assert_eq!(first_id.type_oid, None);
        assert_eq!(first_id.type_name, None);
        assert_eq!(first_id.nullable, None);
        let first_status = column(&rows[0].columns, "status");
        assert_eq!(first_status.value, serde_json::json!("created"));
        assert_eq!(first_status.type_oid, Some(25));
        assert_eq!(first_status.type_name.as_deref(), Some("text"));
        assert_eq!(first_status.nullable, Some(false));

        let second_id = column(&rows[1].columns, "id");
        assert_eq!(second_id.value, serde_json::json!(2));
        assert_eq!(second_id.type_oid, None);
        assert_eq!(second_id.type_name, None);
        assert_eq!(second_id.nullable, None);
        let second_status = column(&rows[1].columns, "status");
        assert_eq!(second_status.value, serde_json::json!("captured"));
        assert_eq!(second_status.type_oid, Some(25));
        assert_eq!(second_status.type_name.as_deref(), Some("text"));
        assert_eq!(second_status.nullable, Some(false));
    }
}

#[cfg(test)]
mod db_result_tests {
    use crate::value::{result_serialize_db, DejaDatabaseResult, DejaDatabaseResultPayload};

    /// `DejaDatabaseResult` round-trips through serde for the Ok variant,
    /// preserving the (possibly large-integer) value and its type name.
    #[test]
    fn ok_round_trips_through_serde() {
        let original = DejaDatabaseResult::ok(serde_json::json!(42), "usize");
        let encoded = serde_json::to_value(&original).expect("encode");
        // Shape is the flattened, versioned, externally-tagged envelope.
        assert_eq!(
            encoded,
            serde_json::json!({
                "version": 1,
                "result": "Ok",
                "value": 42,
                "type_name": "usize",
            })
        );
        let decoded: DejaDatabaseResult = serde_json::from_value(encoded).expect("decode");
        assert_eq!(decoded, original);

        // A value that arrives back as a STRING (the Kafka/Vector big-int
        // stringification case) must still decode, because `value` is a raw
        // `serde_json::Value`.
        let stringified = serde_json::json!({
            "version": 1,
            "result": "Ok",
            "value": "18446744073709551615",
            "type_name": "u64",
        });
        let decoded: DejaDatabaseResult =
            serde_json::from_value(stringified).expect("decode stringified big int");
        match decoded.payload {
            DejaDatabaseResultPayload::Ok { value, type_name } => {
                assert_eq!(value, serde_json::json!("18446744073709551615"));
                assert_eq!(type_name, "u64");
            }
            _ => panic!("expected Ok payload"),
        }
    }

    /// `DejaDatabaseResult` round-trips through serde for each Err kind.
    #[test]
    fn err_round_trips_for_each_kind() {
        for kind in ["NotFound", "UniqueViolation", "Other"] {
            let original = DejaDatabaseResult::err(kind, format!("{kind} message"));
            let encoded = serde_json::to_value(&original).expect("encode");
            assert_eq!(
                encoded,
                serde_json::json!({
                    "version": 1,
                    "result": "Err",
                    "kind": kind,
                    "message": format!("{kind} message"),
                })
            );
            let decoded: DejaDatabaseResult = serde_json::from_value(encoded).expect("decode");
            assert_eq!(decoded, original);
        }
    }

    /// `result_serialize_db` emits the structured shape and flags errors.
    #[test]
    fn result_serialize_db_emits_structured_shape() {
        let ok: Result<u8, &str> = Ok(7);
        let (json, is_err) = result_serialize_db(&ok, |_| ("Other".to_string(), String::new()));
        assert!(!is_err);
        assert_eq!(json["result"], serde_json::json!("Ok"));
        assert_eq!(json["value"], serde_json::json!(7));

        let err: Result<u8, &str> = Err("not found in the database");
        let (json, is_err) =
            result_serialize_db(&err, |e| ("NotFound".to_string(), (*e).to_string()));
        assert!(is_err);
        assert_eq!(json["result"], serde_json::json!("Err"));
        assert_eq!(json["kind"], serde_json::json!("NotFound"));
        assert_eq!(
            json["message"],
            serde_json::json!("not found in the database")
        );
    }

    // Stand-in for `errors::DatabaseError` (the deja crate does not depend on
    // diesel_models). The macro's structured `recover_err` maps on the recorded
    // `kind` STRING, so this mirrors that mapping exactly.
    #[derive(Debug, PartialEq)]
    enum FakeDatabaseError {
        NotFound,
        UniqueViolation,
    }

    /// Replicates the macro's structured `recover_err`: maps a recorded `kind`
    /// discriminant to a reconstructed error, returning `None` (live
    /// fall-through) for any unknown kind.
    fn structured_recover_err(kind: &str, _message: &str) -> Option<FakeDatabaseError> {
        match kind {
            "NotFound" => Some(FakeDatabaseError::NotFound),
            "UniqueViolation" => Some(FakeDatabaseError::UniqueViolation),
            _ => None,
        }
    }

    /// The structured recover_err maps NotFound/UniqueViolation correctly and
    /// falls through (returns None) on unknown kinds.
    #[test]
    fn structured_recover_err_maps_known_kinds_and_falls_through() {
        assert_eq!(
            structured_recover_err("NotFound", "msg"),
            Some(FakeDatabaseError::NotFound)
        );
        assert_eq!(
            structured_recover_err("UniqueViolation", "msg"),
            Some(FakeDatabaseError::UniqueViolation)
        );
        // Unknown discriminants → None → live fall-through (V1 behavior).
        assert_eq!(structured_recover_err("Other", "msg"), None);
        assert_eq!(structured_recover_err("Legacy", "msg"), None);
        assert_eq!(structured_recover_err("anything-else", "msg"), None);
    }

    /// A recorded Err produced by `result_serialize_db` decodes back into a
    /// structured kind that the recover_err can act on end-to-end.
    #[test]
    fn record_then_recover_round_trip() {
        let err: Result<u8, &str> = Err("dup key");
        let (json, _is_err) =
            result_serialize_db(&err, |e| ("UniqueViolation".to_string(), (*e).to_string()));
        let decoded: DejaDatabaseResult =
            serde_json::from_value(json).expect("decode structured err");
        match decoded.payload {
            DejaDatabaseResultPayload::Err { kind, message } => {
                assert_eq!(
                    structured_recover_err(&kind, &message),
                    Some(FakeDatabaseError::UniqueViolation)
                );
            }
            _ => panic!("expected Err payload"),
        }
    }
}

#[cfg(test)]
mod optional_return_round_trip {
    use crate::codec::{ReplayCodec, SerdeCodec};

    /// A `Substitute` boundary returning `Some(None)` must replay `Some(None)`.
    ///
    /// `Cache::get_val<T>` returns `Option<T>`, and a config lookup instantiates
    /// `T = Option<Config>`, so the captured type is `Option<Option<_>>`. Serde
    /// flattens both arms onto JSON `null`: a cache HIT holding "this config does
    /// not exist" records the same byte as a cache MISS, and replay reads the
    /// miss. The site then runs its populate path — a redis read, a db find and a
    /// redis write the recording never made — and every one of them is a blocking
    /// novel call. It was the first divergence in 325 of 376 failing correlations
    /// on one self-replay.
    #[test]
    fn a_present_none_is_not_an_absent_one() {
        type Cached = Option<Option<String>>;
        let hit_holding_nothing: Cached = Some(None);
        let miss: Cached = None;

        let (hit_json, _) = SerdeCodec::<Cached>::capture(&hit_holding_nothing);
        let (miss_json, _) = SerdeCodec::<Cached>::capture(&miss);

        // Vacuity guard: both must actually capture, or the assertions below
        // are about a failure to serialise rather than about the encoding.
        assert!(
            SerdeCodec::<Cached>::reconstruct(hit_json.clone()).is_some(),
            "the hit must round-trip at all"
        );

        assert_ne!(
            hit_json, miss_json,
            "a cache hit holding None and a cache miss must not be the same byte"
        );
        assert_eq!(
            SerdeCodec::<Cached>::reconstruct(hit_json),
            Some(Some(None)),
            "and the hit must come back as a hit"
        );
        assert_eq!(
            SerdeCodec::<Cached>::reconstruct(miss_json),
            Some(None),
            "while the miss still comes back as a miss"
        );
    }

    /// Arguments share the result encoding, so two calls that differ only in
    /// `Some(None)` against `None` get two different lookup keys.
    #[test]
    fn an_argument_encodes_a_present_none_as_a_result_does() {
        let present: Option<Option<String>> = Some(None);
        let absent: Option<Option<String>> = None;
        let (as_result, _) = SerdeCodec::<Option<Option<String>>>::capture(&present);
        assert_ne!(as_result, serde_json::Value::Null);
        assert_eq!(crate::capture!(present), as_result);
        assert_eq!(crate::value::serialize(&present), as_result);
        assert_eq!(crate::capture!(absent), serde_json::Value::Null);
    }
}
