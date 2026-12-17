//! Recording ingest: sealed sessions out of S3 (Phase 2.1 + 2.3).
//!
//! The durable form of a recording is the compacted session
//! (`sessions/v1/{id}/` — data parts + correlations index + manifest seal,
//! see `deja-compactor`). Both ingest paths here READ; neither writes. A replay
//! is judged against a recording, so it holds `s3:PutObject` on `replay-runs/*`
//! and nothing else — it cannot alter the tape store, by policy and on purpose.
//! Producing the durable form is a compaction job's work, not a replay's.
//!
//! Pulling a recording means:
//!
//! 1. read the manifest; when the session is not sealed yet, fall back to
//!    scanning its landing prefix — slower every run, and correct every run,
//!    until a compaction job promotes it
//! 2. stream the data parts (full envelope lines, already deduped + sorted)
//! 3. unwrap envelopes — raw event bytes preserved via `RawValue`, no
//!    reserialization — and re-verify dedup/order by
//!    `(recording_run_id, record_kind, global_sequence)` while materializing
//!    the canonical `events.jsonl` the kernel + renderer read. The kind
//!    belongs in the key: each record kind is numbered in a sequence space of
//!    its own, so a sequence identifies an event only within its kind.
//!
//! (`KeyStamper` occurrences are correlation/address/args-scoped, so
//! dedup+sort cannot perturb lookup stamping.)

use std::io::Write;
use std::path::Path;

pub use deja_compactor::S3Config;
/// How many correlations a sealed recording has, and the per-correlation rows
/// behind that count, WITHOUT pulling the tape — the seal writes the index, so
/// answering costs one manifest GET (plus one sidecar GET for the rows).
pub use deja_compactor::{correlation_count, read_correlation_index, CorrelationSummary};

/// The prefix every sealed session lives under: the compactor's own, so the
/// one place a selection's `prefix` is derived cannot drift from the layout
/// that produces the per-session roots.
use deja_compactor::layout::SESSIONS_ROOT;

/// What `pull_recording` reports back (persisted next to the events file,
/// registered as a run artifact, folded into the catalog row).
#[derive(Debug, Clone, serde::Serialize)]
pub struct IngestReport {
    /// Where the events came from, as a KEY PREFIX and always a path. For one
    /// recording that is its session root; for a selection it is the root they
    /// share, because no single session root describes a selection and naming
    /// one of them would name a fraction of it.
    ///
    /// Relative to the system's root, like the manifest's own keys, so a
    /// recording copied under a prefix is still described correctly.
    ///
    /// Deliberately never prose. This is a serialised field persisted beside
    /// the events file and folded into the catalog row, so a consumer outside
    /// this repo may be doing something with it that a grep here cannot find.
    /// "82 recordings" would read as fine in the log line it currently feeds
    /// and break anything treating it as a path — a value-shape change hiding
    /// inside an unchanged type.
    pub prefix: String,
    /// The recordings this pull actually drew from, in the order they were
    /// read.
    ///
    /// This is what tells a reader one session from a selection, STRUCTURALLY
    /// rather than by parsing `prefix`. One entry is a single recording; many
    /// is a deployment's day pulled as one tape.
    pub members: Vec<String>,
    /// The recordings a group named that this pull did NOT draw from, because
    /// they are not sealed yet.
    ///
    /// Beside `members` rather than in a log line, because this is the
    /// persisted artifact a reader acts on: a verdict over part of a day is
    /// honest when the part is stated and misleading when it is not, and prose
    /// in a log is not something a consumer can check. Empty for a single
    /// recording and for a group that was pulled whole.
    pub excluded_members: Vec<String>,
    /// Which seal of each member this pull read, in `members` order.
    ///
    /// A recording is sealed on quiet and re-sealed as it grows, so its name
    /// does not identify the content a run scored; its `seal_id` does, being a
    /// content address. Two runs are comparable only when these agree. Empty
    /// when the pull did not go through sealed manifests.
    pub member_seals: Vec<MemberSeal>,
    pub landing_objects: usize,
    pub lines_in: usize,
    pub duplicates_dropped: usize,
    pub events_out: usize,
    pub correlations: usize,
    pub sealed: bool,
    /// Every other way a line can leave the ingest, counted.
    ///
    /// These exist because a line used to be able to disappear without
    /// appearing anywhere: `lines_in` and `events_out` differed by 97,309 on a
    /// real recording and nothing said where those lines went. A count that
    /// does not balance is the only signal that the ingest is discarding a
    /// record shape it does not understand, so all of them are reported and
    /// [`IngestReport::balances`] asserts they add up.
    ///
    /// `markers_dropped` is the count of marker lines, which is the term the
    /// balance needs — a marker is not a `DejaRecord` and never joins the event
    /// stream. It is no longer the whole story: what those lines SAID is read
    /// into [`IngestReport::delivery`] rather than thrown away.
    pub markers_dropped: usize,
    pub non_envelope_dropped: usize,
    pub unparseable_dropped: usize,
    /// Which correlations this recording holds WHOLE, which it does not, and
    /// why — plus the sink's own account of what it dropped.
    ///
    /// This is the fact a replay acts on; acting on it is the lifecycle's job.
    pub delivery: DeliveryCertificate,
    /// How each producer stream was shifted onto the recording-wide sequence
    /// space — see [`Renumbering`]. Empty when the tape came from one process,
    /// whose numbering is already the tape's and is written untouched.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub renumbered: Vec<StreamRenumbering>,
    /// Set when the pull wrote only a run's cases; see [`pull_recordings_scoped`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<PullScope>,
}

/// The seal one member of a pull was read from.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MemberSeal {
    pub recording_id: String,
    pub seal_id: String,
    pub correlations: usize,
    pub events: usize,
    pub landing_objects: usize,
    pub sealed_unix_ms: u64,
}

impl MemberSeal {
    fn of(manifest: &deja_compactor::SessionManifest) -> Self {
        Self {
            recording_id: manifest.session_id.clone(),
            seal_id: manifest.seal_id.clone(),
            correlations: manifest.counts.correlations,
            events: manifest.counts.events,
            landing_objects: manifest.counts.landing_objects,
            sealed_unix_ms: manifest.created_unix_ms,
        }
    }
}

impl IngestReport {
    /// Whether every line read is accounted for by exactly one outcome. A
    /// false here means the ingest grew a silent exit.
    pub fn balances(&self) -> bool {
        self.events_out
            + self.out_of_scope()
            + self.duplicates_dropped
            + self.markers_dropped
            + self.non_envelope_dropped
            + self.unparseable_dropped
            == self.lines_in
    }

    /// One line naming where the input went — logged on every ingest, so a
    /// loss is visible in the run's own record rather than inferred later.
    pub fn accounting(&self) -> String {
        format!(
            "ingest: {} line(s) -> {} event(s); dropped {} duplicate(s), {} marker(s), \
             {} non-envelope, {} unparseable{}",
            self.lines_in,
            self.events_out,
            self.duplicates_dropped,
            self.markers_dropped,
            self.non_envelope_dropped,
            self.unparseable_dropped,
            if self.balances() {
                String::new()
            } else {
                format!(
                    " — UNACCOUNTED: {} line(s) left the ingest without being counted",
                    self.lines_in as i64
                        - (self.events_out
                            + self.out_of_scope()
                            + self.duplicates_dropped
                            + self.markers_dropped
                            + self.non_envelope_dropped
                            + self.unparseable_dropped) as i64
                )
            }
        )
    }

    /// Lines a scoped pull read and left off the tape.
    fn out_of_scope(&self) -> usize {
        self.scope
            .as_ref()
            .map_or(0, |s| s.events_out_of_scope + s.graph_nodes_out_of_scope)
    }

    /// Print everything this ingest established, exclusions BY NAME.
    ///
    /// Both pull paths call this, so a reader of either gets the same account.
    /// The exclusion list is printed rather than summarized because "6
    /// correlations excluded" without ids is the shape of a silent drop wearing
    /// a counter.
    pub fn report(&self) {
        eprintln!("{}", self.accounting());
        eprintln!("{}", self.delivery.describe());
        if !self.renumbered.is_empty() {
            eprintln!("{}", describe_renumbering(&self.renumbered));
        }
        if let Some(scope) = &self.scope {
            eprintln!(
                "ingest: scoped to {} ({} case(s) written) from {} of {} member(s); the day holds \
                 {} correlation(s), {} event(s), {} graph node(s)",
                scope.choice,
                scope.cases_written,
                scope.members_read,
                scope.members_in_day,
                scope.correlations_in_day,
                scope.events_in_day,
                scope.graph_nodes_in_day
            );
        }
        for line in self.delivery.describe_exclusions() {
            eprintln!("ingest: EXCLUDED {line}");
        }
    }
}

/// Why a line did not become an event. Returned alongside the events so the
/// caller can report every outcome rather than only the successful one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DropCounts {
    pub duplicates: usize,
    pub markers: usize,
    pub non_envelope: usize,
    pub unparseable: usize,
}

// -- delivery accounting -----------------------------------------------------

/// The unit of completeness is the CORRELATION, not the recording.
///
/// An earlier gate here asked whether the whole recording had stopped growing
/// and refused the run when it could not tell. That is the wrong unit. A
/// recording still being written is not a problem: the next pull simply holds
/// more correlations, and both pulls are equally valid. The hazard is a
/// correlation whose event stream was cut mid-flight — a request whose db
/// writes landed and whose response did not, scored as though it were whole.
/// Run `rp-sbx-1868bb92e9-1868bb9-08120623-rk-0812064511654` scored 9/44
/// against a recording that later held 87 correlations, and what made that
/// verdict a lie was not the recording's size but that the correlations it did
/// hold were half-there.
///
/// (The old gate could not have worked either. It required the writer's `eof`
/// marker, which is emitted from `impl Drop for AsyncRecordWriter` — and the
/// recorder is installed as a process-global runtime hook, Rust runs no
/// destructor for a value in a static, and a pod termination is a signal rather
/// than an unwind. No deployed router emits one.)
///
/// So a correlation is ADMISSIBLE when both of these hold, and is excluded by
/// name and counted when either does not:
///
/// 1. its `request_sequence` run is dense from zero, and
/// 2. it carries its `http_incoming` event.
///
/// Test 2 is a Tier-1 INFERENCE, and worth being precise about what it infers.
/// The `http_incoming` event is one event carrying both the request and the
/// response, and `EventBuilder::start` allocates its sequence numbers on
/// boundary ENTRY while the event itself is written on EXIT. So it holds the
/// LOWEST `request_sequence` of its correlation (0) and is written LAST in
/// wall-clock time — which is exactly why its absence means the request→
/// response path did not finish landing. A producer-side `correlation_close`
/// marker would turn this inference into an assertion; it is a vendor change
/// and rides the next router build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionTest {
    /// The `request_sequence` run is dense from zero. `request_sequence` is a
    /// dense per-correlation counter allocated in `next_request_sequence`, and
    /// a sampled-out or sink-down boundary no-ops BEFORE any sequence is
    /// allocated, so a hole is loss.
    DenseSequence,
    /// The correlation carries its `http_incoming` event — the request→response
    /// path completed and reached the tape.
    TerminalResponse,
}

impl AdmissionTest {
    fn describe(self) -> &'static str {
        match self {
            AdmissionTest::DenseSequence => "request_sequence run is not dense from zero",
            AdmissionTest::TerminalResponse => "no ingress (`http_incoming`-role) event",
        }
    }
}

/// A correlation this recording cannot be shown to hold whole, and why.
///
/// Named and counted, never silently dropped: a run whose denominator quietly
/// shrank is the exact class of lie this accounting exists to remove.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CorrelationExclusion {
    pub correlation_id: String,
    /// EVERY test it failed, not just the first. The two failures have
    /// different causes and a correlation can carry both.
    pub failed: Vec<AdmissionTest>,
    /// One line a human reads, carrying the specifics (which sequences are
    /// missing, whether the producer admits the loss).
    pub detail: String,
}

/// What delivery can be established for this recording.
///
/// Two independent sources, and it matters which says what:
///
/// * The EVENT STREAM proves per-correlation continuity. `request_sequence` is
///   a dense per-correlation counter allocated in `next_request_sequence`, and
///   a sampled-out or sink-down boundary no-ops BEFORE any sequence is
///   allocated (`capture_verdict`), so within a correlation the recorder emits
///   0, 1, 2, … with no legitimate holes. A hole is loss.
/// * The MARKERS prove nothing per-correlation — they carry no `correlation_id`
///   and their sequence space is `global_sequence`, not `request_sequence`. What
///   they carry is the producer's own claim: which `global_sequence` ranges it
///   knows it dropped, how many records it wrote, and whether it finished.
///
/// So the certificate asserts continuity from the events and uses the markers
/// to say whether a break is loss the producer ADMITS (a `dropped` marker
/// covering it) or loss nobody admits — which is worse, because it means the
/// records left the writer and went missing in transport.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct DeliveryCertificate {
    /// Marker lines read (equal to `IngestReport::markers_dropped`).
    pub markers_seen: usize,
    /// Marker lines whose body could not be read. Counted rather than ignored:
    /// an unreadable marker is a marker whose claim is lost.
    pub markers_unreadable: usize,
    pub checkpoints: usize,
    /// One row per producer instance that emitted a marker.
    pub instances: Vec<InstanceDelivery>,
    /// Correlations whose `request_sequence` run was checked.
    pub correlations_checked: usize,
    /// Correlations whose run had a hole, and which sequence numbers are gone.
    pub gaps: Vec<DeliveryGap>,
    /// How many of the checked correlations passed BOTH admission tests. The
    /// count rather than the ids: a session holds tens of thousands of them and
    /// the ids are already on the tape, in tape order, behind
    /// `TapeSlot::correlations_in_tape_order`. The exclusions are the short
    /// list, and they are the one a reader needs by name.
    pub correlations_admitted: usize,
    /// Every correlation that failed, by id and reason.
    pub correlations_excluded: Vec<CorrelationExclusion>,
}

impl DeliveryCertificate {
    /// Whether every checked correlation's `request_sequence` run is contiguous
    /// from zero — one half of admission, and the half the markers can speak to.
    pub fn continuous(&self) -> bool {
        self.gaps.is_empty()
    }

    /// Every checked correlation became an admission or a named exclusion, and
    /// nothing else. Accounting that must balance, asserted rather than logged:
    /// a false here means a correlation left the check without a verdict.
    pub fn balances(&self) -> bool {
        self.correlations_admitted + self.correlations_excluded.len() == self.correlations_checked
    }

    /// Whether this correlation can be replayed as a whole request.
    pub fn admits(&self, correlation_id: &str) -> bool {
        !self
            .correlations_excluded
            .iter()
            .any(|e| e.correlation_id == correlation_id)
    }

    /// One line naming what the markers and the event stream established.
    pub fn describe(&self) -> String {
        let admitted: usize = self
            .gaps
            .iter()
            .filter(|g| g.explained_by_sink_drop)
            .count();
        let unexplained = self.gaps.len() - admitted;
        format!(
            "delivery: {} marker(s) consumed ({} checkpoint(s), {} instance(s), {} unreadable); \
             {} correlation(s) checked, {} admissible, {} excluded; {} gap(s) ({} admitted by \
             a `dropped` marker, {} unexplained){}",
            self.markers_seen,
            self.checkpoints,
            self.instances.len(),
            self.markers_unreadable,
            self.correlations_checked,
            self.correlations_admitted,
            self.correlations_excluded.len(),
            self.gaps.len(),
            admitted,
            unexplained,
            if self.balances() {
                String::new()
            } else {
                format!(
                    " — UNACCOUNTED: {} correlation(s) were checked and neither admitted nor \
                     excluded",
                    self.correlations_checked as i64
                        - (self.correlations_admitted + self.correlations_excluded.len()) as i64
                )
            },
        )
    }

    /// The excluded correlations, by id and reason, one per line. Empty when
    /// nothing was excluded — the caller decides whether silence is worth
    /// printing.
    pub fn describe_exclusions(&self) -> Vec<String> {
        self.correlations_excluded
            .iter()
            .map(|e| format!("{}: {}", e.correlation_id, e.detail))
            .collect()
    }
}

/// What one producer instance's markers claim.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct InstanceDelivery {
    pub instance_id: String,
    /// The writer emitted its shutdown marker: everything before it landed.
    pub eof: bool,
    /// Highest `global_sequence` the writer claims to have written.
    pub last_seq: Option<u64>,
    pub records_written: Option<u64>,
    pub records_dropped: Option<u64>,
    /// Inclusive `global_sequence` ranges the writer KNOWS it lost — fail-open
    /// enqueue drops and batches lost to a transient sink failure.
    pub dropped_ranges: Vec<[u64; 2]>,
}

/// A correlation whose `request_sequence` run is not contiguous: the recorder
/// allocated these numbers and their events never reached the tape.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DeliveryGap {
    pub correlation_id: String,
    /// The `request_sequence` values that never arrived.
    pub missing: Vec<u64>,
    /// The `global_sequence` span of the events that DID arrive for this
    /// correlation — the window a `dropped` marker has to overlap to explain
    /// the hole.
    pub gseq_span: [u64; 2],
    /// A `dropped` marker overlaps that window, so the producer itself
    /// accounted for this loss. False means nothing did: the records were
    /// written and then lost downstream.
    pub explained_by_sink_drop: bool,
}

/// The markers of one pull, folded per producer instance.
#[derive(Debug, Clone, Default)]
struct MarkerLedger {
    seen: usize,
    unreadable: usize,
    checkpoints: usize,
    by_instance: std::collections::BTreeMap<String, InstanceDelivery>,
}

impl MarkerLedger {
    fn record(&mut self, line: &str) {
        self.seen += 1;
        let Ok(probe) = serde_json::from_str::<MarkerProbe>(line) else {
            self.unreadable += 1;
            return;
        };
        let Some(body) = probe.marker else {
            // A `deja_sink_marker` envelope with no `marker` body claims
            // nothing. Counting it as read would inflate the audit trail.
            self.unreadable += 1;
            return;
        };
        let instance_id = probe.instance_id.unwrap_or_else(|| "unknown".to_owned());
        let entry = self
            .by_instance
            .entry(instance_id.clone())
            .or_insert_with(|| InstanceDelivery {
                instance_id,
                ..Default::default()
            });
        match body.kind.as_str() {
            "checkpoint" => {
                self.checkpoints += 1;
                fold_totals(entry, &body);
            }
            "eof" => {
                entry.eof = true;
                fold_totals(entry, &body);
            }
            "dropped" => entry.dropped_ranges.extend(body.ranges.iter().copied()),
            // A kind this build does not know is still a marker line, and
            // pretending to have read it would be the defect being fixed.
            _ => self.unreadable += 1,
        }
    }

    fn into_instances(self) -> Vec<InstanceDelivery> {
        self.by_instance.into_values().collect()
    }
}

/// Monotonic counters: the highest value seen is the latest, whatever order the
/// markers arrived in after a dedup+sort.
fn fold_totals(entry: &mut InstanceDelivery, body: &MarkerBody) {
    entry.last_seq = entry.last_seq.max(body.last_seq);
    entry.records_written = entry.records_written.max(body.records_written);
    entry.records_dropped = entry.records_dropped.max(body.records_dropped);
}

/// Build the certificate: admission from the events, cause from the markers.
///
/// ONE pass over the same map, deliberately. The continuity check and the
/// terminal-response check are two halves of one question — is this correlation
/// whole — and splitting them across two traversals is the producer/consumer
/// shape that keeps failing in this repo. Every checked correlation leaves here
/// as an admission or a named exclusion; [`DeliveryCertificate::balances`]
/// asserts the two add up.
fn certify(
    per_correlation: std::collections::BTreeMap<String, CorrelationTrace>,
    markers: MarkerLedger,
) -> DeliveryCertificate {
    let dropped_ranges: Vec<[u64; 2]> = markers
        .by_instance
        .values()
        .flat_map(|i| i.dropped_ranges.iter().copied())
        .collect();

    let correlations_checked = per_correlation.len();
    let mut gaps = Vec::new();
    let mut correlations_admitted = 0usize;
    let mut correlations_excluded = Vec::new();
    for (correlation_id, trace) in per_correlation {
        let CorrelationTrace {
            mut seq,
            has_ingress,
        } = trace;
        seq.sort_unstable();
        let highest = seq.last().map(|(rseq, _)| *rseq).unwrap_or_default();
        let present: std::collections::BTreeSet<u64> = seq.iter().map(|(rseq, _)| *rseq).collect();
        // The recorder starts every correlation at 0 and increments by one, so
        // the run it emitted is exactly `0..=highest`. Anything in that range
        // that did not arrive was allocated and then lost.
        let missing: Vec<u64> = (0..=highest).filter(|r| !present.contains(r)).collect();

        let mut failed = Vec::new();
        let mut detail = String::new();
        if !missing.is_empty() {
            let gseq_lo = seq.iter().map(|(_, g)| *g).min().unwrap_or_default();
            let gseq_hi = seq.iter().map(|(_, g)| *g).max().unwrap_or_default();
            let explained_by_sink_drop = dropped_ranges
                .iter()
                .any(|[from, to]| *from <= gseq_hi && *to >= gseq_lo);
            failed.push(AdmissionTest::DenseSequence);
            detail.push_str(&format!(
                "{} — request_sequence {} never arrived out of the run 0..={highest} \
                 (global_sequence span {gseq_lo}..={gseq_hi}); {}",
                AdmissionTest::DenseSequence.describe(),
                describe_missing(&missing),
                if explained_by_sink_drop {
                    "a `dropped` marker covers that span, so the producer admits this loss"
                } else {
                    "no `dropped` marker covers that span, so the records left the writer and \
                     went missing in transport"
                },
            ));
            gaps.push(DeliveryGap {
                correlation_id: correlation_id.clone(),
                missing,
                gseq_span: [gseq_lo, gseq_hi],
                explained_by_sink_drop,
            });
        }
        if !has_ingress {
            failed.push(AdmissionTest::TerminalResponse);
            if !detail.is_empty() {
                detail.push_str("; ");
            }
            // Absence has two causes and they are not the same defect, so the
            // line says both rather than picking one. A request whose response
            // never landed is truncation; a correlation that was never an
            // inbound request at all (background work that engaged a
            // correlation of its own) has no request to re-drive. Either way
            // the replay cannot drive it, which is why both are excluded.
            detail.push_str(AdmissionTest::TerminalResponse.describe());
            detail.push_str(
                " — either the request→response path did not finish landing, or this correlation \
                 was never an inbound request; the replay has nothing to re-drive",
            );
        }

        if failed.is_empty() {
            correlations_admitted += 1;
        } else {
            correlations_excluded.push(CorrelationExclusion {
                correlation_id,
                failed,
                detail,
            });
        }
    }

    DeliveryCertificate {
        markers_seen: markers.seen,
        markers_unreadable: markers.unreadable,
        checkpoints: markers.checkpoints,
        correlations_checked,
        gaps,
        correlations_admitted,
        correlations_excluded,
        instances: markers.into_instances(),
    }
}

/// The missing sequence numbers, abbreviated once the list stops being
/// readable. A correlation that lost 4,000 events must still be namable in a
/// log line.
fn describe_missing(missing: &[u64]) -> String {
    const SHOWN: usize = 8;
    let head: Vec<String> = missing.iter().take(SHOWN).map(u64::to_string).collect();
    if missing.len() > SHOWN {
        format!("{} (+{} more)", head.join(", "), missing.len() - SHOWN)
    } else {
        head.join(", ")
    }
}

/// Minimal probe of an event for identity (dedup/sort key) plus the two fields
/// the delivery certificate is computed from — everything else stays raw.
#[derive(serde::Deserialize)]
struct EventProbe {
    #[serde(default)]
    recording_run_id: Option<String>,
    #[serde(default)]
    global_sequence: u64,
    /// Absent on graph nodes and on ambient (uncorrelated) traffic. Both are
    /// excluded from continuity: a graph node is numbered in another space
    /// entirely, and an uncorrelated event's `request_sequence` comes from a
    /// process-wide counter rather than a per-correlation one, so folding
    /// either in would invent gaps.
    #[serde(default)]
    correlation_id: Option<String>,
    #[serde(default)]
    request_sequence: u64,
    /// Which boundary produced the event. An ingress event is the correlation's
    /// own request→response span, and its presence is the terminal half of
    /// admission — see [`AdmissionTest`]. Defaulted so a graph node (which has
    /// no boundary) still parses.
    #[serde(default)]
    boundary: String,
    /// Self-described structural role (`"ingress"` on the request event);
    /// absent on egress events and on tapes recorded before the field existed,
    /// where the legacy `http_incoming` boundary name identifies ingress.
    #[serde(default)]
    role: Option<String>,
}

/// A sink marker, as the record sink puts it on the wire: the payload the
/// writer built is flattened under `marker` alongside its `kind`.
///
/// Note where the body is. It is not under `event`, and it is not at the top
/// level — the same producer/consumer split that made every graph envelope
/// (payload under `node`) read as "not an envelope at all". These shapes are
/// copied from the sink's `MarkerEnvelope`, not invented here.
#[derive(serde::Deserialize)]
struct MarkerProbe {
    #[serde(default)]
    instance_id: Option<String>,
    #[serde(default)]
    marker: Option<MarkerBody>,
}

#[derive(serde::Deserialize)]
struct MarkerBody {
    #[serde(default)]
    kind: String,
    /// `checkpoint` / `eof`: the writer's own progress claim.
    #[serde(default)]
    last_seq: Option<u64>,
    #[serde(default)]
    records_written: Option<u64>,
    #[serde(default)]
    records_dropped: Option<u64>,
    /// `dropped`: inclusive `global_sequence` ranges the writer lost.
    #[serde(default)]
    ranges: Vec<[u64; 2]>,
}

/// Envelope shape: the payload is kept as raw bytes.
///
/// The payload's KEY depends on what the envelope carries, and the producer
/// chose those names deliberately: a boundary event is nested under `event`,
/// while an execution-graph node is nested under `node` because it carries its
/// own `recording_run_id` and `global_sequence` that flattening would collide
/// with the envelope's. A probe that knows only `event` therefore reads every
/// graph envelope as having no payload at all.
#[derive(serde::Deserialize)]
struct EnvelopeProbe<'a> {
    #[serde(default)]
    artifact_type: Option<String>,
    #[serde(borrow)]
    event: Option<&'a serde_json::value::RawValue>,
    #[serde(borrow)]
    node: Option<&'a serde_json::value::RawValue>,
}

/// The wire `artifact_type` values, and the `DejaRecord` tag each becomes.
///
/// A marker is loss accounting rather than an event and is counted, not kept.
/// An unset type is the legacy boundary-event envelope.
const ARTIFACT_TYPE_MARKER: &str = "deja_sink_marker";
const ARTIFACT_TYPE_GRAPH_NODE: &str = "deja_graph_node";

/// The boundary name of a correlation's own inbound request span. It is not a
/// row in the `call_ledger` — it is the request the kernel re-drives — so its
/// presence cannot be inferred from any downstream artifact and has to be read
/// off the event stream here.
const BOUNDARY_HTTP_INCOMING: &str = "http_incoming";

impl<'a> EnvelopeProbe<'a> {
    /// The record kind this envelope declares, and the raw payload under
    /// whichever key that kind uses. `None` when the envelope declares a kind
    /// whose payload is absent — a malformed line, not a shape we don't know.
    fn payload(&self) -> Option<(&'static str, &'a serde_json::value::RawValue)> {
        match self.artifact_type.as_deref() {
            Some(ARTIFACT_TYPE_GRAPH_NODE) => self.node.map(|n| ("graph_node", n)),
            // `deja_artifact_record`, and an unset type for legacy envelopes.
            _ => self.event.map(|e| ("boundary_event", e)),
        }
    }

    fn is_marker(&self) -> bool {
        self.artifact_type.as_deref() == Some(ARTIFACT_TYPE_MARKER)
    }
}

/// Light probe for session grouping during an arbitrary-prefix scan — only
/// the envelope's capture identity, everything else untouched.
#[derive(serde::Deserialize)]
struct SessionProbe {
    #[serde(default)]
    capture: Option<CaptureProbe>,
}

#[derive(serde::Deserialize)]
struct CaptureProbe {
    #[serde(default)]
    session_id: Option<String>,
}

/// Count landing objects for a recording (the "did Vector land anything yet /
/// has the flush settled" poll the lifecycle runs before compacting).
pub fn count_session_objects(
    cfg: &S3Config,
    recording_id: &str,
    root: &str,
) -> Result<usize, String> {
    deja_compactor::count_landing_objects(cfg, recording_id, root)
}

/// Pull a session recording into `dest` (the canonical
/// `{root}/recordings/{id}/events.jsonl` slot), compacting first if the
/// session isn't sealed yet. Returns the ingest report plus the manifest.
/// One producer stream's place on the recording-wide sequence space.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct StreamRenumbering {
    /// The stream — the `recording_run_id` one recorder process stamped on
    /// everything it wrote.
    pub recording_run_id: String,
    /// Added to every boundary event's `global_sequence`.
    pub event_offset: u64,
    /// Added to every graph node id: the node's own `node_id`, its
    /// `parent_id`, its `causal_parent_ids`, and the `graph_node_id` boundary
    /// events anchor to.
    pub node_offset: u64,
    pub events: usize,
    pub graph_nodes: usize,
}

/// Recording-wide identities for a tape assembled from several producer
/// processes.
///
/// `global_sequence` and the execution graph's `node_id` are PER-PROCESS
/// counters that start at zero. A multi-member pull concatenates one member per
/// recorder process, so a four-pod recording puts four streams that all count
/// from zero onto one tape. The replay lookup is keyed by correlation and never
/// noticed. Everything that names a recorded event by its bare sequence did:
/// the ledger's recorded side, the scorecard's consumed and expected sets, the
/// forest's event refs and the rank-2 span paths are all `HashMap<u64, _>`, and
/// on such a tape they answer with whichever stream's event was inserted last.
/// One run showed another pod's PayPal GET as the recorded twin of an Adyen
/// POST on a third of its matched rows, hid four of eight omitted calls behind
/// sequences another pod had consumed, and reported thirteen ingress events as
/// omitted side-effect calls.
///
/// So each stream is shifted onto its own range as the tape is written. The
/// first stream keeps its numbering (offset zero, bytes untouched), so a
/// single-process tape is byte-identical to what it was; every later stream
/// starts where the previous one's range ended. Offsets are keyed by
/// `recording_run_id` rather than by member, because the run id is what the
/// counter belongs to. The shift is reported in the ingest report so a
/// sequence on the tape can be traced back to the producer's own numbering,
/// which is the space the sink markers speak in.
#[derive(Debug, Default)]
struct Renumbering {
    streams: std::collections::BTreeMap<String, StreamRenumbering>,
    /// Per stream, the end of the range it has RESERVED: `(events, nodes)`.
    ///
    /// A stream's offset is fixed the first time it is seen, but its extent is
    /// only known from the members read so far. A later member can therefore
    /// need more room than was reserved, and if another stream has since been
    /// placed above it there is nowhere to grow into — the two ranges overlap
    /// and the tape carries colliding sequences again, which is the exact
    /// defect this type exists to remove. Reservations are what let that be
    /// DETECTED rather than silently produced.
    reserved: std::collections::BTreeMap<String, (u64, u64)>,
    /// One past the highest event sequence handed out so far.
    next_event: u64,
    /// One past the highest graph node id (or node-stream sequence) handed
    /// out so far.
    next_node: u64,
}

/// The one identity field the collated key does not already carry: a graph
/// node's `node_id`. (`global_sequence` rides on the collated tuple.)
#[derive(serde::Deserialize)]
struct IdentityProbe {
    #[serde(default)]
    node_id: Option<u64>,
}

impl Renumbering {
    /// Shift one member's collated records onto the recording-wide space.
    ///
    /// Two passes over the member: the first reads each stream's highest event
    /// sequence and node id, so a stream's range is known before anything in it
    /// is rewritten; the second rewrites. A stream already placed by an earlier
    /// member keeps its offsets (the counter it continues is the same one), and
    /// only widens the high-water marks.
    fn apply(&mut self, member: &str, collated: &mut Collated) -> Result<(), String> {
        let mut high: std::collections::BTreeMap<String, (u64, u64, usize, usize)> =
            Default::default();
        for (run, kind, gseq, raw) in &collated.events {
            let entry = high.entry(run.clone().unwrap_or_default()).or_default();
            match *kind {
                "boundary_event" => {
                    entry.0 = entry.0.max(*gseq + 1);
                    entry.2 += 1;
                }
                _ => {
                    let node_id = serde_json::from_str::<IdentityProbe>(raw)
                        .ok()
                        .and_then(|probe| probe.node_id)
                        .unwrap_or_default();
                    entry.1 = entry.1.max(node_id + 1).max(*gseq + 1);
                    entry.3 += 1;
                }
            }
        }
        // Streams are placed in the order the sorted member presents them, so
        // the same members pulled in the same order always produce the same
        // tape.
        for (run, (event_hwm, node_hwm, events, nodes)) in &high {
            let stream = self
                .streams
                .entry(run.clone())
                .or_insert_with(|| StreamRenumbering {
                    recording_run_id: run.clone(),
                    event_offset: self.next_event,
                    node_offset: self.next_node,
                    events: 0,
                    graph_nodes: 0,
                });
            stream.events += events;
            stream.graph_nodes += nodes;
            let want_event_end = stream.event_offset + event_hwm;
            let want_node_end = stream.node_offset + node_hwm;
            let reserved = self
                .reserved
                .entry(run.clone())
                .or_insert((want_event_end, want_node_end));
            // Growing past the reservation is fine while this stream is still
            // the highest one placed — nothing is above it to collide with.
            // Once another stream has been placed above, it is not: the records
            // already written for the earlier members cannot be moved, so the
            // only honest outcome is to say so.
            for (want, have, next, what) in [
                (
                    want_event_end,
                    &mut reserved.0,
                    &mut self.next_event,
                    "event sequence",
                ),
                (
                    want_node_end,
                    &mut reserved.1,
                    &mut self.next_node,
                    "node id",
                ),
            ] {
                if want > *have {
                    if *have < *next {
                        return Err(format!(
                            "stream {run} resumed in member {member} and needs {what}s up to {want}, but only {have} was reserved for it and another stream is already placed at {next}. Writing it would overlap that stream, which is the sequence collision this renumbering removes. The members carrying one stream must be read together — exclude {member} or pull them in one call."
                        ));
                    }
                    *have = want;
                }
                *next = (*next).max(*have);
            }
        }
        for (run, kind, gseq, raw) in &mut collated.events {
            let stream = &self.streams[&run.clone().unwrap_or_default()];
            if stream.event_offset == 0 && stream.node_offset == 0 {
                // The first stream keeps the producer's bytes.
                continue;
            }
            if let Some(rewritten) = renumber_record(raw, kind, stream) {
                *raw = rewritten;
                *gseq += match *kind {
                    "boundary_event" => stream.event_offset,
                    _ => stream.node_offset,
                };
            }
        }
        Ok(())
    }

    /// The streams, for the report — only when there was more than one, so a
    /// single-process tape's report is unchanged.
    fn into_report(self) -> Vec<StreamRenumbering> {
        if self.streams.len() > 1 {
            self.streams.into_values().collect()
        } else {
            Vec::new()
        }
    }
}

/// Rewrite one raw record's identity fields by the stream's offsets. `None`
/// when the line is not a JSON object — it will fail downstream parsing as it
/// would have anyway, and it is left as it was so the failure names the
/// producer's bytes.
fn renumber_record(raw: &str, kind: &str, stream: &StreamRenumbering) -> Option<String> {
    let mut value: serde_json::Value = serde_json::from_str(raw).ok()?;
    let object = value.as_object_mut()?;
    let shift = |slot: &mut serde_json::Value, by: u64| {
        // The Kafka -> Vector -> S3 pipeline stringifies u64s above i64::MAX,
        // so an id may arrive as a string; it leaves here as the number it is.
        let current = match &*slot {
            serde_json::Value::Number(n) => n.as_u64(),
            serde_json::Value::String(s) => s.parse::<u64>().ok(),
            _ => None,
        };
        if let Some(current) = current {
            *slot = serde_json::Value::from(current + by);
        }
    };
    match kind {
        "boundary_event" => {
            if let Some(slot) = object.get_mut("global_sequence") {
                shift(slot, stream.event_offset);
            }
            if let Some(slot) = object.get_mut("graph_node_id") {
                shift(slot, stream.node_offset);
            }
        }
        _ => {
            for field in ["node_id", "parent_id", "global_sequence"] {
                if let Some(slot) = object.get_mut(field) {
                    shift(slot, stream.node_offset);
                }
            }
            if let Some(serde_json::Value::Array(parents)) = object.get_mut("causal_parent_ids") {
                for slot in parents {
                    shift(slot, stream.node_offset);
                }
            }
        }
    }
    serde_json::to_string(&value).ok()
}

fn describe_renumbering(streams: &[StreamRenumbering]) -> String {
    let parts: Vec<String> = streams
        .iter()
        .map(|s| {
            format!(
                "{} events +{} ({}) nodes +{} ({})",
                s.recording_run_id, s.event_offset, s.events, s.node_offset, s.graph_nodes
            )
        })
        .collect();
    format!(
        "ingest: {} producer stream(s) placed on one sequence space: {}",
        streams.len(),
        parts.join("; ")
    )
}

/// What several members add up to, kept apart from the IO that produces them.
///
/// Separated so the arithmetic is testable without a store: `pull_recordings`
/// needs a real `S3Config` and has never had a unit test, while THIS is where a
/// multi-member pull can actually be wrong — a count that fails to sum, a
/// correlation lost to a collision, an instance's dropped ranges overwritten.
#[derive(Default)]
struct PullTally {
    per_correlation: std::collections::BTreeMap<String, CorrelationTrace>,
    markers: MarkerLedger,
    landing_objects: usize,
    lines_in: usize,
    duplicates_dropped: usize,
    events_out: usize,
    correlations: usize,
    drops: DropCounts,
    renumbering: Renumbering,
}

impl PullTally {
    /// Fold one member in. Consumes its `Collated` so the events it carries are
    /// released here rather than held until the pull ends — which is the bound
    /// the member-at-a-time loop exists for.
    fn absorb(&mut self, counts: &deja_compactor::Counts, collated: Collated) {
        self.landing_objects += counts.landing_objects;
        self.correlations += counts.correlations;
        self.lines_in += collated.lines_in;
        self.events_out += collated.events.len();
        // The member's own duplicates were dropped when it was sealed, so they
        // are outside this pass's line accounting and are added separately from
        // what collate saw.
        self.duplicates_dropped += counts.duplicates_dropped + collated.drops.duplicates;
        self.drops.duplicates += collated.drops.duplicates;
        self.drops.markers += collated.drops.markers;
        self.drops.non_envelope += collated.drops.non_envelope;
        self.drops.unparseable += collated.drops.unparseable;
        // Correlations cannot span members — one is allocated inside one
        // process for one request — so these keys cannot collide and extending
        // is a union rather than a merge that has to resolve anything.
        self.per_correlation.extend(collated.per_correlation);
        self.markers.seen += collated.markers.seen;
        self.markers.unreadable += collated.markers.unreadable;
        self.markers.checkpoints += collated.markers.checkpoints;
        // An instance writes one session for its life, so a key here cannot
        // collide across members in practice — and a sealed session carries no
        // markers at all, because the compactor drops them when it builds one.
        // Merged rather than overwritten anyway: if that ever stops holding,
        // losing an instance's dropped ranges would UNDERSTATE loss, which is
        // the direction that reads healthier than the truth.
        for (instance, delivery) in collated.markers.by_instance {
            match self.markers.by_instance.entry(instance) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert(delivery);
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    let held = o.get_mut();
                    held.eof |= delivery.eof;
                    held.last_seq = held.last_seq.max(delivery.last_seq);
                    held.dropped_ranges.extend(delivery.dropped_ranges);
                }
            }
        }
    }

    fn finish(
        self,
        members: Vec<String>,
        manifests: &[deja_compactor::SessionManifest],
    ) -> IngestReport {
        IngestReport {
            // One member names its own session root. Several share only the
            // prefix every session lives under, and saying that is both true
            // and still a path — `members` carries which ones.
            prefix: match members.as_slice() {
                [only] => deja_compactor::layout::session_root(only),
                _ => SESSIONS_ROOT.to_owned(),
            },
            members,
            excluded_members: Vec::new(),
            member_seals: manifests.iter().map(MemberSeal::of).collect(),
            landing_objects: self.landing_objects,
            lines_in: self.lines_in,
            duplicates_dropped: self.duplicates_dropped,
            events_out: self.events_out,
            correlations: self.correlations,
            sealed: true,
            markers_dropped: self.drops.markers,
            non_envelope_dropped: self.drops.non_envelope,
            unparseable_dropped: self.drops.unparseable,
            // The compactor skips marker lines when it builds a session, so a
            // sealed session carries no producer audit trail and the
            // certificate rests on the event stream alone. Admission does not
            // need the markers — they only tell an admitted gap from an
            // admitted loss.
            delivery: certify(self.per_correlation, self.markers),
            renumbered: self.renumbering.into_report(),
            scope: None,
        }
    }
}

pub fn pull_recording(
    cfg: &S3Config,
    recording_id: &str,
    dest: &Path,
) -> Result<(IngestReport, deja_compactor::SessionManifest), String> {
    let (report, mut manifests) = pull_recordings(cfg, &[recording_id], dest)?;
    // One member in, one manifest out. Delegating rather than keeping a second
    // implementation is the point: the single-recording path IS the many-member
    // path with one member, so it cannot drift from it.
    let manifest = manifests
        .pop()
        .ok_or_else(|| format!("no manifest for {recording_id}"))?;
    Ok((report, manifest))
}

/// Pull SEVERAL sealed recordings into one local tape, for replaying a
/// deployment's day as a single run instead of one run per pod.
///
/// MEMBER AT A TIME, and that is the whole design. Each member is read,
/// collated, written out and dropped before the next is touched, so the peak
/// is bounded by the LARGEST SINGLE MEMBER rather than by their sum.
/// `pull_recording` holds a tape three times over — the owned lines, the joined
/// bytes, and the parsed events — so reading a whole selection at once costs
/// roughly three times its total: a measured 82-member day is 1.46 GB of parts
/// and would be ~4.4 GB resident against a 4 GiB runner. Member at a time, the
/// same day peaks at the largest member seen, about 69 MB, so ~200 MB.
///
/// CONCATENATION, NOT MERGING, and it is worth saying why that is sound rather
/// than convenient. Members are separate recorder processes:
/// `global_sequence` comes from a per-process counter, so there is no ordering
/// ACROSS members to preserve — the question does not exist. A correlation is
/// allocated inside one process for one request, so it cannot span members
/// either. The scorer works per correlation. So appending each member's already
/// sorted lines is not an approximation of a merge; a merge would be answering
/// a question nothing asks, and would carry an ordering assumption of exactly
/// the kind that has been wrong twice in this codebase.
///
/// What DOES accumulate across members is the per-correlation trace and the
/// marker ledger, because admission is judged over the whole selection. Those
/// are small — sequence pairs per correlation, not events — so accumulating
/// them does not reintroduce the bound this avoids.
pub fn pull_recordings(
    cfg: &S3Config,
    recording_ids: &[&str],
    dest: &Path,
) -> Result<(IngestReport, Vec<deja_compactor::SessionManifest>), String> {
    if recording_ids.is_empty() {
        return Err("no recordings named for this pull".to_owned());
    }

    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    }
    let mut out = std::io::BufWriter::new(
        std::fs::File::create(dest).map_err(|e| format!("create {}: {e}", dest.display()))?,
    );

    let mut manifests: Vec<deja_compactor::SessionManifest> =
        Vec::with_capacity(recording_ids.len());
    let mut tally = PullTally::default();

    for recording_id in recording_ids {
        // A REPLAY READS THE TAPE STORE AND NEVER WRITES IT.
        //
        // This used to seal an unsealed member right here, by calling
        // `compact_session` — which writes `sessions/v1/*`. The replay Job's
        // role is deliberately least-privilege, so a group holding one unsealed
        // member died with a 403 naming a member nobody had asked about. Five
        // runs failed that way on one day.
        //
        // The permission is the visible half. The other is why this is not
        // merely a permissions bug: with credentials that allowed it, a replay
        // would SEAL a recording the sealer has not judged quiescent — a run
        // altering the evidence it is judged against, and fixing a tape that
        // may still be being written. Sealing belongs to the job that is
        // allowed to write tapes and runs on its own schedule.
        //
        // The denial does not even fail fast: the object store retries with
        // backoff, several multipart pieces at a time, so a read becomes a
        // hang. One recording spent 3,589s there and never reached stage 2.
        //
        // The sibling `pull_recording_from_prefix` had promote-on-pull removed
        // for exactly these reasons and says so at length. This arm did not, so
        // one half of the puller obeyed a stated rule and the other did not.
        //
        // Refusing rather than reading the landing here is deliberate. Only the
        // GROUP path reaches this function — a single unsealed recording is
        // short-circuited to the prefix rescan before it gets here — and a
        // group whose day is not fully sealed is a day that is not ready, which
        // is what both the dashboard and the pipeline already require before
        // they offer one. A partial day replayed as if whole would report a
        // verdict over a denominator that moves.
        let Some(manifest) = deja_compactor::read_manifest(cfg, recording_id)? else {
            return Err(format!(
                "{recording_id} is part of this selection but is not sealed yet, and a replay \
                 must not seal it — sealing writes the tape store, which a replay may not do \
                 and is not permitted to. Wait for the sealer to reach it (it runs every 30 \
                 minutes), or name a day whose recordings are all sealed."
            ));
        };
        // Scoped so the lines, the joined bytes and the parsed events are all
        // released before the next member is read. Without this the peak is the
        // sum again and the bound above is a comment rather than a property.
        {
            let lines = deja_compactor::read_session_lines(cfg, &manifest)?;
            let chunk = lines.join("\n").into_bytes();
            drop(lines);
            let mut collated = collate(&[chunk]);
            // Concatenation is sound for ORDER — see above — but not for
            // IDENTITY: each member counts from zero, so the streams are placed
            // end to end before a byte is written.
            tally.renumbering.apply(recording_id, &mut collated)?;
            for (_, _, _, line) in &collated.events {
                out.write_all(line.as_bytes())
                    .and_then(|_| out.write_all(b"\n"))
                    .map_err(|e| format!("write {}: {e}", dest.display()))?;
            }
            tally.absorb(&manifest.counts, collated);
        }
        manifests.push(manifest);
    }
    out.flush().map_err(|e| format!("flush: {e}"))?;

    let report = tally.finish(
        recording_ids.iter().map(|id| (*id).to_owned()).collect(),
        &manifests,
    );
    report.report();
    Ok((report, manifests))
}

/// Which cases a scoped pull writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaseChoice {
    /// The run's own list, admissible or not; the lifecycle refuses those that are not, by name.
    Named(std::collections::BTreeSet<String>),
    /// The first N admissible cases in tape order.
    FirstAdmissible(usize),
}

impl CaseChoice {
    /// The key a scoped tape is written under and reused by.
    pub fn key(&self) -> String {
        match self {
            CaseChoice::Named(ids) => {
                format!(
                    "named:{}",
                    ids.iter().cloned().collect::<Vec<_>>().join(",")
                )
            }
            CaseChoice::FirstAdmissible(n) => format!("first-admissible:{n}"),
        }
    }
}

/// What a scoped pull left out, beside the whole day's totals from its manifests.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct PullScope {
    /// [`CaseChoice::key`] of the cases this tape was written for.
    pub choice: String,
    pub cases_written: usize,
    pub members_in_day: usize,
    pub members_read: usize,
    pub correlations_in_day: usize,
    pub events_in_day: usize,
    pub graph_nodes_in_day: usize,
    /// Lines of read members left off the tape: other cases' events and nodes.
    pub events_out_of_scope: usize,
    pub graph_nodes_out_of_scope: usize,
}

/// Pull only the members holding a run's cases and write only those; `None` when the day cannot be scoped.
pub fn pull_recordings_scoped(
    cfg: &S3Config,
    recording_ids: &[&str],
    dest: &Path,
    choice: &CaseChoice,
) -> Result<Option<(IngestReport, Vec<deja_compactor::SessionManifest>)>, String> {
    let ids: Vec<String> = recording_ids.iter().map(|id| (*id).to_owned()).collect();
    let mut manifests = Vec::with_capacity(ids.len());
    for (id, manifest) in ids.iter().zip(deja_compactor::read_manifests(cfg, &ids)?) {
        manifests.push(manifest?.ok_or_else(|| {
            format!(
                "{id} is part of this selection but is not sealed yet; a replay must not seal it"
            )
        })?);
    }
    if let Some(m) = manifests.iter().find(|m| m.instances.len() > 1) {
        eprintln!(
            "ingest: {} has {} producer instances; pulling the whole day",
            m.session_id,
            m.instances.len()
        );
        return Ok(None);
    }
    let mut indexes = Vec::with_capacity(manifests.len());
    for (m, index) in manifests
        .iter()
        .zip(deja_compactor::read_correlation_indexes(cfg, &manifests)?)
    {
        match index? {
            Some(rows) => indexes.push(rows),
            None => {
                eprintln!(
                    "ingest: {} was sealed without a correlation index; pulling the whole day",
                    m.session_id
                );
                return Ok(None);
            }
        }
    }
    let partial = dest.with_extension("jsonl.partial");
    let fetch = |m: &deja_compactor::SessionManifest| deja_compactor::fetch_session_parts(cfg, m);
    match write_scoped(&manifests, &indexes, &partial, choice, fetch)? {
        Some(report) => {
            std::fs::rename(&partial, dest)
                .map_err(|e| format!("rename {} -> {}: {e}", partial.display(), dest.display()))?;
            report.report();
            Ok(Some((report, manifests)))
        }
        None => {
            let _ = std::fs::remove_file(&partial);
            Ok(None)
        }
    }
}

/// Whether an index row shows the ingress half of admission, or cannot rule it out.
fn may_be_admissible(row: &CorrelationSummary) -> bool {
    row.boundaries_truncated
        || row.boundaries.iter().any(|b| b == BOUNDARY_HTTP_INCOMING)
        || row.roles.iter().any(|r| r == deja::ROLE_INGRESS)
}

fn write_scoped(
    manifests: &[deja_compactor::SessionManifest],
    indexes: &[Vec<CorrelationSummary>],
    partial: &Path,
    choice: &CaseChoice,
    fetch: impl Fn(&deja_compactor::SessionManifest) -> Result<deja_compactor::FetchedParts, String>,
) -> Result<Option<IngestReport>, String> {
    if let Some(parent) = partial.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    }
    let mut out = std::io::BufWriter::new(
        std::fs::File::create(partial).map_err(|e| format!("create {}: {e}", partial.display()))?,
    );
    let mut tally = PullTally::default();
    let mut examined: std::collections::BTreeMap<String, CorrelationTrace> = Default::default();
    let mut scope = PullScope {
        choice: choice.key(),
        members_in_day: manifests.len(),
        ..Default::default()
    };
    let mut read: Vec<String> = Vec::new();
    let mut read_manifests: Vec<deja_compactor::SessionManifest> = Vec::new();
    let mut remaining = match choice {
        CaseChoice::FirstAdmissible(n) => *n,
        CaseChoice::Named(_) => 0,
    };
    // Event offsets come from every member's manifest, so a case's sequences do not depend on what else was pulled.
    let mut event_start = 0u64;
    let mut next_node = 0u64;
    for (manifest, rows) in manifests.iter().zip(indexes) {
        let member = manifest.session_id.as_str();
        let event_end = manifest
            .instances
            .iter()
            .map(|i| i.gseq_max + 1)
            .max()
            .unwrap_or(0);
        let event_offset = event_start;
        event_start += event_end;
        scope.correlations_in_day += manifest.counts.correlations;
        scope.events_in_day += manifest.counts.events;
        scope.graph_nodes_in_day += manifest.counts.graph_nodes;
        tally.landing_objects += manifest.counts.landing_objects;
        tally.correlations += manifest.counts.correlations;
        tally.duplicates_dropped += manifest.counts.duplicates_dropped;

        let has_ambient = rows.iter().any(|r| r.correlation_id.is_none());
        let consider: Vec<String> = match choice {
            CaseChoice::Named(ids) => rows
                .iter()
                .filter_map(|r| r.correlation_id.clone())
                .filter(|id| ids.contains(id))
                .collect(),
            // Every case of a member worth reading, so one passed over is named as excluded.
            CaseChoice::FirstAdmissible(_)
                if remaining > 0 && rows.iter().any(may_be_admissible) =>
            {
                rows.iter()
                    .filter_map(|r| r.correlation_id.clone())
                    .collect()
            }
            CaseChoice::FirstAdmissible(_) => Vec::new(),
        };
        if consider.is_empty() && !has_ambient {
            continue;
        }

        let parts = fetch(manifest)?;
        let considered: std::collections::BTreeSet<&str> =
            consider.iter().map(String::as_str).collect();
        let scan = scan_member(&parts, &considered)?;
        if scan.streams.iter().any(|s| s != member) {
            eprintln!(
                "ingest: {member} carries producer stream(s) {:?}, not one named for it; pulling \
                 the whole day",
                scan.streams
            );
            return Ok(None);
        }
        if scan.event_end > event_end {
            return Err(format!(
                "{member}: an event sequence reaches {} but its manifest ends at {event_end}",
                scan.event_end
            ));
        }
        let mut written: std::collections::BTreeSet<String> = Default::default();
        for id in consider {
            if matches!(choice, CaseChoice::FirstAdmissible(_)) && remaining == 0 {
                break;
            }
            let trace = scan.traces.get(&id).cloned().unwrap_or_default();
            let admitted = certify(
                std::iter::once((id.clone(), trace.clone())).collect(),
                MarkerLedger::default(),
            )
            .correlations_admitted
                == 1;
            examined.insert(id.clone(), trace);
            if admitted || matches!(choice, CaseChoice::Named(_)) {
                remaining = remaining.saturating_sub(1);
                written.insert(id);
            }
        }
        let keep_nodes = scan.kept_nodes(&written);

        // Second pass: only the kept lines, through the same collate as a whole pull.
        let mut chunk: Vec<u8> = Vec::new();
        parts.for_each_line(|line| {
            match keep_line(line, &written, &keep_nodes) {
                Keep::Yes => {
                    chunk.extend_from_slice(line.as_bytes());
                    chunk.push(b'\n');
                }
                Keep::OtherEvent => scope.events_out_of_scope += 1,
                Keep::OtherNode => scope.graph_nodes_out_of_scope += 1,
            }
            Ok(())
        })?;
        drop(parts);
        let collated = collate(&[chunk]);
        let stream = StreamRenumbering {
            recording_run_id: member.to_owned(),
            event_offset,
            node_offset: next_node,
            events: 0,
            graph_nodes: 0,
        };
        next_node += scan.node_end;
        for (_, kind, _, raw) in &collated.events {
            let line = if stream.event_offset == 0 && stream.node_offset == 0 {
                None
            } else {
                renumber_record(raw, kind, &stream)
            };
            out.write_all(line.as_deref().unwrap_or(raw).as_bytes())
                .and_then(|_| out.write_all(b"\n"))
                .map_err(|e| format!("write {}: {e}", partial.display()))?;
        }
        tally.renumbering.streams.insert(
            member.to_owned(),
            StreamRenumbering {
                events: scan.events,
                graph_nodes: scan.nodes,
                ..stream
            },
        );
        scope.cases_written += written.len();
        // Counts already taken from the manifest above.
        let counts = deja_compactor::Counts {
            landing_objects: 0,
            correlations: 0,
            duplicates_dropped: 0,
            ..manifest.counts.clone()
        };
        tally.absorb(&counts, collated);
        read.push(member.to_owned());
        read_manifests.push(manifest.clone());
    }
    out.flush().map_err(|e| format!("flush: {e}"))?;
    if let CaseChoice::FirstAdmissible(n) = choice {
        if remaining > 0 {
            eprintln!(
                "ingest: the day holds {} admissible case(s), fewer than the {n} asked for",
                n - remaining
            );
        }
    }

    scope.members_read = read.len();
    tally.lines_in += scope.events_out_of_scope + scope.graph_nodes_out_of_scope;
    tally.per_correlation = examined;
    let streams = std::mem::take(&mut tally.renumbering.streams);
    let mut report = tally.finish(read, &read_manifests);
    report.renumbered = streams.into_values().collect();
    report.scope = Some(scope);
    Ok(Some(report))
}

/// What the first pass over one member establishes.
#[derive(Default)]
struct MemberScan {
    /// Traces of the considered cases only.
    traces: std::collections::BTreeMap<String, CorrelationTrace>,
    /// Graph anchors per considered case: its events' nodes and nodes stating it.
    anchors: std::collections::BTreeMap<String, std::collections::BTreeSet<u64>>,
    /// Nodes named by uncorrelated events, which every scope holds.
    ambient_anchors: std::collections::BTreeSet<u64>,
    parent_of: std::collections::HashMap<u64, Option<u64>>,
    streams: std::collections::BTreeSet<String>,
    events: usize,
    nodes: usize,
    /// One past the highest event sequence and node id, as [`Renumbering`] reads them.
    event_end: u64,
    node_end: u64,
}

/// The fields of a record the scoped pull reads.
#[derive(serde::Deserialize)]
struct ScopeProbe {
    #[serde(default)]
    recording_run_id: Option<String>,
    #[serde(default)]
    global_sequence: u64,
    #[serde(default)]
    correlation_id: Option<String>,
    #[serde(default)]
    request_sequence: u64,
    #[serde(default)]
    boundary: String,
    #[serde(default)]
    role: Option<String>,
    #[serde(default, deserialize_with = "crate::scope::de_opt_u64")]
    graph_node_id: Option<u64>,
    #[serde(default, deserialize_with = "crate::scope::de_opt_u64")]
    node_id: Option<u64>,
    #[serde(default, deserialize_with = "crate::scope::de_opt_u64")]
    parent_id: Option<u64>,
}

/// The kind and probed payload of an envelope line; `None` for anything collate drops.
fn probe_line(line: &str) -> Option<(&'static str, ScopeProbe)> {
    let envelope = serde_json::from_str::<EnvelopeProbe>(line).ok()?;
    if envelope.is_marker() {
        return None;
    }
    let (kind, payload) = envelope.payload()?;
    Some((kind, serde_json::from_str(payload.get()).ok()?))
}

fn scan_member(
    parts: &deja_compactor::FetchedParts,
    considered: &std::collections::BTreeSet<&str>,
) -> Result<MemberScan, String> {
    let mut scan = MemberScan::default();
    parts.for_each_line(|line| {
        let Some((kind, p)) = probe_line(line) else {
            return Ok(());
        };
        scan.streams
            .insert(p.recording_run_id.clone().unwrap_or_default());
        let case = p
            .correlation_id
            .as_deref()
            .filter(|c| considered.contains(c));
        if kind == "boundary_event" {
            scan.events += 1;
            scan.event_end = scan.event_end.max(p.global_sequence + 1);
            match (&p.correlation_id, case) {
                (None, _) => scan.ambient_anchors.extend(p.graph_node_id),
                (Some(_), Some(case)) => {
                    let trace = scan.traces.entry(case.to_owned()).or_default();
                    trace.seq.push((p.request_sequence, p.global_sequence));
                    trace.has_ingress |= p.role.as_deref() == Some(deja::ROLE_INGRESS)
                        || p.boundary == BOUNDARY_HTTP_INCOMING;
                    scan.anchors
                        .entry(case.to_owned())
                        .or_default()
                        .extend(p.graph_node_id);
                }
                (Some(_), None) => {}
            }
        } else {
            let node_id = p.node_id.unwrap_or_default();
            scan.nodes += 1;
            scan.node_end = scan.node_end.max(node_id + 1).max(p.global_sequence + 1);
            scan.parent_of.insert(node_id, p.parent_id);
            if let Some(case) = case {
                scan.anchors
                    .entry(case.to_owned())
                    .or_default()
                    .insert(node_id);
            }
        }
        Ok(())
    })?;
    Ok(scan)
}

impl MemberScan {
    /// Every node under a root the written cases or ambient events reach, as `ScopedRecording::graph_nodes` keeps them.
    fn kept_nodes(
        &self,
        written: &std::collections::BTreeSet<String>,
    ) -> std::collections::HashSet<u64> {
        use deja_forest::{root_for, RootResolution};
        let mut memo = std::collections::HashMap::new();
        let mut root = |node: u64| match root_for(node, &self.parent_of, &mut memo) {
            RootResolution::Root(r) | RootResolution::Cycle { root: r, .. } => Some(r),
            RootResolution::Missing => None,
        };
        let roots: std::collections::BTreeSet<u64> = self
            .ambient_anchors
            .iter()
            .chain(written.iter().filter_map(|c| self.anchors.get(c)).flatten())
            .filter_map(|a| root(*a))
            .collect();
        self.parent_of
            .keys()
            .copied()
            .filter(|n| root(*n).is_some_and(|r| roots.contains(&r)))
            .collect()
    }
}

enum Keep {
    Yes,
    OtherEvent,
    OtherNode,
}

/// Uncorrelated events are in every scope; lines collate cannot read are kept so it counts them.
fn keep_line(
    line: &str,
    written: &std::collections::BTreeSet<String>,
    keep_nodes: &std::collections::HashSet<u64>,
) -> Keep {
    match probe_line(line) {
        None => Keep::Yes,
        Some(("boundary_event", p)) => match p.correlation_id {
            Some(c) if !written.contains(&c) => Keep::OtherEvent,
            _ => Keep::Yes,
        },
        Some((_, p)) if keep_nodes.contains(&p.node_id.unwrap_or_default()) => Keep::Yes,
        Some(_) => Keep::OtherNode,
    }
}

/// Sessions discovered in a prefix scan: `(session_id, envelope line count)`,
/// most lines first.
pub type SessionsSeen = Vec<(String, usize)>;

/// Pull a recording out of an ARBITRARY S3 prefix in the DEPLOYED aggregator
/// layout — date-partitioned objects (e.g. `%Y/%m/%d/…log.gz`, gzip NDJSON)
/// whose lines are full `deja.artifact_record/v2` envelopes with sessions
/// INTERLEAVED (the aggregator pipe has no transforms, so envelope content is
/// identical to the session layout; only key scheme + compression differ).
///
/// The recording is identified by envelope CONTENT (`capture.session_id`),
/// not key layout: scan every object under `prefix`, group lines by session,
/// then materialize the chosen session through the same collate (unwrap,
/// dedup, sort) as the session-layout path.
///
/// The resolved session is SEALED on the way out (`sessions/v1/{id}/`), so this
/// scan happens once per recording rather than once per run — see the sealing
/// block below.
///
/// `session`: `Some(id)` filters to that session; `None` auto-resolves when
/// the scan finds exactly ONE session and errors with the discovered list
/// otherwise. `dest_for` maps the RESOLVED session id to the events.jsonl
/// destination (the id isn't known until the scan when auto-resolving).
/// Returns the report, the resolved session id, and everything the scan saw
/// (surfaced for a re-submit with an explicit session).
pub fn pull_recording_from_prefix(
    cfg: &S3Config,
    prefix: &str,
    session: Option<&str>,
    dest_for: impl Fn(&str) -> std::path::PathBuf,
) -> Result<(IngestReport, String, SessionsSeen), String> {
    let prefix = prefix.trim_matches('/');
    let keys = deja_compactor::list_objects(cfg, prefix)?;
    if keys.is_empty() {
        return Err(format!(
            "no objects under {} — check the path (and that the recording window landed)",
            cfg.uri(prefix)
        ));
    }

    let mut by_session: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    // Objects per session, not just lines: the scanned prefix can hold several
    // sessions (a recording spanning midnight is addressed from the shared
    // parent), so the object count that belongs to the recording is the number
    // of objects that carried a line of it, never the size of the scan.
    let mut objects_by_session: std::collections::BTreeMap<String, usize> = Default::default();
    let mut junk_lines = 0usize;
    for key in &keys {
        let data = deja_compactor::get_object_decoded(cfg, key)?;
        let mut sessions_here: std::collections::BTreeSet<String> = Default::default();
        for line in data.split(|&b| b == b'\n') {
            if line.iter().all(|b| b.is_ascii_whitespace()) {
                continue;
            }
            let line_str = String::from_utf8_lossy(line).into_owned();
            let sid = serde_json::from_str::<SessionProbe>(&line_str)
                .ok()
                .and_then(|p| p.capture)
                .and_then(|c| c.session_id);
            match sid {
                Some(sid) => {
                    sessions_here.insert(sid.clone());
                    by_session.entry(sid).or_default().push(line_str);
                }
                None => junk_lines += 1,
            }
        }
        for sid in sessions_here {
            *objects_by_session.entry(sid).or_default() += 1;
        }
    }
    if junk_lines > 0 {
        eprintln!("ingest: {junk_lines} line(s) without a capture.session_id skipped");
    }

    let mut seen: SessionsSeen = by_session
        .iter()
        .map(|(sid, lines)| (sid.clone(), lines.len()))
        .collect();
    seen.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let resolved = match session {
        Some(want) => {
            if !by_session.contains_key(want) {
                return Err(format!(
                    "session '{want}' not found under {}; sessions seen: {}",
                    cfg.uri(prefix),
                    describe_sessions(&seen)
                ));
            }
            want.to_owned()
        }
        None => match seen.len() {
            1 => seen[0].0.clone(),
            0 => {
                return Err(format!(
                    "objects under {} contained no envelope lines",
                    cfg.uri(prefix)
                ))
            }
            _ => {
                return Err(format!(
                    "multiple sessions under {} — pick one as the recording id: {}",
                    cfg.uri(prefix),
                    describe_sessions(&seen)
                ))
            }
        },
    };

    let lines = by_session.remove(&resolved).unwrap_or_default();
    let chunk = lines.join("\n").into_bytes();
    let mut collated = collate(&[chunk]);
    // One session is normally one process, so this is a no-op that leaves the
    // bytes alone; a session two processes wrote into is placed like a pull.
    let mut renumbering = Renumbering::default();
    renumbering.apply(&resolved, &mut collated)?;

    let dest = dest_for(&resolved);
    let dest = dest.as_path();
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    }
    let mut out = std::io::BufWriter::new(
        std::fs::File::create(dest).map_err(|e| format!("create {}: {e}", dest.display()))?,
    );
    for (_, _, _, line) in &collated.events {
        out.write_all(line.as_bytes())
            .and_then(|_| out.write_all(b"\n"))
            .map_err(|e| format!("write {}: {e}", dest.display()))?;
    }
    out.flush().map_err(|e| format!("flush: {e}"))?;

    // A replay READS the tape store and never writes it.
    //
    // Promoting this landing prefix into a sealed session used to happen right
    // here, from these same lines. It is gone, and not for tidiness: the replay
    // Job's role is deliberately least-privilege — `s3:PutObject` on
    // `replay-runs/*` and nothing else, because a replay must not be able to
    // alter the recordings it is judged against. A seal writes `sessions/v1/*`,
    // so every attempt was denied, and the denial did not fail fast — the
    // object store retried with backoff, several multipart pieces at a time,
    // turning a read into an hour-long hang that the watch deadline eventually
    // killed. One recording spent 3,589s here and never reached stage 2.
    //
    // Sealing belongs to a job that is ALLOWED to write tapes, run on its own
    // schedule against recordings that are no longer being written to. Until
    // that job seals a recording, this rescan is what a replay uses: slower,
    // but correct, and it cannot hang on a permission it was never given.
    let session_objects = objects_by_session
        .get(&resolved)
        .copied()
        .unwrap_or_default();

    let report = IngestReport {
        // This path names an ARBITRARY landing prefix rather than a session
        // root — it is the deployed-aggregator rescan, not a sealed pull — so
        // the prefix is that bucket URI and `members` still names the one
        // session the scan resolved out of it.
        prefix: cfg.uri(prefix),
        members: vec![resolved.clone()],
        // One session, resolved whole: nothing was left out.
        excluded_members: Vec::new(),
        member_seals: Vec::new(),
        landing_objects: session_objects,
        lines_in: collated.lines_in,
        duplicates_dropped: collated.drops.duplicates,
        events_out: collated.events.len(),
        correlations: collated.per_correlation.len(),
        // This pull read a landing prefix. It is sealed only if a compaction job
        // has already promoted it, which a replay neither does nor may do — and
        // a live recorder is not a reason to refuse anything: a recording still
        // being written yields the correlations it has finished, and the ones
        // it has not are excluded by name below.
        sealed: false,
        markers_dropped: collated.drops.markers,
        non_envelope_dropped: collated.drops.non_envelope,
        unparseable_dropped: collated.drops.unparseable,
        delivery: certify(collated.per_correlation, collated.markers),
        renumbered: renumbering.into_report(),
        scope: None,
    };
    report.report();
    Ok((report, resolved, seen))
}

fn describe_sessions(seen: &SessionsSeen) -> String {
    seen.iter()
        .map(|(sid, n)| format!("{sid} ({n} lines)"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Inject the internally-tagged `record_kind` as the first field of a raw JSON
/// event object, so the unwrapped line deserializes as a `DejaRecord`. Preserves
/// the original payload bytes verbatim (no reparse of the event body).
fn stamp_record_kind(event_json: &str, record_kind: &str) -> String {
    match event_json.trim_start().strip_prefix('{') {
        // Empty object `{}` — no trailing comma.
        Some(rest) if rest.trim_start().starts_with('}') => {
            format!("{{\"record_kind\":\"{record_kind}\"{rest}")
        }
        Some(rest) => format!("{{\"record_kind\":\"{record_kind}\",{rest}"),
        // Not a JSON object; leave as-is (it will fail the EventProbe parse and drop).
        None => event_json.to_owned(),
    }
}

/// Unwrap envelopes (raw payload bytes preserved), probe the dedup/sort key,
/// drop duplicates and sink markers, sort canonically. Returns the sorted
/// `(recording_run_id, record_kind, global_sequence, raw_event_json)` tuples,
/// the line count, and every reason a line did not become an event.
///
/// The kind is dispatched from `artifact_type` BEFORE the payload is looked
/// for, because which key holds the payload depends on the kind — see
/// [`EnvelopeProbe`]. Requiring `event` first made every graph envelope look
/// like a line that was not an envelope at all, so the graph arm below could
/// never be reached and an entire record type was discarded on the way in.
///
/// The kind is also part of the dedup key, because `global_sequence` is only
/// unique WITHIN a kind: graph nodes are numbered in a sequence space of their
/// own so that boundary-event numbering is identical whether or not graph
/// capture is on, and replay's lookup addressing mirrors that numbering. Both
/// spaces start at zero in one recording, so a key without the kind makes graph
/// node N collide with boundary event N.
#[allow(clippy::type_complexity)]
fn collate(raw_chunks: &[Vec<u8>]) -> Collated {
    let mut seen = std::collections::HashSet::new();
    let mut events: Vec<(Option<String>, &'static str, u64, String)> = Vec::new();
    let mut per_correlation: std::collections::BTreeMap<String, CorrelationTrace> =
        Default::default();
    let mut markers = MarkerLedger::default();
    let mut lines_in = 0usize;
    let mut drops = DropCounts::default();
    for chunk in raw_chunks {
        for line in chunk.split(|&b| b == b'\n') {
            if line.iter().all(|b| b.is_ascii_whitespace()) {
                continue;
            }
            lines_in += 1;
            let line_str = String::from_utf8_lossy(line);
            // Landing lines are envelopes; the payload's raw bytes are kept.
            let (record_kind, event_raw): (&'static str, String) =
                match serde_json::from_str::<EnvelopeProbe>(&line_str) {
                    // Loss accounting, not events. Still counted, because the
                    // line balance needs the term — but READ, because what a
                    // marker says is the recording's own audit trail and the
                    // only producer-side account of what it lost.
                    Ok(probe) if probe.is_marker() => {
                        drops.markers += 1;
                        markers.record(&line_str);
                        continue;
                    }
                    // The canonical events.jsonl is a `DejaRecord` stream, internally
                    // tagged by `record_kind`. The wire envelope's `artifact_type` is
                    // the record kind, but the sink omits the tag from the raw payload
                    // — stamp the matching one as we unwrap so the renderer and kernel
                    // can deserialize the line as a `DejaRecord`.
                    Ok(probe) => match probe.payload() {
                        Some((kind, payload)) => (kind, stamp_record_kind(payload.get(), kind)),
                        None => {
                            drops.non_envelope += 1;
                            continue;
                        }
                    },
                    Err(_) => {
                        drops.non_envelope += 1;
                        continue;
                    }
                };
            let probe: EventProbe = match serde_json::from_str(&event_raw) {
                Ok(p) => p,
                Err(_) => {
                    drops.unparseable += 1;
                    continue;
                }
            };
            if !seen.insert((
                probe.recording_run_id.clone(),
                record_kind,
                probe.global_sequence,
            )) {
                drops.duplicates += 1;
                continue;
            }
            // AFTER the dedup check, so a correlation's run is the events that
            // actually reached the tape rather than the lines that mentioned
            // them. Boundary events only — see `EventProbe::correlation_id`.
            if record_kind == "boundary_event" {
                if let Some(correlation_id) = &probe.correlation_id {
                    let trace = per_correlation.entry(correlation_id.clone()).or_default();
                    trace
                        .seq
                        .push((probe.request_sequence, probe.global_sequence));
                    trace.has_ingress |= probe.role.as_deref() == Some(deja::ROLE_INGRESS)
                        || probe.boundary == BOUNDARY_HTTP_INCOMING;
                }
            }
            events.push((
                probe.recording_run_id,
                record_kind,
                probe.global_sequence,
                event_raw,
            ));
        }
    }
    // Sequence first so a kind's own order is preserved and boundary-event
    // ordering is unchanged; kind only breaks the tie between the two spaces.
    events.sort_by(|a, b| (&a.0, a.2, a.1).cmp(&(&b.0, b.2, b.1)));
    Collated {
        events,
        per_correlation,
        lines_in,
        drops,
        markers,
    }
}

/// Everything ONE pass over the landing lines produces.
///
/// One pass, not two: the correlation index and the marker ledger are computed
/// beside the event stream from the same lines, because a second pass over the
/// same input is exactly the producer/consumer split that keeps failing here.
struct Collated {
    events: Vec<(Option<String>, &'static str, u64, String)>,
    /// What each correlation's boundary events establish about it — the input
    /// to admission.
    per_correlation: std::collections::BTreeMap<String, CorrelationTrace>,
    lines_in: usize,
    drops: DropCounts,
    markers: MarkerLedger,
}

/// One correlation's boundary events as the ingest saw them: the sequence pairs
/// continuity is computed from, and whether its `http_incoming` arrived.
///
/// Both facts are collected in the SAME pass that builds the event stream. A
/// second pass over the same lines to answer the second half of one question is
/// exactly the split this repo keeps paying for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct CorrelationTrace {
    /// `(request_sequence, global_sequence)` per boundary event that survived
    /// dedup.
    seq: Vec<(u64, u64)>,
    /// The correlation carries its `http_incoming` event.
    has_ingress: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(rid: &str, gseq: u64, payload_extra: &str) -> String {
        format!(
            r#"{{"schema_version":2,"artifact_type":"deja_artifact_record","instance_id":"router-h-1","event":{{"recording_run_id":"{rid}","global_sequence":{gseq}{payload_extra}}}}}"#
        )
    }

    /// A boundary event carrying the fields admission is computed from.
    fn at_boundary(
        instance: &str,
        gseq: u64,
        correlation: &str,
        rseq: u64,
        boundary: &str,
    ) -> String {
        format!(
            r#"{{"schema_version":2,"artifact_type":"deja_artifact_record","instance_id":"{instance}","event":{{"recording_run_id":"r1","global_sequence":{gseq},"correlation_id":"{correlation}","request_sequence":{rseq},"boundary":"{boundary}"}}}}"#
        )
    }

    /// An inner crossing — a db read, a redis get. Never the request itself.
    fn correlated(instance: &str, gseq: u64, correlation: &str, rseq: u64) -> String {
        at_boundary(instance, gseq, correlation, rseq, "db")
    }

    /// The correlation's own request→response span.
    ///
    /// `request_sequence` 0 on purpose, and this is the producer's shape rather
    /// than a convenience: `EventBuilder::start` allocates the sequence on
    /// boundary ENTRY, and the inbound request is the first crossing under its
    /// own correlation. The EVENT is written on exit, which is why it can be
    /// the one that goes missing when a recording is cut mid-request.
    fn ingress(instance: &str, gseq: u64, correlation: &str) -> String {
        at_boundary(instance, gseq, correlation, 0, "http_incoming")
    }

    /// A sink marker EXACTLY as the record sink emits it.
    ///
    /// The body is under `marker` — `{kind, ...flattened payload}` — copied
    /// from the producer's `MarkerEnvelope`, not invented here. This repo has
    /// already paid once for a fixture that described a wire shape nothing
    /// wrote (the graph envelope below), so the marker fixtures are the
    /// producer's shape or they are worthless.
    fn marker_envelope(instance: &str, body: &str) -> String {
        format!(
            r#"{{"schema_version":2,"artifact_type":"deja_sink_marker","instance_id":"{instance}","recording_run_id":"r1","capture":{{"mode":"session","session_id":"r1"}},"marker":{body}}}"#
        )
    }

    fn checkpoint(instance: &str, last_seq: u64) -> String {
        marker_envelope(
            instance,
            &format!(
                r#"{{"kind":"checkpoint","last_seq":{last_seq},"records_written":{last_seq},"records_dropped":0}}"#
            ),
        )
    }

    fn eof(instance: &str, last_seq: u64) -> String {
        marker_envelope(
            instance,
            &format!(
                r#"{{"kind":"eof","last_seq":{last_seq},"records_written":{last_seq},"records_dropped":0}}"#
            ),
        )
    }

    fn dropped(instance: &str, from: u64, to: u64) -> String {
        marker_envelope(
            instance,
            &format!(r#"{{"kind":"dropped","ranges":[[{from},{to}]]}}"#),
        )
    }

    fn a_member(lines: &[String]) -> Collated {
        let chunk = lines.join("\n").into_bytes();
        collate(&[chunk])
    }

    fn counts_of(objects: usize, correlations: usize, dupes: usize) -> deja_compactor::Counts {
        deja_compactor::Counts {
            landing_objects: objects,
            lines_in: 0,
            events: 0,
            duplicates_dropped: dupes,
            correlations,
            graph_nodes: 0,
        }
    }

    /// Several members add up. The counts a caller reads must describe the whole
    /// selection, not the last member folded in — a pull of a deployment's day
    /// that reported one pod's numbers would understate it by eighty-one
    /// eighty-seconds and look entirely plausible doing it.
    /// `prefix` stays a PATH whatever the member count, and `members` is what
    /// says one session from a selection.
    ///
    /// This field is serialised beside the events file and folded into the
    /// catalog row, so it has readers outside this repo that a grep here cannot
    /// enumerate. Putting a count in it — "82 recordings" — would have read as
    /// fine in the log line it currently feeds and broken anything treating it
    /// as a path: a value-shape change hiding inside an unchanged type.
    #[test]
    fn the_prefix_stays_a_path_and_members_says_how_many() {
        let one = PullTally::default().finish(vec!["rec-a".to_owned()], &[]);
        assert_eq!(one.prefix, "sessions/v1/rec-a", "one member names its root");
        assert_eq!(one.members, vec!["rec-a".to_owned()]);

        let many = PullTally::default().finish(vec!["rec-a".to_owned(), "rec-b".to_owned()], &[]);
        assert_eq!(
            many.prefix, "sessions/v1",
            "a selection names the root they share, not a count"
        );
        // The property, stated properly. "not a count" cannot be checked by
        // looking for digits — `sessions/v1` has one — so check the thing that
        // actually matters: the reported prefix really is a PREFIX of where
        // every member lives. A count could never satisfy that.
        for m in &many.members {
            let root = deja_compactor::layout::session_root(m);
            assert!(
                root.starts_with(&many.prefix),
                "{root} does not live under the reported prefix {}",
                many.prefix
            );
        }
        assert_eq!(many.members.len(), 2, "the member list carries the truth");
    }

    #[test]
    fn a_multi_member_pull_sums_its_members() {
        let mut tally = PullTally::default();
        tally.absorb(
            &counts_of(3, 2, 1),
            a_member(&[
                at_boundary("i1", 0, "c1", 0, "http_incoming"),
                at_boundary("i1", 1, "c1", 1, "db"),
            ]),
        );
        tally.absorb(
            &counts_of(5, 4, 2),
            a_member(&[at_boundary("i2", 0, "c2", 0, "http_incoming")]),
        );

        let report = tally.finish(vec!["rec-a".to_owned(), "rec-b".to_owned()], &[]);
        assert_eq!(report.landing_objects, 8, "3 + 5");
        assert_eq!(report.correlations, 6, "2 + 4");
        assert_eq!(report.events_out, 3, "2 + 1");
        assert_eq!(report.lines_in, 3);
        assert_eq!(
            report.duplicates_dropped, 3,
            "the members' own sealed duplicates, 1 + 2, carried through"
        );
    }

    fn sealed_as(
        session_id: &str,
        seal_id: &str,
        correlations: usize,
    ) -> deja_compactor::SessionManifest {
        serde_json::from_value(serde_json::json!({
            "manifest_version": 1,
            "session_id": session_id,
            "status": "sealed",
            "seal_id": seal_id,
            "capture_mode": "session",
            "envelope_schema_versions": [1],
            "event_schema_versions": [1],
            "code": [],
            "instances": [],
            "counts": {
                "landing_objects": 3, "lines_in": 9, "events": 7,
                "duplicates_dropped": 0, "correlations": correlations
            },
            "data_parts": [],
            "created_unix_ms": 42
        }))
        .expect("a well-formed manifest")
    }

    /// The report names the seal each member was read from, in member order:
    /// the name alone does not identify the content once a recording re-seals.
    #[test]
    fn a_pull_records_the_seal_each_member_was_read_from() {
        let manifests = [sealed_as("rec-a", "aaaa", 2), sealed_as("rec-b", "bbbb", 5)];
        let report =
            PullTally::default().finish(vec!["rec-a".to_owned(), "rec-b".to_owned()], &manifests);
        let seals: Vec<_> = report
            .member_seals
            .iter()
            .map(|s| (s.recording_id.as_str(), s.seal_id.as_str(), s.correlations))
            .collect();
        assert_eq!(seals, [("rec-a", "aaaa", 2), ("rec-b", "bbbb", 5)]);
        assert_eq!(report.member_seals[0].sealed_unix_ms, 42);
    }

    /// Correlations from different members both survive into admission. They
    /// cannot collide — one is allocated inside one process for one request —
    /// so the union must keep both, and admission is judged over the whole
    /// selection rather than over whichever member happened to be last.
    #[test]
    fn correlations_from_every_member_reach_admission() {
        let mut tally = PullTally::default();
        tally.absorb(
            &counts_of(1, 1, 0),
            a_member(&[at_boundary("i1", 0, "c1", 0, "http_incoming")]),
        );
        tally.absorb(
            &counts_of(1, 1, 0),
            a_member(&[at_boundary("i2", 0, "c2", 0, "http_incoming")]),
        );

        // The precondition: two DISTINCT correlations went in, so this tests the
        // union rather than a single member surviving.
        assert_eq!(tally.per_correlation.len(), 2, "both correlations held");

        let report = tally.finish(vec!["rec-a".to_owned(), "rec-b".to_owned()], &[]);
        assert_eq!(
            report.delivery.correlations_checked, 2,
            "admission saw both members' correlations, not just the last"
        );
    }

    #[test]
    fn collate_unwraps_dedups_and_sorts() {
        // Two objects, out-of-order gseq, one duplicate across objects, one
        // sink marker, one junk line.
        let obj1 = format!(
            "{}\n{}\n{}\n",
            envelope("r1", 3, r#","k":"c""#),
            envelope("r1", 1, r#","k":"a""#),
            checkpoint("router-h-1", 3),
        );
        let obj2 = format!(
            "{}\n{}\nnot-json\n",
            envelope("r1", 1, r#","k":"a""#), // duplicate of obj1's gseq 1
            envelope("r1", 2, r#","k":"b""#),
        );
        let Collated {
            events,
            lines_in,
            drops,
            ..
        } = collate(&[obj1.into_bytes(), obj2.into_bytes()]);
        assert_eq!(lines_in, 6);
        assert_eq!(drops.duplicates, 1);
        assert_eq!(drops.markers, 1);
        assert_eq!(drops.non_envelope, 1); // the `not-json` line
        let gseqs: Vec<u64> = events.iter().map(|(_, _, g, _)| *g).collect();
        assert_eq!(gseqs, vec![1, 2, 3]);
        // Raw event bytes preserved verbatim (no key reordering).
        assert!(events[0].3.contains(r#""global_sequence":1,"k":"a""#));
    }

    /// A graph-node envelope EXACTLY as the recorded system emits it.
    ///
    /// The payload is under `node`, not `event`, and the schema version is 1 —
    /// both copied from the producer (`GraphEnvelope` in the router's deja
    /// record sink), not invented here. An earlier version of this helper used
    /// `event`, which is why a test suite could pass while every graph node in
    /// production was discarded: the fixture described a wire shape nothing
    /// ever wrote.
    fn graph_envelope(rid: &str, gseq: u64) -> String {
        format!(
            r#"{{"schema_version":1,"artifact_type":"deja_graph_node","instance_id":"router-h-1","recording_run_id":"{rid}","capture":{{"mode":"session","session_id":"{rid}"}},"node":{{"recording_run_id":"{rid}","global_sequence":{gseq},"node_id":{gseq},"span_name":"payments_create"}}}}"#
        )
    }

    #[test]
    fn a_graph_envelope_is_kept_even_though_its_payload_is_not_under_event() {
        // The defect this pins: the probe looked only for `event`, so a graph
        // envelope — whose payload the producer nests under `node`, precisely
        // because the node carries its own recording_run_id and global_sequence
        // that flattening would collide with — parsed as an envelope with no
        // payload and was discarded as "not an envelope" before its
        // artifact_type was ever consulted.
        let chunk = format!("{}\n", graph_envelope("r1", 5)).into_bytes();
        let Collated {
            events,
            lines_in,
            drops,
            ..
        } = collate(&[chunk]);
        assert_eq!(lines_in, 1);
        assert_eq!(
            drops.non_envelope, 0,
            "a graph envelope is an envelope; it must not be dropped as junk"
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].1, "graph_node");
        assert_eq!(events[0].2, 5);
        assert!(events[0].3.contains(r#""record_kind":"graph_node""#));
        // The node's own payload survives verbatim, not the envelope's copy.
        assert!(events[0].3.contains(r#""span_name":"payments_create""#));
    }

    #[test]
    fn every_line_read_is_accounted_for() {
        // The balance property. A line may become an event or be dropped for a
        // named reason, and nothing else. This is the check that would have
        // surfaced 97,309 vanishing lines on a real recording instead of
        // leaving them to be inferred from a graph that never rendered.
        let chunk = format!(
            "{}\n{}\n{}\n{}\n{}\nnot-json-at-all\n{}\n",
            envelope("r1", 1, ""),
            envelope("r1", 1, ""), // duplicate
            graph_envelope("r1", 1),
            graph_envelope("r1", 1), // duplicate
            eof("router-h-1", 1),
            r#"{"artifact_type":"deja_artifact_record","instance_id":"h"}"#, // no payload
        )
        .into_bytes();
        let Collated {
            events,
            lines_in,
            drops,
            ..
        } = collate(&[chunk]);
        assert_eq!(lines_in, 7);
        assert_eq!(events.len(), 2);
        assert_eq!(drops.duplicates, 2);
        assert_eq!(drops.markers, 1);
        assert_eq!(drops.non_envelope, 2); // the junk line and the payload-less envelope

        let report = IngestReport {
            members: vec!["rec-test".to_owned()],
            excluded_members: Vec::new(),
            member_seals: Vec::new(),
            prefix: "s3://b/p".into(),
            landing_objects: 1,
            lines_in,
            duplicates_dropped: drops.duplicates,
            events_out: events.len(),
            correlations: 0,
            sealed: false,
            markers_dropped: drops.markers,
            non_envelope_dropped: drops.non_envelope,
            unparseable_dropped: drops.unparseable,
            delivery: DeliveryCertificate::default(),
            renumbered: Vec::new(),
            scope: None,
        };
        assert!(report.balances(), "{}", report.accounting());
        assert!(!report.accounting().contains("UNACCOUNTED"));
    }

    /// A partial run has to say so in the artifact, not only in a log line.
    ///
    /// The exclusion was carried in a local, printed to stderr and into the
    /// ingest log, and then dropped — so the persisted report described a
    /// subset of a day exactly as it describes a whole one. A consumer reading
    /// the artifact could not tell the two apart, and prose in a log is not
    /// something it can check.
    #[test]
    fn the_report_names_what_a_partial_pull_left_out() {
        let report = IngestReport {
            members: vec!["rec-sealed".to_owned()],
            excluded_members: vec!["rec-still-open".to_owned()],
            member_seals: Vec::new(),
            prefix: "s3://b/p".into(),
            landing_objects: 1,
            lines_in: 0,
            duplicates_dropped: 0,
            events_out: 0,
            correlations: 0,
            sealed: false,
            markers_dropped: 0,
            non_envelope_dropped: 0,
            unparseable_dropped: 0,
            delivery: DeliveryCertificate::default(),
            renumbered: Vec::new(),
            scope: None,
        };
        let json = serde_json::to_value(&report).expect("the report serialises");
        assert_eq!(
            json["excluded_members"],
            serde_json::json!(["rec-still-open"]),
            "the artifact a reader acts on has to carry the exclusion"
        );
        assert_eq!(
            json["members"],
            serde_json::json!(["rec-sealed"]),
            "beside what was drawn from, not instead of it"
        );
    }

    #[test]
    fn an_unbalanced_report_says_so() {
        // The assertion has to be able to fail, or it is decoration.
        let report = IngestReport {
            members: vec!["rec-test".to_owned()],
            excluded_members: Vec::new(),
            member_seals: Vec::new(),
            prefix: "s3://b/p".into(),
            landing_objects: 1,
            lines_in: 139_916,
            duplicates_dropped: 0,
            events_out: 42_607,
            correlations: 3,
            sealed: false,
            markers_dropped: 0,
            non_envelope_dropped: 0,
            unparseable_dropped: 0,
            delivery: DeliveryCertificate::default(),
            renumbered: Vec::new(),
            scope: None,
        };
        assert!(!report.balances());
        assert!(report.accounting().contains("UNACCOUNTED: 97309"));
    }

    #[test]
    fn a_graph_node_does_not_displace_the_boundary_event_of_the_same_sequence() {
        // Graph nodes are numbered in a sequence space of their own so that
        // boundary-event numbering is identical whether or not graph capture is
        // on. Both spaces therefore start at zero in one recording, and a key
        // that is only `(recording, sequence)` treats node N and event N as the
        // same record — silently discarding one of them. With boundary events
        // covering the whole range that drops the entire graph, which is what
        // left the record side of the execution graph empty.
        let chunk = format!(
            "{}\n{}\n{}\n{}\n",
            envelope("r1", 0, r#","k":"a""#),
            envelope("r1", 1, r#","k":"b""#),
            graph_envelope("r1", 0),
            graph_envelope("r1", 1),
        )
        .into_bytes();
        let Collated { events, drops, .. } = collate(&[chunk]);
        assert_eq!(
            drops.duplicates, 0,
            "no record may be dropped as a duplicate here"
        );
        assert_eq!(events.len(), 4);

        let kinds: Vec<&str> = events.iter().map(|(_, kind, _, _)| *kind).collect();
        assert_eq!(kinds.iter().filter(|k| **k == "graph_node").count(), 2);
        assert_eq!(kinds.iter().filter(|k| **k == "boundary_event").count(), 2);

        // Each kind keeps its own order, and the stamped tag makes the line
        // deserializable as the right `DejaRecord` variant.
        let graph: Vec<&String> = events
            .iter()
            .filter(|(_, kind, _, _)| *kind == "graph_node")
            .map(|(_, _, _, line)| line)
            .collect();
        assert!(graph
            .iter()
            .all(|l| l.contains(r#""record_kind":"graph_node""#)));
    }

    #[test]
    fn a_true_duplicate_within_one_kind_is_still_dropped() {
        let chunk = format!(
            "{}\n{}\n{}\n{}\n",
            envelope("r1", 7, ""),
            envelope("r1", 7, ""),
            graph_envelope("r1", 7),
            graph_envelope("r1", 7),
        )
        .into_bytes();
        let Collated { events, drops, .. } = collate(&[chunk]);
        assert_eq!(drops.duplicates, 2);
        assert_eq!(events.len(), 2);
    }

    // -- defect 2: markers are consumed, not discarded ----------------------

    #[test]
    fn a_marker_is_read_rather_than_only_counted() {
        // The defect: ingest counted 83 marker lines on a real recording and
        // threw every one away, so nothing could establish that a correlation's
        // events arrived intact. The count still exists — the line balance
        // needs it — but the CLAIM each marker carries now lands somewhere.
        let chunk = format!(
            "{}\n{}\n{}\n{}\n",
            ingress("router-h-1", 0, "c-1"),
            checkpoint("router-h-1", 0),
            dropped("router-h-1", 40, 41),
            eof("router-h-1", 7),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        assert_eq!(collated.drops.markers, 3, "still counted for the balance");

        let cert = certify(collated.per_correlation, collated.markers);
        assert_eq!(cert.markers_seen, 3);
        assert_eq!(cert.markers_unreadable, 0, "the producer's shape parses");
        assert_eq!(cert.checkpoints, 1);
        assert_eq!(cert.instances.len(), 1);

        let instance = &cert.instances[0];
        assert_eq!(instance.instance_id, "router-h-1");
        assert!(instance.eof, "the eof marker was read, not discarded");
        // Monotonic counters fold to their highest value, so the eof's totals
        // win over the earlier checkpoint's whatever order they arrived in.
        assert_eq!(instance.last_seq, Some(7));
        assert_eq!(instance.records_written, Some(7));
        assert_eq!(instance.dropped_ranges, vec![[40, 41]]);
    }

    #[test]
    fn a_marker_whose_body_cannot_be_read_is_named_not_assumed_fine() {
        // A marker line whose claim is unreadable is a LOST claim. Counting it
        // as read would be the same silent-drop shape one layer up.
        let chunk = format!(
            "{}\n{}\n{}\n",
            r#"{"artifact_type":"deja_sink_marker","instance_id":"h","recording_run_id":"r1"}"#,
            marker_envelope("h", r#"{"kind":"a_kind_this_build_never_heard_of"}"#),
            eof("h", 1),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);
        assert_eq!(cert.markers_seen, 3);
        assert_eq!(
            cert.markers_unreadable, 2,
            "a body-less marker and an unknown kind each lose a claim"
        );
    }

    #[test]
    fn a_correlation_missing_a_request_sequence_is_a_named_gap() {
        // THE continuity property. `request_sequence` is a dense per-correlation
        // counter (`next_request_sequence`), and a sampled-out or sink-down
        // boundary no-ops BEFORE any sequence is allocated (`capture_verdict`),
        // so 0,1,3 means the event numbered 2 was allocated and then lost.
        let chunk = format!(
            "{}\n{}\n{}\n",
            ingress("router-h-1", 10, "c-1"),
            correlated("router-h-1", 11, "c-1", 1),
            correlated("router-h-1", 13, "c-1", 3),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.correlations_checked, 1);
        assert!(!cert.continuous(), "a hole must not pass as intact");
        assert_eq!(cert.gaps.len(), 1);
        assert_eq!(cert.gaps[0].correlation_id, "c-1");
        assert_eq!(cert.gaps[0].missing, vec![2]);
        assert_eq!(cert.gaps[0].gseq_span, [10, 13]);
        assert!(
            !cert.gaps[0].explained_by_sink_drop,
            "no `dropped` marker covers it — the producer does not admit this loss"
        );
        assert!(cert.describe().contains("1 unexplained"));
        // The response DID land, so only the continuity test fails. The two
        // halves of admission stay separable.
        assert_eq!(
            cert.correlations_excluded[0].failed,
            vec![AdmissionTest::DenseSequence]
        );
    }

    #[test]
    fn a_gap_the_writer_admits_is_told_apart_from_one_nobody_admits() {
        // The markers cannot prove continuity — they carry no correlation_id
        // and their sequence space is global_sequence. What they CAN do is say
        // whether the producer accounted for the loss. A hole covered by a
        // `dropped` marker is loss the writer admits (fail-open backpressure);
        // a hole nobody admits means the records left the writer and vanished
        // in transport, which is the worse of the two.
        let chunk = format!(
            "{}\n{}\n{}\n{}\n{}\n",
            ingress("router-h-1", 10, "c-admitted"),
            correlated("router-h-1", 12, "c-admitted", 2),
            ingress("router-h-1", 30, "c-silent"),
            correlated("router-h-1", 32, "c-silent", 2),
            dropped("router-h-1", 11, 11),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.gaps.len(), 2);
        let admitted = cert
            .gaps
            .iter()
            .find(|g| g.correlation_id == "c-admitted")
            .expect("admitted gap");
        assert_eq!(admitted.missing, vec![1]);
        assert!(
            admitted.explained_by_sink_drop,
            "gseq 11 sits inside the correlation's span and the writer ledgered it"
        );

        let silent = cert
            .gaps
            .iter()
            .find(|g| g.correlation_id == "c-silent")
            .expect("silent gap");
        assert!(
            !silent.explained_by_sink_drop,
            "the dropped range is nowhere near this correlation's span"
        );
        assert!(cert.describe().contains("1 admitted"));
    }

    #[test]
    fn ambient_and_graph_records_do_not_invent_gaps() {
        // Uncorrelated traffic numbers its `request_sequence` from a
        // process-wide counter, and a graph node has neither field. Folding
        // either into the continuity check would manufacture holes in a
        // recording that lost nothing.
        let chunk = format!(
            "{}\n{}\n{}\n{}\n",
            ingress("router-h-1", 0, "c-1"),
            correlated("router-h-1", 1, "c-1", 1),
            envelope("r1", 2, r#","request_sequence":97"#), // ambient: no correlation
            graph_envelope("r1", 0),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);
        assert_eq!(cert.correlations_checked, 1, "only the real correlation");
        assert!(cert.continuous(), "{:?}", cert.gaps);
        assert_eq!(
            cert.correlations_admitted, 1,
            "ambient traffic and graph nodes are not correlations to admit or refuse"
        );
        assert!(cert.correlations_excluded.is_empty());
    }

    // -- admission is per correlation, not per recording ---------------------
    //
    // The gate this replaces asked whether the RECORDING had stopped growing
    // and refused the run when it could not tell. It could never answer: it
    // required the writer's `eof`, which is emitted from `impl Drop for
    // AsyncRecordWriter` while the recorder is installed as a process-global
    // hook — Rust runs no destructor for a static, so no deployed router emits
    // one and every real tape was refused. It was also asking the wrong
    // question. A recording still being written is fine; a correlation cut
    // mid-flight is not.

    fn exclusion<'a>(cert: &'a DeliveryCertificate, id: &str) -> &'a CorrelationExclusion {
        cert.correlations_excluded
            .iter()
            .find(|e| e.correlation_id == id)
            .unwrap_or_else(|| panic!("{id} should have been excluded: {cert:?}"))
    }

    #[test]
    fn a_whole_correlation_is_admitted() {
        // Dense from zero, and its `http_incoming` landed. Nothing else is
        // required — no `eof`, no seal, no marker at all.
        let chunk = format!(
            "{}\n{}\n{}\n",
            ingress("router-h-1", 10, "c-1"),
            correlated("router-h-1", 11, "c-1", 1),
            correlated("router-h-1", 12, "c-1", 2),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.correlations_checked, 1);
        assert_eq!(cert.correlations_admitted, 1);
        assert!(cert.correlations_excluded.is_empty());
        assert!(cert.admits("c-1"));
        assert!(cert.balances(), "{}", cert.describe());
        assert_eq!(cert.markers_seen, 0, "no marker was needed to admit it");
    }

    #[test]
    fn a_correlation_whose_sequence_has_a_hole_is_excluded_by_name() {
        let chunk = format!(
            "{}\n{}\n{}\n",
            ingress("router-h-1", 10, "c-holed"),
            correlated("router-h-1", 11, "c-holed", 1),
            correlated("router-h-1", 13, "c-holed", 3),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.correlations_admitted, 0);
        assert!(!cert.admits("c-holed"));
        let excluded = exclusion(&cert, "c-holed");
        assert_eq!(excluded.failed, vec![AdmissionTest::DenseSequence]);
        assert!(
            excluded.detail.contains("request_sequence 2"),
            "the reason names WHICH event is gone: {}",
            excluded.detail
        );
        assert!(
            excluded.detail.contains("went missing in transport"),
            "and whether the producer admits the loss: {}",
            excluded.detail
        );
        assert!(cert.balances());
        assert!(cert
            .describe_exclusions()
            .iter()
            .any(|l| l.starts_with("c-holed:")));
    }

    #[test]
    fn a_correlation_with_no_response_event_is_excluded_by_name() {
        // The hazard the phase exists for: db writes landed, the response did
        // not. The `http_incoming` event is written when the request boundary
        // EXITS, so a request cut mid-flight leaves its inner crossings on the
        // tape and no request→response span at all.
        let chunk = format!(
            "{}\n{}\n",
            correlated("router-h-1", 20, "c-cut", 1),
            correlated("router-h-1", 21, "c-cut", 2),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.correlations_admitted, 0);
        let excluded = exclusion(&cert, "c-cut");
        assert!(
            excluded.failed.contains(&AdmissionTest::TerminalResponse),
            "{excluded:?}"
        );
        assert!(
            excluded.detail.contains("http_incoming"),
            "the reason names the missing event: {}",
            excluded.detail
        );
        // Both tests failed and both are named: the response is missing AND the
        // hole it left at sequence 0 is real loss. Reporting only the first
        // would hide half of what the tape says.
        assert!(excluded.failed.contains(&AdmissionTest::DenseSequence));
        assert_eq!(excluded.failed.len(), 2);
        assert!(cert.balances());
    }

    #[test]
    fn a_recording_still_being_written_admits_its_whole_correlations() {
        // THE property this phase establishes, and the case the old gate got
        // wrong. This prefix has no `eof` and never will — the recorder is a
        // live process-global hook — and it was read mid-request: `c-live` is
        // still in flight, so its inner crossings landed and its response has
        // not. The two correlations that finished are perfectly good, and a run
        // against this tape scores them rather than being refused.
        let chunk = format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n",
            ingress("router-h-1", 0, "c-done-1"),
            correlated("router-h-1", 1, "c-done-1", 1),
            ingress("router-h-1", 2, "c-done-2"),
            correlated("router-h-1", 3, "c-done-2", 1),
            // In flight: rseq 0 is allocated but its event is not written yet.
            correlated("router-h-1", 4, "c-live", 1),
            checkpoint("router-h-1", 4),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.correlations_checked, 3);
        assert_eq!(
            cert.correlations_admitted, 2,
            "a live recorder must not block the correlations it HAS finished"
        );
        assert!(cert.admits("c-done-1") && cert.admits("c-done-2"));
        assert_eq!(cert.correlations_excluded.len(), 1);
        assert_eq!(cert.correlations_excluded[0].correlation_id, "c-live");
        assert!(cert.balances(), "{}", cert.describe());
        assert!(cert.describe().contains("3 correlation(s) checked"));
        assert!(cert.describe().contains("2 admissible, 1 excluded"));

        // The same prefix read again later holds MORE correlations, and the one
        // that was in flight is now whole. Both reads are valid; neither is a
        // prefix score, because neither scored a half-landed request.
        let later = format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n{}\n",
            ingress("router-h-1", 0, "c-done-1"),
            correlated("router-h-1", 1, "c-done-1", 1),
            ingress("router-h-1", 2, "c-done-2"),
            correlated("router-h-1", 3, "c-done-2", 1),
            correlated("router-h-1", 4, "c-live", 1),
            ingress("router-h-1", 5, "c-live"),
            ingress("router-h-1", 6, "c-new"),
        )
        .into_bytes();
        let collated = collate(&[later]);
        let cert = certify(collated.per_correlation, collated.markers);
        assert_eq!(cert.correlations_admitted, 4);
        assert!(cert.correlations_excluded.is_empty());
    }

    #[test]
    fn a_gap_the_producer_admits_is_still_not_a_whole_correlation() {
        // A `dropped` marker changes the DIAGNOSIS, not the verdict: the writer
        // owning up to the loss does not put the events back. The certificate
        // says both — excluded, and excluded for a loss the producer admits.
        let chunk = format!(
            "{}\n{}\n{}\n",
            ingress("router-h-1", 10, "c-1"),
            correlated("router-h-1", 12, "c-1", 2),
            dropped("router-h-1", 11, 11),
        )
        .into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);

        assert_eq!(cert.correlations_admitted, 0);
        let excluded = exclusion(&cert, "c-1");
        assert!(
            excluded.detail.contains("the producer admits this loss"),
            "{}",
            excluded.detail
        );
    }

    #[test]
    fn the_correlation_check_is_not_a_recording_check() {
        // No marker of any kind, no seal, nothing that says the recorder has
        // stopped — and the tape's one finished correlation is still admitted.
        // Absence of an audit trail is not evidence about any request.
        let chunk = format!("{}\n", ingress("router-h-1", 0, "c-1")).into_bytes();
        let collated = collate(&[chunk]);
        let cert = certify(collated.per_correlation, collated.markers);
        assert_eq!(cert.markers_seen, 0);
        assert_eq!(cert.correlations_admitted, 1);
        assert!(cert.correlations_excluded.is_empty());
    }

    #[test]
    fn an_unbalanced_certificate_says_so() {
        // The balance has to be able to fail, or it is decoration.
        let cert = DeliveryCertificate {
            correlations_checked: 53,
            correlations_admitted: 24,
            ..Default::default()
        };
        assert!(!cert.balances());
        assert!(cert.describe().contains("UNACCOUNTED: 29"));
    }

    /// A graph node with the id fields a renumbering must move, in the
    /// producer's envelope shape.
    fn graph_envelope_with(rid: &str, gseq: u64, node_id: u64, extra: &str) -> String {
        format!(
            r#"{{"schema_version":1,"artifact_type":"deja_graph_node","instance_id":"router-h-1","recording_run_id":"{rid}","capture":{{"mode":"session","session_id":"{rid}"}},"node":{{"recording_run_id":"{rid}","global_sequence":{gseq},"node_id":{node_id}{extra},"span_name":"payments_create"}}}}"#
        )
    }

    fn line_of(collated: &Collated, run: &str, kind: &str, index: usize) -> serde_json::Value {
        let raw = &collated
            .events
            .iter()
            .filter(|(r, k, _, _)| r.as_deref() == Some(run) && *k == kind)
            .nth(index)
            .expect("record present")
            .3;
        serde_json::from_str(raw).expect("record is json")
    }

    /// Two recorder processes both count events and graph nodes from zero. On
    /// one tape their numbers collide, and everything downstream that keys a
    /// recorded event by its bare sequence answers with the wrong process's
    /// event. Placing the second stream after the first keeps every id unique
    /// and every reference (event -> node, node -> parent) pointing where it did.
    /// A stream split across members, with ANOTHER stream's member between its
    /// two halves, cannot be placed without overlapping — and must say so.
    ///
    /// The offsets are high-water marks taken per MEMBER, so a stream's range
    /// is reserved from the first member that carries it. Its continuation
    /// resumes the producer's counter exactly where it stopped, which is
    /// precisely the range already handed to whatever was placed next. Before
    /// the reservation check this wrote a tape where two streams shared
    /// sequences 2 and 3 — the collision the renumbering exists to remove,
    /// reintroduced by the renumbering itself, with nothing said anywhere.
    ///
    /// Unreachable as the deployment stands: `recording_run_id` falls back to
    /// `run-{boot_ns}` per process and `DEJA_RUN_ID` is set only for the replay
    /// runner, so one process is one session is one member. It is asserted
    /// rather than deleted because `apply` deliberately supports a resumed
    /// stream, and support that silently corrupts is worse than none.
    #[test]
    fn a_stream_resumed_after_another_was_placed_is_refused_not_overlapped() {
        let member = |rid: &str, lo: u64, hi: u64| {
            a_member(&[
                envelope(rid, lo, r#","graph_node_id":3"#),
                envelope(rid, hi, r#","graph_node_id":7"#),
                graph_envelope_with(rid, lo, 3, r#","parent_id":null,"causal_parent_ids":[]"#),
                graph_envelope_with(rid, hi, 7, r#","parent_id":3,"causal_parent_ids":[3]"#),
            ])
        };
        let mut first = member("rA", 0, 1);
        let mut other = member("rB", 0, 1);
        // rA's producer counter CONTINUES from 1 — which is the range rB now
        // holds. This is the ordinary shape of a continuation, not a contrived
        // one: a counter that resumed anywhere else would have skipped.
        let mut resumed = member("rA", 2, 3);

        let mut renumbering = Renumbering::default();
        renumbering
            .apply("member-1", &mut first)
            .expect("first placement");
        renumbering
            .apply("member-2", &mut other)
            .expect("second stream");
        let refused = renumbering
            .apply("member-3", &mut resumed)
            .expect_err("a resumed stream that would overlap must be refused");
        assert!(
            refused.contains("rA") && refused.contains("overlap") && refused.contains("member-3"),
            "the refusal must name the stream, the MEMBER to exclude, and what it \
             would otherwise do: {refused}"
        );
    }

    /// The legitimate resume — same stream, consecutive members, nothing placed
    /// in between — still works. Without this the check above is satisfied by a
    /// guard that simply refuses every resumed stream.
    #[test]
    fn a_stream_resumed_with_nothing_placed_above_it_just_extends() {
        let member = |rid: &str, lo: u64, hi: u64| {
            a_member(&[
                envelope(rid, lo, r#","graph_node_id":3"#),
                envelope(rid, hi, r#","graph_node_id":7"#),
            ])
        };
        let mut first = member("rA", 0, 1);
        let mut resumed = member("rA", 2, 3);
        let mut after = member("rB", 0, 1);

        let mut renumbering = Renumbering::default();
        renumbering
            .apply("member-1", &mut first)
            .expect("first placement");
        renumbering
            .apply("member-3", &mut resumed)
            .expect("a stream may grow while it is the highest one placed");
        renumbering
            .apply("member-3", &mut after)
            .expect("the next stream starts above the grown range");

        let report = renumbering.into_report();
        let b = report
            .iter()
            .find(|s| s.recording_run_id == "rB")
            .expect("rB is in the report");
        assert_eq!(
            b.event_offset, 4,
            "rB must start above rA's GROWN extent (0..=3), not its first reservation"
        );
    }

    /// The refusal must cover the NODE dimension, not only event sequences.
    ///
    /// A resumed member can sit entirely inside its event reservation while its
    /// graph node ids run past the node reservation — node ids are allocated on
    /// span close and events on boundary entry, so the two extents grow at
    /// different rates and either can be the one that overflows. The guard
    /// checks events FIRST and returns early, so a check covering only that
    /// dimension still passes the interleaved test above while writing
    /// colliding node ids — which `node_offset` shifts into `node_id`,
    /// `parent_id`, `causal_parent_ids` and every event's `graph_node_id`.
    #[test]
    fn a_resume_that_overflows_only_its_node_reservation_is_refused_too() {
        let member = |rid: &str, lo: u64, hi: u64, n_lo: u64, n_hi: u64| {
            a_member(&[
                envelope(rid, lo, &format!(r#","graph_node_id":{n_lo}"#)),
                envelope(rid, hi, &format!(r#","graph_node_id":{n_hi}"#)),
                graph_envelope_with(rid, lo, n_lo, r#","parent_id":null,"causal_parent_ids":[]"#),
                graph_envelope_with(
                    rid,
                    hi,
                    n_hi,
                    &format!(r#","parent_id":{n_lo},"causal_parent_ids":[{n_lo}]"#),
                ),
            ])
        };
        let mut first = member("rA", 0, 1, 3, 7);
        let mut other = member("rB", 0, 1, 3, 7);
        // rA resumes INSIDE its event reservation — sequences 0..=1 is all it
        // reserved and all this member uses — but its graph counter ran on.
        let mut resumed = member("rA", 0, 1, 20, 21);

        let mut renumbering = Renumbering::default();
        renumbering
            .apply("member-1", &mut first)
            .expect("first placement");
        renumbering
            .apply("member-2", &mut other)
            .expect("second stream");
        let refused = renumbering
            .apply("member-3", &mut resumed)
            .expect_err("a resume overflowing only its NODE reservation must be refused");
        assert!(
            refused.contains("rA") && refused.contains("node id"),
            "the refusal must name the stream and the node dimension: {refused}"
        );
    }

    #[test]
    fn two_streams_that_both_count_from_zero_are_placed_end_to_end() {
        let stream = |rid: &str| {
            a_member(&[
                envelope(rid, 0, r#","graph_node_id":3"#),
                envelope(rid, 1, r#","graph_node_id":7"#),
                graph_envelope_with(rid, 0, 3, r#","parent_id":null,"causal_parent_ids":[]"#),
                graph_envelope_with(rid, 1, 7, r#","parent_id":3,"causal_parent_ids":[3]"#),
            ])
        };
        let mut first = stream("r1");
        let mut second = stream("r2");
        let first_bytes: Vec<String> = first.events.iter().map(|e| e.3.clone()).collect();

        let mut renumbering = Renumbering::default();
        renumbering
            .apply("member-1", &mut first)
            .expect("first member places cleanly");
        renumbering
            .apply("member-2", &mut second)
            .expect("second stream places above the first");

        let untouched: Vec<String> = first.events.iter().map(|e| e.3.clone()).collect();
        assert_eq!(
            untouched, first_bytes,
            "the first stream keeps the producer's bytes"
        );

        // r1's events end at 1 and its nodes at 7, so r2 starts at 2 and 8.
        let event = line_of(&second, "r2", "boundary_event", 1);
        assert_eq!(event["global_sequence"], 3, "1 + 2");
        assert_eq!(event["graph_node_id"], 15, "7 + 8");
        let node = line_of(&second, "r2", "graph_node", 1);
        assert_eq!(node["node_id"], 15);
        assert_eq!(node["parent_id"], 11, "the parent moved with its child");
        assert_eq!(node["causal_parent_ids"], serde_json::json!([11]));
        assert_eq!(
            node["global_sequence"], 9,
            "the node stream shares the node offset"
        );
        let root = line_of(&second, "r2", "graph_node", 0);
        assert!(root["parent_id"].is_null(), "an absent parent stays absent");
        assert_eq!(
            second
                .events
                .iter()
                .filter(|(_, k, _, _)| *k == "boundary_event")
                .map(|e| e.2)
                .collect::<Vec<_>>(),
            vec![2, 3],
            "the collated key follows the rewritten record"
        );

        let report = renumbering.into_report();
        assert_eq!(report.len(), 2);
        assert_eq!(
            (
                report[1].recording_run_id.as_str(),
                report[1].event_offset,
                report[1].node_offset
            ),
            ("r2", 2, 8)
        );
        assert_eq!((report[1].events, report[1].graph_nodes), (2, 2));
    }

    /// One process, one stream: nothing to place, nothing rewritten, and the
    /// report does not mention it — a single-process tape is what it always was.
    #[test]
    fn a_single_stream_tape_is_written_byte_for_byte() {
        let mut member = a_member(&[
            envelope("r1", 4, r#","graph_node_id":"9225624661302181899""#),
            graph_envelope("r1", 2),
        ]);
        let before: Vec<String> = member.events.iter().map(|e| e.3.clone()).collect();
        let mut renumbering = Renumbering::default();
        renumbering
            .apply("member-1", &mut member)
            .expect("a single member places cleanly");
        let after: Vec<String> = member.events.iter().map(|e| e.3.clone()).collect();
        assert_eq!(after, before);
        assert!(renumbering.into_report().is_empty());
    }

    /// The pipeline stringifies large u64s; a stringified anchor is still an
    /// anchor and moves with its node.
    #[test]
    fn a_stringified_anchor_is_shifted_like_a_number() {
        let mut first = a_member(&[envelope("r1", 0, ""), graph_envelope("r1", 4)]);
        let mut second = a_member(&[
            envelope("r2", 0, r#","graph_node_id":"4""#),
            graph_envelope("r2", 4),
        ]);
        let mut renumbering = Renumbering::default();
        renumbering
            .apply("member-1", &mut first)
            .expect("first member places cleanly");
        renumbering
            .apply("member-2", &mut second)
            .expect("second stream places above the first");
        let event = line_of(&second, "r2", "boundary_event", 0);
        assert_eq!(event["graph_node_id"], 9, "4 + (4 + 1)");
        assert_eq!(line_of(&second, "r2", "graph_node", 0)["node_id"], 9);
    }

    #[test]
    fn collate_keeps_distinct_runs_apart() {
        let chunks =
            vec![format!("{}\n{}\n", envelope("r2", 1, ""), envelope("r1", 1, "")).into_bytes()];
        let Collated { events, drops, .. } = collate(&chunks);
        assert_eq!(drops.duplicates, 0);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0.as_deref(), Some("r1")); // sorted by (rid, gseq, kind)
    }

    // -- scoped pull ------------------------------------------------------------

    fn ev(
        member: &str,
        gseq: u64,
        case: Option<&str>,
        rseq: u64,
        boundary: &str,
        node: u64,
    ) -> String {
        let case = case.map_or("null".to_owned(), |c| format!("\"{c}\""));
        format!(
            r#"{{"schema_version":2,"artifact_type":"deja_artifact_record","instance_id":"i","event":{{"recording_run_id":"{member}","global_sequence":{gseq},"correlation_id":{case},"request_sequence":{rseq},"boundary":"{boundary}","graph_node_id":{node}}}}}"#
        )
    }

    fn node(member: &str, id: u64, parent: Option<u64>, case: &str) -> String {
        let parent = parent.map_or("null".to_owned(), |p| p.to_string());
        format!(
            r#"{{"schema_version":2,"artifact_type":"deja_graph_node","instance_id":"i","node":{{"recording_run_id":"{member}","node_id":{id},"global_sequence":{id},"parent_id":{parent},"causal_parent_ids":[],"correlation_id":"{case}","sequence":{id},"span_name":"s","target":"t","level":"INFO","started_ns":1}}}}"#
        )
    }

    fn row(case: Option<&str>, boundaries: &[&str]) -> CorrelationSummary {
        CorrelationSummary {
            correlation_id: case.map(str::to_owned),
            events: 1,
            gseq_min: 0,
            gseq_max: 0,
            boundaries: boundaries.iter().map(|b| (*b).to_owned()).collect(),
            roles: Vec::new(),
            boundaries_truncated: false,
        }
    }

    /// A sealed member with one instance whose sequences end at `gseq_max`.
    fn member_sealed(
        id: &str,
        gseq_max: u64,
        correlations: usize,
    ) -> deja_compactor::SessionManifest {
        serde_json::from_value(serde_json::json!({
            "manifest_version": 1, "session_id": id, "status": "sealed", "seal_id": id,
            "capture_mode": "session", "envelope_schema_versions": [2],
            "event_schema_versions": [10], "code": [],
            "instances": [{"instance_id": "i", "gseq_min": 0, "gseq_max": gseq_max,
                           "events": 1, "gaps": [], "duplicates_dropped": 0}],
            "counts": {"landing_objects": 1, "lines_in": 1, "events": 1,
                       "duplicates_dropped": 0, "correlations": correlations, "graph_nodes": 1},
            "data_parts": [], "created_unix_ms": 1
        }))
        .expect("a well-formed manifest")
    }

    struct Scoped {
        report: Option<IngestReport>,
        lines: Vec<serde_json::Value>,
        fetched: Vec<String>,
    }

    fn scope_day(
        members: &[(
            deja_compactor::SessionManifest,
            Vec<CorrelationSummary>,
            Vec<String>,
        )],
        choice: &CaseChoice,
    ) -> Result<Scoped, String> {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("events.jsonl");
        let fetched = std::cell::RefCell::new(Vec::new());
        let manifests: Vec<_> = members.iter().map(|(m, _, _)| m.clone()).collect();
        let indexes: Vec<_> = members.iter().map(|(_, r, _)| r.clone()).collect();
        let report = write_scoped(&manifests, &indexes, &path, choice, |m| {
            fetched.borrow_mut().push(m.session_id.clone());
            let (_, _, lines) = members
                .iter()
                .find(|(x, _, _)| x.session_id == m.session_id)
                .expect("a member of the day");
            Ok(deja_compactor::FetchedParts::from_parts(vec![(
                "part-00000.ndjsonl".to_owned(),
                lines.join("\n").into_bytes(),
            )]))
        })?;
        let lines = std::fs::read_to_string(&path)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).expect("a tape line"))
            .collect();
        Ok(Scoped {
            report,
            lines,
            fetched: fetched.into_inner(),
        })
    }

    fn cases_on(lines: &[serde_json::Value]) -> Vec<(Option<&str>, u64)> {
        lines
            .iter()
            .filter(|l| l["record_kind"] == "boundary_event")
            .map(|l| {
                (
                    l["correlation_id"].as_str(),
                    l["global_sequence"].as_u64().unwrap_or(u64::MAX),
                )
            })
            .collect()
    }

    /// The first admissible cases from the members holding them, placed at the day's own sequences.
    #[test]
    fn a_scoped_pull_writes_the_first_admissible_cases_at_whole_day_sequences() {
        let m0 = (
            member_sealed("m0", 5, 3),
            vec![
                row(Some("a"), &["db", "http_incoming"]),
                row(Some("b"), &["db"]),
                row(Some("c"), &["db", "http_incoming"]),
            ],
            vec![
                node("m0", 0, None, "a"),
                ev("m0", 0, Some("a"), 0, "http_incoming", 0),
                node("m0", 1, Some(0), "a"),
                ev("m0", 1, Some("a"), 1, "db", 1),
                node("m0", 2, None, "b"),
                ev("m0", 2, Some("b"), 1, "db", 2),
                ev("m0", 3, Some("c"), 0, "http_incoming", 2),
                // c's request_sequence 1 (gseq 4) never arrived.
                ev("m0", 5, Some("c"), 2, "db", 2),
            ],
        );
        let m1 = (
            member_sealed("m1", 1, 1),
            vec![row(Some("d"), &["db", "http_incoming"])],
            vec![
                node("m1", 0, None, "d"),
                ev("m1", 0, Some("d"), 0, "http_incoming", 0),
                ev("m1", 1, Some("d"), 1, "db", 0),
            ],
        );
        let m2 = (
            member_sealed("m2", 0, 1),
            vec![row(Some("e"), &["http_incoming"])],
            vec![],
        );
        let out = scope_day(&[m0, m1, m2], &CaseChoice::FirstAdmissible(2)).expect("scoped");
        let report = out.report.expect("the day can be scoped");

        assert_eq!(out.fetched, ["m0", "m1"], "m2 holds nothing the run needs");
        assert_eq!(
            cases_on(&out.lines),
            [
                (Some("a"), 0),
                (Some("a"), 1),
                (Some("d"), 6),
                (Some("d"), 7)
            ],
            "m1 starts at m0's extent, 6, not its event count"
        );
        let nodes: Vec<u64> = out
            .lines
            .iter()
            .filter(|l| l["record_kind"] == "graph_node")
            .map(|l| l["node_id"].as_u64().unwrap_or(u64::MAX))
            .collect();
        assert_eq!(
            nodes,
            [0, 1, 3],
            "a's tree, then d's root shifted past m0's 3 node ids"
        );
        assert_eq!(
            out.lines[4]["graph_node_id"], 3,
            "d's events follow their node"
        );

        assert_eq!(report.delivery.correlations_checked, 4, "a, b, c, d");
        assert_eq!(report.delivery.correlations_admitted, 2);
        assert!(!report.delivery.admits("b"), "no ingress");
        assert!(!report.delivery.admits("c"), "a hole");
        let scope = report.scope.as_ref().expect("a scope block");
        assert_eq!(
            (
                scope.members_in_day,
                scope.members_read,
                scope.cases_written
            ),
            (3, 2, 2)
        );
        assert_eq!(scope.correlations_in_day, 5);
        assert_eq!(
            report.correlations, 5,
            "the day's count, from its manifests"
        );
        assert_eq!(
            (scope.events_out_of_scope, scope.graph_nodes_out_of_scope),
            (3, 1)
        );
        assert!(report.balances(), "{}", report.accounting());
    }

    /// A named case is written even if not whole; ambient traffic and whole node trees ride along.
    #[test]
    fn a_named_scope_keeps_ambient_traffic_and_whole_trees() {
        let m0 = (
            member_sealed("m0", 1, 0),
            vec![row(None, &["redis"])],
            vec![
                node("m0", 7, None, "bg"),
                node("m0", 8, Some(7), "bg"),
                ev("m0", 0, None, 0, "redis", 8),
                ev("m0", 1, None, 1, "redis", 8),
            ],
        );
        let m1 = (
            member_sealed("m1", 2, 2),
            vec![row(Some("x"), &["db"]), row(Some("y"), &["http_incoming"])],
            vec![
                node("m1", 0, None, "y"),
                node("m1", 1, Some(0), "x"),
                node("m1", 2, Some(0), "y"),
                node("m1", 3, None, "y"),
                ev("m1", 0, Some("y"), 0, "http_incoming", 0),
                ev("m1", 1, Some("x"), 1, "db", 1),
                ev("m1", 2, Some("y"), 1, "db", 3),
            ],
        );
        let named = CaseChoice::Named(["x".to_owned()].into_iter().collect());
        let out = scope_day(&[m0, m1], &named).expect("scoped");
        let report = out.report.expect("the day can be scoped");

        assert_eq!(
            out.fetched,
            ["m0", "m1"],
            "m0 is read for its ambient traffic alone"
        );
        assert_eq!(
            cases_on(&out.lines),
            [(None, 0), (None, 1), (Some("x"), 3)],
            "x is written although it has no ingress"
        );
        assert!(!report.delivery.admits("x"));
        let nodes: Vec<u64> = out
            .lines
            .iter()
            .filter(|l| l["record_kind"] == "graph_node")
            .map(|l| l["node_id"].as_u64().unwrap_or(u64::MAX))
            .collect();
        assert_eq!(
            nodes,
            [7, 8, 9, 10, 11],
            "ambient 7-8; x's root 0 and all under it, shifted by 9"
        );
        assert!(report.balances(), "{}", report.accounting());
    }

    /// A member that is not one stream named for it falls back to a whole pull.
    #[test]
    fn a_member_that_is_not_its_own_stream_is_not_scoped() {
        let m0 = (
            member_sealed("m0", 0, 1),
            vec![row(Some("a"), &["http_incoming"])],
            vec![ev("other", 0, Some("a"), 0, "http_incoming", 0)],
        );
        let out = scope_day(&[m0], &CaseChoice::FirstAdmissible(1)).expect("no error");
        assert!(out.report.is_none());
    }

    /// A sequence past the manifest's extent would collide with the next member's.
    #[test]
    fn a_member_whose_events_outrun_its_manifest_is_refused() {
        let m0 = (
            member_sealed("m0", 0, 1),
            vec![row(Some("a"), &["http_incoming"])],
            vec![ev("m0", 4, Some("a"), 0, "http_incoming", 0)],
        );
        let err = scope_day(&[m0], &CaseChoice::FirstAdmissible(1))
            .err()
            .expect("refused");
        assert!(err.contains("manifest ends at 1"), "{err}");
    }

    /// The scoped tape equals the whole-day tape filtered by the scorer's own reader.
    #[test]
    fn a_scoped_tape_is_the_whole_day_tape_filtered_to_its_cases() {
        let members = [
            (
                member_sealed("m0", 5, 3),
                vec![
                    row(Some("a"), &["db", "http_incoming"]),
                    row(Some("b"), &["db"]),
                    row(Some("c"), &["db", "http_incoming"]),
                ],
                vec![
                    node("m0", 0, None, "a"),
                    node("m0", 1, Some(0), "a"),
                    node("m0", 2, None, "b"),
                    ev("m0", 0, Some("a"), 0, "http_incoming", 0),
                    ev("m0", 1, Some("a"), 1, "db", 1),
                    ev("m0", 2, Some("b"), 1, "db", 2),
                    ev("m0", 3, Some("c"), 0, "http_incoming", 2),
                    ev("m0", 5, Some("c"), 2, "db", 2),
                ],
            ),
            (
                member_sealed("m1", 2, 1),
                vec![
                    row(Some("d"), &["db", "http_incoming"]),
                    row(None, &["redis"]),
                ],
                vec![
                    node("m1", 0, None, "z"),
                    node("m1", 1, Some(0), "d"),
                    node("m1", 2, None, "bg"),
                    node("m1", 3, Some(2), "bg"),
                    node("m1", 4, None, "z"),
                    ev("m1", 0, Some("d"), 0, "http_incoming", 1),
                    ev("m1", 1, None, 0, "redis", 3),
                    ev("m1", 2, Some("d"), 1, "db", 1),
                ],
            ),
            (
                member_sealed("m2", 0, 1),
                vec![row(Some("f"), &["http_incoming"])],
                vec![
                    node("m2", 0, None, "f"),
                    ev("m2", 0, Some("f"), 0, "http_incoming", 0),
                ],
            ),
        ];
        let scoped = scope_day(&members, &CaseChoice::FirstAdmissible(2)).expect("scoped");
        assert_eq!(scoped.fetched, ["m0", "m1"]);

        let whole = whole_day(&members);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = crate::HarnessRoot::new(dir.path()).expect("root");
        let path = crate::scope::TapeSlot::for_write(&root, "day");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, &whole).expect("write");

        let cases = ["a".to_owned(), "d".to_owned()];
        let scope = crate::scope::RunScope::from_filter(Some(&cases));
        let recording =
            crate::scope::ScopedRecording::open(&root, "day", scope.clone()).expect("open");
        let keep: std::collections::HashSet<u64> = recording
            .graph_nodes()
            .expect("the cases reach their roots")
            .iter()
            .map(|n| n.node_id)
            .collect();
        let expected: Vec<serde_json::Value> = whole
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).expect("a tape line"))
            .filter(|v| match v["record_kind"].as_str() {
                Some("boundary_event") => scope.contains(v["correlation_id"].as_str()),
                _ => v["node_id"].as_u64().is_some_and(|n| keep.contains(&n)),
            })
            .collect();
        assert_eq!(scoped.lines, expected);
    }

    /// The whole day, written as `pull_recordings` writes it.
    fn whole_day(
        members: &[(
            deja_compactor::SessionManifest,
            Vec<CorrelationSummary>,
            Vec<String>,
        )],
    ) -> String {
        let mut renumbering = Renumbering::default();
        let mut whole = String::new();
        for (manifest, _, lines) in members {
            let mut collated = collate(&[lines.join("\n").into_bytes()]);
            renumbering
                .apply(&manifest.session_id, &mut collated)
                .expect("placed");
            for (_, _, _, line) in &collated.events {
                whole.push_str(line);
                whole.push('\n');
            }
        }
        whole
    }

    /// A skipped member between two read ones still moves the later one by its manifest's extent.
    #[test]
    fn a_skipped_member_between_read_ones_keeps_the_later_sequences() {
        let members = [
            (
                member_sealed("m0", 1, 1),
                vec![row(Some("a"), &["db", "http_incoming"])],
                vec![
                    node("m0", 0, None, "a"),
                    ev("m0", 0, Some("a"), 0, "http_incoming", 0),
                    ev("m0", 1, Some("a"), 1, "db", 0),
                ],
            ),
            (
                member_sealed("m1", 3, 1),
                vec![row(Some("b"), &["db", "http_incoming"])],
                vec![
                    node("m1", 0, None, "b"),
                    ev("m1", 0, Some("b"), 0, "http_incoming", 0),
                    ev("m1", 1, Some("b"), 1, "db", 0),
                    // Sequence 2 never arrived, so m1 spans 4 sequences with 3 events.
                    ev("m1", 3, Some("b"), 3, "db", 0),
                ],
            ),
            (
                member_sealed("m2", 1, 1),
                vec![row(Some("c"), &["db", "http_incoming"])],
                vec![
                    node("m2", 0, None, "c"),
                    ev("m2", 0, Some("c"), 0, "http_incoming", 0),
                    ev("m2", 1, Some("c"), 1, "db", 0),
                ],
            ),
        ];
        let named = CaseChoice::Named(["a".to_owned(), "c".to_owned()].into_iter().collect());
        let scoped = scope_day(&members, &named).expect("scoped");
        assert_eq!(scoped.fetched, ["m0", "m2"], "m1 holds neither case");

        // Node ids are placed over the members read, so events are compared without them.
        let events = |lines: Vec<serde_json::Value>| -> Vec<serde_json::Value> {
            lines
                .into_iter()
                .filter(|v| v["record_kind"] == "boundary_event")
                .map(|mut v| {
                    v.as_object_mut().map(|o| o.remove("graph_node_id"));
                    v
                })
                .collect()
        };
        let expected: Vec<serde_json::Value> = whole_day(&members)
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).expect("a tape line"))
            .filter(|v| matches!(v["correlation_id"].as_str(), Some("a" | "c")))
            .collect();
        assert_eq!(events(scoped.lines.clone()), events(expected));
        assert_eq!(
            cases_on(&scoped.lines)[2],
            (Some("c"), 6),
            "2 from m0, 4 from m1"
        );
    }
}
