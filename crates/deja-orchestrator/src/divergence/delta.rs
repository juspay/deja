//! The delta between two runs of one tape, three-way against the tape.
//!
//! Every address has up to three values: A, whether the tape holds it; M, what
//! the first run produced; Y, what the second run produced. That is the shape
//! of a three-way merge, and the buckets fall out the way git's do:
//!
//! | A vs M | M vs Y | A vs Y | bucket                       |
//! |--------|--------|--------|------------------------------|
//! | same   | same   | same   | clean                        |
//! | differ | same   | differ | inherited: main already moved it, Y carries it |
//! | same   | differ | differ | introduced: only Y moved it  |
//! | differ | differ | same   | resolved: Y restored the tape |
//! | differ | differ | differ | changed: both moved it, differently — flagged |
//!
//! plus the novel and omission variants for addresses only one side has.
//! `changed` is the conflict case of a merge: it is reported apart from both
//! inherited and introduced, never folded into either.
//!
//! The comparison is over the correlations BOTH runs drove. A run that stopped
//! early has no rows for the requests it never reached; those addresses are
//! reported as uncovered, never scored as if the run had reproduced them.
//!
//! The delta verdict counts only what Y introduced or changed, on blocking
//! addresses. The tape-relative verdict is untouched and shown beside it.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};

use super::acknowledgement::{Effective, RowAcknowledgement};
use super::behaviour_tree::{Address, BehaviourTree, HttpComparisonMode, Lane, Value};
use super::ComparisonSubject;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Bucket {
    Clean,
    Inherited,
    Introduced,
    Resolved,
    Changed,
    InheritedNovel,
    IntroducedNovel,
    ResolvedNovel,
    InheritedOmission,
    IntroducedOmission,
    ResolvedOmission,
}

impl Bucket {
    /// Whether this bucket charges Y.
    pub fn charges_y(self) -> bool {
        matches!(
            self,
            Bucket::Introduced
                | Bucket::Changed
                | Bucket::IntroducedNovel
                | Bucket::IntroducedOmission
        )
    }
    pub fn family(self) -> &'static str {
        match self {
            Bucket::Clean => "clean",
            Bucket::Inherited | Bucket::InheritedNovel | Bucket::InheritedOmission => "inherited",
            Bucket::Introduced | Bucket::IntroducedNovel | Bucket::IntroducedOmission => {
                "introduced"
            }
            Bucket::Resolved | Bucket::ResolvedNovel | Bucket::ResolvedOmission => "resolved",
            Bucket::Changed => "changed",
        }
    }
}

/// One side's value at an address, as the delta reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    /// The run reproduced the tape.
    Tape,
    /// The run never reached the address (or the tape does not hold it).
    Absent,
    /// The run produced this instead.
    Hash(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    pub address: Address,
    pub bucket: Bucket,
    pub m: Side,
    pub y: Side,
    pub blocking: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<Lane>,
    /// Set by the acknowledgement overlay on a charged row; never cached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acknowledgement: Option<RowAcknowledgement>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LaneSummary {
    pub lane: Lane,
    pub requests: usize,
    /// Bucket family → addresses.
    pub buckets: BTreeMap<String, usize>,
    /// Bucket family → requests with at least one address in it. A request
    /// with five differing response fields is one request here and five
    /// addresses above; the report counts in requests, as the tape verdict
    /// does, and shows the addresses beneath.
    #[serde(default)]
    pub requests_by_family: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaVerdict {
    /// True when Y introduced or changed nothing on a blocking address.
    pub pass: bool,
    /// Addresses, by family. Blocking only for the two that charge Y.
    pub introduced: usize,
    pub changed: usize,
    pub inherited: usize,
    pub resolved: usize,
    /// Requests with at least one BLOCKING address in the family: the ones
    /// that decide `pass`, in the unit the tape verdict counts in.
    #[serde(default)]
    pub introduced_requests: usize,
    /// Requests with at least one BLOCKING address in the family.
    #[serde(default)]
    pub changed_requests: usize,
    /// Requests with ANY address in the family, blocking or not.
    #[serde(default)]
    pub inherited_requests: usize,
    /// Requests with ANY address in the family, blocking or not.
    #[serde(default)]
    pub resolved_requests: usize,
    pub reason: String,
    /// Blocking charged rows covered by a confirmed acknowledgement; set by
    /// the overlay, never cached.
    #[serde(default)]
    pub acknowledged: usize,
    /// Blocking charged rows covered only by a proposal, not yet confirmed.
    #[serde(default)]
    pub proposed: usize,
    /// Blocking charged rows whose acknowledgement was given on an earlier
    /// version of the change.
    #[serde(default)]
    pub stale: usize,
    /// The verdict once acknowledgements are counted: what consumers gate on.
    /// `None` on a delta the overlay has not seen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective: Option<Effective>,
    /// Why the acknowledgements could not be laid over this delta, when they
    /// could not: the store was away, its rows would not read, or the delta
    /// itself would not decode. `effective` is `None` then and the verdict is
    /// the pure three-way, which a consumer must not mistake for a decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay_failure: Option<String>,
    /// Acknowledgements of this pull request the overlay could not decode and
    /// so did not apply. Non-zero means a row may show as acknowledged in the
    /// history and as uncovered here.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unread_acknowledgements: usize,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// What the comparison could not cover: requests only one run drove. Their
/// addresses are outside every bucket.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Uncovered {
    /// Correlations M drove that Y never reached.
    pub m_only: Vec<String>,
    /// Correlations Y drove that M never reached.
    pub y_only: Vec<String>,
    /// Addresses under those correlations, left out of the buckets.
    pub addresses: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Delta {
    pub m_run: String,
    pub y_run: String,
    pub canon_version: u32,
    #[serde(default)]
    pub http_comparison_mode: HttpComparisonMode,
    pub verdict: DeltaVerdict,
    pub buckets: BTreeMap<Bucket, usize>,
    pub lanes: Vec<LaneSummary>,
    /// Every non-clean address, flagged ones first.
    pub rows: Vec<Row>,
    pub clean: usize,
    /// Correlations both runs drove: the comparison's domain.
    pub covered_correlations: usize,
    pub uncovered: Uncovered,
    /// Bucket family → requests with ANY address in it, blocking or not, over
    /// the covered requests; so `requests["introduced"]` can exceed
    /// `verdict.introduced_requests`, which counts blocking addresses only.
    /// `clean` counts requests with no other family.
    #[serde(default)]
    pub requests: BTreeMap<String, usize>,
    /// The lane of every covered request, clean ones included, so a reader
    /// can place a request that has no row.
    #[serde(default)]
    pub request_lanes: BTreeMap<String, Lane>,
}

fn side_of(v: Option<&Value>, tape_has: bool) -> Side {
    match v {
        Some(Value::Reproduced) => Side::Tape,
        Some(Value::Absent) => Side::Absent,
        Some(Value::Diverged { hash }) | Some(Value::Novel { hash }) => Side::Hash(hash.clone()),
        // not in this run's tree, for a request the run DID drive: the scorer
        // lists every recorded call it classified, so an address it left out
        // is one the run reproduced. If the tape has no such address, the run
        // never had it.
        None if tape_has => Side::Tape,
        None => Side::Absent,
    }
}

fn classify(tape_has: bool, m: &Side, y: &Side) -> Bucket {
    use Side::*;
    if !tape_has {
        return match (m, y) {
            (Absent, Absent) | (Tape, Tape) => Bucket::Clean,
            (Hash(a), Hash(b)) if a == b => Bucket::InheritedNovel,
            (Hash(_), Hash(_)) => Bucket::Changed,
            (Hash(_), _) => Bucket::ResolvedNovel,
            (_, Hash(_)) => Bucket::IntroducedNovel,
            _ => Bucket::Clean,
        };
    }
    match (m, y) {
        (Tape, Tape) => Bucket::Clean,
        (Absent, Absent) => Bucket::InheritedOmission,
        (_, Absent) => Bucket::IntroducedOmission,
        (Absent, _) => Bucket::ResolvedOmission,
        (Hash(a), Hash(b)) if a == b => Bucket::Inherited,
        (Hash(_), Hash(_)) => Bucket::Changed,
        (Hash(_), Tape) => Bucket::Resolved,
        (Tape, Hash(_)) => Bucket::Introduced,
    }
}

/// Revision of the delta decision rules, independent of the tree encoding.
/// Rev 2 requires observed event schemas before producing a verdict.
pub const DELTA_SEMANTIC_REVISION: u64 = 2;

/// Whether a cached delta document is the one a request for `(y, m)` would
/// compute now: the same two runs, built under the current rules, having
/// passed the tape check. Both runs' trees are fixed once scored, so a
/// current document never goes stale on its own; only a rule change retires
/// it.
pub fn cached_is_current(doc: &serde_json::Value, y: &str, m: &str, canon_version: u32) -> bool {
    doc.get("y_run").and_then(|v| v.as_str()) == Some(y)
        && doc.get("m_run").and_then(|v| v.as_str()) == Some(m)
        && doc.get("canon_version").and_then(|v| v.as_u64()) == Some(u64::from(canon_version))
        && doc.get("semantic_revision").and_then(|v| v.as_u64()) == Some(DELTA_SEMANTIC_REVISION)
        && matches!(doc.get("http_comparison_mode").and_then(|v| v.as_str()), Some("legacy" | "classified"))
        && doc.get("verdict").is_some()
        // A delta cached before request counts existed lacks them; recompute it.
        && doc.get("requests").is_some()
        && super::tape::has_tape_check(doc, y, m)
}

/// Compare orchestrator runs only after both observed streams establish an
/// event schema. Ledger-only callers can still use the pure comparison below.
pub fn compare_observed_runs(m: &BehaviourTree, y: &BehaviourTree) -> Result<Delta, String> {
    let unknown_schema = match (
        m.event_schema_versions.is_empty(),
        y.event_schema_versions.is_empty(),
    ) {
        (true, true) => Some("M and Y"),
        (true, false) => Some("M"),
        (false, true) => Some("Y"),
        (false, false) => None,
    };
    if let Some(sides) = unknown_schema {
        return Err(format!(
            "the event schema is unknown for {sides}; read each run's tape verdict instead"
        ));
    }
    three_way(m, y)
}

/// Compare Y against M with the tape as ancestor.
pub fn three_way(m: &BehaviourTree, y: &BehaviourTree) -> Result<Delta, String> {
    if m.canon_version != y.canon_version {
        return Err(format!(
            "the two trees were built under different rules ({} and {}); rebuild one before comparing",
            m.canon_version, y.canon_version
        ));
    }
    if m.policy_digest != y.policy_digest {
        return Err(format!(
            "the candidates use different boundary policies ({:?} and {:?}); read each run's tape verdict instead",
            m.policy_digest, y.policy_digest
        ));
    }
    if m.http_comparison_mode != y.http_comparison_mode {
        return Err("the trees use different HTTP comparison projections; select their common projection before comparing".into());
    }
    // The trees hash what each candidate captured, in the encoding of the
    // deja it links. Across two encodings every affected address would read
    // as changed behaviour, so the tape verdict is the one to read there.
    if m.event_schema_versions != y.event_schema_versions {
        return Err(format!(
            "the candidates capture under different event schemas ({:?} and {:?}), so an encoding change would read as a behaviour change; read each run's tape verdict instead",
            m.event_schema_versions, y.event_schema_versions
        ));
    }
    // The domain: requests both runs drove. A tree that names no correlations
    // drove nothing, and there is nothing to compare it on.
    let covered: BTreeSet<&String> = m.correlations.intersection(&y.correlations).collect();
    if covered.is_empty() {
        return Err(format!(
            "the runs share no request: M drove {} and Y drove {}; a run that stopped before its first request has no behaviour to compare",
            m.correlations.len(),
            y.correlations.len()
        ));
    }
    let uncovered = Uncovered {
        m_only: m
            .correlations
            .difference(&y.correlations)
            .cloned()
            .collect(),
        y_only: y
            .correlations
            .difference(&m.correlations)
            .cloned()
            .collect(),
        addresses: 0,
    };
    let mut uncovered = uncovered;

    let m_by: BTreeMap<&Address, &super::behaviour_tree::Entry> =
        m.entries.iter().map(|e| (&e.address, e)).collect();
    let y_by: BTreeMap<&Address, &super::behaviour_tree::Entry> =
        y.entries.iter().map(|e| (&e.address, e)).collect();
    let addresses: HashSet<&Address> = m_by.keys().chain(y_by.keys()).copied().collect();
    let total = addresses.len();
    let mut rows = Vec::new();
    let mut buckets: BTreeMap<Bucket, usize> = BTreeMap::new();
    let mut clean = 0usize;
    let mut lanes: BTreeMap<Lane, (HashSet<String>, BTreeMap<String, usize>)> = BTreeMap::new();
    // requests per family, overall and per lane
    let mut requests_in: BTreeMap<String, HashSet<String>> = BTreeMap::new();
    let mut lane_requests_in: BTreeMap<(Lane, String), HashSet<String>> = BTreeMap::new();
    let mut requests_touched: HashSet<String> = HashSet::new();
    for address in addresses {
        if !covered.contains(&address.correlation().to_owned()) {
            uncovered.addresses += 1;
            continue;
        }
        let me = m_by.get(address).copied();
        let ye = y_by.get(address).copied();
        if let (Some(me), Some(ye)) = (me, ye) {
            let has_identity =
                |value: &Value| matches!(value, Value::Diverged { .. } | Value::Novel { .. });
            if has_identity(&me.value)
                && has_identity(&ye.value)
                && me.comparison_subject != ye.comparison_subject
                && [me.comparison_subject, ye.comparison_subject]
                    .contains(&Some(ComparisonSubject::Result))
            {
                return Err("a result comparison cannot be compared with a historical argument identity; use a baseline that publishes result identities".into());
            }
        }
        // the tape holds the address unless every side that has it calls it novel
        let tape_has = [me, ye]
            .iter()
            .flatten()
            .any(|e| !matches!(e.value, Value::Novel { .. }));
        let compatible_side = |entry: Option<&super::behaviour_tree::Entry>| {
            if m.argument_revision != y.argument_revision
                && entry
                    .is_none_or(|entry| entry.comparison_subject != Some(ComparisonSubject::Result))
            {
                if let Some(entry) = entry {
                    if let Value::Diverged { hash } | Value::Novel { hash } = &entry.value {
                        if let Some(legacy) = &entry.legacy_hash {
                            return Ok(Side::Hash(legacy.clone()));
                        }
                        if hash.starts_with("semantic:") {
                            return Err(
                                "the cached tree lacks legacy argument hashes; rebuild it from the call ledger"
                                    .to_owned(),
                            );
                        }
                    }
                }
            }
            Ok(side_of(entry.map(|entry| &entry.value), tape_has))
        };
        let m_side = compatible_side(me)?;
        let y_side = compatible_side(ye)?;
        let same_result = match (me, ye, &m_side, &y_side) {
            (Some(me), Some(ye), Side::Hash(_), Side::Hash(_))
                if me.comparison_subject == Some(ComparisonSubject::Result)
                    && ye.comparison_subject == Some(ComparisonSubject::Result) =>
            {
                me.comparison_alternatives
                    .iter()
                    .any(|identity| ye.comparison_alternatives.contains(identity))
            }
            _ => false,
        };
        let bucket = if same_result {
            classify(tape_has, &m_side, &m_side)
        } else {
            classify(tape_has, &m_side, &y_side)
        };
        let blocking =
            me.map(|e| e.blocking).unwrap_or(false) || ye.map(|e| e.blocking).unwrap_or(false);
        let lane = y
            .lanes
            .get(address.correlation())
            .or_else(|| m.lanes.get(address.correlation()))
            .cloned();
        let correlation = address.correlation().to_owned();
        if bucket != Bucket::Clean {
            requests_touched.insert(correlation.clone());
            requests_in
                .entry(bucket.family().to_owned())
                .or_default()
                .insert(correlation.clone());
        }
        if let Some(l) = &lane {
            let slot = lanes.entry(l.clone()).or_default();
            slot.0.insert(correlation.clone());
            *slot.1.entry(bucket.family().to_owned()).or_default() += 1;
            if bucket != Bucket::Clean {
                lane_requests_in
                    .entry((l.clone(), bucket.family().to_owned()))
                    .or_default()
                    .insert(correlation.clone());
            }
        }
        if bucket == Bucket::Clean {
            clean += 1;
            continue;
        }
        *buckets.entry(bucket).or_default() += 1;
        rows.push(Row {
            address: address.clone(),
            bucket,
            m: m_side,
            y: y_side,
            blocking,
            lane,
            acknowledgement: None,
        });
    }
    // every address lands in exactly one place: a bucket row, clean, or
    // uncovered — a new bucket must keep this true
    debug_assert_eq!(rows.len() + clean + uncovered.addresses, total);

    let order = |b: Bucket| match b.family() {
        "changed" => 0,
        "introduced" => 1,
        "resolved" => 2,
        _ => 3,
    };
    rows.sort_by(|a, b| {
        order(a.bucket)
            .cmp(&order(b.bucket))
            .then_with(|| a.address.cmp(&b.address))
    });
    let count = |f: &str| rows.iter().filter(|r| r.bucket.family() == f).count();
    let introduced = rows
        .iter()
        .filter(|r| r.blocking && r.bucket.charges_y() && r.bucket != Bucket::Changed)
        .count();
    let changed = rows
        .iter()
        .filter(|r| r.blocking && r.bucket == Bucket::Changed)
        .count();
    let inherited = count("inherited");
    let resolved = count("resolved");
    let pass = introduced == 0 && changed == 0;
    // requests per family; a request charged to Y is one with a BLOCKING
    // address in a charging family, matching the address counts above
    let requests_with = |pred: &dyn Fn(&Row) -> bool| -> usize {
        rows.iter()
            .filter(|r| pred(r))
            .map(|r| r.address.correlation())
            .collect::<HashSet<_>>()
            .len()
    };
    let introduced_requests =
        requests_with(&|r: &Row| r.blocking && r.bucket.charges_y() && r.bucket != Bucket::Changed);
    let changed_requests = requests_with(&|r: &Row| r.blocking && r.bucket == Bucket::Changed);
    let inherited_requests = requests_in.get("inherited").map_or(0, HashSet::len);
    let resolved_requests = requests_in.get("resolved").map_or(0, HashSet::len);
    let total_requests = covered.len();
    let mut reason = if pass {
        if inherited > 0 {
            format!(
                "This run introduced nothing beyond what the baseline already carries: {inherited_requests} of {total_requests} requests differ from the recording exactly as the baseline does ({inherited} fields and calls)"
            )
        } else {
            format!(
                "This run behaves as the baseline does on every one of {total_requests} requests"
            )
        }
    } else {
        let mut parts = Vec::new();
        if introduced > 0 {
            parts.push(format!(
                "{introduced_requests} of {total_requests} requests differ from the recording on this run but not on the baseline ({introduced} fields and calls)"
            ));
        }
        if changed > 0 {
            parts.push(format!(
                "{changed_requests} request(s) differ from both the recording and the baseline, flagged ({changed} fields and calls)"
            ));
        }
        parts.join("; ")
    };
    if !uncovered.m_only.is_empty() || !uncovered.y_only.is_empty() {
        reason.push_str(&format!(
            "; {} request(s) only one run drove are not compared",
            uncovered.m_only.len() + uncovered.y_only.len()
        ));
    }
    let mut lane_summaries: Vec<LaneSummary> = lanes
        .into_iter()
        .map(|(lane, (reqs, b))| {
            let mut requests_by_family: BTreeMap<String, usize> = b
                .keys()
                .filter(|f| f.as_str() != "clean")
                .map(|f| {
                    let n = lane_requests_in
                        .get(&(lane.clone(), f.clone()))
                        .map_or(0, HashSet::len);
                    (f.clone(), n)
                })
                .collect();
            // clean requests: those in the lane touched by no other family
            let touched_here = lane_requests_in
                .iter()
                .filter(|((l, _), _)| *l == lane)
                .flat_map(|(_, set)| set.iter())
                .collect::<HashSet<_>>()
                .len();
            requests_by_family.insert("clean".to_owned(), reqs.len() - touched_here);
            LaneSummary {
                lane,
                requests: reqs.len(),
                buckets: b,
                requests_by_family,
            }
        })
        .collect();
    let mut requests: BTreeMap<String, usize> = requests_in
        .iter()
        .map(|(f, set)| (f.clone(), set.len()))
        .collect();
    requests.insert("clean".to_owned(), total_requests - requests_touched.len());
    lane_summaries.sort_by_key(|l| {
        let hot: usize = l
            .buckets
            .iter()
            .filter(|(k, _)| k.as_str() != "clean")
            .map(|(_, n)| *n)
            .sum();
        (std::cmp::Reverse(hot), std::cmp::Reverse(l.requests))
    });
    Ok(Delta {
        m_run: m.run_id.clone(),
        y_run: y.run_id.clone(),
        canon_version: m.canon_version,
        http_comparison_mode: m.http_comparison_mode,
        verdict: DeltaVerdict {
            pass,
            introduced,
            changed,
            inherited,
            resolved,
            introduced_requests,
            changed_requests,
            inherited_requests,
            resolved_requests,
            reason,
            acknowledged: 0,
            proposed: 0,
            stale: 0,
            effective: None,
            overlay_failure: None,
            unread_acknowledgements: 0,
        },
        buckets,
        lanes: lane_summaries,
        rows,
        clean,
        covered_correlations: covered.len(),
        uncovered,
        requests,
        request_lanes: covered
            .iter()
            .filter_map(|c| {
                y.lanes
                    .get(*c)
                    .or_else(|| m.lanes.get(*c))
                    .map(|l| ((*c).clone(), l.clone()))
            })
            .collect(),
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::divergence::behaviour_tree::{Entry, CANON_VERSION};

    const SPAN: &str = "request>deja::grpc_incoming>payment_sync>x";

    /// A call that paired to recorded event `event`.
    fn call(corr: &str, event: u64) -> Address {
        Address::Call {
            correlation: corr.into(),
            span_path: SPAN.into(),
            boundary: "http_outgoing".into(),
            operation: "call".into(),
            recorded_event: Some(event),
            occurrence: 0,
        }
    }
    /// The n-th novel call under the span: no recorded counterpart.
    fn novel(corr: &str, n: u32) -> Address {
        Address::Call {
            correlation: corr.into(),
            span_path: SPAN.into(),
            boundary: "http_outgoing".into(),
            operation: "call".into(),
            recorded_event: None,
            occurrence: n,
        }
    }
    fn tree(run: &str, entries: Vec<(Address, Value)>) -> BehaviourTree {
        let correlations: BTreeSet<String> = entries
            .iter()
            .map(|(a, _)| a.correlation().to_owned())
            .chain(std::iter::once("c".to_owned()))
            .collect();
        BehaviourTree {
            run_id: run.into(),
            canon_version: CANON_VERSION,
            argument_revision: super::super::ledger::ARGUMENT_REVISION,
            http_comparison_mode: HttpComparisonMode::Legacy,
            entries: entries
                .into_iter()
                .map(|(address, value)| Entry {
                    address,
                    value,
                    legacy_hash: None,
                    comparison_subject: None,
                    comparison_alternatives: Vec::new(),
                    blocking: true,
                })
                .collect(),
            // one lane for every request, so per-lane request counts are one row
            lanes: correlations
                .iter()
                .map(|c: &String| {
                    (
                        c.clone(),
                        Lane {
                            connector: "paypal".into(),
                            flow: "sync".into(),
                        },
                    )
                })
                .collect(),
            correlations,
            event_schema_versions: [10].into_iter().collect(),
            policy_digest: None,
        }
    }
    fn div(h: &str) -> Value {
        Value::Diverged { hash: h.into() }
    }
    fn nov(h: &str) -> Value {
        Value::Novel { hash: h.into() }
    }

    #[test]
    fn policy_mismatch_rejects_comparison_even_when_one_digest_is_absent() {
        let m = tree("m", vec![(call("c", 0), Value::Reproduced)]);
        let mut y = tree("y", vec![(call("c", 0), Value::Reproduced)]);
        y.policy_digest = Some("policy-b".into());
        assert!(three_way(&m, &y)
            .unwrap_err()
            .contains("different boundary policies"));
    }

    #[test]
    fn historical_argument_hashes_compare_using_compatible_legacy_identity() {
        let mut current = tree("y", vec![(call("c", 0), div("semantic:v3:abc"))]);
        current.entries[0].legacy_hash = Some("abc".into());
        for old_hash in ["abc", "semantic:abc"] {
            let mut historical = tree("m", vec![(call("c", 0), div(old_hash))]);
            historical.argument_revision = 0;
            if old_hash.starts_with("semantic:") {
                historical.entries[0].legacy_hash = Some("abc".into());
            }
            assert!(three_way(&historical, &current).unwrap().verdict.pass);
            assert!(three_way(&current, &historical).unwrap().verdict.pass);
            assert!(three_way(&historical, &historical).unwrap().verdict.pass);
            let mut changed = current.clone();
            changed.entries[0].legacy_hash = Some("different".into());
            assert!(!three_way(&historical, &changed).unwrap().verdict.pass);
        }
        assert!(three_way(&current, &current).unwrap().verdict.pass);
    }

    #[test]
    fn same_policy_comparison_retains_existing_semantics() {
        let mut m = tree("m", vec![(call("c", 0), Value::Reproduced)]);
        let mut y = tree("y", vec![(call("c", 0), Value::Reproduced)]);
        m.policy_digest = Some("policy-a".into());
        y.policy_digest = Some("policy-a".into());
        let delta = three_way(&m, &y).unwrap();
        assert_eq!(delta.clean, 1);
    }
    #[test]
    fn every_row_of_the_bucket_table() {
        let m = tree(
            "m",
            vec![
                (call("c", 0), Value::Reproduced), // clean
                (call("c", 1), div("v2")),         // inherited: Y sends v2 too
                (call("c", 2), Value::Reproduced), // introduced: only Y moves
                (call("c", 3), div("v2")),         // resolved: Y back to tape
                (call("c", 4), div("v2")),         // changed: Y sends v3
                (call("c", 5), Value::Absent),     // inherited omission
                (call("c", 6), Value::Reproduced), // introduced omission
                (call("c", 7), Value::Absent),     // resolved omission
                (novel("c", 0), nov("n")),         // inherited novel
                (novel("c", 1), nov("n")),         // resolved novel
                // a second request, so request counts differ from address counts
                (call("d", 0), div("v2")), // changed
                (call("d", 1), div("v2")), // changed
                (call("d", 2), div("v2")), // resolved
                // a third, clean one
                (call("e", 0), Value::Reproduced),
            ],
        );
        let y = tree(
            "y",
            vec![
                (call("c", 0), Value::Reproduced),
                (call("c", 1), div("v2")),
                (call("c", 2), div("v9")),
                (call("c", 3), Value::Reproduced),
                (call("c", 4), div("v3")),
                (call("c", 5), Value::Absent),
                (call("c", 6), Value::Absent),
                (call("c", 7), Value::Reproduced),
                (novel("c", 0), nov("n")),
                (novel("c", 2), nov("q")), // introduced novel
                (call("d", 0), div("v3")),
                (call("d", 1), div("v3")),
                (call("d", 2), Value::Reproduced),
                (call("e", 0), Value::Reproduced),
            ],
        );
        let d = three_way(&m, &y).unwrap();
        let by = |a: Address| d.rows.iter().find(|r| r.address == a).map(|r| r.bucket);
        assert_eq!(d.clean, 2, "c0 and e0");
        assert_eq!(by(call("c", 1)), Some(Bucket::Inherited));
        assert_eq!(by(call("c", 2)), Some(Bucket::Introduced));
        assert_eq!(by(call("c", 3)), Some(Bucket::Resolved));
        assert_eq!(by(call("c", 4)), Some(Bucket::Changed));
        assert_eq!(by(call("c", 5)), Some(Bucket::InheritedOmission));
        assert_eq!(by(call("c", 6)), Some(Bucket::IntroducedOmission));
        assert_eq!(by(call("c", 7)), Some(Bucket::ResolvedOmission));
        assert_eq!(by(novel("c", 0)), Some(Bucket::InheritedNovel));
        assert_eq!(by(novel("c", 1)), Some(Bucket::ResolvedNovel));
        assert_eq!(by(novel("c", 2)), Some(Bucket::IntroducedNovel));
        assert!(!d.verdict.pass);
        assert_eq!((d.verdict.introduced, d.verdict.changed), (3, 3));
        assert_eq!(d.rows[0].bucket, Bucket::Changed, "flagged rows come first");
        assert_eq!(d.lanes[0].requests, 3);
        assert_eq!(
            d.rows.len() + d.clean,
            15,
            "every address lands in exactly one place"
        );
        assert_eq!(d.uncovered.addresses, 0);
        // Three requests: `c` carries every bucket, `d` two changed addresses and
        // one resolved, `e` none. Each request count now differs from the
        // address count it could be confused with.
        assert_eq!(
            (d.verdict.introduced_requests, d.verdict.changed_requests),
            (1, 2),
            "3 changed addresses in 2 requests"
        );
        assert_eq!((d.verdict.resolved, d.verdict.resolved_requests), (4, 2));
        assert_eq!(d.requests.get("inherited"), Some(&1));
        assert_eq!(d.requests.get("clean"), Some(&1), "`e` alone");
        assert_eq!(d.lanes[0].requests_by_family.get("changed"), Some(&2));
        assert_eq!(d.lanes[0].requests_by_family.get("clean"), Some(&1));
    }

    /// Three requests, so every request count can tell a request from an
    /// address and a blocking address from any address. `c` has a blocking
    /// introduced address and an inherited one; `d` a NON-blocking introduced
    /// address and two inherited ones; `e` is clean.
    #[test]
    fn request_counts_say_which_filter_they_use() {
        let mut m = tree(
            "m",
            vec![
                (call("c", 0), Value::Reproduced),
                (call("c", 1), div("v2")),
                (call("d", 0), Value::Reproduced),
                (call("d", 1), div("v2")),
                (call("d", 2), div("v2")),
                (call("e", 0), Value::Reproduced),
            ],
        );
        let mut y = tree(
            "y",
            vec![
                (call("c", 0), div("v9")),
                (call("c", 1), div("v2")),
                (call("d", 0), div("v9")),
                (call("d", 1), div("v2")),
                (call("d", 2), div("v2")),
                (call("e", 0), Value::Reproduced),
            ],
        );
        for tree in [&mut m, &mut y] {
            for entry in &mut tree.entries {
                if entry.address == call("d", 0) {
                    entry.blocking = false;
                }
            }
        }
        let d = three_way(&m, &y).unwrap();
        assert_eq!(d.covered_correlations, 3, "precondition: three requests");
        // blocking only: `d`'s introduced address does not count
        assert_eq!(d.verdict.introduced_requests, 1);
        assert_eq!(d.verdict.changed_requests, 0);
        // any address: both `c` and `d` carry an introduced one
        assert_eq!(d.requests.get("introduced"), Some(&2));
        // requests, not addresses: three inherited addresses in two requests
        assert_eq!(d.verdict.inherited, 3);
        assert_eq!(d.verdict.inherited_requests, 2);
        assert_eq!(d.requests.get("inherited"), Some(&2));
        assert_eq!(d.requests.get("clean"), Some(&1), "`e` alone is clean");
    }

    #[test]
    fn the_same_run_twice_is_a_passing_delta_however_far_it_left_the_tape() {
        let entries = vec![(call("c", 0), div("v2")), (call("c", 1), Value::Absent)];
        let m = tree("m", entries.clone());
        let y = tree("y", entries);
        let d = three_way(&m, &y).unwrap();
        assert!(d.verdict.pass, "{}", d.verdict.reason);
        assert_eq!(d.verdict.inherited, 2);
        assert_eq!(
            d.verdict.inherited_requests, 1,
            "two addresses, one request"
        );
        assert!(
            d.verdict.reason.contains("1 of 1 requests"),
            "{}",
            d.verdict.reason
        );
    }

    #[test]
    fn an_address_missing_from_one_tree_means_that_run_reproduced_the_tape() {
        // M's tree lists only what M diverged on; an address Y diverged on and
        // M's tree omits is one M reproduced — for a request M drove.
        let m = tree("m", vec![]);
        let y = tree("y", vec![(call("c", 0), div("v9"))]);
        let d = three_way(&m, &y).unwrap();
        assert_eq!(d.rows[0].bucket, Bucket::Introduced);
        assert_eq!(d.rows[0].m, Side::Tape);
    }

    #[test]
    fn an_added_call_does_not_shift_the_calls_after_it() {
        // M makes A then B, where B diverges. Y makes X, A, B: the same
        // divergence at B, plus one extra call first. B is inherited; X is the
        // only thing Y introduced; nothing is resolved.
        let m = tree(
            "m",
            vec![
                (call("c", 10), Value::Reproduced),
                (call("c", 11), div("b-moved")),
            ],
        );
        let y = tree(
            "y",
            vec![
                (novel("c", 0), nov("x")),
                (call("c", 10), Value::Reproduced),
                (call("c", 11), div("b-moved")),
            ],
        );
        let d = three_way(&m, &y).unwrap();
        let by = |a: Address| d.rows.iter().find(|r| r.address == a).map(|r| r.bucket);
        assert_eq!(by(call("c", 11)), Some(Bucket::Inherited));
        assert_eq!(by(novel("c", 0)), Some(Bucket::IntroducedNovel));
        assert_eq!(d.buckets.get(&Bucket::Resolved), None);
        assert_eq!(d.buckets.get(&Bucket::Introduced), None);
        assert_eq!(d.verdict.introduced, 1, "only the added call charges Y");
        assert_eq!(d.verdict.inherited, 1);
    }

    #[test]
    fn a_request_only_one_run_drove_is_uncovered_not_clean() {
        // Y stopped before c2. Its addresses are neither reproduced nor
        // resolved: they are outside the comparison, and the reason says so.
        let mut m = tree(
            "m",
            vec![(call("c", 0), div("v")), (call("c2", 0), div("w"))],
        );
        m.correlations = ["c", "c2"].into_iter().map(String::from).collect();
        let mut y = tree("y", vec![(call("c", 0), div("v"))]);
        y.correlations = ["c"].into_iter().map(String::from).collect();
        let d = three_way(&m, &y).unwrap();
        assert!(d.verdict.pass);
        assert_eq!(d.verdict.inherited, 1);
        assert_eq!(d.verdict.resolved, 0);
        assert_eq!(d.uncovered.m_only, vec!["c2".to_owned()]);
        assert_eq!(d.uncovered.addresses, 1);
        assert_eq!(d.covered_correlations, 1);
        assert!(
            d.verdict.reason.contains("not compared"),
            "{}",
            d.verdict.reason
        );
    }

    #[test]
    fn runs_that_share_no_request_do_not_compare() {
        let mut m = tree("m", vec![(call("c", 0), div("v"))]);
        m.correlations = ["c"].into_iter().map(String::from).collect();
        let mut y = tree("y", vec![]);
        y.correlations = BTreeSet::new();
        assert!(three_way(&m, &y).is_err());
    }

    fn checked(doc: serde_json::Value) -> serde_json::Value {
        let report = serde_json::json!({"members": ["rec-a"], "correlations": 3});
        let mut doc = doc;
        doc["semantic_revision"] = serde_json::json!(DELTA_SEMANTIC_REVISION);
        doc["http_comparison_mode"] = serde_json::json!("legacy");
        super::super::tape::record_tape_check(&mut doc, "y", Some(&report), "m", Some(&report))
            .unwrap();
        doc
    }

    /// A delta cached before the tape check existed was never checked, so it
    /// must be recomputed, not served and its verdict re-written.
    #[test]
    fn a_cached_delta_without_a_tape_check_is_not_current() {
        let unchecked = serde_json::json!({"y_run": "y", "m_run": "m", "canon_version": CANON_VERSION, "verdict": {"pass": true}, "requests": {}});
        assert!(!cached_is_current(&unchecked, "y", "m", CANON_VERSION));
        assert!(cached_is_current(
            &checked(unchecked),
            "y",
            "m",
            CANON_VERSION
        ));
    }

    /// A delta cached before the request counts existed has none of them, and
    /// the panel would fill them with zeros and fallbacks. It is recomputed,
    /// not served, without bumping the canon version, which would also retire
    /// every behaviour tree.
    #[test]
    fn a_cached_delta_without_request_counts_is_not_current() {
        let old = checked(
            serde_json::json!({"y_run": "y", "m_run": "m", "canon_version": CANON_VERSION, "verdict": {"pass": true}}),
        );
        assert!(!cached_is_current(&old, "y", "m", CANON_VERSION));
        let mut current = old;
        current["requests"] = serde_json::json!({});
        assert!(cached_is_current(&current, "y", "m", CANON_VERSION));
    }

    #[test]
    fn a_cached_delta_is_current_only_for_its_own_runs_and_rules() {
        let doc = checked(
            serde_json::json!({"y_run": "y", "m_run": "m", "canon_version": CANON_VERSION, "verdict": {"pass": true}, "requests": {}}),
        );
        assert!(cached_is_current(&doc, "y", "m", CANON_VERSION));
        for unsupported in [serde_json::Value::Null, serde_json::json!("future")] {
            let mut unknown = doc.clone();
            unknown["http_comparison_mode"] = unsupported;
            assert!(!cached_is_current(&unknown, "y", "m", CANON_VERSION));
        }
        let mut old_draft = doc.clone();
        old_draft
            .as_object_mut()
            .unwrap()
            .remove("semantic_revision");
        assert!(
            !cached_is_current(&old_draft, "y", "m", CANON_VERSION),
            "a version-6 cache from the superseded draft is not this format"
        );
        assert!(
            !cached_is_current(&doc, "y", "other", CANON_VERSION),
            "a different baseline"
        );
        assert!(
            !cached_is_current(&doc, "y", "m", CANON_VERSION + 1),
            "a rule change retires it"
        );
        let pending = serde_json::json!({"unavailable": "baseline not scored"});
        assert!(
            !cached_is_current(&pending, "y", "m", CANON_VERSION),
            "an unavailable answer is never cached as a delta"
        );
    }

    #[test]
    fn trees_from_different_canon_versions_do_not_compare() {
        let m = tree("m", vec![]);
        let mut y = tree("y", vec![]);
        y.canon_version += 1;
        assert!(three_way(&m, &y).is_err());
    }

    #[test]
    fn candidates_on_different_event_schemas_do_not_compare() {
        let at = |seq| Address::Status {
            correlation: "c".into(),
            request_sequence: seq,
        };
        let m = tree("m", vec![(at(0), Value::Reproduced)]);
        let same = tree("y", vec![(at(0), Value::Reproduced)]);
        assert!(
            three_way(&m, &same).is_ok(),
            "one schema on both sides compares"
        );

        let mut bumped = same.clone();
        bumped.event_schema_versions = [11].into_iter().collect();
        let why = three_way(&m, &bumped).err().unwrap();
        assert!(why.contains("different event schemas"), "{why}");
    }

    #[test]
    fn schemas_must_be_known_on_both_sides() {
        let at = |seq| Address::Status {
            correlation: "c".into(),
            request_sequence: seq,
        };
        let m = tree("m", vec![(at(0), Value::Reproduced)]);
        let y = tree("y", vec![(at(0), Value::Reproduced)]);
        assert!(compare_observed_runs(&m, &y).is_ok());
        let mut unknown_m = m.clone();
        unknown_m.event_schema_versions.clear();
        let mut unknown_y = y.clone();
        unknown_y.event_schema_versions.clear();

        for (m, y, missing) in [
            (&unknown_m, &unknown_y, "M and Y"),
            (&unknown_m, &y, "M"),
            (&m, &unknown_y, "Y"),
        ] {
            let why = compare_observed_runs(m, y)
                .err()
                .expect("unknown schemas must refuse");
            assert!(
                why.contains(&format!("event schema is unknown for {missing}")),
                "{why}"
            );
            assert!(!why.contains("different event schemas"), "{why}");
        }
    }

    #[test]
    fn mixed_http_projections_refuse_instead_of_charging_the_representation() {
        let m = tree("m", vec![(call("c", 0), Value::Reproduced)]);
        let mut y = tree("y", vec![(call("c", 0), Value::Reproduced)]);
        y.http_comparison_mode = HttpComparisonMode::Classified;
        assert!(three_way(&m, &y).unwrap_err().contains("common projection"));
    }

    #[test]
    fn result_identities_never_fall_back_to_historical_argument_hashes() {
        let mut m = tree("m", vec![(call("c", 0), div("same-args"))]);
        let mut y = tree("y", vec![(call("c", 0), div("result:v1:new"))]);
        y.entries[0].comparison_subject = Some(ComparisonSubject::Result);
        assert!(three_way(&m, &y)
            .unwrap_err()
            .contains("historical argument"));
        m.entries[0].comparison_subject = Some(ComparisonSubject::Result);
        m.entries[0].value = div("result:v1:new");
        m.argument_revision = 0;
        assert!(three_way(&m, &y).unwrap().verdict.pass);
        y.entries[0].value = div("result:v1:changed");
        assert!(!three_way(&m, &y).unwrap().verdict.pass);
    }

    #[test]
    fn result_comparison_accepts_one_shared_rule_without_composing_alternatives() {
        let mut m = tree("m", vec![(call("c", 0), div("result:v1:m"))]);
        let mut y = tree("y", vec![(call("c", 0), div("result:v1:y"))]);
        m.entries[0].comparison_subject = Some(ComparisonSubject::Result);
        y.entries[0].comparison_subject = Some(ComparisonSubject::Result);
        m.entries[0].comparison_alternatives = vec!["project:a:1".into(), "project:b:0".into()];
        y.entries[0].comparison_alternatives = vec!["project:a:2".into(), "project:b:0".into()];
        let inherited = three_way(&m, &y).unwrap();
        assert!(inherited.verdict.pass);
        assert_eq!(inherited.rows[0].bucket, Bucket::Inherited);
        y.entries[0].comparison_alternatives = vec!["project:a:2".into(), "other:b:0".into()];
        assert_eq!(three_way(&m, &y).unwrap().verdict.changed, 1);
    }
}
