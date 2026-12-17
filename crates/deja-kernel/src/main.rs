//! Replay-harness kernel — the workload player.
//!
//! Boot env:
//!   KERNEL_RECORDING_PATH=/artifacts/run.jsonl   (local file)
//!   KERNEL_TARGET_HOST=candidate                 (defaults to "candidate")
//!   KERNEL_TARGET_PORT=8080                      (defaults to 8080)
//!   KERNEL_HTTP_DIFF_SINK=/tmp/http-diffs.jsonl  (local file)
//!   KERNEL_BODY_ALLOWLIST=$.payment_id,$.created (comma-sep JSONPaths; default
//!                                                 empty = byte-exact gate)

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use deja_kernel::{
    compare_response, group_by_correlation, grpc, project_body, reconstruct_driver_request,
    BoundaryEvent, DriverRequest, HttpDiff,
};

fn main() -> ExitCode {
    if let Err(err) = run() {
        eprintln!("deja-kernel: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run() -> Result<(), String> {
    let recording_path = std::env::var("KERNEL_RECORDING_PATH")
        .map_err(|_| "KERNEL_RECORDING_PATH unset".to_string())?;
    let target_host =
        std::env::var("KERNEL_TARGET_HOST").unwrap_or_else(|_| "candidate".to_string());
    let target_port: u16 = std::env::var("KERNEL_TARGET_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);
    let diff_sink_path = std::env::var("KERNEL_HTTP_DIFF_SINK")
        .map_err(|_| "KERNEL_HTTP_DIFF_SINK unset".to_string())?;

    // Optional test-case subset (KERNEL_CORRELATION_FILTER, comma-separated
    // correlation ids): each request is an independent test case, so driving a
    // subset is sound — scoring scopes to the same filter.
    let filter = parse_correlation_filter(std::env::var("KERNEL_CORRELATION_FILTER").ok());
    let tape = load_recording(&PathBuf::from(&recording_path), filter.as_ref())
        .map_err(|e| format!("load recording: {e}"))?;
    eprintln!(
        "deja-kernel: loaded {} events from {recording_path}",
        tape.events.len()
    );
    eprintln!(
        "deja-kernel: {} correlations, {} uncorrelated background events",
        tape.correlations.len(),
        tape.uncorrelated
    );

    let (by_corr, _) = group_by_correlation(tape.events);

    let mut sink_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&diff_sink_path)
        .map_err(|e| format!("open diff sink: {e}"))?;

    // Byte-exact gate: an empty allowlist means every response field must
    // match. During Phase D bring-up, KERNEL_BODY_ALLOWLIST inventories the
    // non-deterministic fields (server-generated ids, timestamps) so the run
    // can pass while those generators are migrated onto deja boundaries.
    let allowlist_owned: Vec<String> = std::env::var("KERNEL_BODY_ALLOWLIST")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let allowlist: Vec<&str> = allowlist_owned.iter().map(String::as_str).collect();
    if allowlist.is_empty() {
        eprintln!("deja-kernel: body allowlist empty (byte-exact mode)");
    } else {
        eprintln!(
            "deja-kernel: body allowlist ({}): {}",
            allowlist.len(),
            allowlist.join(", ")
        );
    }

    // Drive correlations in RECORD ORDER (earliest global_sequence first), not
    // BTreeMap/UUID order. Side-effect calls carry correlation_id=null (no
    // correlation middleware in the router yet), so they all share one global
    // occurrence/sequence bucket in the lookup table; replaying requests out of
    // record order would misalign that numbering and resolve to wrong values.
    let mut ordered: Vec<(&String, &Vec<BoundaryEvent>)> = by_corr.iter().collect();
    ordered.sort_by_key(|(_, events)| {
        events
            .iter()
            .map(|e| e.global_sequence)
            .min()
            .unwrap_or(u64::MAX)
    });

    // Logged loudly: a silently narrowed drive-list would read as full coverage.
    if let Some(filter) = &filter {
        let before = tape.correlations.len();
        eprintln!(
            "deja-kernel: correlation filter ({} id(s)): driving {} of {before} correlations ({} filtered out)",
            filter.len(),
            ordered.len(),
            before - ordered.len(),
        );
        for want in filter {
            if !tape.correlations.contains(want) {
                eprintln!("deja-kernel: WARNING filter correlation {want} is not in the recording");
            }
        }
    }

    // Concurrency knob (default 1 = today's serial drive). >1 drives that many
    // correlations at once, so the replay router's per-correlation isolation
    // (schema-per-correlation `search_path` routing, redis `{corr}:` namespace,
    // correlation propagation) is actually exercised under contention on the
    // shared bb8 pool — a single-correlation-at-a-time drive can't surface a
    // cross-correlation bleed. Each request already carries its own
    // `x-request-id`, so the correlations stay independent test cases; only the
    // uncorrelated (null-correlation) background events share a bucket and may
    // interleave, which is itself honest signal about concurrency safety.
    let concurrency = std::env::var("KERNEL_DRIVE_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(1);

    use std::sync::atomic::{AtomicUsize, Ordering};
    let driven = AtomicUsize::new(0);
    let skipped = AtomicUsize::new(0);
    let sink = std::sync::Mutex::new(&mut sink_file);
    let write_err: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

    // Optional: a compiled FileDescriptorSet for gRPC-ingress correlations.
    // With it, decoded-only recorded requests can be re-encoded and response
    // diffs are field-level proto3-JSON; without it, gRPC drives run on raw
    // recorded bytes and compare byte-exact.
    let descriptor_pool = grpc::descriptor_pool_from_env();

    // Drive ONE correlation: reconstruct its request, stamp the recorded
    // correlation as `x-request-id` (the replay router runs IdReuse::UseIncoming,
    // so its time/id/db replay lookups key off the SAME correlation that was
    // recorded), hit the candidate, and record the diff. Shared verbatim by the
    // serial and concurrent paths; sink writes serialize under a mutex.
    let drive_one = |cid: &String, events: &Vec<BoundaryEvent>| {
        match reconstruct_driver_request(events) {
            // Skip liveness probes — harness noise, not workload.
            Some(driver) if driver.path == "/health" => {
                skipped.fetch_add(1, Ordering::Relaxed);
            }
            Some(mut driver) => {
                driver
                    .headers
                    .retain(|(k, _)| !k.eq_ignore_ascii_case("x-request-id"));
                driver
                    .headers
                    .push(("x-request-id".to_string(), cid.clone()));
                let diff = drive(&target_host, target_port, &driver, &allowlist);
                {
                    let mut file = sink.lock().unwrap_or_else(|p| p.into_inner());
                    if let Err(e) = write_diff(&mut file, &diff) {
                        let mut slot = write_err.lock().unwrap_or_else(|p| p.into_inner());
                        if slot.is_none() {
                            *slot = Some(format!("write diff: {e}"));
                        }
                    }
                }
                driven.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "deja-kernel: drove {cid} → {}{} (status {} vs {}, body diffs {}{})",
                    driver.method,
                    driver.path,
                    diff.status_candidate,
                    diff.status_baseline,
                    diff.body_diff.len(),
                    diff.transport_error
                        .as_deref()
                        .map(|e| format!("; NO RESPONSE: {e}"))
                        .unwrap_or_default(),
                );
            }
            // Not HTTP-shaped: a gRPC ingress (drivable over HTTP/2) or no
            // ingress at all (background-only correlation — the existing skip).
            None => match grpc::reconstruct_grpc_request(events, descriptor_pool.as_ref()) {
                Some(grpc_driver) => {
                    let outcome = grpc::drive_grpc(&target_host, target_port, &grpc_driver);
                    let diff = grpc::compare_grpc_response(
                        &grpc_driver,
                        &outcome,
                        descriptor_pool.as_ref(),
                        &allowlist,
                    );
                    {
                        let mut file = sink.lock().unwrap_or_else(|p| p.into_inner());
                        if let Err(e) = write_diff(&mut file, &diff) {
                            let mut slot = write_err.lock().unwrap_or_else(|p| p.into_inner());
                            if slot.is_none() {
                                *slot = Some(format!("write diff: {e}"));
                            }
                        }
                    }
                    driven.fetch_add(1, Ordering::Relaxed);
                    eprintln!(
                        "deja-kernel: drove {cid} → grpc {} (status {} vs {}, body diffs {}{})",
                        grpc_driver.rpc,
                        diff.status_candidate,
                        diff.status_baseline,
                        diff.body_diff.len(),
                        diff.transport_error
                            .as_deref()
                            .map(|e| format!("; NO RESPONSE: {e}"))
                            .unwrap_or_default(),
                    );
                }
                None => {
                    if grpc::has_grpc_ingress(events) {
                        // A gRPC ingress we could not reconstruct: recorded
                        // decoded-only and no KERNEL_DESCRIPTOR_SET to re-encode
                        // it. Named loudly — this skip shrinks coverage.
                        eprintln!(
                            "deja-kernel: SKIP {cid} — gRPC ingress recorded without raw bytes and no KERNEL_DESCRIPTOR_SET to re-encode it"
                        );
                    }
                    skipped.fetch_add(1, Ordering::Relaxed);
                }
            },
        }
    };

    if concurrency <= 1 {
        for &(cid, events) in &ordered {
            drive_one(cid, events);
        }
    } else {
        eprintln!(
            "deja-kernel: CONCURRENT DRIVE — {} correlations across {} threads (KERNEL_DRIVE_CONCURRENCY={concurrency})",
            ordered.len(),
            concurrency,
        );
        let cursor = AtomicUsize::new(0);
        let cursor_ref = &cursor;
        let ordered_ref = &ordered;
        let drive_one_ref = &drive_one;
        std::thread::scope(|scope| {
            for _ in 0..concurrency {
                scope.spawn(move || loop {
                    let i = cursor_ref.fetch_add(1, Ordering::Relaxed);
                    if i >= ordered_ref.len() {
                        break;
                    }
                    let (cid, events) = ordered_ref[i];
                    drive_one_ref(cid, events);
                });
            }
        });
    }

    if let Some(e) = write_err.lock().unwrap_or_else(|p| p.into_inner()).take() {
        return Err(e);
    }
    let driven = driven.load(Ordering::Relaxed);
    let skipped = skipped.load(Ordering::Relaxed);
    eprintln!("deja-kernel: complete (driven {driven}, skipped {skipped})");
    Ok(())
}

/// The in-scope events of a tape, and counts of what was read but not kept.
struct Tape {
    events: Vec<BoundaryEvent>,
    /// Every correlation on the tape, in scope or not.
    correlations: std::collections::HashSet<String>,
    uncorrelated: usize,
}

/// The two fields routing needs; the rest of an out-of-scope line is never built.
#[derive(serde::Deserialize)]
struct LineHead {
    #[serde(default)]
    record_kind: Option<String>,
    #[serde(default)]
    correlation_id: Option<serde_json::Value>,
}

/// Read the tape, keeping only the events of `filter`'s correlations (all of
/// them when there is no filter). Out-of-scope events are read for two fields and never built.
fn load_recording(
    path: &PathBuf,
    filter: Option<&std::collections::BTreeSet<String>>,
) -> std::io::Result<Tape> {
    let file = fs::File::open(path)?;
    let reader = BufReader::new(file);
    let mut events = Vec::new();
    let mut correlations = std::collections::HashSet::new();
    let mut uncorrelated = 0usize;
    let mut graph_nodes = 0usize;
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        // Tagged one-stream tape: `record_kind` routes each line. Boundary
        // events deserialize with the tag beside their flat fields (serde
        // ignores the extra key); graph nodes ride the same stream but are
        // not driveable, so they skip silently.
        let head = match serde_json::from_str::<LineHead>(&line) {
            Ok(head) => head,
            Err(err) => {
                eprintln!("deja-kernel: skipping unparseable line: {err}");
                continue;
            }
        };
        match head.record_kind.as_deref() {
            Some("boundary_event") => {
                match head.correlation_id {
                    // Never driven, so counted rather than kept.
                    None => {
                        uncorrelated += 1;
                        continue;
                    }
                    Some(serde_json::Value::String(id)) => {
                        let skip = filter.is_some_and(|f| !f.contains(&id));
                        correlations.insert(id);
                        if skip {
                            continue;
                        }
                    }
                    Some(_) => {}
                }
                match serde_json::from_str::<BoundaryEvent>(&line) {
                    Ok(ev) => events.push(ev),
                    Err(err) => {
                        eprintln!("deja-kernel: skipping unparseable boundary_event: {err}");
                    }
                }
            }
            Some("graph_node") => graph_nodes += 1,
            other => {
                eprintln!("deja-kernel: skipping line with record_kind {other:?}");
            }
        }
    }
    if graph_nodes > 0 {
        eprintln!("deja-kernel: skipped {graph_nodes} graph_node record(s) riding the tape");
    }
    Ok(Tape {
        events,
        correlations,
        uncorrelated,
    })
}

fn drive(
    target_host: &str,
    target_port: u16,
    driver: &DriverRequest,
    allowlist: &[&str],
) -> HttpDiff {
    match drive_inner(target_host, target_port, driver) {
        Ok((status, body)) => {
            // Same projection the baseline half applies to the recorded bytes.
            // This used to be an open-coded copy of it, and the two copies
            // drifted: the recorded side read `response_body.json` only, which
            // is `null` for every body that is not JSON, so every text/html
            // reply reported a whole-body diff at `$` whether or not the two
            // documents differed at all.
            let body_json = project_body(&body);
            compare_response(driver, status, &body_json, allowlist)
        }
        Err(err) => {
            // The candidate never answered. Name the reason in its own field
            // and on stderr: the body diff walks RECORDED fields only, so an
            // error tucked into the body never surfaces, and "status 0, body
            // diffs 54" reads as fifty-four findings when it is one — no
            // response at all.
            eprintln!(
                "deja-kernel: NO RESPONSE from candidate for {} {}{} — {err}",
                driver.correlation_id, driver.method, driver.path,
            );
            let body = serde_json::json!({ "error": err });
            let mut diff = compare_response(driver, 0, &body, allowlist);
            diff.transport_error = Some(err);
            diff
        }
    }
}

/// Minimal HTTP/1.1 client over `TcpStream`. The kernel only talks plain
/// HTTP to a known target, so we avoid pulling reqwest/url/idna into the
/// dependency graph (icu 2.2 requires rustc 1.86; this workspace pins 1.85).
fn drive_inner(host: &str, port: u16, driver: &DriverRequest) -> Result<(u16, Vec<u8>), String> {
    let addr = format!("{host}:{port}");
    let mut stream = TcpStream::connect(&addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_write_timeout: {e}"))?;

    let head = build_request_head(driver, host);
    stream
        .write_all(head.as_bytes())
        .map_err(|e| format!("write head: {e}"))?;
    if let Some(body) = &driver.body {
        stream
            .write_all(body)
            .map_err(|e| format!("write body: {e}"))?;
    }

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .map_err(|e| format!("read response: {e}"))?;
    if response.is_empty() {
        // An empty close is its own fact — the candidate accepted the
        // connection and closed it without writing one byte. Reporting it as
        // a parse failure ("no header/body separator") pointed every
        // investigation at the parser instead of at the request that made the
        // server hang up (#37).
        return Err(
            "server closed the connection without writing a response (0 bytes read)".to_string(),
        );
    }

    parse_http_response(&response)
}

/// Render the request head. The kernel OWNS the transport framing of the
/// connection it opens: `Host` names the candidate, `Connection: close`
/// matches the read-to-EOF client, and `Content-Length` is computed from the
/// body actually written. Recorded framing headers are dropped, never
/// forwarded — `Transfer-Encoding`, `Content-Length`, `Expect`, keep-alive
/// and friends describe how the ORIGINAL bytes moved over the recorder's
/// connection; replaying them against a body deja re-materialized
/// desynchronizes the candidate's request parser from the bytes actually on
/// the wire (a chunked header over an unchunked body, a stale length), and a
/// desynchronized parser hangs up at the protocol level — an empty close,
/// #37's transport signature. Semantic headers (auth, content-type,
/// idempotency keys…) pass through untouched.
fn build_request_head(driver: &DriverRequest, host: &str) -> String {
    /// Connection- and framing-level headers the kernel sets (or deliberately
    /// omits) itself.
    const KERNEL_OWNED: &[&str] = &[
        "host",
        "connection",
        "content-length",
        "transfer-encoding",
        "expect",
        "te",
        "upgrade",
        "keep-alive",
        "proxy-connection",
    ];
    let mut request_line = format!("{} {}", driver.method, driver.path);
    if let Some(q) = &driver.query {
        request_line.push('?');
        request_line.push_str(q);
    }
    request_line.push_str(" HTTP/1.1\r\n");

    let mut head = request_line;
    head.push_str(&format!("Host: {host}\r\n"));
    head.push_str("Connection: close\r\n");
    for (k, v) in &driver.headers {
        if KERNEL_OWNED
            .iter()
            .any(|owned| k.eq_ignore_ascii_case(owned))
        {
            continue;
        }
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(body) = &driver.body {
        head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    head.push_str("\r\n");
    head
}

/// Parse a minimal HTTP/1.1 response. Returns (status_code, body_bytes).
/// Does NOT handle chunked transfer encoding — Hyperswitch responses are
/// typically content-length-delimited; if chunked support becomes
/// necessary, this is the place to add it.
fn parse_http_response(buf: &[u8]) -> Result<(u16, Vec<u8>), String> {
    // Find end of headers.
    let separator = b"\r\n\r\n";
    let header_end = buf
        .windows(separator.len())
        .position(|w| w == separator)
        .ok_or_else(|| "no header/body separator".to_string())?;
    let header_block = &buf[..header_end];
    let body = &buf[header_end + separator.len()..];

    let header_text = std::str::from_utf8(header_block).map_err(|e| format!("header utf8: {e}"))?;
    let first_line = header_text
        .lines()
        .next()
        .ok_or_else(|| "empty header block".to_string())?;
    // "HTTP/1.1 200 OK"
    let mut parts = first_line.splitn(3, ' ');
    parts.next(); // version
    let status_str = parts.next().ok_or_else(|| "no status code".to_string())?;
    let status: u16 = status_str
        .parse()
        .map_err(|e| format!("status parse: {e}"))?;

    // An interim 1xx (e.g. "100 Continue") is not the response — it precedes
    // the real one on the same stream. Skip past it and parse what follows.
    if (100..200).contains(&status) {
        return parse_http_response(body);
    }

    Ok((status, body.to_vec()))
}

fn write_diff(file: &mut fs::File, diff: &HttpDiff) -> std::io::Result<()> {
    let line = serde_json::to_string(diff)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    file.write_all(line.as_bytes())?;
    file.write_all(b"\n")?;
    Ok(())
}

/// Parse the comma-separated correlation filter; `None` when unset/blank so an
/// empty env var never becomes "drive nothing".
fn parse_correlation_filter(raw: Option<String>) -> Option<std::collections::BTreeSet<String>> {
    raw.map(|raw| {
        raw.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<std::collections::BTreeSet<_>>()
    })
    .filter(|set| !set.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tape_line(seq: u64, correlation: Option<&str>) -> String {
        serde_json::json!({
            "record_kind": "boundary_event",
            "global_sequence": seq,
            "request_sequence": seq,
            "correlation_id": correlation,
            "timestamp_ns": 0,
            "boundary": "db",
            "trait_name": "T",
            "method_name": "m",
            "call_file": "x.rs",
            "call_line": 1,
            "call_column": 0,
            "request": null,
            "args": {},
            "response": null,
            "result": "v",
            "is_error": false,
            "duration_us": 0,
            "event_schema_version": deja::CURRENT_EVENT_SCHEMA_VERSION,
            "provenance": "recorded",
            "recon": "lossless",
            "replay_strategy": "substitute",
        })
        .to_string()
    }

    #[test]
    fn load_keeps_only_the_filtered_cases_and_counts_the_rest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("events.jsonl");
        let lines = [
            tape_line(0, Some("c-1")),
            tape_line(1, Some("c-2")),
            tape_line(2, None),
            r#"{"record_kind":"graph_node","node_id":1}"#.to_owned(),
            tape_line(3, Some("c-1")),
        ];
        fs::write(&path, lines.join("\n")).expect("write tape");

        let filter = parse_correlation_filter(Some("c-1,c-9".into()));
        let tape = load_recording(&path, filter.as_ref()).expect("load");
        let kept: Vec<_> = tape
            .events
            .iter()
            .map(|e| e.correlation_id.as_deref())
            .collect();
        assert_eq!(
            kept,
            [Some("c-1"), Some("c-1")],
            "only the filtered case is kept"
        );
        assert_eq!(tape.correlations.len(), 2, "out-of-scope cases still count");
        assert!(
            !tape.correlations.contains("c-9"),
            "a missing id is detectable"
        );
        assert_eq!(
            tape.uncorrelated, 1,
            "uncorrelated events are counted, not kept"
        );

        let whole = load_recording(&path, None).expect("load");
        assert_eq!(
            whole.events.len(),
            3,
            "no filter keeps every correlated event"
        );
        assert_eq!(whole.uncorrelated, 1);
    }

    #[test]
    fn correlation_filter_blank_means_no_filter() {
        assert_eq!(parse_correlation_filter(None), None);
        assert_eq!(parse_correlation_filter(Some("".into())), None);
        assert_eq!(parse_correlation_filter(Some(" , ,".into())), None);
        let set = parse_correlation_filter(Some("c-2, c-1 ,c-2".into())).expect("set");
        assert_eq!(set.into_iter().collect::<Vec<_>>(), ["c-1", "c-2"]);
    }

    #[test]
    fn parse_http_response_extracts_status_and_body() {
        let raw = b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\n\r\n{\"id\":\"x\"}";
        let (status, body) = parse_http_response(raw).expect("parse");
        assert_eq!(status, 201);
        assert_eq!(body, b"{\"id\":\"x\"}");
    }

    #[test]
    fn parse_http_response_handles_empty_body() {
        let raw = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
        let (status, body) = parse_http_response(raw).expect("parse");
        assert_eq!(status, 204);
        assert!(body.is_empty());
    }

    #[test]
    fn parse_http_response_skips_interim_1xx() {
        let raw =
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nok";
        let (status, body) = parse_http_response(raw).expect("parse");
        assert_eq!(status, 200);
        assert_eq!(body, b"ok");
    }

    fn driver(headers: Vec<(&str, &str)>, body: Option<&[u8]>) -> DriverRequest {
        use deja_kernel::BaselineResponse;
        DriverRequest {
            correlation_id: "c1".to_owned(),
            request_sequence: 0,
            method: "POST".to_owned(),
            path: "/accounts".to_owned(),
            query: None,
            headers: headers
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
            body: body.map(<[u8]>::to_vec),
            baseline_response: BaselineResponse {
                status: 200,
                body: None,
            },
        }
    }

    /// The kernel owns the framing of the connection it opens: recorded
    /// transport headers must be dropped (a recorded `Transfer-Encoding:
    /// chunked` over deja's unchunked body desynchronizes the candidate's
    /// request parser — the #37 empty-close class), `Content-Length` must
    /// describe the body actually written (never the recorded value), and
    /// semantic headers must pass through untouched.
    #[test]
    fn request_head_owns_framing_and_forwards_semantics() {
        let head = build_request_head(
            &driver(
                vec![
                    ("Transfer-Encoding", "chunked"),
                    ("Content-Length", "999999"),
                    ("Expect", "100-continue"),
                    ("Connection", "keep-alive"),
                    ("Host", "recorded-host.internal"),
                    ("api-key", "snd_k1"),
                    ("Content-Type", "application/json"),
                ],
                Some(b"{\"company_name\":\"x\"}"),
            ),
            "candidate",
        );
        assert!(head.starts_with("POST /accounts HTTP/1.1\r\n"));
        assert!(head.contains("Host: candidate\r\n"));
        assert!(head.contains("Connection: close\r\n"));
        assert!(head.contains("Content-Length: 20\r\n"), "{head}");
        assert!(head.contains("api-key: snd_k1\r\n"));
        assert!(head.contains("Content-Type: application/json\r\n"));
        for forbidden in [
            "Transfer-Encoding",
            "999999",
            "Expect",
            "keep-alive",
            "recorded-host",
        ] {
            assert!(!head.contains(forbidden), "{forbidden} leaked into: {head}");
        }
    }

    /// A bodyless request advertises no Content-Length at all.
    #[test]
    fn request_head_omits_content_length_without_a_body() {
        let head = build_request_head(&driver(vec![("api-key", "k")], None), "candidate");
        assert!(!head.to_ascii_lowercase().contains("content-length"));
    }
}
