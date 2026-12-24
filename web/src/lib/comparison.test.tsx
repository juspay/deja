import { MemoryRouter } from "react-router-dom";
import { RecordingFidelity } from "../pages/ReportPage";
import { evidenceFolds, Matched, revealExecution, storyArgCalls, ValueDiverged } from "../components/UnifiedView";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import type { CallRecord, Delta, DeltaRow, HttpBodyClassification, HttpComparison, HttpDiff, RunRow, Scorecard } from "./api";
import { acceptedBodyReasons, callComparisonText, deltaRequestCounts, deltaReviewCounts, httpJudgment, joinDeltaResponses, responseFinding, responseMark, SAME_AS_RECORDING } from "./comparison";
import { CallComparison, CorrelationOutcome, ResponseEvidence } from "../components/Comparison";
import { FieldTable, SideCell, sharedParent } from "../components/DeltaSummary";
import { ChangedCall, VerdictCard } from "../components/PrReport";
import { callGroups, indexCalls } from "./prReport";
import { groupCharged } from "./acknowledge";
import { buildSpine } from "./spine";
import { failureLead, resultOf } from "./result";

// The third-party raw viewer requires a browser. Keep the actual response
// panel under server-rendered tests and inspect what it passes to that viewer.
vi.mock("../components/JsonDiff", () => ({
  JsonDiff: ({ before, after }: { before: unknown; after: unknown }) => <pre data-raw-inspection>{JSON.stringify({ before, after })}</pre>,
}));

const body = (over: Partial<HttpBodyClassification> = {}): HttpBodyClassification => ({
  blocking: [], blocking_leaf_count: over.blocking?.length ?? 0, schema_derived_paths: [], order_only_paths: [], canon_absorbed: [], canon_conflicts: [],
  kernel_equivalent_paths: [], embedded_document_paths: [], document_text_paths: [], ...over,
});
const diff = (over: Partial<HttpDiff> = {}): HttpDiff => ({
  correlation_id: "request-a", request_sequence: 0, request_path: "/example/choices", status_baseline: 200,
  status_candidate: 200, status_match: true, body_diff: [], baseline_body: { choices: ["a", "b"] },
  candidate_body: { choices: ["b", "a"] }, ...over,
});
const scorecard = (responses: { diff: HttpDiff; body: HttpBodyClassification }[], over: Partial<Scorecard> = {}): Scorecard => ({
  verdict: { pass: true, inconclusive: false, reason: "comparison accepted" },
  summary: { matched_correlations: 1, total_correlations: 1, http_status_mismatches: 0, http_body_mismatches: 0, side_effect_divergences: 0, resolved_by_rank: {} },
  http_comparison: { version: 1, responses: responses.map((r) => ({ correlation_id: r.diff.correlation_id, request_sequence: r.diff.request_sequence, body: r.body })) }, ...over,
});
const field = (path: string, baseline: unknown, candidate: unknown) => ({ json_path: path, baseline, candidate, candidate_identity: "published-identity" });
const deltaRow = (path: string, bucket: DeltaRow["bucket"] = "changed", sequence = 0): DeltaRow => ({
  address: { kind: "body", correlation: "request-a", request_sequence: sequence, json_path: path },
  bucket, m: { hash: "main-identity" }, y: { hash: "candidate-identity" }, blocking: true,
});
const delta = (rows: DeltaRow[], over: Partial<Delta> = {}): Delta => ({
  m_run: "main", y_run: "candidate", canon_version: 9, http_comparison_mode: "classified",
  verdict: { pass: false, introduced: 0, changed: rows.length, inherited: 0, resolved: 0, reason: "published delta" },
  buckets: {}, lanes: [], rows, clean: 0, covered_correlations: 1, uncovered: { m_only: [], y_only: [], addresses: 0 },
  tape: "recording", sides: { m: { run: "main", tape_verdict: null, candidate: null }, y: { run: "candidate", tape_verdict: null, candidate: null } }, ...over,
});
const call = (over: Partial<CallRecord> = {}): CallRecord => ({
  correlation_id: "request-a", boundary: "api", trait_name: "Client", method_name: "send", kind: "matched", blocking: false,
  recorded: { args: { document: "first rendering" } }, observed: { args: { document: "second rendering" } }, ...over,
});

describe("published response presentation", () => {
  it.each(["stored response paths are ambiguous without full bodies", ""])("keeps the entire publication unavailable when the scorer publishes a reason: %s", (reason) => {
    const safe = diff({ request_sequence: 1 });
    const unsafe = diff({ request_sequence: 2, baseline_body: undefined, candidate_body: undefined });
    const publication = scorecard([{ diff: safe, body: body() }, { diff: unsafe, body: body({ unavailable_reason: reason }) }]).http_comparison!;
    let reads = 0;
    const cached: HttpComparison = { version: 1, get responses() { reads += 1; return publication.responses; } };
    const sc = scorecard([], { http_comparison: cached });
    const rejected = httpJudgment(sc, safe);
    expect(rejected.kind).toBe("unavailable");
    if (rejected.kind === "unavailable" && reason) expect(rejected.reason).toContain(reason);
    for (const raw of [safe, unsafe, safe]) {
      expect(httpJudgment(sc, raw)).toBe(rejected);
      expect(responseFinding(sc, raw)?.unavailable).toBe(true);
      expect(responseMark(sc, raw)).toBe("unknown");
      const html = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />);
      expect(html).not.toContain("Body accepted");
      expect(html).toContain("unavailable");
    }
    expect(reads).toBe(1);
    const joined = joinDeltaResponses(delta([deltaRow("$.total", "changed", 1)]), [safe], [safe], sc, sc)[0];
    expect(joined.fields[0].pr).toBeUndefined();
    expect(joined.notes.join(" ")).toContain("unavailable");
  });

  it("validates and indexes one immutable publication once across report consumers", () => {
    const raws = Array.from({ length: 32 }, (_, index) => diff({ correlation_id: `request-${index % 4}`, request_sequence: Math.floor(index / 4) }));
    const bodyReads = raws.map(() => 0);
    const rows = raws.map((raw, index) => {
      const classified = Object.freeze(body());
      return Object.freeze({
        correlation_id: raw.correlation_id,
        request_sequence: raw.request_sequence,
        get body() { bodyReads[index] += 1; return classified; },
      });
    });
    const iterate = rows[Symbol.iterator].bind(rows);
    let traversals = 0;
    Object.defineProperty(rows, Symbol.iterator, { value: () => { traversals += 1; return iterate(); } });
    Object.freeze(rows);
    let versionReads = 0;
    let responseReads = 0;
    const published: HttpComparison = Object.freeze({
      get version() { versionReads += 1; return 1; },
      get responses() { responseReads += 1; return rows; },
    });
    const sc = scorecard([], { http_comparison: published });
    // The findings list, tree, detail pane, and delta join share this JSON
    // snapshot. Repeated consumers must not rescan or rebuild its index.
    for (let render = 0; render < 3; render += 1) {
      for (const raw of raws) {
        expect(httpJudgment(sc, raw).kind).toBe("published");
        expect(responseFinding(sc, raw)).toBeNull();
        expect(responseMark(sc, raw)).toBe("matched");
        expect(renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />)).toContain("Body accepted");
      }
      buildSpine([], undefined, raws, undefined, { scorecard: sc });
      joinDeltaResponses(delta([]), raws, raws, sc, sc);
    }
    expect(versionReads).toBe(1);
    expect(responseReads).toBe(1);
    expect(traversals).toBe(1);
    expect(bodyReads).toEqual(raws.map(() => 1));
  });

  it.each(["malformed", "future"] as const)("caches %s rejection and validates a replacement publication afresh", (kind) => {
    const raw = diff();
    let versionReads = 0;
    let responseReads = 0;
    const rows = [{ correlation_id: raw.correlation_id, request_sequence: raw.request_sequence, body: body({ blocking_leaf_count: 1 }) }];
    const published: HttpComparison = Object.freeze({
      get version() { versionReads += 1; return kind === "future" ? 2 : 1; },
      get responses() { responseReads += 1; return rows; },
    });
    const sc = scorecard([], { http_comparison: published });
    const rejected = httpJudgment(sc, raw);
    expect(rejected.kind).toBe("unavailable");
    for (let render = 0; render < 5; render += 1) {
      expect(httpJudgment(sc, raw)).toBe(rejected);
      expect(responseMark(sc, raw)).toBe("unknown");
    }
    expect(versionReads).toBe(1);
    expect(responseReads).toBe(kind === "future" ? 0 : 1);

    const replacement = scorecard([{ diff: raw, body: body() }]);
    expect(httpJudgment({ ...sc, http_comparison: replacement.http_comparison }, raw).kind).toBe("published");
    // Replacing a snapshot neither mutates nor rehabilitates the old one.
    expect(httpJudgment(sc, raw)).toBe(rejected);
    expect(versionReads).toBe(1);
  });

  it("does not reuse a valid publication's index for a malformed replacement object", () => {
    const raw = diff();
    const sc = scorecard([{ diff: raw, body: body() }]);
    expect(httpJudgment(sc, raw).kind).toBe("published");
    const replacement = scorecard([{ diff: raw, body: body() }, { diff: raw, body: body() }]);
    expect(httpJudgment({ ...sc, http_comparison: replacement.http_comparison }, raw).kind).toBe("unavailable");
    expect(httpJudgment(sc, raw).kind).toBe("published");
  });

  it("indexes immutable historical correlations once and preserves the first stored judgment", () => {
    const raws = Array.from({ length: 16 }, (_, index) => diff({ correlation_id: `legacy-${index}` }));
    const reads = raws.map(() => 0);
    const rows = raws.map((raw, index) => ({
      correlation_id: raw.correlation_id,
      get http_body_match() { reads[index] += 1; return index !== 0; },
    }));
    rows.push({ correlation_id: raws[0].correlation_id, http_body_match: true });
    Object.freeze(rows);
    const sc = scorecard([], { http_comparison: undefined, per_correlation: rows });
    for (let render = 0; render < 4; render += 1) {
      for (const [index, raw] of raws.entries()) expect(httpJudgment(sc, raw)).toEqual({ kind: "historical", accepted: index !== 0 });
    }
    expect(reads).toEqual(raws.map(() => 1));
    expect(httpJudgment({ ...sc, per_correlation: [{ correlation_id: raws[0].correlation_id, http_body_match: true }] }, raws[0])).toEqual({ kind: "historical", accepted: true });
  });

  it("keeps accepted rendering differences out of findings and tree marks, with reasons and raw inspection still visible", () => {
    const raw = diff({ body_diff: Array.from({ length: 20 }, (_, i) => field(`$.choices[${i}]`, i, 19 - i)) });
    const sc = scorecard([{ diff: raw, body: body({ canon_absorbed: [["$.choices", "default"]] }) }]);
    expect(responseFinding(sc, raw)).toBeNull();
    expect(buildSpine([], undefined, [raw], undefined, { scorecard: sc }).cases[0].root.mark).toBe("matched");
    const html = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />);
    const defaultPanel = html.split("<details")[0];
    expect(defaultPanel).toContain("Body accepted by the scorer");
    expect(defaultPanel).toContain("$.choices");
    expect(defaultPanel).toContain("ordering accepted by default");
    expect(defaultPanel).not.toContain("20 blocking");
    expect(html).toContain("Raw captured response");
    expect(html).toContain("20 raw diff rows");
  });

  it("shows only the published blocking residue beside accepted paths", () => {
    const raw = diff({ body_diff: [field("$.choices[0]", "a", "b"), field("$.total", 10, 11)] });
    const sc = scorecard([{ diff: raw, body: body({ blocking: [field("$.total", 10, 11)], canon_absorbed: [["$.choices", "document"]] }) }]);
    expect(responseFinding(sc, raw)?.label).toBe("1 blocking response difference");
    const html = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />).split("<details")[0];
    expect(html).toContain("$.total");
    expect(html).toContain("ordering accepted by system declaration");
    expect(html).not.toContain("$.choices[0]");
  });

  it("keeps responses in one correlation independently judged", () => {
    const first = diff({ request_sequence: 4 });
    const second = diff({ request_sequence: 5 });
    const sc = scorecard([{ diff: first, body: body() }, { diff: second, body: body({ blocking: [field("$.total", 1, 2)] }) }]);
    expect(responseMark(sc, first)).toBe("matched");
    expect(responseMark(sc, second)).toBe("response");
  });

  it("does not turn an inconclusive run into a pass when its response is accepted", () => {
    const raw = diff();
    const sc = scorecard([{ diff: raw, body: body() }], { verdict: { pass: false, inconclusive: true, reason: "recording tail unavailable" } });
    const run = { state: "completed", mode: "replay", verdict: "inconclusive", scorecard: sc, failure: null } as RunRow;
    expect(responseFinding(sc, raw)).toBeNull();
    expect(resultOf(run).state).toBe("INCONCLUSIVE");
    expect(sc.verdict.inconclusive).toBe(true);
  });

  it("honors the stored historical acceptance without inventing a reason", () => {
    const raw = diff({ body_diff: [field("$.choices[0]", "a", "b")] });
    const sc = scorecard([], { http_comparison: undefined, per_correlation: [{ correlation_id: "request-a", http_body_match: true }] });
    expect(responseFinding(sc, raw)).toBeNull();
    const html = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />);
    expect(html).toContain("accepted by the stored scorer judgment");
    expect(html).toContain("not published for this historical run");
    expect(html).not.toContain("ordering accepted");
  });

  it("labels historical raw differences honestly when detailed judgments are missing", () => {
    const raw = diff({ body_diff: [field("$.total", 1, 2)] });
    const sc = scorecard([], { http_comparison: undefined, per_correlation: [{ correlation_id: "request-a", http_body_match: false }] });
    expect(responseFinding(sc, raw)?.label).toContain("historical comparison");
    expect(responseFinding(undefined, raw)?.label).toContain("classified details unavailable");
  });

  it("keeps future or missing published response details unavailable instead of claiming clean", () => {
    const raw = diff();
    for (const sc of [scorecard([], { http_comparison: { version: 2, responses: [] } }), scorecard([])]) {
      expect(httpJudgment(sc, raw).kind).toBe("unavailable");
      expect(responseMark(sc, raw)).toBe("unknown");
      expect(responseFinding(sc, raw)?.unavailable).toBe(true);
    }
  });

  it("refuses contradictory or ambiguous version-one publications instead of displaying accepted", () => {
    const raw = diff();
    const duplicate = field("$.total", 1, 2);
    const invalid = [
      scorecard([{ diff: raw, body: body({ blocking_leaf_count: 1 }) }]),
      scorecard([{ diff: raw, body: { ...body(), blocking_leaf_count: undefined } as unknown as HttpBodyClassification }]),
      scorecard([{ diff: raw, body: body() }, { diff: raw, body: body() }]),
      scorecard([{ diff: raw, body: body({ blocking: [duplicate, duplicate] }) }]),
      scorecard([{ diff: raw, body: body({ blocking: [{ ...duplicate, candidate_identity: "" }] }) }]),
    ];
    for (const sc of invalid) {
      expect(httpJudgment(sc, raw).kind).toBe("unavailable");
      expect(responseMark(sc, raw)).toBe("unknown");
      expect(renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />)).not.toContain("Body accepted");
    }
  });

  it("shows race and hidden-form reasons and preserves each correlation's own outcome", () => {
    const raw = diff();
    const sc = scorecard([{ diff: raw, body: body({ race_absorbed_paths: ["$.token"], hidden_form_paths: ["$"] }) }]);
    const html = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />);
    expect(html).toContain("race-attributed difference set aside");
    expect(html).toContain("hidden form comparison accepted");
    expect(html).not.toContain("Body accepted");
    expect(renderToStaticMarkup(<CorrelationOutcome row={{ correlation_id: "uncertain", passed: false, inconclusive: true }} />)).toContain("inconclusive");
    expect(renderToStaticMarkup(<CorrelationOutcome row={{ correlation_id: "accepted", passed: true, inconclusive: false }} />)).toContain("accepted");
  });

  it("does not recalculate a backend finding from equal-looking or permuted captured arrays", () => {
    const raw = diff();
    const sc = scorecard([{ diff: raw, body: body({ blocking: [field("$.choices", ["a", "b"], ["b", "a"])] }) }]);
    expect(responseFinding(sc, raw)?.label).toBe("1 blocking response difference");
  });
});

describe("published call comparison", () => {
  it("shows the explicit subject and allowance without changing the call's structural classification", () => {
    const row = call({ comparison: { version: 1, subject: "arguments", verdict: { kind: "absorbed", reason: { kind: "args_identity" } }, candidate_identity: "semantic:v3:example" } });
    expect(renderToStaticMarkup(<CallComparison call={row} />)).toContain("Arguments accepted by the scorer: same semantic argument identity");
    expect(row.kind).toBe("matched");
    expect(row.blocking).toBe(false);
    expect(callComparisonText(call({ kind: "value_diverged", blocking: true, comparison: { version: 1, subject: "result", verdict: { kind: "diverged" } } }))).toContain("Result differs under the scorer");
  });

  it("does not compare a historical call's raw values to manufacture agreement", () => {
    expect(callComparisonText(call())).toContain("not published for this historical call");
    expect(callComparisonText(call({ comparison: { version: 2, subject: "arguments", verdict: { kind: "equal" } } }))).toContain("not supported");
  });

  it("renders published reasons without requiring a particular system or path", () => {
    const reasons = acceptedBodyReasons(body({ schema_derived_paths: ["$.generated"], document_text_paths: ["$.echo"], canon_absorbed: [["$.items", "both"]] }));
    expect(reasons).toContainEqual({ path: "$.items", reason: "ordering accepted by recorder and system declaration" });
    expect(reasons.map((r) => r.path)).toEqual(["$.items", "$.generated", "$.echo"]);
  });
});

describe("delta joins published comparison addresses", () => {
  it("retains literal dotted keys and nested paths with identical values as separate published findings", () => {
    const literal = '$["a.b"]';
    const nested = "$.a.b";
    const raw = diff({
      baseline_body: { "a.b": 1, a: { b: 1 } },
      candidate_body: { "a.b": 2, a: { b: 2 } },
      // The raw artifact's historical path format is unchanged and ambiguous;
      // the published residual addresses are the only ones used for this join.
      body_diff: [field(nested, 1, 2), field(nested, 1, 2)],
    });
    const mainRaw = diff({ baseline_body: raw.baseline_body, candidate_body: raw.baseline_body });
    const pr = scorecard([{ diff: raw, body: body({ blocking: [field(literal, 1, 2), field(nested, 1, 2)] }) }]);
    const main = scorecard([{ diff: mainRaw, body: body() }]);
    const rows = [literal, nested].map((path) => ({ ...deltaRow(path, "introduced"), m: "tape" as const }));
    const joined = joinDeltaResponses(delta(rows), [raw], [mainRaw], pr, main);
    expect(joined[0].fields).toEqual([literal, nested].map((path) => ({ path, recording: 1, main: SAME_AS_RECORDING, pr: 2, sameAsMain: false, bucket: "introduced" })));
    expect(responseFinding(pr, raw)?.label).toBe("2 blocking response differences");
    const response = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={pr} />).split("<details")[0];
    const table = renderToStaticMarkup(<FieldTable reqs={joined} mainSha="main" />);
    for (const html of [response, table]) {
      expect(html).toContain("$[&quot;a.b&quot;]");
      expect(html).toContain(nested);
    }
  });

  it("still refuses duplicate published quoted paths instead of merging them", () => {
    const raw = diff();
    const duplicated = field('$["a.b"]', 1, 2);
    const sc = scorecard([{ diff: raw, body: body({ blocking: [duplicated, duplicated] }) }]);
    expect(httpJudgment(sc, raw).kind).toBe("unavailable");
    expect(responseFinding(sc, raw)?.unavailable).toBe(true);
  });

  it.each(["resolved", "introduced"] as const)("does not describe a passing %s delta as exact tape agreement", (bucket) => {
    const row: DeltaRow = { ...deltaRow("$.total", bucket), blocking: bucket === "resolved", m: bucket === "resolved" ? { hash: "main" } : "tape", y: bucket === "resolved" ? "tape" : { hash: "candidate" } };
    const d = delta([row], { verdict: { pass: true, introduced: 0, changed: 0, inherited: 0, resolved: bucket === "resolved" ? 1 : 0, reason: "no new blocking difference" } });
    const html = renderToStaticMarkup(<VerdictCard d={d} reach={null} />);
    expect(html).not.toContain("behaves the same");
    expect(html).toContain(bucket === "resolved" ? "it matches the recording again where main doesn" : "It does differ from main in 1 response");
  });

  it("uses classified residue values at the backend address rather than a raw positional path", () => {
    const raw = diff({ body_diff: [field("$.items[7].total", 6, 9)] });
    const row = deltaRow("$.items[0].total");
    const pr = scorecard([{ diff: raw, body: body({ blocking: [field("$.items[0].total", 10, 20)] }) }]);
    const main = scorecard([{ diff: raw, body: body({ blocking: [field("$.items[0].total", 10, 15)] }) }]);
    const joined = joinDeltaResponses(delta([row]), [raw], [raw], pr, main);
    expect(joined[0].fields).toEqual([{ path: "$.items[0].total", recording: 10, main: 15, pr: 20, sameAsMain: false, bucket: "changed" }]);
  });

  it("does not add raw accepted paths to the backend's field list", () => {
    const raw = diff({ body_diff: [field("$.choices[0]", "a", "b")] });
    const sc = scorecard([{ diff: raw, body: body({ canon_absorbed: [["$.choices", "default"]] }) }]);
    expect(joinDeltaResponses(delta([]), [raw], [raw], sc, sc)[0].fields).toEqual([]);
  });

  it("uses backend buckets for agreement even when raw renderings differ or look identical", () => {
    const raw = diff();
    const pr = scorecard([{ diff: raw, body: body({ blocking: [field("$.echo", "recorded", "second rendering")] }) }]);
    const main = scorecard([{ diff: raw, body: body({ blocking: [field("$.echo", "recorded", "first rendering")] }) }]);
    expect(joinDeltaResponses(delta([deltaRow("$.echo", "inherited")]), [raw], [raw], pr, main)[0].fields[0].sameAsMain).toBe(true);
    expect(joinDeltaResponses(delta([deltaRow("$.echo", "changed")]), [raw], [raw], pr, pr)[0].fields[0].sameAsMain).toBe(false);
  });

  it("joins sequences independently and never assigns a correlation-only call change to every response", () => {
    const first = diff({ request_sequence: 1 });
    const second = diff({ request_sequence: 2 });
    const mainFirst = diff({ request_sequence: 1, status_candidate: 201 });
    const mainSecond = diff({ request_sequence: 2, status_candidate: 202 });
    const rows: DeltaRow[] = [deltaRow("$.total", "inherited", 1), deltaRow("$.total", "changed", 2), { address: { kind: "call", correlation: "request-a", boundary: "db", span_path: "request", operation: "read", occurrence: 0 }, bucket: "introduced", m: "tape", y: { hash: "new" }, blocking: true }];
    const sc = scorecard([{ diff: first, body: body({ blocking: [field("$.total", 0, 1)] }) }, { diff: second, body: body({ blocking: [field("$.total", 0, 2)] }) }]);
    const joined = joinDeltaResponses(delta(rows), [first, second], [mainFirst, mainSecond], sc, sc);
    expect(joined.map((r) => [r.sequence, r.status[1], r.outcome])).toEqual([[1, 201, "same"], [2, 202, "conflict"]]);
    expect(deltaRequestCounts(delta(rows)).n("conflict")).toBe(1);
    expect(deltaRequestCounts(delta(rows)).n("new")).toBe(0);
    expect(deltaRequestCounts(delta(rows)).n("clean")).toBe(0);
  });

  it("retains the backend's overall call change when the response itself has no delta difference", () => {
    const raw = diff();
    const row: DeltaRow = { address: { kind: "call", correlation: "request-a", boundary: "api", span_path: "request", operation: "send", occurrence: 0 }, bucket: "introduced", m: "tape", y: { hash: "changed" }, blocking: true };
    const d = delta([row]);
    expect(joinDeltaResponses(d, [raw], [raw])[0].outcome).toBe("clean");
    expect(deltaRequestCounts(d).n("new")).toBe(1);
    expect(deltaRequestCounts(d).n("clean")).toBe(0);
  });

  it("keeps backend tape sides and unsupported detail separate from missing values", () => {
    const raw = diff();
    const row = { ...deltaRow("$.total", "introduced"), m: "tape" as const };
    const joined = joinDeltaResponses(delta([row]), [raw], [raw], scorecard([]), scorecard([]))[0];
    expect(joined.fields[0].main).toBe(SAME_AS_RECORDING);
    expect(joined.fields[0].pr).toBeUndefined();
    expect(joined.notes.join(" ")).toContain("not publish comparison details");
    expect(joined.outcome).toBe("new");
  });

  it("uses historical raw values only when the backend chooses legacy mode", () => {
    const raw = diff({ body_diff: [field("$.items[7]", 1, 2)] });
    const sc = scorecard([{ diff: raw, body: body({ blocking: [field("$.items[7]", 10, 20)] }) }]);
    const old = delta([deltaRow("$.items[7]")], { http_comparison_mode: undefined });
    const joined = joinDeltaResponses(old, [raw], [raw], sc, sc)[0];
    expect(joined.fields[0].pr).toBe(2);
    expect(joined.notes[0]).toContain("Historical response comparison");
  });

  it("joins the API's addressed literal and nested legacy fields without decoding either path", () => {
    const paths = ['$["a.b"]', "$.a.b"];
    const raw = diff({ body_diff_address_version: 1, body_diff: paths.map((path) => field(path, 1, 2)) });
    const main = diff({ body_diff_address_version: 1, body_diff: paths.map((path) => field(path, 1, 3)) });
    const joined = joinDeltaResponses(delta(paths.map((path) => deltaRow(path)), { http_comparison_mode: "legacy" }), [raw], [main]);
    expect(joined[0].fields).toEqual(paths.map((path) => ({ path, recording: 1, main: 3, pr: 2, sameAsMain: false, bucket: "changed" })));
    const html = renderToStaticMarkup(<FieldTable reqs={joined} mainSha="main" />);
    expect(html).toContain("$[&quot;a.b&quot;]");
    expect(html).toContain("$.a.b");
  });

  it("keeps a legacy delta's bucket but refuses values from duplicate raw paths without address metadata", () => {
    const raw = diff({ body_diff: [field("$.a.b", 1, 2), field("$.a.b", 3, 4)] });
    const joined = joinDeltaResponses(delta([deltaRow("$.a.b")], { http_comparison_mode: "legacy" }), [raw], [raw]);
    expect(joined[0].fields).toEqual([{ path: "$.a.b", recording: undefined, main: undefined, pr: undefined, sameAsMain: false, bucket: "changed" }]);
    expect(joined[0].outcome).toBe("conflict");
    expect(joined[0].notes.join(" ")).toContain("duplicated and ambiguous");
    expect(renderToStaticMarkup(<FieldTable reqs={joined} mainSha="main" />)).toContain("not published");
  });

  it.each([
    { metadata: { body_diff_address_version: 2 }, reason: "address version 2 is not supported" },
    { metadata: { body_diff_address_version: 1, body_diff_address_error: "stored paths collide" }, reason: "stored paths collide" },
    { metadata: { body_diff_address_error: "" }, reason: "the server could not safely address these rows" },
  ])("keeps legacy values unavailable when the API reports $reason", ({ metadata, reason }) => {
    const raw = diff({ body_diff: [field("$.total", 1, 2)], ...metadata });
    const joined = joinDeltaResponses(delta([deltaRow("$.total")], { http_comparison_mode: "legacy" }), [raw], [raw])[0];
    expect(joined.fields[0].pr).toBeUndefined();
    expect(joined.fields[0].main).toBeUndefined();
    expect(joined.notes.join(" ")).toContain(reason);
    expect(joined.outcome).toBe("conflict");
  });

  it("keeps classified values authoritative while explaining a raw addressing error in raw inspection", () => {
    const raw = diff({ body_diff_address_error: "stored paths collide", body_diff: [field("$.a.b", 1, 2), field("$.a.b", 1, 2)] });
    const sc = scorecard([{ diff: raw, body: body({ blocking: [field('$["a.b"]', 1, 2)] }) }]);
    const joined = joinDeltaResponses(delta([deltaRow('$["a.b"]')]), [raw], [raw], sc, sc)[0];
    expect(joined.fields[0].pr).toBe(2);
    expect(joined.notes).toEqual([]);
    const html = renderToStaticMarkup(<ResponseEvidence diff={raw} scorecard={sc} />);
    expect(html.split("<details")[0]).toContain("1 blocking response difference published by the scorer.");
    expect(html.split("<details")[1]).toContain("Raw field addresses are unavailable: stored paths collide");
  });

  it("does not use raw values as a fallback for an unknown modern comparison mode", () => {
    const raw = diff({ body_diff: [field("$.total", 1, 2)] });
    const joined = joinDeltaResponses(delta([deltaRow("$.total")], { http_comparison_mode: "future" }), [raw], [raw])[0];
    expect(joined.fields[0].pr).toBeUndefined();
    expect(joined.notes.join(" ")).toContain("not supported");
    expect(joined.outcome).toBe("conflict");
  });

  it("renders missing classified payloads as not published, never as an absent or equal value", () => {
    const raw = diff();
    const reqs = joinDeltaResponses(delta([deltaRow("$.total")]), [raw], [raw], scorecard([]), scorecard([]));
    const html = renderToStaticMarkup(<FieldTable reqs={reqs} mainSha="main" />);
    expect(html).toContain("not published");
    expect(html).not.toContain(">absent<");
    const cell = renderToStaticMarkup(<table><tbody><tr><SideCell v={undefined} sameAsMain /></tr></tbody></table>);
    expect(cell).toContain("not published");
    expect(cell).not.toContain("= main");
  });

  it("does not infer field presence from a captured JSON null", () => {
    const html = renderToStaticMarkup(<table><tbody><tr><SideCell v={null} /></tr></tbody></table>);
    expect(html).toContain("null / absent");
    expect(html).not.toContain(">absent<");
  });
});


describe("review evidence hierarchy", () => {
  it("counts three blocking and one informational observations on one request independently of shared drift", () => {
    const rows = [deltaRow("$.metadata", "introduced"), deltaRow("$.webhook"), deltaRow("$.key"), { ...deltaRow("$.insert"), blocking: false }, ...Array.from({ length: 93 }, (_, i) => deltaRow(`$.shared${i}`, "inherited"))];
    const d = delta(rows);
    expect(deltaReviewCounts(d)).toEqual({ blocking: 3, informational: 1, affectedRequests: 1, blockingRequests: 1, shared: 93 });
    const html = renderToStaticMarkup(<VerdictCard d={d} reach={null} />);
    expect(html).toContain("rp-verdict review");
    expect(html).toContain("This PR changes 1 response, on 1 of 1 request");
  });

  it("says a delta whose blocking changes are all acknowledged is accepted, not under review", () => {
    const d = delta([deltaRow("$.metadata", "introduced")]);
    d.verdict = { ...d.verdict, effective: "acknowledged" };
    const html = renderToStaticMarkup(<VerdictCard d={d} reach={null} />);
    expect(html).toContain("rp-verdict accepted");
    expect(html).toContain("Every change is acknowledged as intended.");
  });

  it.each([0, 1])("does not present an empty or inconclusive comparison as a clean PR impact", (total) => {
    const d = delta([], { covered_correlations: total, verdict: { pass: true, changed: 0, introduced: 0, inherited: 0, resolved: 0, reason: "no difference" } });
    if (total) d.sides.m.tape_verdict = { pass: false, inconclusive: true, reason: "insufficient evidence" };
    const html = renderToStaticMarkup(<VerdictCard d={d} reach={null} />);
    expect(html).toContain("rp-verdict unknown");
    expect(html).toContain("say for sure what the PR changed");
  });

  it("uses generic boundary names and exact event links rather than inventing a connector", () => {
    const address = { kind: "call" as const, correlation: "request-a", boundary: "Superposition", operation: "get", span_path: "request>config", recorded_event: 12, occurrence: 0 };
    const c = call({ boundary: "Superposition", method_name: "get", source_event_global_sequence: 12, recorded: { span_path: address.span_path, graph_node_id: 5 }, observed: { span_path: address.span_path, graph_node_id: 10 }, comparison: { version: 1, subject: "arguments", verdict: { kind: "diverged" } } });
    const [g] = callGroups([{ ...deltaRow("unused"), address, m: "tape" }]);
    const html = renderToStaticMarkup(<MemoryRouter><ChangedCall g={g} prCalls={indexCalls([c])} mainCalls={undefined} runId="candidate" loading={false} mixed={false} /></MemoryRouter>);
    expect(html).toContain("Superposition · get");
    expect(html).toContain("case=request-a&amp;node=10&amp;side=rep");
  });

  it("says it is still reading, not that nothing can be shown, while the calls are on their way", () => {
    const address = { kind: "call" as const, correlation: "request-a", boundary: "km", operation: "call_encryption_service", span_path: "request>encrypt", recorded_event: 12, occurrence: 0 };
    const [g] = callGroups([{ ...deltaRow("unused"), address }]);
    const show = (loading: boolean, mainError?: string) => renderToStaticMarkup(<MemoryRouter><ChangedCall g={g} prCalls={indexCalls([])} mainCalls={undefined} runId="candidate" loading={loading} mainError={mainError} mixed={false} /></MemoryRouter>);
    expect(show(true)).toContain("Reading what differs");
    expect(show(true)).not.toContain("field by field");
    expect(show(false)).toContain("be shown field by field");
    expect(show(false, "404")).toContain("calls could not be read");
  });

  it("says when a change is on only some requests, and which calls don't block", () => {
    const at = (correlation: string) => ({ kind: "call" as const, correlation, boundary: "km", operation: "encrypt", span_path: "request>encrypt", recorded_event: 12, occurrence: 0 });
    const c = (id: string, over: object) => call({ correlation_id: id, boundary: "km", method_name: "encrypt", source_event_global_sequence: 12, recorded: { span_path: "request>encrypt", args: { k: 1 } }, observed: { span_path: "request>encrypt", args: { k: 2, ...over } } });
    const show = (blocking: boolean) => {
      const [g] = callGroups(["a", "b"].map((id) => ({ ...deltaRow("unused"), address: at(id), m: "tape" as const, blocking })));
      return renderToStaticMarkup(<MemoryRouter><ChangedCall g={g} prCalls={indexCalls([c("a", { x: null }), c("b", {})])} mainCalls={undefined} runId="candidate" loading={false} mixed /></MemoryRouter>);
    };
    expect(show(true)).toContain('+ x: null<span class="on"> on 1 request</span>');
    expect(show(true)).toMatch(/Differs: k<|differs: k</);
    expect(show(true)).not.toContain("block</span>");
    expect(show(false)).toContain("block</span>");
  });

  it("says whether the changed code ran only beside a verdict that leaves nothing to review", () => {
    const reach = { warn: true, lead: "Some of the changed code never ran.", text: "", items: true };
    const card = (d: Delta) => renderToStaticMarkup(<VerdictCard d={d} reach={reach} />);
    const verdict = { ...delta([]).verdict, pass: true };
    expect(card(delta([], { verdict }))).toContain("never ran");
    expect(card(delta([deltaRow("$.a")]))).not.toContain("never ran");
  });

  it("groups the PR's changed calls by call and place", () => {
    const at = (correlation: string, op: string, path: string) => ({ kind: "call" as const, correlation, boundary: "km", operation: op, span_path: path, recorded_event: 1, occurrence: 0 });
    const encrypt = "HTTP request>ROOT_SPAN>payments_confirm>create_event>crypto_operation>encrypt_via_api";
    const send = "HTTP request>ROOT_SPAN>payments_confirm>create_event>trigger_webhook>send_request";
    const rows = [
      { ...deltaRow("unused", "introduced"), address: at("request-a", "call_encryption_service", encrypt) },
      { ...deltaRow("unused", "introduced"), address: at("request-b", "call_encryption_service", encrypt) },
      { ...deltaRow("unused", "introduced"), address: at("request-a", "send_request", send) },
    ];
    const d = delta(rows);
    expect(groupCharged(d)).toHaveLength(2);
    expect(callGroups(d.rows).map((g) => [g.operation, g.requests.length])).toEqual([["call_encryption_service", 2], ["send_request", 1]]);
    // Where they are, by the span they share; never a cause.
    expect(sharedParent(rows)?.label).toBe("create_event");
  });

  it("names no shared parent when the changes share only the request's root", () => {
    const at = (path: string) => ({ ...deltaRow("unused"), address: { kind: "call" as const, correlation: "r", boundary: "db", operation: "find", span_path: path, recorded_event: 1, occurrence: 0 } });
    expect(sharedParent([at("HTTP request>ROOT_SPAN>a>find"), at("HTTP request>ROOT_SPAN>b>find")])).toBeNull();
    expect(sharedParent([at("HTTP request>ROOT_SPAN>a>find")])).toBeNull();
  });

  it("finds the shared span when two flows reach it", () => {
    const at = (path: string) => ({ ...deltaRow("unused"), address: { kind: "call" as const, correlation: "r", boundary: "km", operation: "encrypt", span_path: path, recorded_event: 1, occurrence: 0 } });
    const parent = sharedParent([
      at("HTTP request>ROOT_SPAN>payments_confirm>core>raise_webhook>crypto>encrypt"),
      at("HTTP request>ROOT_SPAN>payments_retrieve>core>raise_webhook>send"),
    ]);
    expect(parent?.label).toBe("raise_webhook");
    expect(parent?.full.split("\n")).toHaveLength(2);
  });

  it("judges a span name that recurs on a path by its deepest occurrence", () => {
    const at = (path: string) => ({ ...deltaRow("unused"), address: { kind: "call" as const, correlation: "r", boundary: "km", operation: "encrypt", span_path: path, recorded_event: 1, occurrence: 0 } });
    // "wrap" is the root's child here, and again deeper: only the deeper one is shared below the root.
    const parent = sharedParent([at("HTTP request>wrap>a>wrap>x>encrypt"), at("HTTP request>wrap>b>wrap>y>encrypt")]);
    expect(parent?.label).toBe("wrap");
    expect(parent?.full).toBe("HTTP request › wrap › a › wrap\nHTTP request › wrap › b › wrap");
  });

  it("keeps ledger-published exact node anchors navigable when the optional execution graph is missing", () => {
    const c = call({ recorded: { span_path: "request>config", graph_node_id: 7 }, observed: { span_path: "request>config", graph_node_id: 12 } });
    const request = buildSpine([c], undefined, []).cases.find((entry) => entry.caseId === "request-a")!;
    expect(request.byNode.rec.get(7)?.calls[0].call).toBe(c);
    expect(request.byNode.rep.get(12)?.calls[0].call).toBe(c);
    expect(request.byNode.rec.has(12)).toBe(false);
  });

  it("explains argument findings without asserting that an origin executed", () => {
    const c = call({ kind: "value_diverged", origin: true, comparison: { version: 1, subject: "arguments", verdict: { kind: "diverged" } } });
    const html = renderToStaticMarkup(<ValueDiverged e={{ call: c, sides: ["rec", "rep"] }} />);
    expect(html).toContain("A recorded response can still be substituted when arguments differ");
    expect(html).not.toContain("declared <code>Execute");
    expect(html).not.toContain("so it really ran");
  });

  it("does not interpret a future call-comparison version as a supported subject", () => {
    const c = call({ kind: "value_diverged", origin: true, comparison: { version: 2, subject: "arguments", verdict: { kind: "diverged" } } });
    const html = renderToStaticMarkup(<ValueDiverged e={{ call: c, sides: ["rec", "rep"] }} />);
    expect(html).toContain("version 2 is not supported");
    expect(html).toContain("did not publish a supported comparison subject");
    expect(html).not.toContain("A recorded response can still be substituted");
  });

  it("decides each evidence fold from the story above and the finding's subject", () => {
    const args = { version: 1, subject: "arguments", verdict: { kind: "diverged" } } as const;
    const res = { version: 1, subject: "result", verdict: { kind: "diverged" } } as const;
    const served = call({ recorded: { args: {}, result: { ok: 1 } }, observed: { args: {} }, comparison: args });
    const both = call({ recorded: { args: {}, result: { ok: 1 } }, observed: { args: {}, result: { ok: 2 } }, comparison: res });
    const ctx = { argsInStory: false, hasStory: false, finding: true };
    expect(evidenceFolds(served, ctx)).toEqual({ args: "raw", argsOpen: true, result: "served", resultOpen: false });
    expect(evidenceFolds(served, { ...ctx, argsInStory: true, hasStory: true }).args).toBe("hidden");
    expect(evidenceFolds(served, { ...ctx, hasStory: true }).args).toBe("against");
    expect(evidenceFolds(both, ctx)).toEqual({ args: "raw", argsOpen: false, result: "diff", resultOpen: true });
    expect(evidenceFolds(call({ ...served, observed: { args: {}, result: null } }), ctx).result).toBe("served");
    // A refused call keeps its own branch; a result-subject fold with nothing replayed has no diff to open.
    expect(evidenceFolds(call({ ...served, stopped: true }), ctx).result).toBe("diff");
    expect(evidenceFolds(call({ ...served, comparison: res }), ctx).resultOpen).toBe(false);
    // Agreement opens nothing, and an unsupported comparison version names no subject.
    expect(evidenceFolds(both, { ...ctx, finding: false })).toMatchObject({ argsOpen: false, resultOpen: false });
    expect(evidenceFolds(call({ ...served, comparison: { ...args, version: 2 } }), ctx).argsOpen).toBe(false);
  });

  it("hides a card's arguments only for the tape rows the story actually shows", () => {
    const calls = [0, 1, 2, 3, 4, 5].map((n) => call({ source_event_global_sequence: n, recorded: { span_path: "request>send" }, observed: { span_path: "request>send" } }));
    const row = (n: number, m: DeltaRow["m"], bucket: DeltaRow["bucket"] = "changed"): DeltaRow => ({
      address: { kind: "call", correlation: "request-a", boundary: "api", operation: "send", span_path: "request>send", recorded_event: n, occurrence: 0 },
      bucket, m, y: { hash: "candidate-identity" }, blocking: true,
    });
    // The story shows four rows, PR changes first: the shared tape row at 0 sorts past them and is not shown.
    const at = { mark: "pr" as const, rows: [row(0, "tape", "inherited"), row(1, "tape"), row(2, { hash: "main" }), row(3, "tape"), row(4, "absent"), row(5, "tape")] };
    expect([...storyArgCalls(at, calls)]).toEqual([calls[1], calls[3]]);
    expect(storyArgCalls(undefined, calls).size).toBe(0);
  });

  it("opens the arguments finding and shows a served response instead of a diff against nothing", () => {
    const c = call({ kind: "value_diverged", recorded: { args: { a: 1 }, result: { status: "ok" } }, observed: { args: { a: 2 } }, comparison: { version: 1, subject: "arguments", verdict: { kind: "diverged" } } });
    const html = renderToStaticMarkup(<ValueDiverged e={{ call: c, sides: ["rec", "rep"] }} />);
    expect(html).toContain('<details class="evraw" open=""><summary>Raw captured arguments</summary>');
    expect(html).toContain('<details class="evraw"><summary>Recorded response (served to the replay)</summary>');
    expect(html).toContain("The replay served the recorded response; it captured none of its own.");
    expect(html).not.toContain("only recorded has this");
    const story = renderToStaticMarkup(<ValueDiverged e={{ call: c, sides: ["rec", "rep"] }} argsInStory hasStory />);
    expect(story).not.toContain("captured arguments");
    expect(story).not.toContain("full arguments, recorded and replayed");
    const mainDiffered = renderToStaticMarkup(<ValueDiverged e={{ call: c, sides: ["rec", "rep"] }} hasStory />);
    expect(mainDiffered).toContain("<summary>Arguments against the recording</summary>");
  });

  it("opens the result fold when the finding is about a result both sides returned", () => {
    const c = call({ kind: "value_diverged", recorded: { args: {}, result: { n: 1 } }, observed: { args: {}, result: { n: 2 } }, comparison: { version: 1, subject: "result", verdict: { kind: "diverged" } } });
    const html = renderToStaticMarkup(<ValueDiverged e={{ call: c, sides: ["rec", "rep"] }} />);
    expect(html).toContain('<details class="evraw" open=""><summary>Raw captured result</summary>');
    expect(html).toContain('<details class="evraw"><summary>Raw captured arguments</summary>');
    expect(html).not.toContain("served to the replay");
  });

  it("keeps a matched call's folds closed, without the story's arguments or a diff against nothing", () => {
    const c = call({ recorded: { args: { a: 1 }, result: { status: "ok" } }, observed: { args: { a: 1 } } });
    const html = renderToStaticMarkup(<Matched e={{ call: c, sides: ["rec", "rep"] }} argsInStory hasStory />);
    expect(html).not.toContain("open=");
    expect(html).not.toContain("captured arguments");
    expect(html).toContain("Recorded response (served to the replay)");
    expect(html).not.toContain("only recorded has this");
  });

  it("keeps failed and zero-request fidelity guards expanded while folding ordinary tape drift", () => {
    const run = { run_id: "candidate", state: "completed", mode: "replay", params: {}, scorecard: scorecard([], { summary: { total_correlations: 11, matched_correlations: 0, http_status_mismatches: 0, http_body_mismatches: 0, side_effect_divergences: 3, resolved_by_rank: {} }, verdict: { pass: false, inconclusive: false, reason: "recording drift" } }) } as RunRow;
    const html = renderToStaticMarkup(<RecordingFidelity run={run} result={resultOf(run)} paired />);
    expect(html).toContain("<details");
    expect(html).toContain("0 of 11 requests match it");
    for (const guarded of [{ ...run, state: "failed", failure: { message: "candidate crashed" } }, { ...run, scorecard: scorecard([],{ summary: { ...run.scorecard!.summary, total_correlations: 0 } }) }]) {
      const guardedHtml = renderToStaticMarkup(<RecordingFidelity run={guarded} result={resultOf(guarded)} paired />);
      expect(guardedHtml).not.toContain("<details");
      expect(guardedHtml).toContain("Recording fidelity");
    }
  });
});

describe("opening a finding", () => {
  it("opens the call-graph fold even after the reader collapsed it", () => {
    class Details { open = false; scrolled = false; scrollIntoView() { this.scrolled = true; } addEventListener() {} }
    const fold = new Details();
    vi.stubGlobal("HTMLDetailsElement", Details);
    vi.stubGlobal("document", { getElementById: (id: string) => (id === "execution" ? fold : null) });
    try {
      revealExecution(true);
      expect(fold).toMatchObject({ open: true, scrolled: true });
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe("failure banner lead", () => {
  it("keeps a short message whole", () => {
    expect(failureLead("job failed — candidate exit 1")).toEqual({ lead: "job failed — candidate exit 1", firstError: null, rest: null });
  });
  it("leads a long message with its first sentence and surfaces the crash's own error", () => {
    const text = "Candidate crashed: exit 101, restarted 2×; the run stopped before scoring. Pod example-pod restarted its candidate container. A restarted container comes back cold, so the rest of the replay would diverge at boundaries the candidate never touched. First error: thread 'main' panicked at config: missing field";
    const r = failureLead(text);
    expect(r.lead).toBe("Candidate crashed: exit 101, restarted 2×; the run stopped before scoring.");
    expect(r.firstError).toBe("First error: thread 'main' panicked at config: missing field");
    expect(text.startsWith(r.lead)).toBe(true);
  });
  it("splits the orchestrator's crash wording after its cause", () => {
    const text = "Candidate container crashed (Error, exit 101), restarted 2×; the run stopped before scoring. Pod example-pod: container 'candidate' restarted 2 time(s) during the run (last exit: Error, code 101). A restarted container comes back COLD. Failing the run rather than scoring those divergences. First error: thread 'main' panicked at src/config.rs:10:5: missing field `x`";
    const r = failureLead(text);
    expect(r.lead).toBe("Candidate container crashed (Error, exit 101), restarted 2×; the run stopped before scoring.");
    expect(r.firstError).toBe("First error: thread 'main' panicked at src/config.rs:10:5: missing field `x`");
  });
  it("does not end the lead at a colon inside the first sentence", () => {
    const text = "pod example-pod: container 'candidate' restarted 2 time(s) during the run (last exit: Error, code 101). A restarted container comes back COLD — its in-process state is empty, so the rest of the replay would diverge. Failing the run rather than scoring those divergences";
    expect(failureLead(text).lead).toBe("pod example-pod: container 'candidate' restarted 2 time(s) during the run (last exit: Error, code 101).");
  });
});
