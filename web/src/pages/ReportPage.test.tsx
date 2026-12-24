import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { Delta, DeltaRow, DeltaResponse, RunRow } from "../lib/api";
import { AlreadyOnMain, WhatChanged } from "../components/PrReport";
import ReportPage, { AllFindings } from "./ReportPage";

// What the page leads with, in the states where the comparison with main and
// the run's own result could disagree, and where a read failed or is still
// out. Rendered from a seeded cache; an unseeded read is a pending one.

// The router uses layout effects, and React warns about each one outside a browser.
beforeAll(() => {
  vi.stubGlobal("window", { location: { origin: "http://dashboard" } });
  vi.stubGlobal("localStorage", { getItem: () => null });
  const error = console.error;
  vi.spyOn(console, "error").mockImplementation((...args) => { if (!String(args[0]).includes("useLayoutEffect")) error(...args); });
});
afterAll(() => { vi.restoreAllMocks(); vi.unstubAllGlobals(); });

const judged = { pass: true, inconclusive: false, reason: "r" };
const row = (correlation: string, over: Partial<DeltaRow> = {}): DeltaRow => ({
  address: { kind: "call", correlation, boundary: "km", operation: "encrypt", span_path: "request>root>webhook>encrypt", recorded_event: 1, occurrence: 0 },
  bucket: "introduced", m: "tape", y: { hash: "pr" }, blocking: true, ...over,
});
const body = (correlation: string, over: Partial<DeltaRow> = {}): DeltaRow =>
  row(correlation, { address: { kind: "body", correlation, request_sequence: 0, json_path: "$.a" }, ...over });
const inherited: Partial<DeltaRow> = { bucket: "inherited", m: { hash: "x" }, y: { hash: "x" }, blocking: false };
const delta = (rows: DeltaRow[] = [], pass = true): Delta => ({
  m_run: "main", y_run: "pr", canon_version: 1, verdict: { pass, introduced: 0, changed: 0, inherited: 0, resolved: 0, reason: "r" },
  buckets: {}, lanes: [], rows, clean: 0, covered_correlations: 10, uncovered: { m_only: [], y_only: [], addresses: 0 }, tape: "t",
  sides: { m: { run: "main", tape_verdict: judged, candidate: null }, y: { run: "pr", tape_verdict: judged, candidate: null } },
});
const run = (state: string, verdict: { pass: boolean; inconclusive: boolean; reason: string }, against: string | null = "main") => ({
  run_id: "pr", mode: "replay", recording_id: "tape", candidate: { kind: "image", image: "i" }, candidate_sha256: null,
  params: { mode: "replay", candidate_spec: { kind: "image", image: "i" }, delta_against: against, github: { repo: "o/r", pr_number: 7, head_sha: "abcdef0" } },
  state, verdict: null, failure: state === "failed" ? { stage: "s", message: "the pod was lost" } : null, expectation: null, created_by: "t",
  created_at: "2026-12-01T08:00:00Z", started_at: null, finished_at: null,
  scorecard: { verdict, summary: { total_correlations: 10, matched_correlations: 9, resolved_by_rank: {} }, boundaries: {}, correlations: [] },
});

function client(seed: Record<string, unknown>, failed: string[] = []) {
  // A failed read stays failed, as it does on a page already open.
  const qc = new QueryClient({ defaultOptions: { queries: { retryOnMount: false } } });
  for (const [key, data] of Object.entries(seed)) qc.setQueryData(key.split("|"), data);
  for (const key of failed) {
    const q = qc.getQueryCache().build(qc, { queryKey: key.split("|") });
    q.setState({ status: "error", error: new Error("read failed"), fetchStatus: "idle" });
  }
  return qc;
}
const wrap = (qc: QueryClient, el: React.ReactNode) => renderToStaticMarkup(<QueryClientProvider client={qc}><MemoryRouter>{el}</MemoryRouter></QueryClientProvider>);
function page(state: string, verdict = judged, d?: DeltaResponse, failed: string[] = [], more: Record<string, unknown> = {}) {
  return visit(client({ "run|pr": run(state, verdict), ...(d ? { "delta|pr|main": d } : {}), ...more }, failed));
}
function visit(qc: QueryClient, url = "/r/pr") {
  return renderToStaticMarkup(<QueryClientProvider client={qc}><MemoryRouter initialEntries={[url]}><Routes><Route path="/r/:runId" element={<ReportPage />} /></Routes></MemoryRouter></QueryClientProvider>);
}
const refused = { unavailable: "main never published its ledger", unavailable_kind: "refused" } as DeltaResponse;
const pending = { unavailable: "main is still being scored", unavailable_kind: "pending" } as DeltaResponse;

describe("what the report leads with", () => {
  it("never lets a comparison speak for a run that failed", () => {
    const html = page("failed", judged, delta());
    expect(html).toContain("the run did not complete");
    expect(html).toContain("the pod was lost");
    expect(html).not.toContain("behaves the same as main");
  });
  it("leads with the comparison when there is one, and gives the run's own result when there can't be", () => {
    const own = "Recording fidelity</h2>";
    expect(page("completed", judged, delta())).toContain("behaves the same as main");
    expect(page("completed", judged, delta())).not.toContain(own);
    expect(page("completed", judged, refused)).toContain(own);
    expect(page("completed", judged, undefined, ["delta|pr|main"])).toContain(own);
    // Main is still being scored: its comparison is coming, unless this run could not be judged at all.
    expect(page("completed", judged, pending)).not.toContain(own);
    expect(page("completed", { pass: false, inconclusive: true, reason: "seed gap" }, pending)).toContain(own);
  });
  it("waits, rather than breaks, while the comparison has not been read", () => {
    expect(page("completed")).toContain("Comparing with main");
  });
  it("gives no count of findings it has not read", () => {
    // Without a baseline the section that holds the findings starts open.
    const note = (seed: Record<string, unknown>, failed: string[] = []) => page("completed", judged, undefined, failed, { "run|pr": run("completed", judged, null), ...seed });
    expect(note({})).toContain('<span class="note">still reading</span>');
    expect(note({}, ["calls|pr"])).toContain('<span class="note">could not be read</span>');
    expect(note({ "calls|pr": [] }, ["httpdiffs|pr"])).toContain("at least 0 findings");
    expect(note({ "calls|pr": [], "httpdiffs|pr": [] })).toContain('<span class="note">0 findings');
  });
});

describe("the acknowledge line", () => {
  const waiting = 'class="ack-line"><span class="skel"';
  it("waits for the read, and goes away when the run names no pull request to acknowledge on", () => {
    const d = delta([row("a")], false);
    expect(page("completed", judged, d)).toContain(waiting);
    expect(page("completed", judged, d, [], { "acks|pr": null })).not.toContain(waiting);
  });
});

describe("what changed, while main's responses are out", () => {
  const d = delta([body("a")], false);
  const diffs = [{ correlation_id: "a", request_sequence: 0, request_path: "/p", status_baseline: 200, status_candidate: 200, status_match: true, body_diff: [], baseline_body: {}, candidate_body: {} }];
  const show = (seed: Record<string, unknown>, failed: string[] = []) => wrap(client(seed, failed), <WhatChanged d={d} runId="pr" against="main" />);
  it("does not call main's values unpublished before they are read", () => {
    expect(show({ "httpdiffs|pr": diffs })).not.toContain("not published");
    expect(show({ "httpdiffs|pr": diffs })).toContain("Reading what differs");
    expect(show({ "httpdiffs|pr": diffs }, ["httpdiffs|main"])).toContain("responses could not be read, so its values are missing");
  });
});

describe("what already differs on main", () => {
  const show = (d: Delta) => wrap(new QueryClient(), <AlreadyOnMain d={d} runId="pr" against="main" />);
  it("counts a request that this PR also changes, and shows nothing when nothing is shared", () => {
    expect(show(delta([row("a"), row("a", inherited), row("b", inherited)], false))).toContain("2 of 10 requests");
    expect(show(delta([row("a", { bucket: "changed", m: { hash: "x" } })], false))).toBe("");
  });
});

describe("what the page downloads", () => {
  // Nothing is fetched outside a browser, but every read a page mounts is in
  // the cache with whether it was allowed to run.
  const asked = (qc: QueryClient) =>
    qc.getQueryCache().getAll().filter((q) => (q.options as { enabled?: boolean }).enabled !== false && q.state.data === undefined).map((q) => q.queryKey.join("|"));
  const reads = (d: DeltaResponse | undefined, url?: string, against: string | null = "main") => {
    const qc = client({ "run|pr": run("completed", judged, against), ...(d ? { "delta|pr|main": d } : {}) });
    visit(qc, url);
    return asked(qc).filter((k) => /^(calls|charged-calls|graph)\|/.test(k));
  };
  const movedOnMain = row("a", { bucket: "changed", m: { hash: "x" } });

  it("reads only the calls charged to the PR, and main's only when main moved one too", () => {
    expect(reads(delta([row("a")], false))).toEqual(["charged-calls|pr|main|y"]);
    expect(reads(delta([movedOnMain], false))).toEqual(["charged-calls|pr|main|y", "charged-calls|pr|main|m"]);
  });
  it("reads no calls when the PR is charged with none, or has no comparison yet", () => {
    expect(reads(delta())).toEqual([]);
    expect(reads(delta([row("b", inherited), row("c", { bucket: "resolved", m: { hash: "x" }, y: "tape", blocking: false })]))).toEqual([]);
    expect(reads(undefined)).toEqual([]);
    expect(reads(pending)).toEqual([]);
    expect(reads(refused)).toEqual([]);
  });
  it("reads every call when the execution view is open: by a link into it, or on a run with no baseline", () => {
    expect(reads(delta([row("a")], false), "/r/pr?case=a")).toEqual(expect.arrayContaining(["calls|pr", "graph|pr"]));
    expect(reads(undefined, undefined, null)).toEqual(expect.arrayContaining(["calls|pr", "graph|pr"]));
  });
  it("does not take the charged calls for the whole list", () => {
    const show = (seed: Record<string, unknown>) => {
      const qc = client(seed);
      const html = wrap(qc, <AllFindings run={run("completed", judged) as unknown as RunRow} eager={false} onOpen={() => {}} />);
      return { html, asked: asked(qc) };
    };
    const unread = show({ "charged-calls|pr|main|y": [], "httpdiffs|pr": [] });
    expect(unread.asked).toEqual([]);
    expect(unread.html).toContain('<span class="note">before main is taken into account</span>');
    expect(show({ "calls|pr": [], "httpdiffs|pr": [] }).html).toContain("0 findings, before main");
  });
});
