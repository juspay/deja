import { describe, expect, it } from "vitest";
import type { CallRecord, ChangeCoverage, ChangeReach, Delta, DeltaRow, RunSummaryRow } from "./api";
import { alreadyOnMain, callGroups, groupDetail, indexCalls, needsMainCalls, reachLine, titleOf, verdictOf } from "./prReport";
import { namedBinds } from "./sqlbinds";

const callRow = (correlation: string, over: Partial<DeltaRow> = {}, operation = "encrypt"): DeltaRow => ({
  address: { kind: "call", correlation, boundary: "km", operation, span_path: `request>root>webhook>${operation}`, recorded_event: 1, occurrence: 0 },
  bucket: "introduced", m: "tape", y: { hash: "pr" }, blocking: true, ...over,
});
const statusRow = (correlation: string, over: Partial<DeltaRow> = {}): DeltaRow => ({
  address: { kind: "status", correlation, request_sequence: 0 }, bucket: "introduced", m: "tape", y: { hash: "pr" }, blocking: true, ...over,
});
const delta = (rows: DeltaRow[], pass: boolean, over: Partial<Delta> = {}): Delta => ({
  m_run: "main", y_run: "pr", canon_version: 1,
  verdict: { pass, introduced: 0, changed: 0, inherited: 0, resolved: 0, reason: "the scorer's reason" },
  buckets: {}, lanes: [], rows, clean: 0, covered_correlations: 100, uncovered: { m_only: [], y_only: [], addresses: 0 },
  tape: "t", sides: { m: { run: "main", tape_verdict: judged, candidate: null }, y: { run: "pr", tape_verdict: judged, candidate: null } }, ...over,
});
const judged = { pass: true, inconclusive: false, reason: "r" };
const call = (correlation: string, recorded: unknown, observed: unknown): CallRecord => ({
  correlation_id: correlation, source_event_global_sequence: 1, boundary: "km", trait_name: "T", method_name: "encrypt", kind: "value_diverged", blocking: true,
  recorded: { args: recorded, span_path: "request>root>webhook>encrypt" }, observed: { args: observed, span_path: "request>root>webhook>encrypt" },
});
const run = (label?: string, pr?: number) => ({ run_id: "run-1", params: { mode: "replay", candidate_spec: { kind: "image", image: "i" }, label, github: pr ? { repo: "o/r", pr_number: pr, head_sha: "abcdef0" } : undefined } }) as unknown as RunSummaryRow;

describe("the page title", () => {
  it.each([
    ["PR #15717 · feat(core): add a field", { title: "feat(core): add a field", queue: false }],
    ["MQ · PR #3108 · fix(x): a · b", { title: "fix(x): a · b", queue: true }],
    ["PR #12", { title: "PR #12", queue: false }],
    ["main at abc, merge-base of PR #12", { title: "main at abc, merge-base of PR #12", queue: false }],
  ])("reads %s", (label, want) => expect(titleOf(run(label))).toEqual(want));
  it("falls back to the pull request, then the run id", () => {
    expect(titleOf(run(undefined, 7)).title).toBe("PR #7");
    expect(titleOf(run()).title).toBe("run-1");
  });
});

describe("the verdict sentence", () => {
  it("says same as main only when no row separates the two runs", () => {
    expect(verdictOf(delta([callRow("a", { bucket: "inherited", m: { hash: "x" }, y: { hash: "x" } })], true)))
      .toEqual({ tone: "same", title: "This PR behaves the same as main on all 100 requests", detail: null });
    for (const r of [callRow("a", { blocking: false }), callRow("a", { bucket: "resolved", m: { hash: "x" }, y: "tape", blocking: false })])
      expect(verdictOf(delta([r], true)).title).not.toContain("same as main");
  });
  it("counts calls once however many requests make them, and says when responses are untouched", () => {
    const v = verdictOf(delta([callRow("a"), callRow("b"), callRow("a", {}, "send")], false));
    expect(v).toEqual({ tone: "review", title: "This PR changes 2 calls, on 2 of 100 requests", detail: "Responses to callers are the same as on main." });
  });
  it("never claims untouched responses when one changed or came back", () => {
    expect(verdictOf(delta([callRow("a"), statusRow("a")], false))).toEqual({ tone: "review", title: "This PR changes 1 call and 1 response, on 1 of 100 requests", detail: null });
    expect(verdictOf(delta([callRow("a"), statusRow("b", { bucket: "resolved", blocking: false })], false)).detail).toBeNull();
  });
  it("keeps an acknowledged change apart from an unchanged run", () => {
    const d = delta([callRow("a")], false);
    d.verdict.effective = "acknowledged";
    expect(verdictOf(d).tone).toBe("accepted");
    expect(verdictOf(d).title).toContain("changes 1 call");
  });
  it("claims nothing when a side could not be judged or nothing was compared", () => {
    for (const side of ["m", "y"] as const) {
      const d = delta([], true);
      d.sides[side].tape_verdict = { pass: false, inconclusive: true, reason: "seed gap" };
      expect(verdictOf(d)).toMatchObject({ tone: "unknown", detail: expect.stringContaining("seed gap") });
      d.sides[side].tape_verdict = null;
      expect(verdictOf(d).detail).toContain("is missing");
    }
    expect(verdictOf(delta([], true, { covered_correlations: 0 })).tone).toBe("unknown");
  });
  it("names the requests only one run drove", () => {
    const v = verdictOf(delta([], true, { covered_correlations: 97, uncovered: { m_only: ["x"], y_only: ["y", "z"], addresses: 9 } }));
    expect(v.title).toBe("This PR behaves the same as main on all 97 requests both ran");
    expect(v.detail).toContain("3 requests ran on only one side");
  });
  it("falls back to the scorer's reason when it fails a run with no blocking row", () => {
    expect(verdictOf(delta([], false))).toMatchObject({ tone: "review", detail: "the scorer's reason" });
  });
  it("counts only what blocks in the title, on the requests it blocks", () => {
    const v = verdictOf(delta([callRow("a"), callRow("b", { blocking: false }, "send"), callRow("c", { bucket: "inherited", m: { hash: "x" }, y: { hash: "x" }, blocking: false }, "get")], false));
    expect(v.title).toBe("This PR changes 1 call, on 1 of 100 requests");
  });
  it("says a call matches the recording again only when it does", () => {
    const resolved = (over: Partial<DeltaRow>) => verdictOf(delta([callRow("a", { bucket: "resolved_omission", m: "absent", blocking: false, ...over })], true)).detail;
    expect(resolved({ y: "tape" })).toBe("On 1 of 100 requests, it matches the recording again where main doesn't.");
    expect(resolved({ y: { hash: "other" } })).toBe("On 1 of 100 requests, it makes a call main leaves out, but not as recorded.");
  });
  it("counts drift already on main in requests, not rows", () => {
    const inherited = { bucket: "inherited" as const, m: { hash: "x" }, y: { hash: "x" } };
    expect(alreadyOnMain(delta([callRow("a", inherited), statusRow("a", inherited), callRow("b", inherited)], true))).toBe(2);
  });
});

describe("what a changed call says", () => {
  const detail = (rows: DeltaRow[], pr: CallRecord[], main?: CallRecord[]) => groupDetail(callGroups(rows)[0], indexCalls(pr), main && indexCalls(main));

  it("lists an added field once when the body is captured as text and as JSON", () => {
    const body = (x: object) => ({ body: { json: x, text: JSON.stringify(x) } });
    const d = detail([callRow("a"), callRow("b")], ["a", "b"].map((id) => call(id, body({ meta: { x: 1 } }), body({ meta: { x: 1, skip: null } }))));
    expect(d.fields).toMatchObject([{ kind: "added", label: "meta.skip", value: "null", requests: 2 }]);
    expect(d.fields[0].paths).toHaveLength(2);
  });
  it("names a header, never its value", () => {
    const headers = (v: string) => ({ headers: [{ key: "x-signature", value: v }] });
    expect(detail([callRow("a")], [call("a", headers("one"), headers("two"))]).fields).toEqual([{ kind: "changed", label: "header x-signature", paths: ["headers[0].value"], requests: 1, value: undefined }]);
  });
  it("shows no value for an added string or number, which may be a secret", () => {
    for (const v of ["s3cret", 998877]) expect(detail([callRow("a")], [call("a", { k: 1 }, { k: 1, token: v })]).fields[0]).toMatchObject({ label: "token", value: undefined });
  });
  it("hides a map key that is itself data, in the label and in the full path", () => {
    for (const key of ["jo.doe@example.com", "4111111111111111", "k".repeat(80)]) {
      const [f] = detail([callRow("a")], [call("a", { by: {} }, { by: { [key]: true } })]).fields;
      expect(JSON.stringify(f)).not.toContain(key);
      expect(JSON.stringify(f)).not.toContain("doe");
      expect(f.label).toContain("…");
    }
    expect(detail([callRow("a")], [call("a", {}, { meta: { skip_call_to_cau: null } })]).fields[0].label).toBe("meta");
  });
  it("names a removed field, and gives a value only when every request has the same one", () => {
    expect(detail([callRow("a")], [call("a", { a: 1, b: null }, { a: 1 })]).fields).toMatchObject([{ kind: "removed", label: "b", value: "null" }]);
    expect(detail([callRow("a"), callRow("b")], [call("a", {}, { x: true }), call("b", {}, { x: false })]).fields).toMatchObject([{ label: "x", requests: 2, value: undefined }]);
  });
  it("compares results when that is what the scorer compared", () => {
    const c = call("a", { arg: 1 }, { arg: 2 });
    c.comparison = { version: 1, subject: "result", verdict: { kind: "diverged" } };
    c.recorded!.result = { status: 1 };
    c.observed!.result = { status: 2 };
    expect(detail([callRow("a")], [c]).fields.map((f) => f.label)).toEqual(["status"]);
  });
  it("survives captured data built to break it, and says which call it can't show", () => {
    const headers = (v: string) => ({ headers: [["constructor", v], ["__proto__", v]] });
    expect(detail([callRow("a")], [call("a", headers("1"), headers("2"))]).fields).toHaveLength(2);
    // Deep enough to hang a walk that rereads the rest at every level.
    const nested = (leaf: number, levels: number) => { let v: unknown = leaf; for (let i = 0; i < levels; i++) v = { v }; return v; };
    expect(detail([callRow("a")], [call("a", nested(1, 2_000), nested(2, 2_000))]).fields).toHaveLength(1);
    // A browser that cannot read it at all throws instead.
    const unreadable = { toJSON() { throw new RangeError("Maximum call stack size exceeded"); } };
    expect(detail([callRow("a")], [call("a", { v: 1 }, unreadable)])).toMatchObject({ fields: [], unread: 1 });
  });
  it("compares with main's own call where main also moved, not with the recording", () => {
    const row = callRow("a", { bucket: "changed", m: { hash: "main" } });
    expect(needsMainCalls([row])).toBe(true);
    expect(needsMainCalls([callRow("a")])).toBe(false);
    const pr = [call("a", { token: 1, x: 1 }, { token: 2, x: 9 })];
    expect(detail([row], pr, [call("a", { token: 1, x: 1 }, { token: 2, x: 1 })]).fields.map((f) => f.label)).toEqual(["x"]);
    // Main's calls missing: say so rather than show the recording's differences as the PR's.
    expect(detail([row], pr)).toMatchObject({ fields: [], unread: 1 });
  });
  it("tells a new call and a dropped one from a changed one", () => {
    expect(detail([callRow("a", { m: "absent" }), callRow("b", { y: "absent" })], [])).toEqual({ fields: [], added: 1, dropped: 1, replaced: 0, unread: 0 });
  });
  it("compares one dropped and one new call at the same place, but never guesses among several", () => {
    const dropped = callRow("a", { y: "absent" });
    const added = callRow("a", { m: "absent" });
    if (added.address.kind === "call") delete added.address.recorded_event;
    const { observed: _o, ...omitted } = call("a", { sql: "x", n: 1 }, null);
    const { recorded: _r, source_event_global_sequence: _s, ...novel } = call("a", null, { sql: "y", n: 1 });
    const pr = [{ ...omitted, kind: "omitted" }, { ...novel, kind: "novel" }] as CallRecord[];
    expect(detail([dropped, added], pr)).toMatchObject({ replaced: 1, added: 0, dropped: 0, fields: [{ kind: "changed", label: "sql" }] });
    expect(detail([dropped, added, added], pr)).toMatchObject({ replaced: 0, added: 1, dropped: 1, fields: [] });
  });
});

describe("a database call", () => {
  const db = (sql: string, ...values: unknown[]) => ({ table: "t", sql, inputs: { binds: Object.fromEntries(values.map((v, i) => [`$${i + 1}`, v])) } });
  it("names binds by column, and leaves a bind it cannot name alone", () => {
    expect(namedBinds(db('INSERT INTO "t" ("id", "created", "status") VALUES ($1, DEFAULT, $2)', 7, "ok"))).toEqual({ id: 7, status: "ok" });
    expect(namedBinds(db('UPDATE "t" SET "status" = $1, "n" = $2 WHERE ("t"."status" = $3)', "ok", 1, "new"))).toEqual({ status: "ok", n: 1, "where status": "new" });
    expect(namedBinds(db('SELECT lower($1)', 5))).toEqual({ $1: 5 });
    expect(namedBinds(db('INSERT INTO "t" ("id", "s") VALUES ($1, $2), ($3, DEFAULT)', 1, "x", 2))).toEqual({ id: 1, s: "x", "id (2)": 2 });
    expect(namedBinds({ key: "x" })).toBeNull();
  });
  it.each([
    ['UPDATE "t" SET "s" = $1 WHERE ("t"."id" = ANY($2))', ["ok", [7]], 'UPDATE "t" SET "e" = $1, "s" = $2 WHERE ("t"."id" = ANY($3))', [null, "ok", [7]], "e"],
    ['SELECT 1 FROM "t" WHERE (("t"."at" >= $1) AND ("t"."at" <= $2)) LIMIT $3', [1, 2, 50], 'SELECT 1 FROM "t" WHERE ((("t"."m" = $1) AND ("t"."at" >= $2)) AND ("t"."at" <= $3)) LIMIT $4', [null, 1, 2, 50], "where m"],
  ])("shows one added name however the binds after it are used: %s", (was, wasBinds, now, nowBinds, added) => {
    const d = groupDetail(callGroups([callRow("a")])[0], indexCalls([call("a", db(was as string, ...(wasBinds as unknown[])), db(now as string, ...(nowBinds as unknown[])))]), undefined);
    expect(d.fields.map((f) => [f.kind, f.label])).toEqual([["added", added]]);
  });
  it("shows one added column, not every bind it renumbered", () => {
    const before = db('UPDATE "t" SET "status" = $1 WHERE ("t"."id" = $2)', "ok", 7);
    const after = db('UPDATE "t" SET "error" = $1, "status" = $2 WHERE ("t"."id" = $3)', null, "ok", 7);
    const d = groupDetail(callGroups([callRow("a")])[0], indexCalls([call("a", before, after)]), undefined);
    expect(d.table).toBe("t");
    expect(d.fields.map((f) => [f.kind, f.label, f.value])).toEqual([["added", "error", "null"]]);
  });
});

describe("whether the changed code ran", () => {
  const cov = (reach: ChangeReach[], never_ran: number, unproven: number, caveats: string[] = []) =>
    ({ system: "s", repo: "r", base_ref: "main", merge_base: "a", head: "b", driven_requests: 1, items: reach.map((r) => ({ path: "p", item: "i", lines: "1", reach: r, why: "" })), never_ran, unproven, caveats }) as ChangeCoverage;
  it("warns only when some of it is known not to have run", () => {
    expect(reachLine(cov(["not_exercised", "unknown", "exercised"], 1, 1))).toMatchObject({ warn: true, text: "Of 3 changed items, 1 ran, 1 never ran and 1 can't be confirmed." });
    expect(reachLine(cov(["unknown"], 0, 1))).toMatchObject({ warn: false, text: "Whether the 1 changed item ran can't be confirmed." });
    expect(reachLine(cov(["not_exercised"], 1, 0))).toMatchObject({ warn: true, lead: "The 1 changed item never ran." });
    expect(reachLine(cov(["unknown", "unknown", "exercised"], 0, 2))).toMatchObject({ warn: false, text: "Of 3 changed items, 1 ran and 2 can't be confirmed." });
    expect(reachLine(cov(["exercised", "exercised"], 0, 0))).toMatchObject({ warn: false, text: "All 2 changed items ran." });
  });
  it("says why when there is nothing to assess, or it could not be read", () => {
    expect(reachLine(cov([], 0, 0, ["no Rust source changed"]))?.text).toBe("No Rust source changed.");
    expect(reachLine({ unavailable: "no merge base" })?.text).toContain("no merge base");
    expect(reachLine(undefined, new Error("x"))?.text).toContain("could not be read");
    expect(reachLine(undefined)).toBeNull();
  });
});
