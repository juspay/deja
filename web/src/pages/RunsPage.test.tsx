import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useQuery } from "@tanstack/react-query";
import { api, type RunSummaryRow } from "../lib/api";
import RunsPage from "./RunsPage";
import { dayOf, groupRuns, outcomeOf, withNewest, withOlder } from "../lib/runlist";
import { resultOf } from "../lib/result";

const client = vi.hoisted(() => ({ getQueryData: (): unknown => undefined }));
const older = vi.hoisted(() => ({ isPending: false, isError: false, mutate: () => {}, reset: () => {} }));
vi.mock("@tanstack/react-query", () => ({ useQuery: vi.fn(), useQueryClient: () => client, useMutation: () => older }));
vi.mock("../lib/systems", () => ({ useSystems: () => ({ all: [{ name: "example-system" }] }) }));
vi.mock("../components/KillRun", () => ({ KillRun: () => null }));

const row: RunSummaryRow = {
  run_id: "older-candidate", mode: "replay", recording_id: "tape",
  candidate: { kind: "repo_sha", repo: "example/repo", sha: "abc123" },
  candidate_sha256: null, params: { candidate_spec: { kind: "repo_sha", repo: "example/repo", sha: "abc123" }, delta_against: "exact-baseline" },
  state: "completed", verdict: "fail", delta_verdict: "pass",
  scorecard_digest: { pass: false, inconclusive: false, reason: "shared drift", total_correlations: 100, matched_correlations: 93 },
  failure: null, expectation: null, created_by: "test", created_at: "2026-11-24T08:00:00Z", started_at: null, finished_at: null,
};

const baseline: RunSummaryRow = { ...row, run_id: "exact-baseline", delta_verdict: null, params: { ...row.params, label: "main at 1234567890", purpose: "baseline", delta_against: undefined } };
const pr = (run_id: string, over: Partial<RunSummaryRow> = {}, label = "PR #7 · fix(core): a title"): RunSummaryRow =>
  ({ ...row, run_id, params: { ...row.params, label, github: { repo: "o/r", pr_number: 7, head_sha: "abcdef0123456" } }, ...over });
const loaded = (rows: RunSummaryRow[], next_cursor: string | null = null) =>
  vi.mocked(useQuery).mockReturnValue({ data: { rows, next_cursor }, isLoading: false } as never);

function render(path = "/runs") {
  return renderToStaticMarkup(<MemoryRouter initialEntries={[path]}><RunsPage /></MemoryRouter>);
}
const rowsIn = (html: string) => html.match(/<div class="rr /g)?.length ?? 0;

afterEach(() => vi.unstubAllGlobals());

describe("the runs list", () => {
  it("asks the server for the scope and search, and offers older runs", () => {
    loaded([row], "next-position");
    const html = render("/runs?system=example-system&q=needle");
    // Search and results work inside the chosen system.
    expect(html).toMatch(/aria-pressed="true">example-system<.*placeholder="Search example-system runs/s);
    // The search was applied by the server; this row need not contain the query.
    expect(html).toContain("/r/older-candidate");
    expect(html).toContain("Load older runs");
    expect(html).not.toContain("every run");
    expect(vi.mocked(useQuery).mock.calls.at(-1)![0].queryKey).toEqual(["runs", "list", { system: "example-system", q: "needle", limit: 50 }]);
    loaded([row]);
    expect(render()).toContain("every run");
  });

  it("says when older runs are loading, or could not be, with a way to retry", () => {
    loaded([row], "next-position");
    older.isPending = true;
    expect(render()).toContain("Loading older runs");
    older.isPending = false;
    older.isError = true;
    expect(render()).toMatch(/Could not load older runs.*Try again/);
    older.isError = false;
  });

  it("keeps search and filters while the first runs load, with no counts", () => {
    vi.mocked(useQuery).mockReturnValue({ data: undefined, isLoading: true } as never);
    const html = render();
    expect(html).toContain('aria-label="search run history"');
    expect(html).toMatch(/aria-busy="true">.*loading matching history.*skel-run/s);
    expect(html).toContain("To review</button>");
    expect(html).not.toContain("Load older runs");
  });

  it("leads with the pull request's title, and says its result, commit and number", () => {
    loaded([pr("a", { delta_verdict: "fail" })]);
    const html = render();
    expect(html).toMatch(/class="rr-title"[^>]*>fix\(core\): a title<\/a>/);
    expect(html).toContain('href="https://github.com/o/r/pull/7"');
    expect(html).toContain("abcdef0123");
    expect(html).toContain("Changes to review");
    // The recording comparison stays separate from the result, and reachable.
    expect(html).toContain("against the recording: 7 of 100 recorded requests did not reproduce (shared drift)");
  });

  it("filters and counts by each row's newest run", () => {
    loaded([pr("new", { delta_verdict: "pass" }), pr("old", { delta_verdict: "fail" }), { ...row, run_id: "died", state: "failed", failure: { message: "the pod was lost" } }]);
    const all = render();
    expect(rowsIn(all)).toBe(2);
    // Zero is not claimed: older runs were not read.
    expect(all).toContain("To review</button>");
    expect(all).toContain("No result <b>1</b>");
    const none = render("/runs?show=none");
    expect(rowsIn(none)).toBe(1);
    expect(none).toContain("the pod was lost");
  });

  it("has the server find a result, and says there is none only once nothing is left to read", () => {
    const asked = () => (vi.mocked(useQuery).mock.calls.at(-1)![0].queryKey as unknown[])[2];
    loaded([]);
    expect(render("/runs?show=review")).toContain("No runs with this result.");
    expect(asked()).toEqual({ system: "", q: "", limit: 50, result: "review", main: false });
    render("/runs?show=none&baselines=rows&system=example-system");
    expect(asked()).toMatchObject({ system: "example-system", result: "none", main: true });
    // A word that is no filter is not sent, and hides nothing.
    render("/runs?show=anything");
    expect(asked()).toEqual({ system: "", q: "", limit: 50 });
    loaded([row], "next-position");
    expect(render("/runs?show=review")).not.toContain("No runs with this result.");
    loaded([pr("a", { delta_verdict: "fail" })]);
    expect(render("/runs?show=review")).toContain("every match");
  });

  it("leaves out main's runs that serve a run on the page, and lists them on request", () => {
    loaded([row, { ...row, run_id: "retry" }, baseline]);
    expect(render()).not.toContain("/r/exact-baseline");
    expect(render("/runs?baselines=rows").match(/href="\/r\/exact-baseline"/g)).toHaveLength(1);
    // Found on its own, by a search for its id, it is the answer.
    loaded([baseline]);
    expect(render("/runs?q=exact-baseline")).toContain("/r/exact-baseline");
  });

  it("encodes filters and opaque cursor without changing their meaning", async () => {
    const fetch = vi.fn().mockResolvedValue(Response.json({ rows: [], next_cursor: null }));
    vi.stubGlobal("fetch", fetch);
    const cursor = JSON.stringify({ created_at: "2026-11-24T08:13:00.123456Z", run_id: "run+b" });
    await api.runsPage({ system: "example-system", q: "PR #42 & 100%", cursor, limit: 50 });
    const url = new URL(fetch.mock.calls[0][0], "https://example.test");
    expect(url.pathname).toBe("/api/v1/runs/page");
    expect(url.searchParams.get("system")).toBe("example-system");
    expect(url.searchParams.get("q")).toBe("PR #42 & 100%");
    expect(url.searchParams.get("cursor")).toBe(cursor);
  });
});


describe("one growing list", () => {
  const page = (ids: string, next_cursor: string | null = null) => ({ rows: [...ids].map((run_id) => ({ ...row, run_id })), next_cursor });
  const ids = (list: { rows: RunSummaryRow[] } | undefined) => list?.rows.map((r) => r.run_id).join("");
  it("puts new runs on top and keeps the older ones already read", () => {
    const list = withNewest(page("cba987", "after7"), page("edcb", "afterb"));
    expect(ids(list)).toBe("edcba987");
    expect(list.next_cursor).toBe("after7");
  });
  it("takes the fresh copy of a run, and drops one that is gone", () => {
    const fresh = page("cb", "afterb");
    fresh.rows[0].state = "failed";
    const list = withNewest(page("cxba", "aftera"), fresh);
    expect(ids(list)).toBe("cba");
    expect(list.rows[0].state).toBe("failed");
  });
  it("lets go of a run that no longer matches, when the newest page is all there is", () => {
    expect(ids(withNewest(page("cba"), page("cb")))).toBe("cb");
    expect(ids(withNewest(page("a"), page("")))).toBe("");
  });
  it("reads a filtered list again as far as it was read, so a cleared pull request leaves every page", async () => {
    const run = (run_id: string, n: number) => {
      const r = pr(run_id, { delta_verdict: "fail" });
      return { ...r, params: { ...r.params, github: { repo: "o/r", pr_number: n, head_sha: "abcdef0123456" } } };
    };
    // PR 1 had a run on each of the two pages read. A newer run cleared it.
    const list = { rows: [run("d", 1), run("c", 2), run("b", 1), run("a", 3)], next_cursor: "aftera" };
    const now: Record<string, unknown> = {
      "": { rows: [run("c", 2), run("a", 3)], next_cursor: "aftera" },
      aftera: { rows: [run("9", 4), run("8", 5)], next_cursor: "after8" },
    };
    const fetch = vi.fn(async (url: string) => Response.json(now[new URL(url, "https://example.test").searchParams.get("cursor") ?? ""]));
    vi.stubGlobal("fetch", fetch);
    vi.spyOn(client, "getQueryData").mockReturnValue(list);
    const refresh = async (path: string) => {
      loaded(list.rows);
      render(path);
      const { queryFn } = vi.mocked(useQuery).mock.calls.at(-1)![0];
      return (queryFn as () => Promise<typeof list>)();
    };
    const fresh = await refresh("/runs?show=review");
    expect(ids(fresh)).toBe("ca98");
    expect(fresh.next_cursor).toBe("after8");
    expect(fetch).toHaveBeenCalledTimes(2);
    // With no filter, runs only arrive: one page is enough.
    await refresh("/runs");
    expect(fetch).toHaveBeenCalledTimes(3);
  });
  it("starts again rather than hide a gap, or when nothing older was read", () => {
    expect(withNewest(page("ba", "aftera"), page("zyx", "afterx"))).toEqual(page("zyx", "afterx"));
    expect(withNewest(page("ba", "aftera"), page("cba", "new"))).toEqual(page("cba", "new"));
    expect(withNewest(undefined, page("a"))).toEqual(page("a"));
  });
  it("adds an older page once, and only where it was read from", () => {
    const list = withOlder(page("cb", "afterb"), "afterb", page("ba"));
    expect(ids(list)).toBe("cba");
    expect(list!.next_cursor).toBeNull();
    expect(withOlder(list, "afterb", page("ba"))).toBe(list);
  });
});

describe("one row per pull request", () => {
  it("puts a pull request's runs under its newest, apart from its merge-queue runs and other repositories", () => {
    const other = pr("other");
    other.params = { ...other.params, github: { repo: "o/other", pr_number: 7, head_sha: "abcdef0123456" } };
    const groups = groupRuns([pr("c"), pr("q", {}, "MQ · PR #7 · fix(core): a title"), other, pr("b"), pr("a")], false);
    expect(groups.map((g) => [g.head.run_id, g.earlier.map((r) => r.run_id)])).toEqual([["c", ["b", "a"]], ["q", []], ["other", []]]);
  });
  it("never joins runs that name no pull request", () => {
    expect(groupRuns([row, { ...row, run_id: "x" }], false)).toHaveLength(2);
  });
  it("names days in the reader's calendar, not in 24-hour steps", () => {
    const now = new Date(2026, 11, 22, 1, 0);
    expect(dayOf(new Date(2026, 11, 22, 0, 30).toISOString(), now)).toBe("Today");
    expect(dayOf(new Date(2026, 11, 21, 23, 30).toISOString(), now)).toBe("Yesterday");
    expect(dayOf(new Date(2026, 11, 20, 23, 30).toISOString(), now)).not.toMatch(/day$/);
    expect(dayOf(new Date(2025, 11, 22).toISOString(), now)).toContain("2025");
  });
});

describe("what a row says happened", () => {
  it.each([
    ["pass", "No blocking changes", "same"], ["acknowledged", "Changes acknowledged", "accepted"], ["fail", "Changes to review", "review"],
    ["pending", "Waiting for main's run", "none"], ["refused", "Can't compare with main", "none"], ["unknown", "No comparison with main", "none"], [null, "No comparison with main", "none"],
  ] as const)("reads a %s comparison with main", (delta_verdict, label, kind) => {
    expect(outcomeOf({ ...row, delta_verdict } as RunSummaryRow)).toEqual({ kind, label, detail: null });
  });

  it("does not turn a failed, unscored, zero-request or inconclusive run green from a stale comparison", () => {
    for (const over of [
      { state: "failed", failure: { message: "candidate startup failed" } },
      { state: "running" }, { scorecard_digest: null },
      { scorecard_digest: { ...row.scorecard_digest!, pass: true, total_correlations: 0 } },
      { scorecard_digest: { ...row.scorecard_digest!, inconclusive: true } },
    ]) expect(["none", "running"]).toContain(outcomeOf({ ...row, ...over } as RunSummaryRow).kind);
  });

  it("says why a run did not finish, and when main's failed too", () => {
    const failed = { ...row, state: "failed", scorecard_digest: null, failure: { message: "the pod was lost." } };
    expect(outcomeOf(failed)).toMatchObject({ label: "Didn't finish", detail: "the pod was lost." });
    expect(outcomeOf(failed, { ...baseline, state: "failed" }).detail).toBe("the pod was lost. Main's run failed too.");
    expect(outcomeOf(failed, baseline).detail).toBe("the pod was lost.");
  });

  it("gives main's runs and hand-started runs their recording result, never a pull request's", () => {
    expect(outcomeOf({ ...baseline, delta_verdict: "pass", params: { ...baseline.params, delta_against: "another" } })).toEqual({ kind: "plain", label: "Differs from the recording", detail: null });
    expect(outcomeOf({ ...row, params: { ...row.params, delta_against: undefined } })).toEqual({ kind: "plain", label: "Differs from the recording", detail: "shared drift" });
  });

  it("says queued, not running, for a run waiting for a slot, with its live stage", () => {
    const live = { status: "queued", stage: "queued at position 3 (8 of 8 running)", step: 0, steps_total: 0, stage_updated_ms: 0, failure_reason: null, candidate_image: null };
    const waiting = { ...row, state: "pending", scorecard_digest: null, live };
    expect(outcomeOf(waiting)).toEqual({ kind: "running", label: "Queued", detail: live.stage });
    expect(outcomeOf({ ...waiting, live: { ...live, status: "running", stage: "pulling image", step: 1, steps_total: 5 } })).toEqual({ kind: "running", label: "Running", detail: "[1/5] pulling image" });
    expect(resultOf({ ...waiting, live: undefined }).label).toBe("queued");
    expect(resultOf({ ...waiting, state: "running", live: undefined }).label).toBe("running");
  });
});
