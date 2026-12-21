import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it, vi } from "vitest";
import type { RerunOffer, RunRow } from "../lib/api";
import { RerunRun } from "./RerunRun";

vi.mock("@tanstack/react-query", () => ({
  useMutation: () => ({ mutate: vi.fn(), isPending: false, error: null }),
  useQueryClient: () => ({ invalidateQueries: vi.fn() }),
}));
vi.mock("../lib/me", () => ({ useMe: () => ({ data: undefined }), needsSignIn: () => false }));

function run(rerun?: RerunOffer): RunRow {
  return {
    run_id: "cand-1", mode: "replay", recording_id: "tape",
    candidate: { kind: "prebuilt_image", image: "x" }, candidate_sha256: null,
    params: { candidate_spec: { kind: "prebuilt_image", image: "x" }, delta_against: "base-1" },
    state: "failed", verdict: null, scorecard: null, failure: { message: "no Job found" },
    expectation: null, created_by: "test", created_at: "2026-12-18T00:00:00Z",
    started_at: null, finished_at: null, rerun,
  } as unknown as RunRow;
}

const render = (r: RunRow) =>
  renderToStaticMarkup(<MemoryRouter><RerunRun run={r} /></MemoryRouter>);

const offer = (over: Partial<RerunOffer>): RerunOffer => ({
  eligible: true, why: "its Job was never created", baseline: "base-1", candidate: "cand-1", reruns: [], ...over,
});

describe("re-run control", () => {
  it("shows nothing where the server offers nothing", () => {
    expect(render(run())).toBe("");
    expect(render(run(offer({ eligible: false, why: "not an infrastructure failure" })))).toBe("");
  });

  it("offers the re-run with its cause", () => {
    const html = render(run(offer({})));
    expect(html).toContain(">re-run</button>");
    expect(html).toContain("failed because its Job was never created");
  });

  it("links the re-run once there is one, instead of offering another", () => {
    const html = render(run(offer({
      eligible: false, why: "already re-run as cand-2", reruns: [{ run_id: "cand-2", state: "running" }],
    })));
    expect(html).toContain('href="/r/cand-2"');
    expect(html).toContain("re-run (running)");
    expect(html).not.toContain("</button>");
  });
});
