import { describe, expect, test } from "vitest";
import { MERGE_QUEUE, RETRY_COMMAND, changeOf, githubLinksOf, reposOf, retryOf, scopesOf } from "./scope";
import type { RunSummaryRow } from "./api";

const run = (run_id: string, params: Record<string, unknown>): RunSummaryRow =>
  ({ run_id, params: { candidate_spec: { kind: "prebuilt_image", image: run_id }, ...params } }) as unknown as RunSummaryRow;

const gh = (n: number) => ({ repo: "juspay/hyperswitch-prism", pr_number: n, head_sha: "h" });

describe("scopesOf", () => {
  const runs = [
    run("pr", { system_under_test: "prism", label: "PR #2520 · fix", github: gh(2520), delta_against: "pr-base" }),
    run("pr-base", { system_under_test: "prism", purpose: "baseline", label: "main at 5beabfb324, merge-base of PR #2520" }),
    run("mq", { system_under_test: "prism", label: "MQ · PR #2432 · fix", github: gh(2432), delta_against: "mq-base" }),
    run("mq-base", { system_under_test: "prism", purpose: "baseline", label: "main at 090efd2e18, queue base of PR #2432" }),
    run("hs", { candidate_repo: "juspay/hyperswitch" }),
  ];
  const s = scopesOf(runs, "hyperswitch");

  test("a queue run and the baseline it named go to the merge queue", () => {
    expect(s.get("mq")).toBe(MERGE_QUEUE);
    expect(s.get("mq-base")).toBe(MERGE_QUEUE);
  });
  test("a PR run and its baseline stay with their system", () => {
    expect(s.get("pr")).toBe("prism");
    expect(s.get("pr-base")).toBe("prism");
  });
  test("a run that names no system lands on the default", () => {
    expect(s.get("hs")).toBe("hyperswitch");
  });
  test("a baseline shared with a plain PR run stays on the system", () => {
    const shared = scopesOf([...runs, run("pr2", { system_under_test: "prism", label: "PR #9", delta_against: "mq-base" })], "hyperswitch");
    expect(shared.get("mq-base")).toBe("prism");
    expect(shared.get("mq")).toBe(MERGE_QUEUE);
  });
});

test("reposOf names each system by the repository its runs build from", () => {
  const r = reposOf([run("a", { system_under_test: "prism", github: gh(1) }), run("b", { candidate_repo: "juspay/hyperswitch" })], "hyperswitch");
  expect(r.get("prism")).toBe("hyperswitch-prism");
  expect(r.get("hyperswitch")).toBe("hyperswitch");
});

test("changeOf shows the label, or the PR number when there is no label", () => {
  expect(changeOf(run("a", { label: "PR #2520 · fix" }))).toBe("PR #2520 · fix");
  expect(changeOf(run("b", { github: gh(7) }))).toBe("PR #7");
  expect(changeOf(run("c", {}))).toBeNull();
});

describe("githubLinksOf", () => {
  const sha = "74b3ef85380a68ed6b94d832c7b801496db182e6";
  test("links the pull request and its head commit", () => {
    const l = githubLinksOf(run("pr", { github: { repo: "juspay/hyperswitch", pr_number: 15754, head_sha: sha } }));
    expect(l.pr).toEqual({ label: "PR #15754", href: "https://github.com/juspay/hyperswitch/pull/15754" });
    expect(l.commit).toEqual({ label: "74b3ef8538", href: `https://github.com/juspay/hyperswitch/commit/${sha}` });
  });
  test("a run with no pull request links nothing", () => {
    expect(githubLinksOf(run("manual", {}))).toEqual({ pr: null, commit: null });
  });
  test("malformed parts are dropped rather than linked", () => {
    expect(githubLinksOf(run("x", { github: { repo: "evil.example/../x y", pr_number: 1, head_sha: sha } }))).toEqual({ pr: null, commit: null });
    const l = githubLinksOf(run("y", { github: { repo: "juspay/hyperswitch", pr_number: 0, head_sha: "not-a-sha" } }));
    expect(l).toEqual({ pr: null, commit: null });
  });
});

describe("retryOf", () => {
  const github = { repo: "juspay/hyperswitch", pr_number: 15754, head_sha: "74b3ef8538" };
  const at = (state: string, params: Record<string, unknown>) => ({ ...run("r", params), state });
  test("a finished pull request run retries through its pull request", () => {
    expect(RETRY_COMMAND).toBe("/replay");
    expect(retryOf(at("failed", { github, label: "PR #15754 · ci" }))).toEqual({ href: "https://github.com/juspay/hyperswitch/pull/15754" });
    expect(retryOf(at("completed", { github }))).not.toBeNull();
  });
  test("no retry while running, for a baseline, a merge-queue run, or a run with no pull request", () => {
    expect(retryOf(at("running", { github }))).toBeNull();
    expect(retryOf(at("queued", { github }))).toBeNull();
    expect(retryOf(at("failed", { github, purpose: "baseline" }))).toBeNull();
    expect(retryOf(at("failed", { github, label: "MQ · PR #15754 · ci" }))).toBeNull();
    expect(retryOf(at("failed", {}))).toBeNull();
  });
});
