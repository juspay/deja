// The single place that answers "what happened to this run".
//
// COMPUTED FROM THE RUN OBJECT ALONE — `run.state`, `run.failure`, and the
// scorecard the API embeds on the run row. Never from `api.scorecard()`.
//
// That endpoint used to SYNTHESISE a scorecard when no artifact existed (it now
// answers 404 naming the cause, but a row is still the one source). Verified live
// on run-18c888854e44e86e (state=failed, "session not found under s3://…"):
// `GET /runs/{id}/scorecard` returns 200 with
//     correlation_scope: [3 ids]        <- looks like a scope was applied
//     summary.total_correlations: 0     <- nothing was ever compared
//     verdict.inconclusive: true, reason: "no artifacts ingested for this run yet"
// Reading it is how a UI lands on "3 correlations matched 0 of 42,310" for a run
// that died in stage 1 of 6 and never started a candidate.
//
// FIRST RULE: `state === "failed"` plus a failure message outranks any scorecard,
// synthesised or not. A run that failed did not produce evidence.
//
// `total_correlations === 0` is a GUARD THAT FORBIDS GREEN, not a sixth state:
// it downgrades to INCONCLUSIVE and carries the reason.

import { RunRow, RunSummaryRow, ScorecardDigest, runParams } from "./api";

export type ResultState =
  /** Not terminal yet. Nothing is known. */
  | "RUNNING"
  /** Terminal, but the run produced no verdict: it failed, or it is a record run. */
  | "NO_VERDICT"
  /** Scored, but the evidence does not support a judgement either way. */
  | "INCONCLUSIVE"
  /** Scored: the candidate did not reproduce the recording. */
  | "DIVERGED"
  /** Scored: the candidate reproduced the recording. The ONLY green state. */
  | "REPRODUCED";

/** Every state, in the order a filter dropdown should list them. */
export const RESULT_STATES: ResultState[] = [
  "REPRODUCED",
  "DIVERGED",
  "INCONCLUSIVE",
  "NO_VERDICT",
  "RUNNING",
];

export type ResultTone = "neutral" | "warn" | "bad" | "good";

export type RunResult = {
  state: ResultState;
  /** Short word for a chip. */
  label: string;
  /** Palette key. `good` is reachable from REPRODUCED and nowhere else. */
  tone: ResultTone;
  /** One sentence stating what is known — never what is guessed. */
  headline: string;
  /** The server's own words: `verdict.reason` or `failure.message`. */
  detail: string | null;
  /** Why a verdict could not be trusted, when that is what decided the state. */
  guard: string | null;
};

const TERMINAL = new Set(["completed", "failed"]);

/**
 * A run as this module needs it: the LIST's summary row or a full run row.
 *
 * Both callers exist and must agree. The report page holds a whole `RunRow`;
 * the list holds a `RunSummaryRow` that deliberately has no scorecard on it.
 * Taking the union here, rather than duplicating the ladder, is what keeps the
 * two pages from drifting into different verdicts for the same run.
 */
export type ScoredRun = RunRow | RunSummaryRow;

/**
 * The five scalars [`resultOf`] decides on, whichever shape the run arrived in.
 *
 * `null` means NO SCORECARD, from either source — the list says so by sending
 * `scorecard_digest: null`, a full row says so by having `scorecard: null`.
 */
function digestOf(run: ScoredRun): ScorecardDigest | null {
  if ("scorecard_digest" in run) return run.scorecard_digest;
  const sc = run.scorecard;
  if (!sc) return null;
  return {
    pass: sc.verdict?.pass ?? null,
    inconclusive: sc.verdict?.inconclusive ?? null,
    reason: sc.verdict?.reason ?? null,
    total_correlations: sc.summary?.total_correlations ?? null,
    matched_correlations: sc.summary?.matched_correlations ?? null,
  };
}

function failureText(run: ScoredRun): string | null {
  const m = run.failure?.message?.trim();
  if (m) return m;
  const live = run.live?.failure_reason?.trim();
  return live || null;
}

/**
 * The result of a run, from the run row alone.
 *
 * Precedence, in order — each rule is a reason a later rule must not be reached:
 *   1. not terminal                -> RUNNING
 *   2. state === "failed"          -> NO_VERDICT   (outranks any scorecard)
 *   3. mode !== "replay"           -> NO_VERDICT   (a recording is not scored)
 *   4. no embedded scorecard       -> NO_VERDICT   (terminal with no evidence)
 *   5. verdict.inconclusive        -> INCONCLUSIVE
 *   6. total_correlations === 0    -> INCONCLUSIVE (the guard; forbids green)
 *   7. verdict.pass === true       -> REPRODUCED
 *   8. otherwise                   -> DIVERGED
 */
export function resultOf(run: ScoredRun): RunResult {
  const state = (run.state || "").toLowerCase();

  // 1. Still moving. "queued" is its own label: waiting for a slot and
  // replaying are different answers to "is it doing anything?".
  if (!TERMINAL.has(state)) {
    // Runs are stored 'pending'; "queued" is a stage. Same rule as the scheduler (scheduler.rs QUEUED_STAGE).
    const queued = ["", "pending", "queued"].includes(state) && (!run.live?.stage || run.live.stage.startsWith("queued"));
    const stage = liveStageOf(run);
    return {
      state: "RUNNING",
      label: queued ? "queued" : "running",
      tone: "neutral",
      headline: stage
        ? `${queued ? "queued" : "in progress"} — ${stage}`
        : `in progress — ${state || "queued"}`,
      detail: null,
      guard: null,
    };
  }

  // 2. THE FIRST RULE. A failed run did not produce evidence, so no scorecard —
  // real or synthesised — may speak for it.
  if (state === "failed") {
    return {
      state: "NO_VERDICT",
      label: "no verdict",
      tone: "bad",
      headline: "the run did not complete — the candidate was never judged",
      detail: failureText(run) ?? "the run failed and recorded no reason",
      guard: null,
    };
  }

  // 3. A record run produces a recording. There is nothing to compare it to.
  if (run.mode !== "replay") {
    return {
      state: "NO_VERDICT",
      label: "no verdict",
      tone: "neutral",
      headline: "record run — a recording is produced, not scored",
      detail: null,
      guard: null,
    };
  }

  const sc = digestOf(run);

  // 4. Terminal, but nothing was scored.
  if (!sc) {
    return {
      state: "NO_VERDICT",
      label: "no verdict",
      tone: "warn",
      headline: "the run completed but no scorecard was produced",
      detail: run.verdict ? `the run row records verdict "${run.verdict}" with no scorecard behind it` : null,
      guard: "no scorecard artifact — there is no evidence to report",
    };
  }

  const reason = sc.reason?.trim() || null;
  const total = sc.total_correlations ?? 0;
  const matched = sc.matched_correlations ?? 0;

  // 5. The scorer said so itself.
  if (sc.inconclusive) {
    return {
      state: "INCONCLUSIVE",
      label: "inconclusive",
      tone: "warn",
      headline: "the evidence does not support a judgement either way",
      detail: reason,
      guard: null,
    };
  }

  // 6. THE GUARD. Nothing was compared, so nothing may be claimed. This is not a
  // sixth state — it downgrades to INCONCLUSIVE and says why.
  if (total === 0) {
    return {
      state: "INCONCLUSIVE",
      label: "inconclusive",
      tone: "warn",
      headline: "no test case was compared — a pass here would be vacuous",
      detail: reason,
      guard: "the scorecard compared 0 correlations",
    };
  }

  // 7. The only green.
  if (sc.pass === true) {
    return {
      state: "REPRODUCED",
      label: "reproduced",
      tone: "good",
      headline: `${matched} of ${total} recorded request${total === 1 ? "" : "s"} accepted by the replay comparison`,
      detail: reason,
      guard: null,
    };
  }

  // 8. Scored and it did not pass.
  return {
    state: "DIVERGED",
    label: "diverged",
    tone: "bad",
    headline: `${total - matched} of ${total} recorded request${total === 1 ? "" : "s"} did not reproduce`,
    detail: reason,
    guard: null,
  };
}

/**
 * What main's baseline run says about a pull request run that failed.
 *
 * A failed run has no verdict, so the first question about it is whose failure
 * it is. The pipeline replays main at the merge-base beside every pull
 * request; when that run failed too, the failure is not specific to the pull
 * request (on 2026-12-17 a config crash failed main and the pull request alike). When
 * main completed, only the pull request's run failed — its build, or a one-off
 * the retry will show. Stated as what the baseline did, never as a cause: both
 * runs failing says the failure is shared, not why.
 *
 * Null when it does not apply — the run did not fail, names no baseline, or is
 * a baseline itself — or when the baseline has not been read.
 */
export function baselineContext(
  run: ScoredRun,
  baseline: ScoredRun | null | undefined,
): { shared: boolean | null; text: string } | null {
  if ((run.state || "").toLowerCase() !== "failed") return null;
  const p = runParams(run);
  if (!p?.delta_against || p.purpose === "baseline" || !baseline) return null;
  const state = (baseline.state || "").toLowerCase();
  // A baseline on another recording replayed other traffic: its outcome says nothing about this one.
  if ((run.recording_id ?? "") !== (baseline.recording_id ?? "")) {
    return { shared: null, text: "Main's baseline run replayed a different recording, so it cannot say whether this failure is specific to this pull request." };
  }
  if (state === "failed") {
    return { shared: true, text: "Main's baseline run failed too, so this failure is not specific to this pull request." };
  }
  if (state === "completed") {
    return { shared: false, text: "Main's baseline run completed on the same recording; only this pull request's run failed. A retry tells a one-off failure from one this build causes." };
  }
  return { shared: null, text: "Main's baseline run has not finished yet." };
}

/** How often to re-read a baseline run: every 5 s until it settles, then never. */
export function baselinePollMs(state: string | null | undefined): number | false {
  return ["completed", "failed", "cancelled"].includes((state || "").toLowerCase()) ? false : 5000;
}

/** Where a run that is still moving is, from its worker's live state:
 *  "[4/6] seeding sidecar stores", or the queue's own words while it waits.
 *  Null when the row carries no live state. */
export function liveStageOf(run: ScoredRun): string | null {
  const live = run.live;
  if (!live?.stage) return null;
  return live.step > 0 && live.steps_total > 0 ? `[${live.step}/${live.steps_total}] ${live.stage}` : live.stage;
}

/** A long failure message split for reading: the first sentence (what
 *  happened), the sentence that quotes the crash's own error when there is
 *  one, and the rest (where, and why the run was stopped). Short messages are
 *  returned whole as the lead. Nothing is dropped: lead + rest is the text. */
export function failureLead(text: string): { lead: string; firstError: string | null; rest: string | null } {
  const t = text.trim();
  if (t.length <= 160) return { lead: t, firstError: null, rest: null };
  const end = t.search(/\.\s+(?=[A-Z])|\n/);
  if (end < 0) return { lead: t, firstError: null, rest: null };
  const lead = t.slice(0, end + 1).trim();
  const rest = t.slice(end + 1).trim();
  const fe = rest.match(/First error: [^\n]*$/);
  return { lead, firstError: fe ? fe[0] : null, rest: rest || null };
}

/**
 * The WHAT HAPPENED column: the server's own sentence about this run.
 * `verdict.reason` when it was scored, `failure.message` when it was not.
 */
export function whatHappened(run: ScoredRun): string | null {
  return digestOf(run)?.reason?.trim() || failureText(run);
}

/** The run's system under test as the caller stated it, or null when it stated
 *  nothing — which on the wire means the deployment's default system.
 *
 *  Deliberately not resolved to a name here. Which system is default is the
 *  orchestrator's to say (`/api/v1/systems`), and substituting a literal made
 *  every reader of this function quietly assume the same one. */
export function systemUnderTest(run: ScoredRun): string | null {
  return runParams(run)?.system_under_test || null;
}

/** A candidate ref rendered for a table cell, for every CandidateSpec kind. */
export function candidateRef(run: ScoredRun): { label: string; full: string } {
  const c = (run.candidate ?? {}) as Record<string, unknown>;
  const s = (k: string) => (typeof c[k] === "string" ? (c[k] as string) : "");
  switch (c.kind) {
    case "prebuilt_image": {
      const image = s("image");
      // Registry host and repo path are the same on every run here; the tag is
      // the only part that identifies the candidate.
      return { label: image.split("/").pop() || image || "—", full: image };
    }
    case "repo_sha": {
      const full = `${s("repo")}@${s("sha")}`;
      return { label: `${s("repo").split("/").pop()}@${s("sha").slice(0, 12)}`, full };
    }
    case "repo_branch": {
      const full = `${s("repo")}#${s("branch")}`;
      return { label: `${s("repo").split("/").pop()}#${s("branch")}`, full };
    }
    case "repo_pr": {
      const full = `${s("repo")} PR ${c.pr}`;
      return { label: `${s("repo").split("/").pop()} PR ${c.pr}`, full };
    }
    case "local_path": {
      const p = s("binary_or_source");
      return { label: p.split("/").pop() || p || "—", full: p };
    }
    default:
      return { label: String(c.kind ?? "—"), full: JSON.stringify(c) };
  }
}

/**
 * Attempt ordinals, DERIVED CLIENT-SIDE from what the list endpoint carries.
 *
 * The subject is what makes two runs the same experiment: mode + recording +
 * candidate ref + the correlation scope that was driven. The scope comes from
 * the run's persisted request; rows created before requests were persisted
 * carry none, and two of those differing only in scope still group together.
 * Labelled "derived" in the UI for that reason.
 */
export function attemptOrdinals(runs: ScoredRun[]): Map<string, { attempt: number; of: number }> {
  const subject = (r: ScoredRun) => {
    const scope = runParams(r)?.correlation_filter;
    const scopeKey = scope ? [...scope].sort().join(",") : "*";
    // The system under test is part of the subject: the same recording driven
    // against hyperswitch and against prism is two different experiments.
    return `${r.mode}|${systemUnderTest(r)}|${(r.recording_id ?? "").trim()}|${candidateRef(r).full}|${scopeKey}`;
  };
  const groups = new Map<string, ScoredRun[]>();
  for (const r of runs) {
    const k = subject(r);
    const g = groups.get(k);
    if (g) g.push(r);
    else groups.set(k, [r]);
  }
  const out = new Map<string, { attempt: number; of: number }>();
  for (const g of groups.values()) {
    const ordered = [...g].sort(
      (a, b) => new Date(a.created_at).getTime() - new Date(b.created_at).getTime(),
    );
    ordered.forEach((r, i) => out.set(r.run_id, { attempt: i + 1, of: ordered.length }));
  }
  return out;
}
