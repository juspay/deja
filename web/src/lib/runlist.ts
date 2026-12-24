import { runParams, type RunPage, type RunSummaryRow } from "./api";
import { titleOf } from "./prReport";
import { baselineContext, failureLead, liveStageOf, resultOf, whatHappened } from "./result";

/** What a row of the runs list leads with. `none`: there is no answer yet or
 *  there never will be. `plain`: an answer that asks nothing of anyone. */
export type Outcome = {
  kind: "same" | "accepted" | "review" | "none" | "running" | "plain";
  label: string;
  /** Said under the title, only where it helps: why there is no answer. */
  detail: string | null;
};

const VERDICTS: Record<string, [Outcome["kind"], string]> = {
  pass: ["same", "No blocking changes"],
  acknowledged: ["accepted", "Changes acknowledged"],
  fail: ["review", "Changes to review"],
  pending: ["none", "Waiting for main's run"],
  refused: ["none", "Can't compare with main"],
};

/**
 * One run's outcome. A pull request's is its comparison with main; any other
 * run's is its comparison with the recording. The comparison never speaks for
 * a run that failed, was not scored, or could not be judged.
 */
export function outcomeOf(run: RunSummaryRow, baseline?: RunSummaryRow): Outcome {
  const result = resultOf(run);
  const params = runParams(run);
  if (result.state === "RUNNING") return { kind: "running", label: result.label === "queued" ? "Queued" : "Running", detail: liveStageOf(run) };
  if (result.state === "NO_VERDICT") {
    if (run.state.toLowerCase() !== "failed") return { kind: run.mode === "replay" ? "none" : "plain", label: run.mode === "replay" ? "Not scored" : "Recorded", detail: null };
    const why = failureLead(whatHappened(run) ?? "No reason was recorded.").lead;
    const shared = baselineContext(run, baseline)?.shared === true;
    return { kind: "none", label: "Didn't finish", detail: shared ? `${why.replace(/[.\s]*$/, "")}. Main's run failed too.` : why };
  }
  if (result.state === "INCONCLUSIVE") return { kind: "none", label: "Inconclusive", detail: result.detail ?? result.guard };
  if (params?.delta_against && params.purpose !== "baseline") {
    const [kind, label] = VERDICTS[run.delta_verdict ?? ""] ?? ["none", "No comparison with main"];
    return { kind, label, detail: null };
  }
  return result.state === "REPRODUCED"
    ? { kind: "same", label: "Matches the recording", detail: null }
    : { kind: "plain", label: "Differs from the recording", detail: params?.purpose === "baseline" ? null : result.detail };
}

/**
 * The list read so far, with a fresh newest page put on top. The two are joined
 * at the page's last run; when the list doesn't hold it, there may be runs
 * between them that nobody read, so the page starts the list again. A page with
 * nothing after it is the whole list: what it leaves out no longer matches.
 */
export function withNewest(list: RunPage | undefined, page: RunPage): RunPage {
  if (!page.next_cursor) return page;
  const at = list?.rows.findIndex((r) => r.run_id === page.rows.at(-1)?.run_id) ?? -1;
  const rest = at < 0 ? [] : list!.rows.slice(at + 1);
  return rest.length ? { rows: [...page.rows, ...rest], next_cursor: list!.next_cursor } : page;
}

/** The list with the page read from `cursor` on the end, unless it moved on. */
export function withOlder(list: RunPage | undefined, cursor: string, page: RunPage): RunPage | undefined {
  if (list?.next_cursor !== cursor) return list;
  const have = new Set(list.rows.map((r) => r.run_id));
  return { rows: [...list.rows, ...page.rows.filter((r) => !have.has(r.run_id))], next_cursor: page.next_cursor };
}

/**
 * A filtered list read again, as far as it had been read. Its older pages can't
 * be kept: a run that stops matching takes its row's other runs with it, and
 * they may be on any page.
 */
export async function readAgain(read: (cursor?: string) => Promise<RunPage>, loaded: () => number): Promise<RunPage> {
  let list = await read();
  while (list.next_cursor && list.rows.length < loaded()) {
    list = withOlder(list, list.next_cursor, await read(list.next_cursor))!;
  }
  return list;
}

/** One row: the newest run for a pull request, and the ones before it. */
export type RunGroup = { key: string; head: RunSummaryRow; earlier: RunSummaryRow[] };

/**
 * The runs read so far as rows, newest first. A pull request's runs share a row;
 * its merge-queue runs get one of their own, since they ask about the PR
 * rebased onto the queue. Main's runs are left out where a run in the
 * list names them, unless `withMain`; one whose run is elsewhere keeps its row.
 */
export function groupRuns(runs: RunSummaryRow[], withMain: boolean): RunGroup[] {
  const named = new Set(runs.map((r) => runParams(r)?.delta_against).filter(Boolean));
  const isNamedMain = (r: RunSummaryRow) => runParams(r)?.purpose === "baseline" && named.has(r.run_id);
  const groups = new Map<string, RunGroup>();
  for (const r of runs) {
    if (!withMain && isNamedMain(r)) continue;
    const p = runParams(r);
    const pr = p?.purpose !== "baseline" && p?.github?.pr_number;
    const key = pr ? `${p?.github?.repo}#${pr}${titleOf(r).queue ? " queue" : ""}` : r.run_id;
    const g = groups.get(key);
    if (g) g.earlier.push(r);
    else groups.set(key, { key, head: r, earlier: [] });
  }
  return [...groups.values()];
}

/** The results the list can be narrowed to. The server finds the matching runs
 *  (`RunListResult` in deja-store); `has` counts and shows the ones on hand. */
export const FILTERS = {
  review: { label: "To review", has: (o: Outcome) => o.kind === "review" },
  none: { label: "No result", has: (o: Outcome) => o.kind === "none" },
  running: { label: "Running", has: (o: Outcome) => o.kind === "running" },
} as const;

/** "Today", "Yesterday", or the date, in the reader's own time zone. */
export function dayOf(iso: string, now = new Date()): string {
  const d = new Date(iso);
  const midnight = (t: Date) => new Date(t.getFullYear(), t.getMonth(), t.getDate()).getTime();
  const days = Math.round((midnight(now) - midnight(d)) / 86_400_000);
  if (days === 0) return "Today";
  if (days === 1) return "Yesterday";
  return d.toLocaleDateString(undefined, { weekday: "short", month: "short", day: "numeric", ...(d.getFullYear() !== now.getFullYear() && { year: "numeric" }) });
}
