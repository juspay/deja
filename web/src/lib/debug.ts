import { useSearchParams } from "react-router-dom";

// `?debug=1` reveals the raw material: logs, stages, artifacts, the execution
// graph, the trigger curl.
//
// READ FROM THE URL ONLY — deliberately not localStorage. A sticky flag means a
// user who typed `?debug=1` once sees a different application forever, and can
// no longer reproduce what a colleague is looking at. A URL is shareable and
// self-describing; a stored flag is neither.
//
// It never hides evidence: the scorecard, the divergence list and the trust
// counters are in the report for everyone. Debug only adds raw sources.
export function useDebug(): boolean {
  const [params] = useSearchParams();
  return params.get("debug") === "1";
}

/** Preserve `?debug=1` across an internal link. */
export function withDebug(path: string, debug: boolean): string {
  if (!debug) return path;
  return path + (path.includes("?") ? "&" : "?") + "debug=1";
}

/**
 * How long a stage took as part of its run, in ms, and how long after the run
 * ended the stage was closed (`lateMs`, 0 when it was not).
 *
 * A run failed from outside — its pod restarted, its Job died — is settled
 * without its current stage being closed. Seen on staging (2026-12-17) in two
 * forms: the stage stays open forever, so measuring it against the clock gave
 * a number that kept growing; or the runner closes it about two hours later,
 * so a 156 s run showed a 7381 s stage. Either way the run ended first, and
 * the stage is measured to the run's end. The late close is still reported,
 * because a stage closed hours after its run means something kept running.
 */
export function stageElapsedMs(
  stage: { started_at: string; finished_at: string | null },
  runFinishedAt: string | null,
  now: number = Date.now(),
): { ms: number; lateMs: number } {
  const start = new Date(stage.started_at).getTime();
  const stageEnd = stage.finished_at ? new Date(stage.finished_at).getTime() : null;
  const runEnd = runFinishedAt ? new Date(runFinishedAt).getTime() : null;
  // A stage begun after the run ended is measured on its own; an open one counts as 0, never to now.
  if (runEnd !== null && start >= runEnd) return { ms: stageEnd === null ? 0 : Math.max(0, stageEnd - start), lateMs: 0 };
  const end = runEnd === null ? stageEnd ?? now : Math.min(stageEnd ?? runEnd, runEnd);
  const lateMs = runEnd !== null && stageEnd !== null && stageEnd > runEnd ? stageEnd - runEnd : 0;
  return { ms: Math.max(0, end - start), lateMs };
}
