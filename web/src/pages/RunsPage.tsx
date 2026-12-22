import { Bar } from "../components/Skeleton";
import { useEffect, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { api, runParams } from "../lib/api";
import { useDebug, withDebug } from "../lib/debug";
import {
  candidateRef,
  liveStageOf,
  systemUnderTest,
  RESULT_STATES,
  resultOf,
  whatHappened,
} from "../lib/result";
import type { RunSummaryRow } from "../lib/api";
import { ResultChip, RunListResult } from "../components/Result";
import { KillRun } from "../components/KillRun";
import { useSystems } from "../lib/systems";
import { MERGE_QUEUE, changeOf } from "../lib/scope";

function when(iso: string): { short: string; full: string } {
  const d = new Date(iso);
  const now = Date.now();
  const mins = Math.round((now - d.getTime()) / 60000);
  const short =
    mins < 1 ? "just now"
      : mins < 60 ? `${mins}m ago`
        : mins < 60 * 24 ? `${Math.round(mins / 60)}h ago`
          : `${Math.round(mins / 1440)}d ago`;
  return { short, full: d.toLocaleString() };
}

export default function RunsPage() {
  const debug = useDebug();
  const [params, setParams] = useSearchParams();
  const scope = params.get("system") ?? "";
  const q = params.get("q") ?? "";
  const cursor = params.get("cursor") ?? "";
  const [search, setSearch] = useState(q);
  useEffect(() => {
    const timer = setTimeout(() => setSearch(q), 250);
    return () => clearTimeout(timer);
  }, [q]);
  const selectedResult = params.get("result") ?? "";
  const filter = RESULT_STATES.find((state) => state === selectedResult) ?? "";
  const update = (key: string, value: string, replace = false) => {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    if (key === "system" || key === "q") next.delete("cursor");
    setParams(next, { replace });
  };
  const query = { system: scope, q: search, cursor, limit: 50 };
  const runs = useQuery({
    queryKey: ["runs", "page", query],
    queryFn: () => api.runsPage(query),
    enabled: q === search,
    placeholderData: keepPreviousData,
    // Older pages have an immutable position. Keep the newest page live.
    refetchInterval: cursor ? false : 5000,
  });
  const systems = useSystems();
  const choices = [
    ...systems.all.map((s) => ({ key: s.name, label: s.name })),
    { key: MERGE_QUEUE, label: "merge queue" },
  ];
  if (scope && !choices.some((choice) => choice.key === scope)) {
    choices.push({ key: scope, label: scope });
  }
  const loading = q !== search || runs.isLoading || runs.isPlaceholderData;
  const page = loading ? [] : runs.data?.rows ?? [];
  // Result classification remains shared with the report. This optional
  // filter is explicitly page-local; system and text search cover history.
  const rows = filter ? page.filter((r) => resultOf(r).state === filter) : page;
  // Every pull request run comes with main's baseline run, so a flat list is
  // half baselines, each far from the run it serves. Fold each baseline under
  // the run that names it, when both are on this page; a baseline whose run is
  // elsewhere keeps its own row. `?baselines=rows` restores the flat list.
  const flat = params.get("baselines") === "rows";
  const shown = new Map(rows.map((r) => [r.run_id, r]));
  const baselineOf = (r: RunSummaryRow) => {
    const against = runParams(r)?.delta_against;
    const b = against ? shown.get(against) : undefined;
    return b && runParams(b)?.purpose === "baseline" ? b : undefined;
  };
  const folded = new Set(flat ? [] : rows.flatMap((r) => baselineOf(r)?.run_id ?? []));
  // A baseline several runs name (a PR retry, a merge-queue run) folds under the first only.
  const placed = new Set<string>();
  const items: { run: RunSummaryRow; sub: boolean }[] = rows.flatMap((r) => {
    if (folded.has(r.run_id)) return [];
    const b = flat ? undefined : baselineOf(r);
    if (!b || placed.has(b.run_id)) return [{ run: r, sub: false }];
    placed.add(b.run_id);
    return [{ run: r, sub: false }, { run: b, sub: true }];
  });
  const runsUrl = `/runs${params.size ? `?${params}` : ""}`;

  return (
    <>
      <div className="pagehead">
        <h1>Runs</h1>
        <Link className="btn" to={withDebug("/", debug)}>New run</Link>
      </div>

      <nav className="systempick" aria-label="System">
        <button className={scope ? "tab" : "tab active"} onClick={() => update("system", "")}>
          all systems
        </button>
        {choices.map((c) => (
          <button key={c.key} className={scope === c.key ? "tab active" : "tab"} onClick={() => update("system", c.key)}>
            {c.label}
          </button>
        ))}
      </nav>

      <div className="runfilters">
        <input
          className="search"
          type="search"
          placeholder="search all history: run, PR, recording, candidate, actor…"
          maxLength={512}
          value={q}
          onChange={(e) => update("q", e.target.value, true)}
          aria-label="search run history"
        />
        <select
          value={filter}
          onChange={(e) => update("result", e.target.value)}
          aria-label="filter this page by recording outcome or run status"
        >
          <option value="">all recording outcomes on this page</option>
          {RESULT_STATES.map((s) => (
            <option key={s} value={s}>
              {s === "DIVERGED" ? "recording differs" : s === "REPRODUCED" ? "recording reproduced" : s.toLowerCase().replace("_", " ")}
            </option>
          ))}
        </select>
        <span className="hint" role="status">
          {loading ? "loading matching history…" : <>
            {filter ? `${rows.length} of ${page.length}` : page.length} runs on this page
            {runs.data?.next_cursor ? " · older runs available" : " · end of matching history"}
          </>}
        </span>
        <label className="hint fold-toggle">
          <input type="checkbox" checked={!flat} onChange={(e) => update("baselines", e.target.checked ? "" : "rows")} />
          baselines under their PR runs{!loading && folded.size > 0 ? ` (${folded.size})` : ""}
        </label>
      </div>

      <p className="hint">PR impact compares with the named baseline. Recording fidelity compares with the captured traffic.</p>
      {!loading && runs.error && <p className="err">{String(runs.error)} — could not load run history.</p>}
      <div className="runlist" aria-busy={loading}>
        <div className="runrow runhead" aria-hidden="true">
          <span>when</span>
          <span>PR impact / run status</span>
          <span>pull request · label</span>
          <span>candidate</span>
          <span>recording</span>
          <span>recording / run details</span>
          <span className="num">role</span>
          {/* The action column. Reserved on every row, occupied only on the
              ones that are still running, so the columns above never shift. */}
          <span />
        </div>

        {items.map(({ run: r, sub }) => {
          const cand = candidateRef(r);
          const result = resultOf(r);
          const said = whatHappened(r) ?? (result.state === "RUNNING" ? liveStageOf(r) : null);
          const purpose = runParams(r)?.purpose;
          const change = changeOf(r);
          const t = when(r.created_at);
          // The whole row is the link: middle-click, copy-link-address and
          // keyboard focus all work, and there is no dead zone between cells.
          //
          // The kill control cannot live INSIDE it — a <button> inside an <a>
          // is invalid and the click would be the link's. It sits over the
          // reserved last column instead, so the row stays one anchor.
          //
          // A folded baseline is a sub-row of the run above it: same columns,
          // quieter, so the eye reads the pair as one PR build.
          return (
            <div className={sub ? "runrowwrap sub" : "runrowwrap"} key={`${r.run_id}${sub ? ":sub" : ""}`}>
              <Link
                className="runrow"
                to={withDebug(`/r/${r.run_id}`, debug)}
                state={{ runsUrl }}
                title={`${r.run_id} · ${r.created_by} · ${t.full}`}
              >
                <span className="rl-when">{sub ? "↳ baseline" : t.short}</span>
                <span className="rl-result">
                  {/* The row above already says this is its baseline; what is
                      left to say is whether main reproduced the recording, or
                      that it never got that far. */}
                  {!sub ? <RunListResult run={r} />
                    : result.state === "REPRODUCED" || result.state === "DIVERGED"
                    ? <span className="recording-outcome">recording {result.state === "REPRODUCED" ? "reproduced" : "differs"}</span>
                    : <ResultChip result={result} />}
                </span>
                <span className="rl-change" title={change ?? undefined}>{change ?? "—"}</span>
                <span className="rl-cand mono" title={cand.full}>
                  {cand.label}
                  {/* Only a non-default system is worth a badge — every legacy
                      row named nothing and would just repeat itself. Presence
                      IS the test: the wire contract says an absent value means
                      the default, so this needs no name to compare against. */}
                  {systemUnderTest(r) && <> · {systemUnderTest(r)}</>}
                </span>
                <span className="rl-rec mono">{sub ? "" : r.recording_id ?? "—"}</span>
                <span className="rl-said" title={said ?? undefined}>{said ?? "—"}</span>
                <span className="rl-attempt num" title="Run purpose, as published; attempts are not inferred from a partial history page">
                  {purpose ?? (runParams(r)?.delta_against ? "candidate" : "—")}
                </span>
                <span />
              </Link>
              <div className="rl-kill">
                <KillRun run={r} compact />
              </div>
            </div>
          );
        })}

        {/* Rows from the previous scope stay hidden while the next one loads —
            they would read as matches of the new search. Say so in the table
            itself, where the rows will appear, rather than leave it blank. */}
        {loading && Array.from({ length: 10 }, (_, i) => (
          <div className="runrow skel-run" key={i} aria-hidden="true">
            <span><Bar w={56} /></span><span><Bar w={128} h={18} /></span><span><Bar w={i % 2 ? "82%" : "64%"} /></span>
            <span><Bar w="70%" /></span><span><Bar w="76%" /></span><span><Bar w={i % 3 ? "58%" : "78%"} /></span><span><Bar w={54} /></span><span />
          </div>
        ))}

        {!loading && !runs.error && rows.length === 0 && (
          <p className="hint runempty">
            {page.length === 0 ? (
              <>no matching runs on this page — <Link to="/">start one</Link></>
            ) : (
              <>no run on this page has the selected result; older pages may contain matches</>
            )}
          </p>
        )}
      </div>
      <nav className="runfilters" aria-label="Run history pages">
        {cursor && <button className="btn" onClick={() => update("cursor", "")}>Newest matching runs</button>}
        <button className="btn" disabled={loading || !!runs.error || !runs.data?.next_cursor} onClick={() => update("cursor", runs.data?.next_cursor ?? "")}>
          Older runs
        </button>
        <span className="hint">System and search cover all history. The recording outcome filter applies to this page.</span>
      </nav>
    </>
  );
}
