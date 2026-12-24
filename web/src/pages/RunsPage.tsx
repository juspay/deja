import { Bar, LoadingLine } from "../components/Skeleton";
import { Fragment, useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { api, runParams, type RunPage, type RunSummaryRow } from "../lib/api";
import { useDebug, withDebug } from "../lib/debug";
import { candidateRef, resultOf, systemUnderTest } from "../lib/result";
import { KillRun } from "../components/KillRun";
import { useSystems } from "../lib/systems";
import { MERGE_QUEUE, githubLinksOf } from "../lib/scope";
import { titleOf } from "../lib/prReport";
import { FILTERS, dayOf, groupRuns, outcomeOf, withNewest, withOlder, type RunGroup } from "../lib/runlist";

function ago(iso: string): string {
  const mins = Math.round((Date.now() - new Date(iso).getTime()) / 60000);
  return mins < 1 ? "just now" : mins < 60 ? `${mins}m ago` : mins < 60 * 24 ? `${Math.round(mins / 60)}h ago` : `${Math.round(mins / 1440)}d ago`;
}

function took(r: RunSummaryRow): string | null {
  if (!r.started_at || !r.finished_at) return null;
  const s = Math.round((new Date(r.finished_at).getTime() - new Date(r.started_at).getTime()) / 1000);
  return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m ${s % 60}s`;
}

/** Everything the row leaves out, for whoever hovers it. */
function aboutRun(r: RunSummaryRow): string {
  const result = resultOf(r);
  return [r.run_id, `candidate ${candidateRef(r).full}`, `recording ${r.recording_id ?? "none"}`,
    `against the recording: ${result.headline}${result.detail ? ` (${result.detail})` : ""}`,
    `started by ${r.created_by}, ${new Date(r.created_at).toLocaleString()}`].join("\n");
}

function CommitRef({ run }: { run: RunSummaryRow }) {
  const { commit } = githubLinksOf(run);
  return <span className="mono">{commit?.label ?? candidateRef(run).label}</span>;
}

/** One pull request, or one run that belongs to none. The title's link covers
 *  the row, so anything else that can be pressed sits above it. */
function RunItem({ group, byId, runsUrl, scope }: { group: RunGroup; byId: Map<string, RunSummaryRow>; runsUrl: string; scope: string }) {
  const debug = useDebug();
  const [open, setOpen] = useState(false);
  const { head: r, earlier } = group;
  const mainOf = (run: RunSummaryRow) => byId.get(runParams(run)?.delta_against ?? "");
  const outcome = outcomeOf(r, mainOf(r));
  const { title, queue } = titleOf(r);
  const { pr } = githubLinksOf(r);
  const main = runParams(r)?.purpose === "baseline";
  const byHand = !main && !runParams(r)?.github;
  const system = systemUnderTest(r);
  const time = took(r);
  return (
    <div className={`rr ${outcome.kind}${main ? " main" : ""}`}>
      <span className="rr-mark" aria-hidden="true" />
      <div className="rr-main">
        <Link className="rr-title" to={withDebug(`/r/${r.run_id}`, debug)} state={{ runsUrl }} title={aboutRun(r)}>{title === r.run_id ? candidateRef(r).label : title}</Link>
        {outcome.detail && <p className="rr-why" title={outcome.detail}>{outcome.detail}</p>}
        <div className="rr-meta">
          {pr && !main && <a className="rr-over" href={pr.href} target="_blank" rel="noreferrer">{pr.label.replace("PR ", "")}</a>}
          {queue && scope !== MERGE_QUEUE && <span>merge queue</span>}
          {system && system !== scope && <span>{system}</span>}
          {title !== r.run_id && <CommitRef run={r} />}
          {byHand && <><span>recording <span className="mono">{r.recording_id ?? "none"}</span></span><span>started by {r.created_by.split("@")[0]}</span></>}
          {earlier.length > 0 && (
            <button type="button" className="linkish rr-over" aria-expanded={open} onClick={() => setOpen(!open)}>
              {open ? "Hide" : "Show"} {earlier.length} earlier {earlier.length === 1 ? "run" : "runs"}
            </button>
          )}
        </div>
      </div>
      <div className="rr-side">
        <span className="rr-outcome">{outcome.label}</span>
        <span className="rr-when" title={new Date(r.created_at).toLocaleString()}>{ago(r.created_at)}{time && `, took ${time}`}</span>
        <div className="rr-over"><KillRun run={r} compact /></div>
      </div>
      {open && (
        <ul className="rr-earlier">
          {earlier.map((e) => {
            const o = outcomeOf(e, mainOf(e));
            return (
              <li key={e.run_id} className={o.kind}>
                <Link to={withDebug(`/r/${e.run_id}`, debug)} state={{ runsUrl }} title={aboutRun(e)}>
                  <span className="rr-mark" aria-hidden="true" /><CommitRef run={e} />
                  <span className="rr-outcome">{o.label}</span>
                  <span className="rr-why" title={o.detail ?? undefined}>{o.detail}</span>
                  <span className="rr-when">{ago(e.created_at)}</span>
                </Link>
              </li>
            );
          })}
        </ul>
      )}
    </div>
  );
}

/** How many runs a result filter reads by itself before it asks. */
const FILTER_READS = 500;

export default function RunsPage() {
  const debug = useDebug();
  const [params, setParams] = useSearchParams();
  const scope = params.get("system") ?? "";
  const q = params.get("q") ?? "";
  const [search, setSearch] = useState(q);
  useEffect(() => {
    const timer = setTimeout(() => setSearch(q), 250);
    return () => clearTimeout(timer);
  }, [q]);
  const update = (key: string, value: string, replace = false) => {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    setParams(next, { replace });
  };
  const query = { system: scope, q: search, limit: 50 };
  const queryKey = ["runs", "list", query];
  const qc = useQueryClient();
  // One growing list. The refresh reads only the newest page and joins it on.
  const runs = useQuery({
    queryKey,
    queryFn: async () => {
      const newest = await api.runsPage(query);
      return withNewest(qc.getQueryData<RunPage>(queryKey), newest);
    },
    enabled: q === search,
    refetchInterval: 5000,
  });
  const older = useMutation({
    mutationFn: async (from: { queryKey: unknown[]; query: typeof query; cursor: string }) => {
      const page = await api.runsPage({ ...from.query, cursor: from.cursor });
      qc.setQueryData<RunPage>(from.queryKey, (list) => withOlder(list, from.cursor, page));
    },
  });
  const { mutate: readOlder, reset: forgetOlder } = older;
  const systems = useSystems();
  const choices = [
    ...systems.all.map((s) => ({ key: s.name, label: s.name })),
    { key: MERGE_QUEUE, label: "merge queue" },
  ];
  if (scope && !choices.some((choice) => choice.key === scope)) {
    choices.push({ key: scope, label: scope });
  }
  const loading = q !== search || runs.isLoading;
  const rows = loading ? [] : runs.data?.rows ?? [];
  const byId = new Map(rows.map((r) => [r.run_id, r]));
  const withMain = params.get("baselines") === "rows";
  const groups = groupRuns(rows, withMain);
  const outcomes = new Map(groups.map((g) => [g.key, outcomeOf(g.head, byId.get(runParams(g.head)?.delta_against ?? ""))]));
  // Filters and their counts go by each row's newest run: what stands now.
  const show = params.get("show") ?? "";
  const filter = Object.entries(FILTERS).find(([key]) => key === show)?.[1];
  const shown = filter ? groups.filter((g) => filter.has(outcomes.get(g.key)!)) : groups;
  const runsUrl = `/runs${params.size ? `?${params}` : ""}`;

  const cursor = loading ? null : runs.data?.next_cursor ?? null;
  const more = () => { if (cursor && !older.isPending) readOlder({ queryKey, query, cursor }); };
  // Reaching the end reads on. A filter that finds little would keep the end in
  // view and read all of history, so past a point it waits to be asked.
  const auto = !!cursor && !older.isPending && !older.isError && (!filter || rows.length < FILTER_READS);
  const end = useRef<HTMLDivElement>(null);
  const latest = useRef(more);
  latest.current = more;
  useEffect(() => {
    if (!auto || !end.current) return;
    const seen = new IntersectionObserver(([e]) => { if (e.isIntersecting) latest.current(); }, { rootMargin: "600px" });
    seen.observe(end.current);
    return () => seen.disconnect();
  }, [auto, cursor]);
  useEffect(() => forgetOlder(), [scope, search, forgetOlder]);

  return (
    <>
      <div className="pagehead">
        <h1>Runs</h1>
        <Link className="btn" to={withDebug("/", debug)}>New run</Link>
      </div>

      {/* Which runs, then what to look for among them. */}
      <div className="runs-bar">
        <div className="cd-subnav" role="group" aria-label="System">
          {[{ key: "", label: "All systems" }, ...choices].map((c) => (
            <button key={c.key} className={scope === c.key ? "cd-sub active" : "cd-sub"} aria-pressed={scope === c.key} onClick={() => update("system", c.key)}>{c.label}</button>
          ))}
        </div>
        <div className="runs-narrow">
          <input
            className="search"
            type="search"
            placeholder={`Search ${choices.find((c) => c.key === scope)?.label ?? "all"} runs: PR, title, commit, recording, person`}
            maxLength={512}
            value={q}
            onChange={(e) => update("q", e.target.value, true)}
            aria-label="search run history"
          />
          <div className="chips" role="group" aria-label="Result">
            {Object.entries(FILTERS).map(([key, f]) => {
              // No count at zero: older runs that were not read may have some.
              const n = groups.filter((g) => f.has(outcomes.get(g.key)!)).length;
              return (
                <button key={key} className="pick" aria-pressed={show === key} title="Counted in the runs loaded so far" onClick={() => update("show", show === key ? "" : key)}>
                  {f.label}{n > 0 && <> <b>{n}</b></>}
                </button>
              );
            })}
          </div>
          <label className="hint fold-toggle" title="Runs of main that pull requests were compared with">
            <input type="checkbox" checked={withMain} onChange={(e) => update("baselines", e.target.checked ? "rows" : "")} />
            Show main's runs
          </label>
        </div>
      </div>

      <section className="rrlist" aria-busy={loading}>
        {loading && <span className="sr-only" role="status">loading matching history</span>}
        {!loading && runs.error && <p className="err rr-empty">{String(runs.error)} — could not {rows.length ? "refresh" : "load"} run history.</p>}

        {shown.map((g, i) => {
          const day = dayOf(g.head.created_at);
          return (
            <Fragment key={g.key}>
              {(i === 0 || dayOf(shown[i - 1].head.created_at) !== day) && <h2 className="rr-day">{day}</h2>}
              <RunItem group={g} byId={byId} runsUrl={runsUrl} scope={scope} />
            </Fragment>
          );
        })}

        {/* Rows from the previous scope stay hidden while the next one loads:
            they would read as matches of the new search. */}
        {loading && Array.from({ length: 10 }, (_, i) => (
          <div className="rr skel-run" key={i} aria-hidden="true">
            <Bar w={16} h={16} />
            <div className="rr-main"><Bar w={["62%", "48%", "70%"][i % 3]} h={14} /><div className="rr-meta"><Bar w={180} h={10} /></div></div>
            <div className="rr-side"><Bar w={130} /><Bar w={96} h={10} /></div>
          </div>
        ))}

        {!loading && !runs.error && shown.length === 0 && (
          <p className="hint rr-empty">
            {rows.length === 0
              ? <>{search ? "No run matches this search." : "No runs here yet."} <Link to={withDebug("/", debug)}>Start one</Link></>
              : <>Nothing with this result in the {rows.length} newest runs.</>}
          </p>
        )}
      </section>

      {rows.length > 0 && (
        <div className="rr-end" ref={end}>
          {older.isPending ? <LoadingLine>Loading older runs</LoadingLine>
            : older.isError ? <><span className="err">Could not load older runs.</span> <button className="btn" onClick={more}>Try again</button></>
            : cursor ? <button className="btn" onClick={more}>Load older runs</button>
            : <span className="hint">{search || scope ? "That's every match." : "That's every run."}</span>}
          {cursor && <span className="hint">{rows.length} runs read, back to {new Date(rows[rows.length - 1].created_at).toLocaleDateString(undefined, { month: "short", day: "numeric" })}</span>}
        </div>
      )}
    </>
  );
}
