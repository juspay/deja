import { Bar, LoadingLine, ReportSkeleton } from "../components/Skeleton";
import React from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useLocation, useParams, useSearchParams } from "react-router-dom";
import { api, ArtifactRow, CallRecord, HttpDiff, RunRow, Scorecard, StageRow, runParams, deltaUnavailable, ChangeReach } from "../lib/api";
import { baselineContext, baselinePollMs, candidateRef, resultOf, RunResult } from "../lib/result";
import { stageElapsedMs, useDebug, withDebug } from "../lib/debug";
import { githubLinksOf } from "../lib/scope";
import { VerdictBanner } from "../components/Result";
import { ConfidenceBadge, ConfidenceLadder, overallConfidence } from "../components/Confidence";
import { KillRun } from "../components/KillRun";
import { RerunRun } from "../components/RerunRun";
import UnifiedView, { revealExecution } from "../components/UnifiedView";
import { BaselineNote, ComparisonNumbers } from "../components/DeltaSummary";
import { AlreadyOnMain, Fold, PrImpact, useChangeCoverage } from "../components/PrReport";
import { reachLine, titleOf } from "../lib/prReport";
import { AcknowledgeButton } from "../components/Acknowledgements";
import { CorrelationOutcome } from "../components/Comparison";
import { Side, transportFailure } from "../lib/spine";
import { emptyFindingsText, evidenceOf } from "../lib/evidence";
import { callComparisonText, deltaReviewCounts, responseFinding } from "../lib/comparison";

/* ---------------------------------------------------------------- header --- */

function CopyButton({ text, label }: { text: string; label: string }) {
  const [copied, setCopied] = React.useState(false);
  return (
    <button
      type="button"
      className="linkish"
      onClick={() => {
        void navigator.clipboard.writeText(text).then(() => {
          setCopied(true);
          window.setTimeout(() => setCopied(false), 1600);
        });
      }}
    >
      {copied ? "Copied" : label}
    </button>
  );
}

function took(run: RunRow): string | null {
  if (!run.started_at || !run.finished_at) return null;
  const ms = new Date(run.finished_at).getTime() - new Date(run.started_at).getTime();
  return ms < 1000 ? "<1s" : `${(ms / 1000).toFixed(0)}s`;
}

function RunHeader({ run }: { run: RunRow }) {
  const debug = useDebug();
  const params = runParams(run);
  const gh = githubLinksOf(run);
  const { title, queue } = titleOf(run);
  const baseline = params?.purpose === "baseline";
  const when = new Date(run.created_at);
  return (
    <div className="rhead">
      <div className="rhead-top">
        <h1>{title}</h1>
        <div className="rhead-actions">
          <AcknowledgeButton run={run} />
          {/* Renders itself only while the run is still running, and stays to
              report what the kill removed once it is not. */}
          <KillRun run={run} />
          {/* Renders itself only on a failed run the server offers to re-run,
              or that has been re-run. */}
          <RerunRun run={run} />
        </div>
      </div>
      <div className="rhead-sub">
        {baseline && <span>Baseline run</span>}
        {gh.pr && !baseline && <span>{queue && "Merge queue, "}<a href={gh.pr.href} target="_blank" rel="noreferrer">{gh.pr.label}</a>{gh.commit && <> at <a className="mono" href={gh.commit.href} target="_blank" rel="noreferrer">{gh.commit.label}</a></>}</span>}
        {gh.commit && (!gh.pr || baseline) && <span>commit <a className="mono" href={gh.commit.href} target="_blank" rel="noreferrer">{gh.commit.label}</a></span>}
        {params?.delta_against && <span>compared with <Link to={withDebug(`/r/${params.delta_against}`, debug)} title={params.delta_against}>main's run</Link></span>}
        <span title={when.toISOString()}>{when.toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" })}</span>
        <CopyButton text={`${window.location.origin}/r/${run.run_id}`} label="Copy link" />
      </div>
    </div>
  );
}

/** Everything that identifies the run, for whoever has to look it up. */
function RunFacts({ run }: { run: RunRow }) {
  const debug = useDebug();
  const cand = candidateRef(run);
  const params = runParams(run);
  // What was SCORED, else what was ASKED FOR. The scorecard's scope is the
  // stronger claim (it names the cases the verdict judged), but a run that
  // never scored still knows what it was scoped to, because the request is on
  // the row. `null` only for rows created before requests were persisted.
  const scored = run.scorecard?.correlation_scope;
  const scope = scored ?? params?.correlation_filter ?? null;
  const scopeSource = scored ? "as scored" : "as requested";
  const wholeSession = !scope && params !== null;
  const dur = took(run);
  return (
      <dl className="rhead-facts">
        <div>
          <dt>run</dt>
          <dd className="mono">{run.run_id}</dd>
        </div>
        <div>
          <dt>candidate</dt>
          <dd className="mono" title={cand.full}>{cand.label}</dd>
        </div>
        <div>
          <dt>recording</dt>
          <dd className="mono">{run.recording_id ?? "—"}</dd>
        </div>
        <div>
          <dt>scope</dt>
          {/* "whole session" is only sayable when the row carries the request
              that says so. Without one — rows created before requests were
              persisted — the scope is genuinely unknown, and claiming either
              answer would be the class of unsupported claim this page exists to
              remove. */}
          <dd title={scope?.join("\n")}>
            {scope
              ? `${scope.length} correlation${scope.length === 1 ? "" : "s"} (${scopeSource})`
              : wholeSession
                ? "whole session"
                : "not recorded"}
          </dd>
        </div>
        {params?.boundary_policy && (
          <div>
            <dt>boundary policy</dt>
            <dd className="mono" title={params.boundary_policy.digest}>
              {params.boundary_policy.revision_id === null
                ? "strict · no active revision"
                : `revision ${params.boundary_policy.revision_id}`}
              {" · "}{params.boundary_policy.digest.slice(0, 21)}…
            </dd>
          </div>
        )}
        {params?.rerun_of && (
          <div>
            <dt>re-run of</dt>
            <dd className="mono">
              <Link to={withDebug(`/r/${params.rerun_of}`, debug)}>{params.rerun_of}</Link>
            </dd>
          </div>
        )}
        <div>
          <dt>when · by</dt>
          <dd title={`${new Date(run.created_at).toISOString()} · ${run.created_by}`}>
            {new Date(run.created_at).toLocaleString()}
            {dur ? ` · ${dur}` : ""}
            <span className="by"> · {run.created_by}</span>
          </dd>
        </div>
      </dl>
  );
}

/* -------------------------------------------------------------- findings --- */

type FindingRank =
  | "origin"
  | "consequence"
  | "http"
  | "omitted"
  | "novel"
  | "environmental"
  | "identity-skew"
  | "unknown";

type Finding = {
  rank: FindingRank;
  correlation: string | null;
  title: string;
  where: string;
  span: string;
  /**
   * Where this finding lives in the unified view. A finding is an ANCHOR, not a
   * copy of the evidence — clicking it selects the span below and the evidence
   * renders once, in the detail panel. `nodeId` is null only for response
   * findings, which carry correlation_id / request_path / request_sequence and
   * no span path at all, so the case root is the deepest honest target.
   */
  nodeId: number | null;
  side: Side;
  /** The scorer's published explanation, without re-comparing captured values. */
  why?: string;
};

// The order a reader should meet them: what changed, what that changed, what the
// caller saw, then what did not happen, then what was never the candidate's
// fault. The last two are consequences of the first, not independent findings.
const RANKS: FindingRank[] = [
  "origin",
  "consequence",
  "http",
  "omitted",
  "novel",
  "environmental",
  "identity-skew",
  "unknown",
];

const RANK_BLURB: Record<FindingRank, string> = {
  origin:
    "a value finding marked as an origin by the comparison ledger; inspect its published subject and evidence",
  consequence: "a downstream value finding in the comparison ledger; this label does not independently prove causality",
  http: "response findings published by the scorer",
  omitted:
    "the recording made this call and the candidate did not. NOT a claim the span never ran — /calls carries no span-presence evidence",
  novel: "the candidate made a call the recording did not",
  environmental:
    "an environment miss, not a candidate change (egress is blocked in the replay sandbox)",
  "identity-skew":
    "both sides made the call but disagree on which recorded call it is: the served event and the structurally aligned one differ, so the address is ambiguous",
  unknown:
    "a kind the scorer emits and this dashboard has no panel for — unreviewed, not agreement",
};

function leafOf(path?: string): string {
  return path ? path.split(">").pop()! : "";
}
function siteOf(c: CallRecord): string {
  const s = c.observed ?? c.recorded;
  return s?.call_file ? `${s.call_file}:${s.call_line ?? "?"}` : "";
}
function spanOf(c: CallRecord): string {
  return c.observed?.span_path ?? c.recorded?.span_path ?? "";
}

function buildFindings(calls: CallRecord[], https: HttpDiff[], scorecard?: Scorecard | null): Finding[] {
  const out: Finding[] = [];
  for (const c of calls) {
    let rank: FindingRank | null = null;
    if (c.kind === "value_diverged") rank = c.origin ? "origin" : "consequence";
    else if (c.kind === "omitted" || c.kind === "pruned_subtree") rank = "omitted";
    else if (c.kind === "novel" || c.kind === "novel_subtree") rank = "novel";
    else if (c.kind === "environmental") rank = "environmental";
    else if (c.kind === "identity_skew") rank = "identity-skew";
    else if (
      c.kind !== "matched" &&
      c.kind !== "recovered" &&
      c.kind !== "deterministic" &&
      c.blocking
    )
      // Agreement is an allow-list here too. Skipping every unrecognised kind
      // kept rows the scorer emitted as blocking — pruned_subtree,
      // novel_subtree, and at the time identity_skew — out of the findings
      // list entirely, so a reader who trusted the list saw a clean run.
      //
      // The named ranks above are placed by KIND, and two of them are not
      // verdict items at all: `environmental` and `identity-skew` are the tail
      // of RANKS, "what was never the candidate's fault" — non-blocking on the
      // ledger since #124 made a skew order rather than a difference, and
      // shown here on purpose, so a tolerated skew is visible where a reader
      // judges the run instead of hidden by its own tolerance. Their labels and
      // panels say they do not count.
      //
      // Only an UNRECOGNISED kind earns a place here by the scorer's own
      // `blocking` flag rather than by a list of benign kinds kept in the
      // viewer. Such a list would drift from the scorer the way the four-kind
      // dispatch did. A non-blocking unrecognised kind is still marked and
      // still navigable in the tree, and its panel names it — it is simply not
      // called a finding.
      rank = "unknown";
    if (!rank) continue; // matched / recovered / deterministic are not findings
    // Anchor on the side that owns the evidence: the recording for a call the
    // candidate did not make, the candidate for one the recording did not. The
    // two sides carry DIFFERENT node ids — on all 18 value-divergence rows here
    // they differ — so the side must travel with the id, never be inferred.
    const rec = c.recorded?.graph_node_id ?? null;
    const rep = c.observed?.graph_node_id ?? null;
    const order: [number | null, Side][] =
      rank === "novel" || rank === "environmental"
        ? [[rep, "rep"], [rec, "rec"]]
        : [[rec, "rec"], [rep, "rep"]];
    const [nodeId, side] = order.find(([id]) => id != null) ?? [null, "rec" as Side];
    out.push({
      rank,
      correlation: c.correlation_id ?? null,
      title: `${c.boundary}·${c.method_name}`,
      where: siteOf(c),
      span: spanOf(c),
      nodeId,
      side,
      why: c.comparison ? callComparisonText(c) : undefined,
    });
  }
  for (const d of https) {
    const finding = responseFinding(scorecard, d);
    if (!finding) continue;
    const failed = transportFailure(d);
    out.push({
      rank: finding.unavailable ? "unknown" : "http",
      correlation: d.correlation_id,
      title: `${d.request_path} · seq ${d.request_sequence}`,
      where: failed ? `no response — ${failed}` : finding.label,
      span: "",
      nodeId: null,
      side: "rep",
    });
  }
  return out.sort((a, b) => RANKS.indexOf(a.rank) - RANKS.indexOf(b.rank));
}

function FindingRow({ f, onOpen }: { f: Finding; onOpen: (f: Finding) => void }) {
  return (
    <li className={`finding rank-${f.rank}`}>
      <button className="finding-head" type="button" onClick={() => onOpen(f)}>
        <span className="fcaret">→</span>
        <span className={`fchip rank-${f.rank}`}>{f.rank}</span>
        <span className="ftitle mono">{f.title}</span>
        {f.span && <span className="fspan">@ {leafOf(f.span)}</span>}
        <span className="fwhere mono">{f.where}</span>
        {f.correlation && <span className="fcorr mono">{f.correlation.slice(0, 8)}</span>}
      </button>
      {f.why && <div className="fwhat">{f.why}</div>}
    </li>
  );
}

function FindingList({
  findings,
  onOpen,
  emptyText,
}: {
  findings: Finding[];
  onOpen: (f: Finding) => void;
  emptyText: string;
}) {
  const [show, setShow] = React.useState<FindingRank | "all">("all");
  const [shown, setShown] = React.useState(100);
  const counts = React.useMemo(() => {
    const m = new Map<FindingRank, number>();
    for (const f of findings) m.set(f.rank, (m.get(f.rank) ?? 0) + 1);
    return m;
  }, [findings]);
  const rows = show === "all" ? findings : findings.filter((f) => f.rank === show);

  if (findings.length === 0) return <p className="hint">{emptyText}</p>;

  return (
    <>
      <div className="ranktabs">
        <button
          type="button"
          className={show === "all" ? "ranktab active" : "ranktab"}
          onClick={() => setShow("all")}
        >
          all {findings.length}
        </button>
        {RANKS.filter((r) => counts.get(r)).map((r) => (
          <button
            key={r}
            type="button"
            className={show === r ? `ranktab rank-${r} active` : `ranktab rank-${r}`}
            onClick={() => setShow(r)}
            title={RANK_BLURB[r]}
          >
            {r} {counts.get(r)}
          </button>
        ))}
      </div>
      {show !== "all" && <p className="hint">{RANK_BLURB[show]}</p>}
      <p className="hint">Click a finding to open it in the execution view below.</p>
      <ul className="findings">
        {rows.slice(0, shown).map((f, i) => <FindingRow key={i} f={f} onOpen={onOpen} />)}
      </ul>
      {rows.length > shown && (
        <button type="button" className="btn" onClick={() => setShown((n) => n + 100)}>
          Show next {Math.min(100, rows.length - shown)} of {rows.length - shown} more findings
        </button>
      )}
    </>
  );
}

/* ----------------------------------------------------------------- trust --- */

/**
 * What the verdict rests on. Everything here comes from the run's own embedded
 * scorecard — including `warnings` and `correlation_scope`, which the server has
 * always emitted and which nothing rendered before this.
 */
function TrustStrip({ run }: { run: RunRow }) {
  const sc = run.scorecard;
  const rec = useQuery({ queryKey: ["recordings"], queryFn: api.recordings });
  if (!sc) return null;
  const s = sc.summary;
  const scope = sc.correlation_scope ?? [];
  const source = rec.data?.find((r) => r.recording_id === (run.recording_id ?? "").trim());
  const conf = overallConfidence(s.resolved_by_rank ?? {});

  return (
    <div className="trust">
      <div className="trustrow">
        <span className="tkey">scope</span>
        <span className="tval">
          {scope.length > 0 ? (
            <>
              <b>{scope.length}</b> correlation{scope.length === 1 ? "" : "s"} driven
              {source?.correlation_count
                ? <> out of <b>{source.correlation_count.toLocaleString()}</b> in the recording</>
                : null}
              {source?.correlation_count
                ? <span className="hint"> — the verdict judges the driven subset only</span>
                : null}
            </>
          ) : (
            <>the whole session</>
          )}
        </span>
      </div>
      <div className="trustrow">
        <span className="tkey">matching</span>
        <span className="tval">
          <b>{(s.matched_side_effect_calls ?? 0).toLocaleString()}</b> side-effect calls reconciled ·{" "}
          <ConfidenceBadge level={conf} title="the weakest address rank this run relied on" />
        </span>
      </div>
      {(sc.warnings ?? []).length > 0 && (
        <details className="evraw">
          <summary>{sc.warnings!.length} scorer notes · substitution, matching and comparison allowances</summary>
          {sc.warnings!.map((w, i) => (
            <div className="trustrow warn" key={i}>
              <span className="tkey">note</span>
              <span className="tval">{w}</span>
            </div>
          ))}
        </details>
      )}
    </div>
  );
}

/* ------------------------------------------------------------- reach ------ */

const REACH_LABEL: Record<ChangeReach, string> = {
  not_exercised: "not exercised",
  exercised: "exercised",
  flow_ran: "flow ran",
  flow_ran_weak: "flow ran (weak)",
  module_ran: "module ran",
  unknown: "unknown",
};

/**
 * Did the replay reach what this candidate changed? A verdict says whether
 * behaviour changed on the recorded traffic; this says how much of the change
 * that traffic reached. A caveat here never changes the verdict above it.
 */
function ChangeReachPanel({ run }: { run: RunRow }) {
  const q = useChangeCoverage(run.run_id);
  if (q.isLoading) return <LoadingLine>Checking which of the changed code ran</LoadingLine>;
  if (q.error) return <p className="err">Changed-code coverage could not be read: {String(q.error)}. Its execution is unproven.</p>;
  const d = q.data;
  if (!d) return <p className="hint">Changed-code coverage is not available; its execution is unproven.</p>;
  if ("unavailable" in d) {
    return (
      <div className="trust">
        <div className="trustrow">
          <span className="tkey">change</span>
          <span className="tval">not assessed — {d.unavailable}</span>
        </div>
      </div>
    );
  }
  const driven = run.scorecard?.summary.total_correlations;
  const countsDisagree = driven != null && driven !== d.driven_requests;
  const worst = d.never_ran > 0 || d.unproven > 0 || countsDisagree ? "warn" : "";
  return (
    <div className="trust">
      <div className={`trustrow ${worst}`}>
        <span className="tkey">change</span>
        <span className="tval">
          <b>{d.items.length}</b> changed item{d.items.length === 1 ? "" : "s"} between{" "}
          <code>{d.base_ref}</code> (<code>{d.merge_base.slice(0, 10)}</code>) and{" "}
          <code>{d.head.slice(0, 10)}</code> · {d.driven_requests} requests driven
          {d.caveats.length === 0 && !countsDisagree && d.items.length > 0 && d.items.every((item) => item.reach === "exercised") && (
            <> — the coverage assessment reports every changed item exercised; inspect its evidence below</>
          )}
        </span>
      </div>
      {countsDisagree && (
        <p className="hint">Coverage reports {d.driven_requests} driven requests, while this scorecard reports {driven}. These totals disagree; coverage is not proof that the changed behavior was tested.</p>
      )}
      {d.caveats.map((c, i) => (
        <div className="trustrow warn" key={i}>
          <span className="tkey">caveat</span>
          <span className="tval">{c}</span>
        </div>
      ))}
      {d.items.length > 0 && (
        <details className="evraw">
          <summary>changed items</summary>
          <table className="fieldtbl">
            <thead>
              <tr>
                <th>reach</th>
                <th>item</th>
                <th>where</th>
                <th>why</th>
              </tr>
            </thead>
            <tbody>
              {d.items.map((it, i) => (
                <tr key={i} className={it.reach === "exercised" ? undefined : "fdiff"}>
                  <td className="mono">{REACH_LABEL[it.reach] ?? it.reach}</td>
                  <td className="mono">{it.item}</td>
                  <td className="mono">
                    {it.path}:{it.lines}
                  </td>
                  <td>{it.why}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </details>
      )}
    </div>
  );
}

/* --------------------------------------------------------------- summary --- */

function Counters({ run }: { run: RunRow }) {
  const s = run.scorecard?.summary;
  if (!s) return null;
  const vd = s.value_divergences ?? 0;
  const cells: [number | string, string, boolean?][] = [
    [vd, "value divergences", vd > 0],
    [`${s.matched_correlations}/${s.total_correlations}`, "requests reproduced"],
    [s.http_status_mismatches, "http status mismatches"],
    [s.http_body_mismatches, "http body mismatches"],
    [s.side_effect_divergences, "side-effect divergences"],
    [s.omitted_calls ?? 0, "omitted calls"],
    [s.novel_calls ?? 0, "novel calls"],
    [s.inconclusive_seed_gaps ?? 0, "inconclusive seed gaps"],
  ];
  return (
    <div className="panel grid">
      {cells.map(([v, k, hot]) => (
        <div className={`metric${hot ? " hot" : ""}`} key={k}>
          <div className="v">{v}</div>
          <div className="k">{k}</div>
        </div>
      ))}
    </div>
  );
}

function BoundaryTable({ run }: { run: RunRow }) {
  const entries = Object.entries(run.scorecard?.per_boundary ?? {});
  if (entries.length === 0) return null;
  return (
    <table>
      <thead>
        <tr>
          <th>boundary</th><th>tier</th><th className="num">matched</th>
          <th className="num">diverged</th><th>kinds</th>
        </tr>
      </thead>
      <tbody>
        {entries.map(([name, b]) => (
          <tr key={name}>
            <td className="mono">{name}</td>
            <td>{b.tier ?? "—"}</td>
            <td className="num">{b.matched ?? 0}</td>
            <td className="num">
              {b.diverged ? <span className="chip fail">{b.diverged}</span> : 0}
            </td>
            <td>
              {Object.entries(b.kinds ?? {}).filter(([, n]) => n > 0).map(([k, n]) => (
                <span key={k} className="chip muted" style={{ marginRight: 4 }}>{k}: {n}</span>
              ))}
              {typeof b.note === "string" && <div className="hint">{b.note}</div>}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function CorrelationTable({ run }: { run: RunRow }) {
  const rows = run.scorecard?.per_correlation ?? [];
  if (rows.length === 0) return null;
  return (
    <table>
      <thead>
        <tr>
          <th>request (correlation)</th><th>http status</th><th>http body</th>
          <th className="num">side-effects</th><th>outcome</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={row.correlation_id}>
            <td className="mono">{row.correlation_id}</td>
            <td><span className={`chip ${row.http_status_match === undefined ? "muted" : row.http_status_match ? "pass" : "fail"}`}>{row.http_status_match === undefined ? "not published" : row.http_status_match ? "accepted" : "mismatch"}</span></td>
            <td><span className={`chip ${row.http_body_match === undefined ? "muted" : row.http_body_match ? "pass" : "fail"}`}>{row.http_body_match === undefined ? "not published" : row.http_body_match ? "accepted" : "mismatch"}</span></td>
            <td className="num">{row.side_effect_divergences ?? 0}</td>
            <td><CorrelationOutcome row={row} /></td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/* ----------------------------------------------------------------- debug --- */

function StageTimeline({ stages, runFinishedAt }: { stages: StageRow[]; runFinishedAt: string | null }) {
  if (stages.length === 0) return <p className="hint">no stage history</p>;
  return (
    <div className="stages">
      {stages.map((s) => {
        const { ms, lateMs } = stageElapsedMs(s, runFinishedAt);
        const late = lateMs >= 60_000 ? `closed ${Math.round(lateMs / 60_000)}m after the run ended` : null;
        return (
          <div className="stagebar" key={s.id}>
            <span className={`chip ${s.status}`}>{s.status}</span>
            <span className="name">
              {s.step != null && s.steps_total ? `[${s.step}/${s.steps_total}] ` : ""}{s.stage}
            </span>
            <span className="dur" title={late ?? undefined}>
              {ms < 1000 ? "<1s" : `${(ms / 1000).toFixed(0)}s`}
              {late && <span className="hint"> · {late}</span>}
            </span>
          </div>
        );
      })}
    </div>
  );
}

function ArtifactTable({ list }: { list: ArtifactRow[] }) {
  if (list.length === 0) return <p className="hint">no artifacts registered</p>;
  return (
    <table>
      <thead><tr><th>kind</th><th className="num">bytes</th><th>uri</th><th /></tr></thead>
      <tbody>
        {list.map((a) => (
          <tr key={a.id}>
            <td className="mono">{a.kind}</td>
            <td className="num">{a.bytes?.toLocaleString() ?? "—"}</td>
            <td className="hint" title={a.uri}>{a.uri.length > 64 ? `…${a.uri.slice(-64)}` : a.uri}</td>
            <td><a href={`/api/v1/artifacts/${a.id}/raw`} target="_blank" rel="noreferrer">open</a></td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Logs({ runId, active }: { runId: string; active: boolean }) {
  const logs = useQuery({
    queryKey: ["logs", runId],
    queryFn: () => api.logs(runId),
    refetchInterval: active ? 2000 : false,
  });
  const text = logs.data?.map((c) => c.lines).join("\n") ?? (logs.isLoading ? "loading…" : "");
  return <pre className="log">{text || "no logs captured"}</pre>;
}

function DebugSection({ run, result }: { run: RunRow; result: RunResult }) {
  const runId = run.run_id;
  const active = result.state === "RUNNING";
  const stages = useQuery({
    queryKey: ["stages", runId],
    queryFn: () => api.stages(runId),
    refetchInterval: active ? 2000 : false,
  });
  const artifacts = useQuery({
    queryKey: ["artifacts", runId],
    queryFn: () => api.artifacts(runId),
    enabled: !active,
  });
  return (
    <section className="debugzone">
      <h2>Raw sources <span className="hint">(?debug=1)</span></h2>
      <details open><summary>stages</summary><StageTimeline stages={stages.data ?? []} runFinishedAt={active ? null : run.finished_at} /></details>
      <details><summary>logs</summary><Logs runId={runId} active={active} /></details>
      <details><summary>artifacts</summary><ArtifactTable list={artifacts.data ?? []} /></details>
      {/* The raw execution graph is no longer a separate view: it is the
          enrichment layer of the unified view above, where it can be read
          against the ledger that gives it structure. */}
      <details>
        <summary>run row (json)</summary>
        <pre className="log">{JSON.stringify(run, null, 2)}</pre>
      </details>
    </section>
  );
}

/**
 * Under a failed pull request run's verdict: did main's baseline run fail too?
 * The answer is what separates "this PR broke something" from "the replay
 * could not run for anyone" — see `baselineContext`. The baseline is the run
 * the pull request run already names, read with the same query key the delta
 * panel uses, so it costs one request at most.
 */
function BaselineContextLine({ run }: { run: RunRow }) {
  const debug = useDebug();
  const against = runParams(run)?.delta_against ?? "";
  const failed = (run.state || "").toLowerCase() === "failed";
  const baseline = useQuery({
    queryKey: ["run", against],
    queryFn: () => api.run(against),
    enabled: failed && !!against,
    // Window-focus refetch is off app-wide, so an unfinished baseline is polled until it settles.
    refetchInterval: (q) => baselinePollMs(q.state.data?.state),
  });
  if (failed && against && baseline.isError) return <p className="hint">Main's baseline run could not be read.</p>;
  const said = baselineContext(run, baseline.data);
  if (!said) return null;
  return (
    <p className={said.shared === false ? "err" : "hint"}>
      {said.text}{" "}
      <Link to={withDebug(`/r/${against}`, debug)}>Open main's run →</Link>
    </p>
  );
}

/* ---------------------------------------------------------------- report --- */

/**
 * THE REPORT. `/r/:runId` — the shareable link.
 *
 * A pull request's run opens on what it changed compared with main; any other
 * run, and one that never finished, opens on its own result. The evidence and
 * how it was checked follow in folds. `?debug=1` only adds raw sources.
 */
export function RecordingFidelity({ run, result, paired }: { run: RunRow; result: RunResult; paired: boolean }) {
  const content = <><VerdictBanner result={result} /><Counters run={run} /></>;
  if (!paired || result.guard || !["REPRODUCED", "DIVERGED"].includes(result.state)) {
    return <section><h2>Recording fidelity</h2>{content}</section>;
  }
  const summary = run.scorecard?.summary;
  return (
    <details className="rp-fold">
      <summary>
        This PR against the recording
        <span className="note">{summary?.matched_correlations} of {summary?.total_correlations} requests match it · main is not taken into account</span>
      </summary>
      <div className="body">{content}</div>
    </details>
  );
}

/** Needs the run's whole call list. With `eager` the page is reading that
 *  anyway; otherwise it is read when this is opened, and no number is given
 *  until something has read it. */
export function AllFindings({ run, eager, onOpen }: { run: RunRow; eager: boolean; onOpen: (f: Finding) => void }) {
  const runId = run.run_id;
  const [opened, setOpened] = React.useState(false);
  const enabled = eager || opened;
  const calls = useQuery({ queryKey: ["calls", runId], queryFn: () => api.calls(runId), enabled });
  const https = useQuery({ queryKey: ["httpdiffs", runId], queryFn: () => api.httpDiffs(runId), enabled });
  const evidence = React.useMemo(
    () =>
      evidenceOf({ data: calls.data, error: calls.error }, { data: https.data, error: https.error }),
    [calls.data, calls.error, https.data, https.error],
  );
  const findings = React.useMemo(
    () => buildFindings(evidence.calls, evidence.https, run.scorecard),
    [evidence, run.scorecard],
  );
  const note = evidence.blocking
    ? "could not be read"
    : !evidence.pending
    ? `${evidence.complete ? "" : "at least "}${findings.length} findings, before main is taken into account`
    : enabled
    ? "still reading"
    : "before main is taken into account";
  return (
    <Fold title="Every finding against the recording" note={note} onOpen={() => setOpened(true)}>
      {evidence.notes.map((n) => (
        <p className="err" key={n}>
          {n}
        </p>
      ))}
      {evidence.blocking ? (
        <p className="err">{evidence.blocking}</p>
      ) : (
        <FindingList findings={findings} onOpen={onOpen} emptyText={emptyFindingsText(evidence)} />
      )}
    </Fold>
  );
}

export default function ReportPage() {
  const { runId = "" } = useParams();
  const debug = useDebug();
  const location = useLocation();
  // Opening debug keeps the case/node/side the reader is on.
  const debugHref = withDebug(location.pathname + location.search, true);
  const runsUrl = location.state?.runsUrl;
  const returnTo = typeof runsUrl === "string" && (runsUrl === "/runs" || runsUrl.startsWith("/runs?")) ? runsUrl : "/runs";
  const [searchParams, setParams] = useSearchParams();

  const run = useQuery({
    queryKey: ["run", runId],
    queryFn: () => api.run(runId),
    refetchInterval: (q) => {
      const d = q.state.data;
      if (!d || !["completed", "failed"].includes(d.state)) return 2000;
      // A finished run still follows its re-run until that finishes too.
      const rerun = d.rerun?.reruns[0];
      return rerun && !["completed", "failed"].includes(rerun.state) ? 5000 : false;
    },
  });
  const isReplay = run.data?.mode === "replay";
  const result = run.data ? resultOf(run.data) : null;
  const scored = !!run.data?.scorecard;

  // A pull request run's delta says which requests hold its own changes. Same
  // query as the delta panel's, so this reads its cache rather than refetching.
  const against = run.data ? runParams(run.data)?.delta_against ?? "" : "";
  const delta = useQuery({
    queryKey: ["delta", runId, against],
    queryFn: () => api.delta(runId, against),
    enabled: !!against,
  });
  const prDelta = !delta.error && delta.data && !("unavailable" in delta.data) ? delta.data : undefined;

  const coverage = useChangeCoverage(runId, isReplay && scored && !!against);

  // A finding is an anchor into the one execution view — the same
  // `?case=&node=&side=` selection a shared URL carries.
  const openFinding = React.useCallback(
    (f: Finding) => {
      setParams(
        (prev) => {
          const next = new URLSearchParams(prev);
          if (f.correlation) next.set("case", f.correlation);
          if (f.nodeId != null) {
            next.set("node", String(f.nodeId));
            next.set("side", f.side);
          } else {
            next.delete("node");
            next.delete("side");
          }
          return next;
        },
        { replace: true },
      );
      revealExecution(true);
    },
    [setParams],
  );

  const crumb = (
    <div className="crumb">
      <Link to={withDebug(returnTo, debug)}>Runs</Link> <span>/</span>{" "}
      <span className="hint">report</span>
    </div>
  );
  if (!run.data && !run.error) return <div className="report skel-report">{crumb}<ReportSkeleton /></div>;
  if (run.error || !run.data || !result) return <p className="err">{String(run.error)}</p>;
  const r = run.data;
  const driven = r.scorecard?.summary.total_correlations;
  const changedRequests = prDelta ? deltaReviewCounts(prDelta).affectedRequests : 0;
  const graphNote = `${changedRequests ? `${changedRequests} changed, ` : ""}${driven ?? "no"} in total`;
  const reach = against ? reachLine(coverage.data, coverage.error) : null;
  const checkedNote = reach?.items ? reach.text || reach.lead : "recording, matching, counts";
  // A failed run produced no evidence, so neither a scorecard nor a delta it left behind may speak for it.
  const comparing = !!against && scored && isReplay && result.state !== "NO_VERDICT";
  // With no comparison to lead with, the run's own result is what there is to say. One still
  // being prepared will replace it, unless the scorer could not judge the run at all.
  const none = deltaUnavailable(delta.data);
  const ownResult = !comparing || !!delta.error || (!!none && (!none.pending || result.state === "INCONCLUSIVE"));

  return (
    <div className="report">
      {crumb}
      <RunHeader run={r} />
      {runParams(r)?.purpose === "baseline" && <BaselineNote run={r.run_id} label={runParams(r)?.label} />}
      {comparing && <PrImpact run={r} against={against} />}
      {ownResult && <RecordingFidelity run={r} result={result} paired={false} />}
      <BaselineContextLine run={r} />
      {!(isReplay && scored) && <Fold title="Run details"><RunFacts run={r} /></Fold>}
      {isReplay && scored && !against && (
        <p className="hint delta-link">
          This verdict is against the tape.{" "}
          <Link to={withDebug(`/r/${r.run_id}/delta`, debug)}>
            Compare against another run of the same tape →
          </Link>
        </p>
      )}

      {isReplay && scored && (
        <div className="rp-folds">
          {/* ONE VIEW. The execution graph and the response/side-effect diff
              were two tabs answering halves of the same question — "where did
              this go wrong" and "what exactly changed there". They are one
              tree with one detail panel now. */}
          <Fold key={runId} id="execution" title="Requests and call graph" note={graphNote} open={!against || searchParams.has("case")}>
            <UnifiedView
              runId={runId}
              scorecard={r.scorecard}
              delta={prDelta}
              against={against || undefined}
              systemName={
                typeof r.params.system_under_test === "string" ? r.params.system_under_test : null
              }
            />
          </Fold>
          {prDelta && <AlreadyOnMain d={prDelta} runId={r.run_id} against={against} />}
          <Fold id="checked" title="How this was checked" note={against && coverage.isPending ? <Bar w={180} /> : checkedNote} open={!against}>
            <h3>This run</h3>
            <RunFacts run={r} />
            <h3>Did the changed code run?</h3>
            <ChangeReachPanel run={r} />
            <h3>What the comparison rests on</h3>
            <TrustStrip run={r} />
            {prDelta && (
              <Fold title="The comparison with main, in numbers">
                <ComparisonNumbers d={prDelta} runId={r.run_id} against={against} />
              </Fold>
            )}
            {!ownResult && <RecordingFidelity run={r} result={result} paired />}
            <AllFindings key={runId} run={r} eager={!against} onOpen={openFinding} />
            <Fold title="Per request"><CorrelationTable run={r} /></Fold>
            <Fold title="Per boundary"><BoundaryTable run={r} /></Fold>
            <Fold title="How calls were matched to the recording">
              <ConfidenceLadder byRank={r.scorecard?.summary.resolved_by_rank ?? {}} />
              <p className="hint">
                Confidence is the weakest address rank a match relied on. CERTAIN/HIGH are
                version-independent; UNMATCHED (positional) survived on ordering alone.
              </p>
            </Fold>
          </Fold>
        </div>
      )}

      {isReplay && !scored && (
        <p className="hint">
          Nothing was scored, so there is no evidence to report. The failure above is all that is
          known
          {!debug && <> — <Link to={debugHref} state={location.state}>show the stage history and logs</Link></>}.
        </p>
      )}

      {debug && <DebugSection run={r} result={result} />}
      {!debug && (
        <p className="hint debughint">
          Need the raw sources? <Link to={debugHref} state={location.state}>Show stages, logs, artifacts and the run row</Link>{" "}
          (<code>?debug=1</code>).
        </p>
      )}
    </div>
  );
}
