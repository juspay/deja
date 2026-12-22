import React from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { api, CallRecord, Delta, DeltaRow, RunRow, deltaFamily, deltaUnavailable } from "../lib/api";
import { callAtAddress, callEvidenceHref, useChargedCalls } from "../lib/acknowledge";
import { callComparisonText } from "../lib/comparison";
import { useDebug, withDebug } from "../lib/debug";
import { pollPending } from "../lib/deltaPanel";
import {
  alreadyOnMain,
  backOnRecording,
  callGroups,
  CallGroup,
  CallIndex,
  groupDetail,
  indexCalls,
  isPrSpecific,
  needsMainCalls,
  ReachLine,
  reachLine,
  verdictOf,
} from "../lib/prReport";
import { AcknowledgeLine } from "./Acknowledgements";
import { OUTCOME_ORDER, OutcomeGroup, sharedParent, short, useResponses } from "./DeltaSummary";
import { Bar, FieldsSkeleton, LoadingLine, VerdictSkeleton } from "./Skeleton";
import { revealExecution } from "./UnifiedView";

/**
 * The report of a pull request's run, top to bottom: one verdict in one
 * sentence, then one row per call this PR changed, then quiet folds. The
 * recording is not the question here; main is.
 */

/** A fold that builds its contents the first time it is opened: some hold
 *  thousands of rows nobody asked to see yet. */
export function Fold({ id, title, note, open = false, onOpen, children }: { id?: string; title: string; note?: React.ReactNode; open?: boolean; onOpen?: () => void; children: React.ReactNode }) {
  const [opened, setOpened] = React.useState(open);
  return (
    <details className="rp-fold" id={id} open={open} onToggle={(e) => { if (e.currentTarget.open) { setOpened(true); onOpen?.(); } }}>
      <summary>{title}{note && <span className="note">{note}</span>}</summary>
      {opened && <div className="body">{children}</div>}
    </details>
  );
}

/** Open a fold by id and bring it into view. */
function reveal(id: string) {
  const el = document.getElementById(id);
  if (el instanceof HTMLDetailsElement) el.open = true;
  el?.scrollIntoView({ behavior: "smooth", block: "start" });
}

/** Kept for good once read, so it must not be asked before the run is scored. */
export function useChangeCoverage(runId: string, enabled = true) {
  return useQuery({ queryKey: ["change-coverage", runId], queryFn: () => api.changeCoverage(runId), staleTime: Infinity, enabled });
}

/* --------------------------------------------------------------- verdict --- */

/** Whether the changed code ran is said where the verdict could be taken for
 *  proof that it did no harm: when nothing is left to review. */
export function VerdictCard({ d, reach, reachPending, children }: { d: Delta; reach: ReachLine | null; reachPending?: boolean; children?: React.ReactNode }) {
  const v = verdictOf(d);
  const saysReach = v.tone === "same" || v.tone === "accepted";
  return (
    <div className={`rp-verdict ${v.tone}`}>
      <strong>{v.title}</strong>
      {v.detail && <p>{v.detail}</p>}
      {children}
      {saysReach && reachPending && <p className="reach"><Bar w="52%" /></p>}
      {saysReach && reach && (
        <p className={reach.warn ? "reach warn" : "reach"}>
          {reach.lead && <b>{reach.lead} </b>}
          {reach.text}
          {reach.items && <>{" "}<button type="button" className="linkish" onClick={() => reveal("checked")}>See which</button></>}
        </p>
      )}
    </div>
  );
}

/* ---------------------------------------------------------- what changed --- */

const SHOWN_FIELDS = 5;
const SIGN = { added: "+", removed: "−", changed: "~" } as const;

/** Every request of a call group, with the way to its exact place in the
 *  call graph. `compared` also says how the scorer judged each call, or that
 *  it can't be found, once the calls have been read. */
function RequestLinks({ rows, calls, runId, compared }: { rows: DeltaRow[]; calls: CallIndex; runId: string; compared?: boolean }) {
  const debug = useDebug();
  const [shown, setShown] = React.useState(50);
  return (
    <>
      <ul className="rp-requests">
        {rows.slice(0, shown).map((row, i) => {
          const id = row.address.correlation;
          const own = calls.get(id) ?? [];
          const href = callEvidenceHref(runId, row.address, own) ?? `/r/${runId}?case=${encodeURIComponent(id)}`;
          const call = compared ? callAtAddress(row.address, own) : null;
          return (
            <li key={i}>
              <Link className="mono" title={id} to={withDebug(href, debug)} onClick={() => revealExecution(true)}>{short(id)}</Link>
              {compared && <span className="hint">{call ? callComparisonText(call) : "Comparison details not published at this exact address."}</span>}
            </li>
          );
        })}
      </ul>
      {rows.length > shown && <button type="button" className="linkish" onClick={() => setShown((n) => n + 200)}>Show {Math.min(200, rows.length - shown)} more of {rows.length - shown}</button>}
    </>
  );
}

export function ChangedCall({ g, parent, prCalls, mainCalls, runId, loading, mainError, mixed }: {
  g: CallGroup;
  /** The span every change on the page sits under. Left out when the same
   *  call changed at several places, which only the full place tells apart. */
  parent?: string;
  prCalls: CallIndex;
  mainCalls: CallIndex | undefined;
  runId: string;
  loading: boolean;
  mainError?: string;
  /** Some calls on this page block and some don't, so this one says which. */
  mixed: boolean;
}) {
  const debug = useDebug();
  const detail = React.useMemo(() => (loading ? null : groupDetail(g, prCalls, mainCalls)), [g, prCalls, mainCalls, loading]);
  const n = g.requests.length;
  const first = g.rows[0].address;
  const href = callEvidenceHref(runId, first, prCalls.get(first.correlation) ?? []) ?? `/r/${runId}?case=${encodeURIComponent(first.correlation)}`;
  const on = (k: number) => (k === n ? "" : ` on ${k} request${k === 1 ? "" : "s"}`);
  const lines = detail?.fields.filter((f) => f.kind !== "changed") ?? [];
  const changed = detail?.fields.filter((f) => f.kind === "changed") ?? [];
  return (
    <div className="rp-call">
      <div>
        <div className="mono name">{g.boundary} · {g.operation}{detail?.table && ` · ${detail.table}`}{mixed && !g.blocking && <span className="chip muted">doesn't block</span>}</div>
        <div className="where" title={g.where}>in {parent ?? g.where}</div>
        {!detail && <FieldsSkeleton />}
        {detail && (
          <>
            {detail.added > 0 && <div className="field added mono">+ new call{on(detail.added)}</div>}
            {detail.dropped > 0 && <div className="field removed mono">− call no longer made{on(detail.dropped)}</div>}
            {detail.replaced > 0 && <div className="also">The same call, made differently{on(detail.replaced)}:</div>}
            {lines.slice(0, SHOWN_FIELDS).map((f) => (
              <div key={`${f.kind}${f.label}`} className={`field ${f.kind} mono`} title={f.paths.join("\n")}>
                {SIGN[f.kind]} {f.label}{f.value !== undefined && `: ${f.value}`}<span className="on">{on(f.requests)}</span>
              </div>
            ))}
            {lines.length > SHOWN_FIELDS && <div className="also">and {lines.length - SHOWN_FIELDS} more added or removed</div>}
            {changed.length > 0 && (
              <div className="also" title={changed.flatMap((f) => f.paths).join("\n")}>
                {lines.length + detail.added + detail.dropped > 0 ? "Also differs: " : "Differs: "}
                {changed.slice(0, SHOWN_FIELDS).map((f) => `${f.label}${on(f.requests)}`).join(", ")}
                {changed.length > SHOWN_FIELDS && ` and ${changed.length - SHOWN_FIELDS} more`}
              </div>
            )}
            {detail.unread > 0 && (
              <div className="also">
                {mainError
                  ? `Main's calls could not be read, so what differs on ${detail.unread} request${detail.unread === 1 ? "" : "s"} isn't listed: ${mainError}`
                  : `The difference on ${detail.unread} request${detail.unread === 1 ? "" : "s"} can't be shown field by field.`}
              </div>
            )}
          </>
        )}
        <Fold title={`All ${g.rows.length === n ? `${n} request${n === 1 ? "" : "s"}` : `${g.rows.length} calls on ${n} request${n === 1 ? "" : "s"}`}`}>
          <RequestLinks rows={g.rows} calls={prCalls} runId={runId} />
        </Fold>
      </div>
      <div className="n">
        <div>{n} request{n === 1 ? "" : "s"}</div>
        <Link to={withDebug(href, debug)} onClick={() => revealExecution(true)}>See the diff</Link>
      </div>
    </div>
  );
}

const asIndex = (calls: CallRecord[] | undefined) => indexCalls(calls ?? []);

export function WhatChanged({ d, runId, against }: { d: Delta; runId: string; against: string }) {
  const specific = React.useMemo(() => d.rows.filter(isPrSpecific), [d]);
  const groups = React.useMemo(() => callGroups(specific), [specific]);
  const parent = React.useMemo(() => sharedParent(specific.filter((r) => r.address.kind === "call"))?.label, [specific]);
  const wantMain = React.useMemo(() => needsMainCalls(specific), [specific]);
  const restored = React.useMemo(() => callGroups(d.rows.filter(backOnRecording)), [d]);
  const remade = React.useMemo(() => callGroups(d.rows.filter((r) => deltaFamily(r.bucket) === "resolved" && !backOnRecording(r))), [d]);
  const wantCalls = groups.length > 0;
  const calls = useChargedCalls(runId, against, "y", wantCalls);
  const mainCalls = useChargedCalls(runId, against, "m", wantMain);
  const prIndex = React.useMemo(() => asIndex(calls.data), [calls.data]);
  const mainIndex = React.useMemo(() => (mainCalls.data ? asIndex(mainCalls.data) : undefined), [mainCalls.data]);
  const { reqs, prRead, mainRead, mainSha } = useResponses(d, runId, against);
  const moved = OUTCOME_ORDER.filter((o) => o !== "same" && o !== "clean").map((o) => [o, reqs.filter((r) => r.outcome === o)] as const).filter(([, rs]) => rs.length > 0);
  const responseRows = d.rows.some((r) => r.address.kind !== "call" && !["inherited", "clean"].includes(deltaFamily(r.bucket)));
  if (groups.length + restored.length + remade.length === 0 && !responseRows) return null;
  const placeOf = (g: CallGroup) => groups.some((o) => o !== g && o.boundary === g.boundary && o.operation === g.operation) ? undefined : parent;
  // Pending, not loading: a read paused offline has not answered either.
  const readingCalls = wantCalls && calls.isPending;
  const readingMain = wantMain && mainCalls.isPending;
  // A table drawn before main's side is read would call its values unpublished.
  const readingResponses = responseRows && prRead.state !== "failed" && (prRead.state === "pending" || mainRead.state === "pending");
  const reading = readingCalls || readingMain || readingResponses;
  const mixed = groups.some((g) => g.blocking) && groups.some((g) => !g.blocking);
  return (
    <section className="rp-changes">
      {(groups.length > 0 || responseRows) && (
        <div className="title">
          <h2>What changed</h2>
          {reading && <LoadingLine slow="Large runs can take up to 30 seconds.">Reading what differs.</LoadingLine>}
        </div>
      )}
      {responseRows && prRead.state === "failed" && <p className="err">This PR's responses could not be read, so the changed fields aren't listed: {prRead.reason}</p>}
      {responseRows && mainRead.state === "failed" && <p className="err">Main's responses could not be read, so its values are missing below: {mainRead.reason}</p>}
      {readingResponses ? <FieldsSkeleton /> : moved.map(([o, rs]) => <OutcomeGroup key={o} outcome={o} reqs={rs} runId={runId} mainSha={mainSha} open />)}
      {calls.error && <p className="err">This run's calls could not be read, so what differs isn't listed: {String(calls.error)}</p>}
      {!calls.error && groups.map((g) => (
        <ChangedCall key={g.key} g={g} parent={placeOf(g)} prCalls={prIndex} mainCalls={mainIndex} runId={runId} mixed={mixed}
          loading={readingCalls || (readingMain && needsMainCalls(g.rows))}
          mainError={mainCalls.error ? String(mainCalls.error) : undefined} />
      ))}
      {calls.error && groups.map((g) => <div className="rp-call" key={g.key}><div><div className="mono name">{g.boundary} · {g.operation}</div><div className="where">{g.where}</div></div><div className="n">{g.requests.length} request{g.requests.length === 1 ? "" : "s"}</div></div>)}
      {restored.length > 0 && (
        <Fold title="Calls back on the recording" note={`${restored.length} call${restored.length === 1 ? "" : "s"} where main differs and this PR doesn't`}>
          <UnchargedCalls groups={restored} runId={runId} />
        </Fold>
      )}
      {remade.length > 0 && (
        <Fold title="Calls main leaves out, made differently here" note={`${remade.length} call${remade.length === 1 ? "" : "s"} this PR makes, but not as recorded`}>
          <UnchargedCalls groups={remade} runId={runId} />
        </Fold>
      )}
    </section>
  );
}

/* ------------------------------------------------- already different on main --- */

function SharedCall({ g, calls, runId, read }: { g: CallGroup; calls: CallIndex; runId: string; read: boolean }) {
  return (
    <Fold title={`${g.boundary} · ${g.operation}`} note={`${g.requests.length} request${g.requests.length === 1 ? "" : "s"} · ${g.where}`}>
      <RequestLinks rows={g.rows} calls={calls} runId={runId} compared={read} />
    </Fold>
  );
}

/** Calls the PR is not charged with. Only the run's whole list holds them, so
 *  this is rendered inside a fold and read once that is opened. */
function UnchargedCalls({ groups, runId }: { groups: CallGroup[]; runId: string }) {
  const calls = useQuery({ queryKey: ["calls", runId], queryFn: () => api.calls(runId), enabled: groups.length > 0 });
  const index = React.useMemo(() => asIndex(calls.data), [calls.data]);
  return (
    <>
      {calls.error && <p className="err">This run's calls could not be read, so how each was judged isn't shown: {String(calls.error)}</p>}
      {groups.length > 0 && calls.isPending && <LoadingLine>Reading the captured calls</LoadingLine>}
      {groups.map((g) => <SharedCall key={g.key} g={g} calls={index} runId={runId} read={!!calls.data} />)}
    </>
  );
}

function SharedBody({ d, runId, against }: { d: Delta; runId: string; against: string }) {
  const groups = React.useMemo(() => callGroups(d.rows.filter((r) => deltaFamily(r.bucket) === "inherited")), [d]);
  const { reqs, prRead, mainRead, mainSha } = useResponses(d, runId, against);
  const responses = new Set(d.rows.flatMap((r) => (r.address.kind !== "call" && deltaFamily(r.bucket) === "inherited" ? [`${r.address.correlation} ${r.address.request_sequence ?? 0}`] : []))).size;
  const same = reqs.filter((r) => r.outcome === "same");
  const reading = responses > 0 && prRead.state !== "failed" && (prRead.state === "pending" || mainRead.state === "pending");
  const mixed = prRead.state === "ok" && !reading ? responses - same.length : 0;
  return (
    <>
      <p className="hint">Main and this PR differ from the recording in the same way here, so none of it is counted against the PR.</p>
      {responses > 0 && prRead.state === "failed" && <p className="err">This PR's responses could not be read, so {responses} response{responses === 1 ? "" : "s"} that differ{responses === 1 ? "s" : ""} the same way on main {responses === 1 ? "isn't" : "aren't"} listed: {prRead.reason}</p>}
      {responses > 0 && mainRead.state === "failed" && <p className="err">Main's responses could not be read, so its values are missing below: {mainRead.reason}</p>}
      {reading && <LoadingLine>Reading what differs</LoadingLine>}
      <UnchargedCalls groups={groups} runId={runId} />
      {!reading && <OutcomeGroup outcome="same" reqs={same} runId={runId} mainSha={mainSha} open={false} />}
      {mixed > 0 && <p className="hint">{mixed} more response{mixed === 1 ? "" : "s"} also differ{mixed === 1 ? "s" : ""} from main, and {mixed === 1 ? "is" : "are"} listed under What changed.</p>}
    </>
  );
}

export function AlreadyOnMain({ d, runId, against }: { d: Delta; runId: string; against: string }) {
  const n = alreadyOnMain(d);
  if (n === 0) return null;
  return (
    <Fold title="Already different on main" note={`${n} of ${d.covered_correlations} requests, not caused by this PR`}>
      <SharedBody d={d} runId={runId} against={against} />
    </Fold>
  );
}

/* ---------------------------------------------------------------- report --- */

/** The verdict and what changed. Pending while a side is still being scored,
 *  polled only then. */
export function PrImpact({ run, against }: { run: RunRow; against: string }) {
  const runId = run.run_id;
  const delta = useQuery({
    queryKey: ["delta", runId, against],
    queryFn: () => api.delta(runId, against),
    refetchInterval: (q) => (pollPending(q.state.data, q.state.dataUpdateCount) ? 15000 : false),
  });
  const updates = useQueryClient().getQueryState(["delta", runId, against])?.dataUpdateCount ?? 0;
  const coverage = useChangeCoverage(runId);
  if (delta.error) return <div className="rp-verdict unknown"><strong>The comparison with main could not be read</strong><p>{String(delta.error)}</p></div>;
  // Not `isLoading`: a read paused offline has neither answered nor failed.
  if (!delta.data) return <VerdictSkeleton />;
  const none = deltaUnavailable(delta.data);
  if (none) {
    const title = none.tapeMismatch
      ? "This run can't be compared with main's: they used different recordings"
      : !none.pending
      ? "There is no comparison with main"
      : pollPending(delta.data, updates)
      ? "The comparison with main isn't ready yet"
      : "The comparison with main still isn't ready; reload to check again";
    return <div className={`rp-verdict ${none.tapeMismatch ? "review" : "unknown"}`}><strong>{title}</strong><p>{none.why}</p></div>;
  }
  const d = delta.data as Delta;
  return (
    <>
      <VerdictCard d={d} reach={reachLine(coverage.data, coverage.error)} reachPending={coverage.isPending}>
        <AcknowledgeLine runId={runId} d={d} calls={callGroups(d.rows.filter((r) => isPrSpecific(r) && r.blocking)).length} />
      </VerdictCard>
      <WhatChanged d={d} runId={runId} against={against} />
    </>
  );
}
