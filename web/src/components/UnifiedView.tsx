import { GraphSkeleton } from "./Skeleton";
import React from "react";
import { useQuery } from "@tanstack/react-query";
import { useSearchParams } from "react-router-dom";
import { api, CallRecord, Delta, DeltaRow, GraphNode, Scorecard, SpanShapeOutcome } from "../lib/api";
import { changeLabel, flattenPrPath, overlayOf, PR_LABEL, PrAt, sideText, verdictText } from "../lib/prOverlay";
import { callAtAddress } from "../lib/acknowledge";
import {
  ancestorKeys,
  buildSpine,
  CallEntry,
  CaseModel,
  flatten,
  Mark,
  MARK_ORDER,
  Side,
  SpineNode,
} from "../lib/spine";
import { diffArgs, LeafDiff } from "../lib/argdiff";
import { useSystems } from "../lib/systems";
import { JsonView, ValuePair } from "./JsonView";
import { CallComparison, ResponseEvidence } from "./Comparison";
import { callComparisonText } from "../lib/comparison";
import { ConfidenceBadge, levelForRank } from "./Confidence";
import { evidenceOf } from "../lib/evidence";

/* ------------------------------------------------------------------ layout --
 *
 * ONE MERGED TREE WITH PER-SIDE MARKS, not two trees side by side: pairing here
 * is an identity from the ledger — 133 of 168 sites on the live run carry both a
 * recorded and an observed side on the same row — whereas two independent trees
 * can only be aligned by name and ordinal, which is exactly the algorithm that
 * pairs 0 of 5,076 rows and prints "skipped" 5,076 times today; the merged tree
 * also stops spending half the width re-printing the 79% of span names that are
 * identical on both sides, leaving room for the two duration columns that are
 * the only genuinely per-side facts.
 */

const MARK_LABEL: Record<Mark, string> = {
  origin: "origin",
  consequence: "consequence",
  "field-diff": "field diff",
  response: "response",
  omitted: "omitted",
  "missing-span": "missing span",
  novel: "novel",
  "novel-span": "novel span",
  environmental: "environmental",
  "identity-skew": "identity skew",
  unknown: "unrecognised kind",
  "non-blocking": "non-blocking",
  matched: "matched",
};

const PRESENCE_LABEL: Record<SpineNode["presence"], string> = {
  both: "both sides",
  // NEVER "did not run during replay". /calls carries no span-presence evidence
  // whatsoever: every one of the 35 record-only sites on this run is record-only
  // solely because its own calls were classified `omitted`. A confident absence
  // claim would be a verdict invented out of missing data.
  "record-only": "no replay-side evidence",
  "replay-only": "no record-side evidence",
  "no-evidence": "no boundary events",
};

function fmtMs(v: number | null): string {
  if (v == null) return "";
  return v >= 100 ? `${v.toFixed(0)}ms` : v >= 1 ? `${v.toFixed(1)}ms` : `${v.toFixed(2)}ms`;
}

function siteOf(c: CallRecord): string {
  const s = c.recorded ?? c.observed;
  return s?.call_file ? `${s.call_file}:${s.call_line ?? "?"}` : "";
}

/* ------------------------------------------------------------- leaf diffing */

/** Compact raw numeric-array rendering; no cryptographic meaning is inferred. */
function numericArrayLength(v: unknown): number | null {
  return Array.isArray(v) && v.length > 0 && v.every((x) => typeof x === "number") ? v.length : null;
}

function LeafRow({ d, labels }: { d: LeafDiff; labels?: [string, string] }) {
  const a = numericArrayLength(d.recorded);
  const b = numericArrayLength(d.candidate);
  return (
    <div className="leafdiff">
      <div className="jpath">{d.path || "(value)"}</div>
      {a != null && b != null ? (
        <div className="suppressed">
          captured numeric arrays — {a} elements recorded, {b} replayed. Read the scorer's comparison above for their behavioral classification.
        </div>
      ) : (
        <ValuePair baseline={d.recorded} candidate={d.candidate} labels={labels} />
      )}
    </div>
  );
}

function FieldDiff({ recorded, candidate }: { recorded: unknown; candidate: unknown }) {
  const leaves = React.useMemo(() => diffArgs(recorded, candidate), [recorded, candidate]);
  if (leaves.length === 0)
    return <p className="hint">This raw inspection found no displayed leaf differences. The scorer's judgment is shown above.</p>;
  return (
    <>
      <p className="hint">
        {leaves.length} displayed raw difference{leaves.length === 1 ? "" : "s"}. These highlights do not decide the verdict.
      </p>
      <div className="argdiff">
        {leaves.map((d, i) => (
          <LeafRow key={i} d={d} />
        ))}
      </div>
    </>
  );
}

/* ---------------------------------------------------------- evidence panels */

function CallHead({ c }: { c: CallRecord }) {
  const rank = c.resolved_rank;
  return (
    <>
    <div className="evhead">
      <span className="bm">
        <b>{c.boundary}</b>·{c.method_name}
      </span>
      {rank != null && (
        <ConfidenceBadge level={levelForRank(rank)} title={`resolved at rank ${rank}`} />
      )}
      {c.blocking && <span className="chip fail">blocking</span>}
      <span className="where">{siteOf(c)}</span>
    </div>
    <CallComparison call={c} />
    </>
  );
}

/**
 * The two sides of one ledger row sitting at two different spans. Shown at both,
 * and named at both, because it is a structural divergence in its own right —
 * and, when the result types also disagree, a strong hint the pair is wrong.
 */
function SplitSpans({ e }: { e: CallEntry }) {
  const rec = e.call.recorded?.span_path;
  const rep = e.call.observed?.span_path;
  if (!rec || !rep || rec === rep) return null;
  const here = e.sides[0] === "rec" ? "recorded" : "replayed";
  const other = e.sides[0] === "rec" ? rep : rec;
  return (
    <p className="evwarn">
      This row&rsquo;s two sides sit at <b>different spans</b>. You are looking at its {here} side;
      the other is at <code>{other.split(">").pop()}</code>. The same row is shown there too.
    </p>
  );
}

function typeNameOf(v: unknown): string | null {
  const o = v as { type_name?: unknown } | null | undefined;
  return o && typeof o.type_name === "string" ? o.type_name : null;
}

/** Where a card sits: whether a PR story is above it, and which calls' arguments it already compared. */
export type CardContext = { argsInStory?: boolean; hasStory?: boolean };

export type EvidenceFolds = {
  /** `hidden`: the story above already compares these arguments; `against`: it compared main instead. */
  args: "hidden" | "raw" | "against";
  argsOpen: boolean;
  /** `served`: the replay returned the recorded response and captured none of its own. */
  result: "served" | "diff";
  resultOpen: boolean;
};

/** Which raw folds a call's card draws, and which one opens; one rule for every card. */
export function evidenceFolds(c: CallRecord, ctx: { argsInStory: boolean; hasStory: boolean; finding: boolean }): EvidenceFolds {
  const subject = ctx.finding && c.comparison?.version === 1 ? c.comparison.subject : null;
  // A substituted call has no replayed result of its own, so a diff would read as "returned nothing".
  const served = !c.stopped && c.recorded?.result !== undefined && c.observed?.result == null;
  return {
    args: ctx.argsInStory ? "hidden" : ctx.hasStory ? "against" : "raw",
    argsOpen: subject === "arguments",
    result: served ? "served" : "diff",
    resultOpen: subject === "result" && c.recorded?.result !== undefined && c.observed?.result != null,
  };
}

/** The recorded response the replay was given back, in place of a diff against nothing. */
function ServedResult({ c }: { c: CallRecord }) {
  return (
    <details className="evraw">
      <summary>Recorded response (served to the replay)</summary>
      <p className="hint">The replay served the recorded response; it captured none of its own.</p>
      <JsonView value={c.recorded?.result} />
    </details>
  );
}

/** A scorer-published value finding; origin does not identify replay strategy. */
export function ValueDiverged({ e, argsInStory = false, hasStory = false }: { e: CallEntry } & CardContext) {
  const c = e.call;
  const stopped = !!c.stopped;
  const subject = c.comparison?.version === 1 ? c.comparison.subject : null;
  const tr = typeNameOf(c.recorded?.result);
  const to = typeNameOf(c.observed?.result);
  const folds = evidenceFolds(c, { argsInStory, hasStory, finding: true });
  return (
    <div className="evidence ev-value">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        <b>{c.origin ? "Origin in the comparison ledger." : "Downstream finding in the comparison ledger."}</b>{" "}
        {stopped
          ? "Replay refused this call because its arguments could not be served from the recording."
          : subject === "arguments"
            ? "The finding concerns the requested arguments. A recorded response can still be substituted when arguments differ."
            : subject === "result"
              ? "The finding concerns the compared result."
              : "The scorer did not publish a supported comparison subject for this call."}{" "}
        This classification alone does not establish which boundary executed or caused a later change.
      </p>
      {tr && to && tr !== to && (
        <p className="evwarn">
          The two sides report different result types — <code>{tr}</code> against <code>{to}</code>.
          Consequence pairing keys on (correlation, boundary, method) and not on the span path, so
          this row may be a mis-pairing rather than a divergence. Read it as a question, not a
          finding.
        </p>
      )}
      {stopped ? (
        <>
          <details className="evraw">
            <summary>Raw captured arguments</summary>
            <FieldDiff recorded={c.recorded?.args} candidate={c.observed?.args} />
            <FullArguments c={c} />
          </details>
          <h4>result</h4>
          <p className="hint">
            No replayed result: the call was refused before it ran, so there is nothing to set
            against the recorded one.
          </p>
          <details className="evraw">
            <summary>recorded result</summary>
            <JsonView value={c.recorded?.result} />
          </details>
        </>
      ) : (
        <>
          {folds.result === "served" ? (
            <ServedResult c={c} />
          ) : (
            <details className="evraw" open={folds.resultOpen}>
              <summary>Raw captured result</summary>
              <FieldDiff recorded={c.recorded?.result} candidate={c.observed?.result} />
              <ValuePair baseline={c.recorded?.result} candidate={c.observed?.result} />
            </details>
          )}
          {folds.args !== "hidden" && (
            <details className="evraw" open={folds.argsOpen}>
              <summary>{folds.args === "against" ? "Arguments against the recording" : "Raw captured arguments"}</summary>
              <FieldDiff recorded={c.recorded?.args} candidate={c.observed?.args} />
              <FullArguments c={c} />
            </details>
          )}
        </>
      )}
    </div>
  );
}

/**
 * Both sides' arguments in full, folded away. The leaf diff above names what
 * changed; this is for reading the whole request around it — the headers that
 * did not change, the body as sent — when the leaf alone is not enough.
 */
function FullArguments({ c }: { c: CallRecord }) {
  if (c.recorded?.args === undefined && c.observed?.args === undefined) return null;
  return (
    <details className="evraw">
      <summary>full arguments, recorded and replayed</summary>
      <ValuePair baseline={c.recorded?.args} candidate={c.observed?.args} />
    </details>
  );
}

/** OMITTED — a call the recording made that the replay ledger does not carry. */
function Omitted({ e }: { e: CallEntry }) {
  const c = e.call;
  return (
    <div className="evidence ev-omitted">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        The recording made this call. The replay ledger has no call to pair it with.
      </p>
      <p className="evlimit">
        That is the absence of a <i>call</i>, not proof the span never ran: <code>/calls</code>{" "}
        carries no span-presence evidence of any kind. The candidate may have taken a different path
        here, or reached the same span and made no boundary call.
      </p>
      <h4>recorded arguments</h4>
      <JsonView value={c.recorded?.args} />
      <h4>recorded result</h4>
      <JsonView value={c.recorded?.result} />
      <p className="hint">
        Nothing is shown for the replay side because nothing was published for it.
      </p>
    </div>
  );
}

/** ENVIRONMENTAL — the replay sandbox, not the candidate. */
function Environmental({ e, note }: { e: CallEntry; note: string | null }) {
  const c = e.call;
  return (
    <div className="evidence ev-env">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        The candidate made this call and the recording has none to pair with it, at a boundary the
        scorer tiers <b>environmental</b>. It is <b>not</b> attributed to the candidate.
      </p>
      {note && <p className="evnote">The scorer&rsquo;s own note on {c.boundary}: &ldquo;{note}&rdquo;</p>}
      <h4>arguments the candidate sent</h4>
      <JsonView value={c.observed?.args} />
    </div>
  );
}

/** NOVEL — a call the candidate made that the recording did not. */
/* ---- HTTP-shaped args, projected to comparable facts ----
 *
 * The facts the retired `ucs::connector_call` scored span used to capture at
 * record time — method, url split into origin/path/query KEYS (values dropped:
 * some connectors carry credentials there), header NAMES, body shape — derived
 * here at render time from the boundary records both sides already carry.
 * Values are never shown: the tape args are full-fidelity, the projection is
 * the safe view of them. Works on any args object shaped {method, url, …},
 * whichever system recorded it. */
type HttpFacts = {
  method?: string;
  origin?: string;
  path?: string;
  queryKeys?: string;
  headerNames?: string[];
  body?: string;
};

function httpFactsOf(args: unknown): HttpFacts | null {
  if (!args || typeof args !== "object" || Array.isArray(args)) return null;
  const a = args as Record<string, unknown>;
  if (typeof a.url !== "string" || typeof a.method !== "string") return null;
  const out: HttpFacts = { method: a.method };
  try {
    const u = new URL(a.url);
    out.origin = u.origin;
    out.path = u.pathname;
    out.queryKeys = Array.from(new Set(Array.from(u.searchParams.keys()))).sort().join(",");
  } catch {
    out.path = a.url;
  }
  // Headers arrive as [name, value] pairs, an array of one-key objects, or a
  // plain object, depending on which system's codec wrote the record.
  const names = new Set<string>();
  const h = a.headers;
  if (Array.isArray(h)) {
    for (const entry of h) {
      if (Array.isArray(entry) && typeof entry[0] === "string") names.add(entry[0].toLowerCase());
      else if (entry && typeof entry === "object")
        for (const k of Object.keys(entry)) names.add(k.toLowerCase());
    }
  } else if (h && typeof h === "object") {
    for (const k of Object.keys(h)) names.add(k.toLowerCase());
  }
  if (names.size > 0) out.headerNames = Array.from(names).sort();
  const b = a.body;
  if (typeof b === "string") {
    const kind = b.trimStart().startsWith("{")
      ? "json"
      : b.includes("=") && !b.includes(" ")
        ? "form-urlencoded"
        : "text";
    out.body = `${kind} · ${b.length} chars`;
  } else if (b != null) {
    out.body = "structured";
  }
  return out;
}

function HttpCallFacts({ e }: { e: CallEntry }) {
  const rec = httpFactsOf(e.call.recorded?.args);
  const obs = httpFactsOf(e.call.observed?.args);
  if (!rec && !obs) return null;
  const names = (f?: HttpFacts | null) => f?.headerNames?.join(",");
  const facts: [string, string | undefined, string | undefined][] = [
    ["method", rec?.method, obs?.method],
    ["url.origin", rec?.origin, obs?.origin],
    ["url.path", rec?.path, obs?.path],
    ["url.query_keys", rec?.queryKeys, obs?.queryKeys],
    ["headers.names", names(rec), names(obs)],
    ["body", rec?.body, obs?.body],
  ];
  // Name the drifted facet — the diagnosis the retired scored span provided.
  const extra = (obs?.headerNames ?? []).filter((n) => !(rec?.headerNames ?? []).includes(n));
  const missing = (rec?.headerNames ?? []).filter((n) => !(obs?.headerNames ?? []).includes(n));
  return (
    <div className="scoredfields">
      <div className="hint">network-call facts — derived from the boundary record, values never shown</div>
      <table className="fieldtbl">
        <thead>
          <tr>
            <th>fact</th>
            <th>record</th>
            <th>replay</th>
          </tr>
        </thead>
        <tbody>
          {facts
            .filter(([, r, o]) => r !== undefined || o !== undefined)
            .map(([k, r, o]) => (
              <tr key={k} className={r !== undefined && o !== undefined && r !== o ? "fdiff" : undefined}>
                <td className="mono">{k}</td>
                <td className="mono val">{r ?? "—"}</td>
                <td className="mono val">{o ?? "—"}</td>
              </tr>
            ))}
        </tbody>
      </table>
      {rec && obs && (extra.length > 0 || missing.length > 0) && (
        <p className="hint">
          {extra.length > 0 && (
            <>
              replay adds: <code>{extra.join(", ")}</code>{" "}
            </>
          )}
          {missing.length > 0 && (
            <>
              replay lacks: <code>{missing.join(", ")}</code>
            </>
          )}
        </p>
      )}
    </div>
  );
}

function Novel({ e }: { e: CallEntry }) {
  const c = e.call;
  return (
    <div className="evidence ev-novel">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">The candidate made this call; the recording has none to pair with it.</p>
      <HttpCallFacts e={e} />
      <h4>arguments the candidate sent</h4>
      <JsonView value={c.observed?.args} />
    </div>
  );
}

/** MATCHED — reconciled. Shown so that clicking any span answers something. */
function PrunedSubtree({ e }: { e: CallEntry }) {
  const c = e.call;
  return (
    <div className="evidence ev-omitted">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        The recording made this call. On the replay side the subtree above it was pruned, so there
        is nothing to pair it with{c.blocking ? " — and the scorer counts this toward the verdict" : ""}.
      </p>
      <p className="evlimit">
        Pruning is a statement about the <i>tree</i>, not about this call: the candidate diverged
        somewhere above and everything beneath went with it. The cause is the pruning point, not
        this row.
      </p>
      <h4>recorded arguments</h4>
      <JsonView value={c.recorded?.args} />
      <h4>recorded result</h4>
      <JsonView value={c.recorded?.result} />
    </div>
  );
}

function NovelSubtree({ e }: { e: CallEntry }) {
  const c = e.call;
  return (
    <div className="evidence ev-novel">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        The candidate produced this call inside a subtree the recording has no counterpart for
        {c.blocking ? ", and the scorer counts it toward the verdict" : ""}.
      </p>
      <p className="evlimit">
        As with a pruned subtree, the cause is where the trees parted, not this row.
      </p>
      <h4>observed arguments</h4>
      <JsonView value={c.observed?.args} />
      <h4>observed result</h4>
      <JsonView value={c.observed?.result} />
    </div>
  );
}

function IdentitySkew({ e }: { e: CallEntry }) {
  const c = e.call;
  return (
    <div className="evidence ev-identity-skew">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        Both sides made this call, but they do not agree on which recorded call it is. The replay
        lookup served one event while structural alignment picked another
        {c.blocking ? "; the scorer counts this toward the verdict" : ""}.
      </p>
      <p className="evlimit">
        The values below may well match. That is not reassurance — a skew means the address is
        ambiguous, so a later call can be served the wrong recorded value without anything here
        looking wrong.
      </p>
      <h4>recorded</h4>
      <JsonView value={c.recorded?.result} />
      <h4>observed</h4>
      <JsonView value={c.observed?.result} />
    </div>
  );
}

function UnrecognisedKind({ e }: { e: CallEntry }) {
  const c = e.call;
  return (
    <div className="evidence ev-unknown">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">
        This dashboard has no panel for kind <code>{c.kind}</code>. The scorer marks it{" "}
        {c.blocking ? "BLOCKING — it counts against the verdict" : "non-blocking"}. Both sides are
        shown raw below.
      </p>
      <p className="evlimit">
        This is not a verdict. The scorer knows what this kind means and this build does not — read
        the row as unreviewed, not as agreement.
      </p>
      <h4>recorded</h4>
      <JsonView value={c.recorded?.result} />
      <h4>observed</h4>
      <JsonView value={c.observed?.result} />
    </div>
  );
}

export function Matched({ e, argsInStory = false, hasStory = false }: { e: CallEntry } & CardContext) {
  const c = e.call;
  // Agreement, not a finding: nothing opens by itself.
  const folds = evidenceFolds(c, { argsInStory, hasStory, finding: false });
  return (
    <div className="evidence ev-matched">
      <CallHead c={c} />
      <SplitSpans e={e} />
      <p className="evwhat">Reconciled by the scorer's call classification.</p>
      {(httpFactsOf(c.recorded?.args) || httpFactsOf(c.observed?.args)) && (
        <details className="evraw"><summary>Captured network-call facts</summary><HttpCallFacts e={e} /></details>
      )}
      {c.recorded?.args !== undefined && folds.args !== "hidden" && (
        <details className="evraw">
          <summary>{folds.args === "against" ? "Arguments against the recording" : "Raw captured arguments, recorded and replayed"}</summary>
          <ValuePair baseline={c.recorded.args} candidate={c.observed?.args} />
        </details>
      )}
      {folds.result === "served" ? (
        <ServedResult c={c} />
      ) : (
        <details className="evraw">
          <summary>Raw captured result, recorded and replayed</summary>
          <ValuePair baseline={c.recorded?.result} candidate={c.observed?.result} />
        </details>
      )}
    </div>
  );
}

/** NO EVIDENCE — a span on the path, with nothing of its own to report. */
function NoEvidence({ n }: { n: SpineNode }) {
  const sites = React.useMemo(() => {
    const out: SpineNode[] = [];
    const walk = (x: SpineNode) => {
      if (x !== n && x.calls.length > 0) out.push(x);
      x.children.forEach(walk);
    };
    walk(n);
    return out;
  }, [n]);
  const noNode = n.recNodes.length === 0 && n.repNodes.length === 0;
  return (
    <div className="evidence ev-none">
      <p className="evwhat">
        <b>No boundary event was recorded at this span on either side.</b> It is here because it lies
        on the <code>span_path</code> of spans that do have evidence — it is a waypoint, not a
        finding, and nothing here says whether it ran.
      </p>
      {noNode ? (
        <p className="evlimit">
          The execution graph has no node for it on either side either, so not even its duration is
          known. On this run that is true of exactly one row per request: the synthetic{" "}
          <code>HTTP request</code> root, which the ledger names and the record graph does not
          contain.
        </p>
      ) : (
        <p className="hint">
          The execution graph does carry it:
          {n.recNodes.length > 0 && ` record ${n.recNodes.length} span(s), ${fmtMs(n.recMs)}`}
          {n.repNodes.length > 0 && ` replay ${n.repNodes.length} span(s), ${fmtMs(n.repMs)}`}.
        </p>
      )}
      {sites.length > 0 && (
        <>
          <h4>{sites.length} span(s) below it do carry evidence</h4>
          <ul className="evlist">
            {sites.slice(0, 12).map((s) => (
              <li key={s.key}>
                <code>{s.name}</code>{" "}
                <span className="hint">
                  {s.calls.length} call{s.calls.length === 1 ? "" : "s"}
                  {s.worst ? ` · ${MARK_LABEL[s.worst]}` : ""}
                </span>
              </li>
            ))}
          </ul>
          {sites.length > 12 && <p className="hint">and {sites.length - 12} more.</p>}
        </>
      )}
    </div>
  );
}

/* ------------------------------------------------------------ detail panel  */

function HiddenList({ label, groups }: { label: string; groups: SpineNode["hiddenRec"] }) {
  if (groups.length === 0) return null;
  const total = groups.reduce((a, g) => a + g.count, 0);
  return (
    <details className="evraw">
      <summary>
        {total} {label} span{total === 1 ? "" : "s"} beneath this one
      </summary>
      <table className="hiddentbl">
        <tbody>
          {groups.map((g) => (
            <tr key={`${g.name}|${g.target}`}>
              <td className="mono">{g.name}</td>
              <td className="hint">{g.target}</td>
              <td className="num">×{g.count}</td>
              <td className="num">{fmtMs(g.ms)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </details>
  );
}

/** Node-id → node lookup per side, for reading a scored span's captured fields. */
type GraphIndex = { rec: Map<number, GraphNode>; rep: Map<number, GraphNode> };

/**
 * Captured span fields for ANY row, straight from the execution graph — the
 * scored-fields table, generalized. On a scored row the span-shape check's own
 * field verdicts drive the highlighting; on an unscored row every field still
 * shows (whatever `#[instrument]` captured), with cross-side differences marked
 * as volatile because no check compared them.
 */
function SpanFields({
  node,
  graphIndex,
  selected,
}: {
  node: SpineNode;
  graphIndex: GraphIndex;
  selected: { nodeId: number | null; side: Side };
}) {
  const scored = node.scored;
  const pick = (ids: number[], side: Side) =>
    selected.nodeId != null && selected.side === side && ids.includes(selected.nodeId)
      ? selected.nodeId
      : ids.length > 0
        ? ids[0]
        : undefined;
  const recId = scored?.record_node_id ?? pick(node.recNodes, "rec");
  const repId = scored?.replay_node_id ?? pick(node.repNodes, "rep");
  const recNode = recId != null ? graphIndex.rec.get(recId) : undefined;
  const repNode = repId != null ? graphIndex.rep.get(repId) : undefined;

  const keys = Array.from(
    new Set([...Object.keys(recNode?.fields ?? {}), ...Object.keys(repNode?.fields ?? {})]),
  ).sort();
  if (keys.length === 0) return null;

  const show = (v: unknown) =>
    v === undefined ? "—" : typeof v === "string" ? v : JSON.stringify(v);
  const diffKeys = new Set((scored?.field_diffs ?? []).map((d) => d.key));

  return (
    <div className="scoredfields">
      <div className="hint">
        {scored
          ? "scored span fields — captured on each side, compared by the span-shape check"
          : "span fields — captured on each side from the execution graph; no check compares them"}
      </div>
      <table className="fieldtbl">
        <thead>
          <tr>
            <th>field</th>
            <th>record</th>
            <th>replay</th>
          </tr>
        </thead>
        <tbody>
          {keys.map((k) => {
            const rv = show(recNode?.fields?.[k]);
            const pv = show(repNode?.fields?.[k]);
            const flagged = diffKeys.has(k);
            // Differs on the two sides yet not flagged by the scorer = a
            // volatile key the check deliberately skips (request_id and kin).
            const volatile = !flagged && !!recNode && !!repNode && rv !== pv;
            return (
              <tr
                key={k}
                className={flagged ? "fdiff" : volatile ? "fvolatile" : undefined}
                title={volatile ? "differs, but not compared — volatile key" : undefined}
              >
                <td className="mono">{k}</td>
                <td className="mono val">{rv}</td>
                <td className="mono val">{pv}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {scored?.status === "missing" && (
        <p className="hint">replay never executed this span — nothing to compare against.</p>
      )}
      {scored?.status === "novel" && (
        <p className="hint">
          the tape has no such span — the replay side carries instrumentation the recording
          predates.
        </p>
      )}
    </div>
  );
}

/** A request path as a route: id-like segments (digits in a long token) read
 *  as `{id}`, so tabs name what kind of request it is. The full path stays in
 *  the tab's title. */
export function routeOf(path: string | undefined): string | undefined {
  if (!path) return undefined;
  return path.split("/").map((seg) => (seg.length >= 10 && /\d/.test(seg) ? "{id}" : seg)).join("/");
}

/** The request's own route as its root span names it (`otel.name`, e.g.
 *  "GET /payments/{payment_id}"), when the graph carries one. */
function routeName(c: CaseModel, g: GraphIndex): string | undefined {
  for (const id of c.root.recNodes) {
    const v = g.rec.get(id)?.fields?.["otel.name"];
    if (typeof v === "string" && v.includes("/")) return v;
  }
  for (const id of c.root.repNodes) {
    const v = g.rep.get(id)?.fields?.["otel.name"];
    if (typeof v === "string" && v.includes("/")) return v;
  }
  return undefined;
}

/** Main's and this PR's arguments for one call, first difference first. */
function ArgCompare({ main, pr, note }: { main: unknown; pr: unknown; note: string | null }) {
  const leaves = React.useMemo(() => diffArgs(main, pr), [main, pr]);
  return (
    <div className="prargs">
      {note && <p className="hint">{note}</p>}
      {leaves.length === 0 ? (
        <p className="hint">The arguments read the same here; the difference is in how the scorer compares them.</p>
      ) : (
        <>
          <p className="prfirst">
            First difference at <code>{leaves[0].path || "(value)"}</code>
            {leaves.length > 1 && <span className="hint"> · {leaves.length} differing fields</span>}
          </p>
          <div className="argdiff">
            {leaves.slice(0, 12).map((d, i) => <LeafRow key={i} d={d} labels={["main", "this PR"]} />)}
          </div>
          {leaves.length > 12 && <p className="hint">and {leaves.length - 12} more.</p>}
        </>
      )}
      <details className="evraw">
        <summary>full arguments, main and this PR</summary>
        <ValuePair baseline={main} candidate={pr} labels={["main", "this PR"]} />
      </details>
    </div>
  );
}

/** What this pull request did at a row, in the order a reviewer asks it:
 *  recording, main, this PR; whose difference it is; then the arguments. */
/** `?node=`: a graph node id, or `root` for a click on the request's own row, which has none. */
export function nodeParam(v: string | null): { atRoot: boolean; wantNode: number | null } {
  const atRoot = v === "root";
  return { atRoot, wantNode: v && !atRoot ? Number(v) : null };
}

/** A request tab's dot. A request main never drove has no delta rows: it was not compared, not unchanged. */
export function tabImpact(caseId: string, per: { pr: number; fixed: number; shared: number } | undefined, uncompared: Set<string>) {
  if (uncompared.has(caseId)) return "uncompared";
  return per?.pr ? "pr" : per?.fixed ? "fixed" : per?.shared ? "shared" : "clean";
}

export function PrStory({
  at,
  prCalls,
  mainCalls,
  mainLoading,
  mainError,
  onWantMain,
}: {
  at: PrAt;
  prCalls: CallRecord[];
  mainCalls?: CallRecord[];
  mainLoading: boolean;
  mainError: string | null;
  onWantMain?: () => void;
}) {
  const shown = storyRows(at);
  return (
    <section className={`prstory p-${at.mark}`}>
      {shown.map((r, i) => {
        const isCall = r.address.kind === "call";
        const what = r.address.kind === "call"
          ? <><b>{r.address.boundary}</b> · {r.address.operation}</>
          : r.address.kind === "status" ? <>response status</> : <>response field <code>{r.address.json_path}</code></>;
        const prCall = isCall ? callAtAddress(r.address, prCalls) : null;
        let args: React.ReactNode = null;
        if (isCall && prCall) {
          if (r.m === "tape") {
            args = <ArgCompare main={prCall.recorded?.args} pr={prCall.observed?.args} note="Main made this call as recorded, so main's arguments are the recorded ones." />;
          } else if (r.m === "absent") {
            args = r.y === "absent"
              ? <p className="hint">Neither main nor this PR makes this call; only the recording does.</p>
              : <div className="prargs"><p className="hint">Main does not make this call. This PR's arguments:</p><JsonView value={prCall.observed?.args} /></div>;
          } else if (mainCalls) {
            const mainCall = callAtAddress(r.address, mainCalls);
            args = mainCall
              ? <ArgCompare main={mainCall.observed?.args} pr={prCall.observed?.args} note={null} />
              : <p className="hint">Main's call at this address could not be resolved exactly, so its arguments are not shown.</p>;
          } else if (mainError) {
            args = <p className="err">Main's calls could not be read: {mainError}</p>;
          } else if (onWantMain) {
            args = (
              <p className="hint">
                Main also differed from the recording here.{" "}
                <button type="button" className="linkish" onClick={onWantMain} disabled={mainLoading}>
                  {mainLoading ? "reading main's calls…" : "compare with main's arguments"}
                </button>
              </p>
            );
          }
        } else if (isCall) {
          args = <p className="hint">This call could not be resolved to one exact ledger row, so its arguments are not shown.</p>;
        }
        return (
          <div className="prstep" key={i}>
            <div className="prhead">
              <span className={`prchip p-${rowMark(r)}`}>{rowMark(r) === "pr" ? changeLabel(r) : PR_LABEL[rowMark(r)]}</span>
              <span className="prwhat">{what}</span>
              {r.blocking && <span className="chip fail">blocking</span>}
            </div>
            <dl className="prsides">
              <div><dt>recording</dt><dd>as captured</dd></div>
              <div><dt>main</dt><dd>{sideText(r.m, isCall)}</dd></div>
              <div><dt>this PR</dt><dd className={rowMark(r) === "pr" ? "hot" : undefined}>{sideText(r.y, isCall)}</dd></div>
            </dl>
            <p className="prverdict">{verdictText(r)}</p>
            {args}
          </div>
        );
      })}
      {at.rows.length > shown.length && <p className="hint">and {at.rows.length - shown.length} more at this span.</p>}
    </section>
  );
}

/** The rows the story shows, in its order; the cards below read the same list. */
function storyRows(at: PrAt): DeltaRow[] {
  const order = { pr: 0, fixed: 1, shared: 2 } as const;
  return [...at.rows].sort((a, b) => order[rowMark(a)] - order[rowMark(b)]).slice(0, 4);
}

/** Calls whose recorded-against-replayed arguments the story already shows (main matched the recording). */
export function storyArgCalls(at: PrAt | undefined, prCalls: CallRecord[]): Set<CallRecord> {
  const out = new Set<CallRecord>();
  for (const r of at ? storyRows(at) : []) {
    const call = r.m === "tape" ? callAtAddress(r.address, prCalls) : null;
    if (call) out.add(call);
  }
  return out;
}

function rowMark(r: DeltaRow): "pr" | "fixed" | "shared" {
  const b = r.bucket;
  if (b.startsWith("introduced") || b.startsWith("changed")) return "pr";
  if (b.startsWith("resolved")) return "fixed";
  return "shared";
}

function SpanDetail({
  node,
  selected,
  onPick,
  boundaryNotes,
  graphIndex,
  scorecard,
  story,
  storyArgs,
}: {
  node: SpineNode;
  selected: { nodeId: number | null; side: Side };
  onPick: (nodeId: number, side: Side) => void;
  boundaryNotes: Record<string, string | null>;
  graphIndex: GraphIndex;
  scorecard?: Scorecard | null;
  /** On a pull request run, what the PR did here — read before the evidence. */
  story?: React.ReactNode;
  /** Calls whose arguments the story already compares against the recording. */
  storyArgs?: Set<CallRecord>;
}) {
  // A row is a SITE. When it holds several instances the panel enumerates them
  // and each one is separately addressable, because `(correlation, span_path)`
  // is not an instance key: 36 of 168 sites here carry more than one node id.
  const instances = React.useMemo(() => {
    const out: { nodeId: number; side: Side }[] = [];
    for (const id of node.recNodes) out.push({ nodeId: id, side: "rec" });
    for (const id of node.repNodes) out.push({ nodeId: id, side: "rep" });
    return out;
  }, [node]);

  const empty = node.calls.length === 0 && node.http.length === 0;

  return (
    <aside className="uvdetail">
      <div className="uvdhead">
        <code className="uvdname">{node.name}</code>
        <span className={`presbadge p-${node.presence}`}>{PRESENCE_LABEL[node.presence]}</span>
      </div>
      <code className="spanpath">{node.path.replace(/>/g, " › ")}</code>

      <div className="uvdurs">
        <span>
          <i>record</i> {node.recNodes.length ? `${fmtMs(node.recMs)} over ${node.recNodes.length} span(s)` : "—"}
        </span>
        <span>
          <i>replay</i> {node.repNodes.length ? `${fmtMs(node.repMs)} over ${node.repNodes.length} span(s)` : "—"}
        </span>
      </div>

      {instances.length > 1 && (
        <div className="uvinst">
          <span className="hint">this span ran {instances.length} time(s) — pick one to link to:</span>
          {instances.map((i) => (
            <button
              key={`${i.side}${i.nodeId}`}
              type="button"
              className={
                selected.nodeId === i.nodeId && selected.side === i.side
                  ? "instchip active"
                  : "instchip"
              }
              onClick={() => onPick(i.nodeId, i.side)}
            >
              {i.side === "rec" ? "rec" : "rep"} #{i.nodeId}
            </button>
          ))}
        </div>
      )}

      {story}
      <div className="uvdbody">
        {story && <h4 className="uvdsub">Against the recording</h4>}
        <SpanFields node={node} graphIndex={graphIndex} selected={selected} />
        {empty && <NoEvidence n={node} />}
        {node.http.map((d, i) => (
          <ResponseEvidence key={`h${i}`} diff={d} scorecard={scorecard} />
        ))}
        {node.calls.map((e, i) => {
          const k = e.call.kind;
          const ctx = { argsInStory: !!storyArgs?.has(e.call), hasStory: !!story };
          if (k === "value_diverged") return <ValueDiverged key={i} e={e} {...ctx} />;
          if (k === "omitted") return <Omitted key={i} e={e} />;
          if (k === "environmental")
            return <Environmental key={i} e={e} note={boundaryNotes[e.call.boundary] ?? null} />;
          if (k === "novel") return <Novel key={i} e={e} />;
          if (k === "pruned_subtree") return <PrunedSubtree key={i} e={e} />;
          if (k === "novel_subtree") return <NovelSubtree key={i} e={e} />;
          if (k === "identity_skew") return <IdentitySkew key={i} e={e} />;
          // Agreement is an ALLOW-LIST. Falling through to `Matched` told the
          // reader that any kind this build did not recognise was reconciled and
          // its values agreed — including `pruned_subtree`, `novel_subtree` and
          // `identity_skew`, which the scorer emitted as blocking at the time
          // (a skew has been non-blocking order since #124; its panel keys the
          // verdict sentence on the row's own flag). A kind added to the
          // scorer tomorrow must degrade to "no panel yet, here are the values",
          // never to a claim of agreement.
          if (k === "matched" || k === "recovered" || k === "deterministic" || k === "approved_noise")
            return <Matched key={i} e={e} {...ctx} />;
          return <UnrecognisedKind key={i} e={e} />;
        })}
        <HiddenList label="record-side framing/internal" groups={node.hiddenRec} />
        <HiddenList label="replay-side framing/internal" groups={node.hiddenRep} />
      </div>
    </aside>
  );
}

/* ------------------------------------------------------------------- rows  */

function Row({
  n,
  selected,
  collapsed,
  showHidden,
  pr,
  quietRecording,
  onSelect,
  onToggle,
}: {
  n: SpineNode;
  selected: boolean;
  collapsed: boolean;
  showHidden: boolean;
  /** What this pull request did here, on a PR run. */
  pr?: PrAt;
  /** On a PR run, the recording's own marks stay out of the way. */
  quietRecording?: boolean;
  onSelect: (n: SpineNode) => void;
  onToggle: (key: string) => void;
}) {
  const hid = n.hiddenRec.reduce((a, g) => a + g.count, 0) + n.hiddenRep.reduce((a, g) => a + g.count, 0);
  return (
    <div
      className={`uvrow${selected ? " sel" : ""}${quietRecording ? (pr ? ` pr-${pr.mark}` : "") : n.mark ? ` m-${n.mark}` : ""}`}
      role="button"
      tabIndex={0}
      onClick={() => onSelect(n)}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          onSelect(n);
        }
      }}
    >
      <span className="uvindent" style={{ width: n.depth * 11 }} />
      <span
        className="caret"
        onClick={(e) => {
          e.stopPropagation();
          if (n.children.length) onToggle(n.key);
        }}
      >
        {n.children.length ? (collapsed ? "▸" : "▾") : ""}
      </span>
      <span className="uvname">{n.name}</span>
      {pr && (
        <span className={`prchip p-${pr.mark}`} title={pr.rows.map((r) => verdictText(r)).filter((v, i, a) => a.indexOf(v) === i).join(" ")}>
          {pr.mark === "pr" ? changeLabel(pr.rows.find((r) => r.bucket.startsWith("introduced") || r.bucket.startsWith("changed")) ?? pr.rows[0]) : PR_LABEL[pr.mark]}
        </span>
      )}
      {!quietRecording && n.mark && <span className={`mchip m-${n.mark}`}>{MARK_LABEL[n.mark]}</span>}
      {!quietRecording && <RowChange n={n} />}
      {n.calls.length > 1 && <span className="uvn">×{n.calls.length}</span>}
      {n.presence === "record-only" && <span className="presdot p-rec" title={PRESENCE_LABEL["record-only"]} />}
      {n.presence === "replay-only" && <span className="presdot p-rep" title={PRESENCE_LABEL["replay-only"]} />}
      {showHidden && hid > 0 && <span className="uvhid" title="framing / internal spans beneath">+{hid}</span>}
      <span className="uvdur rec">{fmtMs(n.recMs)}</span>
      <span className="uvdur rep">{fmtMs(n.repMs)}</span>
    </div>
  );
}

/** The published explanation beside the call's existing structural mark. */
function RowChange({ n }: { n: SpineNode }) {
  const entry = n.calls.find((e) => e.call.kind === "value_diverged" || e.call.comparison?.verdict.kind === "absorbed");
  if (!entry) return null;
  const text = callComparisonText(entry.call);
  return <span className="uvwhat" title={text}>{text}</span>;
}

/* ------------------------------------------------------------------- view  */

/** Open the call-graph fold and scroll to it. The fold's `open` is only its
 *  initial state; a reader who collapsed it would otherwise land on a closed box. */
export function revealExecution(smooth = false) {
  const el = document.getElementById("execution");
  const show = () => el?.scrollIntoView({ behavior: smooth ? "smooth" : "auto", block: "start" });
  if (el instanceof HTMLDetailsElement && !el.open) {
    // Its contents are built once it opens; before that the page can be too short to scroll this far.
    el.addEventListener("toggle", () => requestAnimationFrame(show), { once: true });
    el.open = true;
  }
  show();
}

export default function UnifiedView({
  runId,
  scorecard,
  systemName,
  delta,
  against,
}: {
  runId: string;
  scorecard: Scorecard | null;
  /** On a pull request run: its published delta against main, laid over the
   *  tree so the rows say what this PR changed. Absent on other runs. */
  delta?: Delta;
  /** Main's run, for the arguments of a call main itself made differently. */
  against?: string;
  /** The system the run drove (`params.system_under_test`); null means the
   *  deployment's default system. Decides the lattice toggle's DEFAULT — a
   *  system that declares an instrumentation contract wants its lattice
   *  visible, one that declares none keeps today's compact tree. */
  systemName?: string | null;
}) {
  const [params, setParams] = useSearchParams();
  const [collapsed, setCollapsed] = React.useState<Set<string>>(new Set());
  const [onlyMarked, setOnlyMarked] = React.useState(false);
  const [showHidden, setShowHidden] = React.useState(false);
  const [prOnlyPref, setPrOnly] = React.useState<boolean | null>(null);
  // On a pull request run the tree opens on the paths to the PR's changes,
  // and the recording-only marks stay out of the way until asked for.
  const [prPath, setPrPath] = React.useState(true);
  const [showRecording, setShowRecording] = React.useState(false);
  // Main's call ledger is large; it is read only when a call main itself made
  // differently is opened.
  const [wantMain, setWantMain] = React.useState(false);
  const mainCalls = useQuery({
    queryKey: ["calls", against],
    queryFn: () => api.calls(against!),
    enabled: !!against && wantMain,
  });
  const treeRef = React.useRef<HTMLDivElement>(null);

  // The lattice default comes from the DECLARATION, never from a hard-coded
  // system name (see lib/systems.ts for why the browser must not know names).
  const systems = useSystems();
  const sysRow = systemName
    ? systems.all.find((s) => s.name === systemName)
    : systems.defaultSystem;
  const latticeDefault = (sysRow?.scored_span_namespaces?.length ?? 0) > 0;
  const [latticeOverride, setLatticeOverride] = React.useState<boolean | null>(null);
  const showLattice = latticeOverride ?? latticeDefault;

  const calls = useQuery({ queryKey: ["calls", runId], queryFn: () => api.calls(runId) });
  const https = useQuery({ queryKey: ["httpdiffs", runId], queryFn: () => api.httpDiffs(runId) });
  const graph = useQuery({ queryKey: ["graph", runId], queryFn: () => api.graph(runId) });

  // Node-id → node per side, so the detail panel can read a scored span's
  // captured fields. Re-keys the already-fetched graph; no extra request.
  const graphIndex = React.useMemo<GraphIndex>(() => {
    const rec = new Map<number, GraphNode>();
    const rep = new Map<number, GraphNode>();
    for (const n of graph.data?.record ?? []) rec.set(n.node_id, n);
    for (const n of graph.data?.replay ?? []) rep.set(n.node_id, n);
    return { rec, rep };
  }, [graph.data]);

  // The scored-span contract sections, keyed by correlation, for the graft.
  const spanShapes = React.useMemo(() => {
    const m = new Map<string, SpanShapeOutcome[]>();
    for (const c of scorecard?.per_correlation ?? [])
      if (c.span_shape?.outcomes?.length) m.set(c.correlation_id, c.span_shape.outcomes);
    return m;
  }, [scorecard]);

  const evidence = React.useMemo(
    () =>
      evidenceOf({ data: calls.data, error: calls.error }, { data: https.data, error: https.error }),
    [calls.data, calls.error, https.data, https.error],
  );
  const model = React.useMemo(
    () =>
      buildSpine(evidence.calls, graph.data, evidence.https, spanShapes, {
        promoteInternal: showLattice,
        scorecard,
      }),
    [evidence, graph.data, spanShapes, showLattice, scorecard],
  );

  const overlay = React.useMemo(() => (delta ? overlayOf(delta, model.cases) : null), [delta, model]);
  const prCases = React.useMemo(
    // A request the PR fixed is one it changed too: it must not fall under "same as main".
    () => new Set([...(overlay?.perCase ?? new Map<string, { pr: number; fixed: number }>()).entries()].filter(([, c]) => c.pr + c.fixed > 0).map(([k]) => k)),
    [overlay],
  );
  // Requests main never drove have no delta rows: nothing compared them, so they are not "same as main".
  const uncompared = React.useMemo(() => new Set(delta?.uncovered.y_only ?? []), [delta]);
  // Opens on the requests the PR changed, like the tree opens on their paths.
  const prOnly = prOnlyPref ?? prCases.size > 0;
  // A tab names its request by path, which a reviewer recognises; the
  // correlation id stays in the title.
  const pathOf = React.useMemo(() => {
    const m = new Map<string, string>();
    for (const h of evidence.https) if (h.request_path && !m.has(h.correlation_id)) m.set(h.correlation_id, h.request_path.split("?")[0]);
    return m;
  }, [evidence]);

  const boundaryNotes = React.useMemo(() => {
    const out: Record<string, string | null> = {};
    for (const [k, v] of Object.entries(scorecard?.per_boundary ?? {}))
      out[k] = typeof v.note === "string" ? v.note : null;
    return out;
  }, [scorecard]);

  const caseId = params.get("case");
  const addressedCase = model.cases.find((c) => c.caseId === caseId);
  const caseUnavailable = caseId != null && !addressedCase;
  const active: CaseModel | undefined =
    addressedCase ??
    model.cases.find((c) => prCases.has(c.caseId)) ??
    model.cases.find((c) => !c.caseId.startsWith("(")) ??
    model.cases[0];

  // Selection is `?case=<correlation>&node=<graph_node_id>&side=<rec|rep>`.
  // NOT span_path: a span path names a SITE, and 36 of 168 sites here hold more
  // than one instance. When a row is not node-addressable the link falls back to
  // the case root, which is exactly and only where that happens — the graph
  // chain is always a suffix of span_path, so unaddressable rows are the
  // shallowest ones (1 of 325 on this run: the `HTTP request` root).
  const { atRoot, wantNode } = nodeParam(params.get("node"));
  const wantSide: Side = params.get("side") === "rep" ? "rep" : "rec";
  // With no row addressed, a pull request run opens on its first change in
  // this request, so the story is on screen without a click.
  const firstPrNode = React.useMemo(() => {
    if (!overlay || !active || !prCases.has(active.caseId)) return undefined;
    const walk = (mark: string) => (n: SpineNode): SpineNode | undefined =>
      overlay.at.get(n.key)?.mark === mark ? n : n.children.map(walk(mark)).find(Boolean);
    return walk("pr")(active.root) ?? walk("fixed")(active.root);
  }, [overlay, active, prCases]);
  const selectedNode: SpineNode | undefined =
    (wantNode != null && !caseUnavailable
      ? active?.byNode[wantSide].get(wantNode)
      : undefined) ?? (wantNode == null && !atRoot ? firstPrNode : undefined) ?? active?.root;

  React.useEffect(() => {
    if (wantNode != null && selectedNode) revealExecution();
  }, [wantNode, wantSide, selectedNode?.key]);

  // The tree scrolls on its own; keep the selected row inside its window.
  React.useEffect(() => {
    const tree = treeRef.current;
    const row = tree?.querySelector<HTMLElement>(".uvrow.sel");
    if (!tree || !row) return;
    const top = row.offsetTop - tree.offsetTop;
    if (top < tree.scrollTop || top > tree.scrollTop + tree.clientHeight - row.offsetHeight)
      tree.scrollTop = Math.max(0, top - tree.clientHeight / 3);
    // Only when the selection moves: a caret or a toolbar box must not pull the tree back.
  }, [selectedNode?.key]);

  // A deep link must be able to see what it addressed: opening one expands its
  // ancestors rather than leaving the row hidden inside a collapsed branch.
  React.useEffect(() => {
    if (!selectedNode) return;
    const anc = ancestorKeys(selectedNode);
    setCollapsed((prev) => {
      if (!anc.some((k) => prev.has(k))) return prev;
      const next = new Set(prev);
      for (const k of anc) next.delete(k);
      return next;
    });
  }, [selectedNode?.key]);

  const select = React.useCallback(
    (n: SpineNode, pick?: { nodeId: number; side: Side }) => {
      const next = new URLSearchParams(params);
      next.set("case", n.caseId);
      // Default to the record side when the row has one: it is the side that
      // holds the baseline, and the side that exists for the 35 record-only
      // sites where the replay side is what is missing.
      const chosen =
        pick ??
        (n.recNodes.length
          ? { nodeId: n.recNodes[0], side: "rec" as Side }
          : n.repNodes.length
            ? { nodeId: n.repNodes[0], side: "rep" as Side }
            : null);
      if (chosen) {
        next.set("node", String(chosen.nodeId));
        next.set("side", chosen.side);
      } else {
        next.set("node", "root");
        next.delete("side");
      }
      setParams(next, { replace: true });
    },
    [params, setParams],
  );
  // A tab opens its request where a reader starts: on this PR's first change, if any.
  const openCase = (caseId: string) => {
    const next = new URLSearchParams(params);
    next.set("case", caseId);
    next.delete("node");
    next.delete("side");
    setParams(next, { replace: true });
  };

  if (calls.isLoading || https.isLoading || graph.isLoading)
    return <GraphSkeleton />;
  if (evidence.blocking) return <p className="err">{evidence.blocking}</p>;
  const selectionUnavailable = caseUnavailable
    ? <p className="err">The requested case {caseId} is not present in this run's published evidence. Showing another request for browsing; it is not the addressed evidence.</p>
    : wantNode != null && !active?.byNode[wantSide].has(wantNode)
      ? <p className="err">The requested {wantSide === "rec" ? "recorded" : "replayed"} node {wantNode} is not present in this request's published evidence. Showing the request root.</p>
      : null;
  const evidenceBanner = evidence.notes.map((note) => (
    <p className="err" key={note}>
      {note}
    </p>
  ));
  // The tree below is spined on the call ledger, so it renders without the
  // graph — but a missing graph changes what the view can claim (no span
  // durations, no hidden-span counts), and silence here once let a wholly
  // missing record graph read as an ordinary run. Say it, with the server's
  // stated reason when there is one.
  const graphNote =
    (graph.data?.record_note ?? null) ||
    (graph.error ? `the graph could not be read: ${String(graph.error)}` : null);
  const graphBanner =
    model.graphMissing || graphNote ? (
      <p className="hint uv-graphgap">
        The execution graph is not available for this run
        {graphNote ? ` — ${graphNote}` : " — the run published no graph nodes"}. The tree below
        is built from the call ledger, so structure and evidence are complete; span timings and
        span-only rows are what is missing.
      </p>
    ) : null;
  if (model.cases.length === 0)
    return evidence.complete ? (
      <p className="hint">
        No reconciled calls and no response diffs were published for this run, so there is no
        execution to compare. That is a statement about the artifacts, not about the candidate.
      </p>
    ) : (
      <>{evidenceBanner}</>
    );
  if (!active) return null;

  const activeHasPr = !!overlay && prCases.has(active.caseId);
  const rows =
    activeHasPr && prPath
      ? flattenPrPath(active.root, collapsed, overlay!.onPath, selectedNode)
      : flatten(active.root, collapsed, onlyMarked);
  // With nothing compared against main, the recording's marks are all there is to show.
  const quietRecording = !!overlay && !showRecording && !uncompared.has(active.caseId);
  const hidTotal = model.hiddenTotals.rec + model.hiddenTotals.rep;
  const unattrib = model.unattributed.reduce((a, u) => a + u.total, 0);

  return (
    <div className="uv">
      {selectionUnavailable}
      {evidenceBanner}
      {graphBanner}
      {overlay && prCases.size > 0 && (
        <div className="uvimpact">
          <label className="toggle">
            <input type="checkbox" checked={prOnly} onChange={(e) => setPrOnly(e.target.checked)} />
            only requests this PR changed ({prCases.size})
          </label>
          <span className="hint">
            <span className="imp-dot pr" /> changed by this PR · <span className="imp-dot shared" /> differs as on main ·{" "}
            <span className="imp-dot" /> same as main
            {uncompared.size > 0 && <> · <span className="imp-dot uncompared" /> not compared with main</>}
          </span>
        </div>
      )}
      {overlay && overlay.unplaced > 0 && (
        <p className="hint">
          {overlay.unplaced} of this PR's differences belong to requests this tree does not hold; the comparison above lists them.
        </p>
      )}
      <div className="uvtabs">
        {[...model.cases]
          .sort((a, b) => Number(a.caseId.startsWith("(")) - Number(b.caseId.startsWith("(")))
          .filter((c) => !prOnly || prCases.has(c.caseId) || uncompared.has(c.caseId) || c.caseId === active.caseId)
          .map((c) => {
          const on = c.caseId === active.caseId;
          const per = overlay?.perCase.get(c.caseId);
          const imp = overlay ? tabImpact(c.caseId, per, uncompared) : null;
          const bad = MARK_ORDER.filter((m) => m !== "matched").reduce(
            (a, m) => a + (c.counts[m] ?? 0),
            0,
          );
          const label = routeName(c, graphIndex) ?? routeOf(pathOf.get(c.caseId)) ?? c.caseId.slice(0, 8);
          return (
            <button
              key={c.caseId}
              type="button"
              className={on ? "uvtab active" : "uvtab"}
              onClick={() => openCase(c.caseId)}
              title={`${pathOf.get(c.caseId) ?? ""} ${c.caseId}${imp ? ` · ${imp === "pr" ? "changed by this PR" : imp === "fixed" ? "fixed by this PR" : imp === "shared" ? "differs as on main" : imp === "uncompared" ? "not compared with main" : "same as main"}` : ""}`.trim()}
            >
              <b>{imp && <span className={`imp-dot ${imp}`} />}<span className="uvtabname">{label}</span></b>
              <span className="hint">
                {overlay
                  ? imp === "uncompared"
                    ? `not compared with main · ${c.rows} spans`
                    : per?.pr
                    ? `${per.pr} PR change${per.pr === 1 ? "" : "s"} · ${c.rows} spans`
                    : per?.fixed
                    ? `${per.fixed} fixed by this PR · ${c.rows} spans`
                    : `${c.rows} spans`
                  : `${c.rows} spans${bad > 0 ? ` · ${bad} finding${bad === 1 ? "" : "s"}` : ""}`}
              </span>
            </button>
          );
        })}
      </div>

      <p className="uvexpl">
        {overlay
          ? <>One request per tab, as a tree of the calls it made. <b className="pr-word">Red</b> rows are calls this pull request changed; grey rows differ from the recording the same way on main. Select a row to see what main did there and what this PR does.</>
          : <>One request per tab, as a tree of the calls it made, each compared with the recording. Select a row to see its evidence.</>}
      </p>

      <div className="uvtoolbar">
        {activeHasPr && (
          <label className="toggle">
            <input type="checkbox" checked={prPath} onChange={(e) => setPrPath(e.target.checked)} />
            only the path to this PR's changes
          </label>
        )}
        {overlay && (
          <label className="toggle">
            <input type="checkbox" checked={showRecording} onChange={(e) => setShowRecording(e.target.checked)} />
            show differences from the recording
          </label>
        )}
        <label className="toggle">
          <input
            type="checkbox"
            checked={onlyMarked}
            onChange={(e) => setOnlyMarked(e.target.checked)}
          />
          only paths with a finding
        </label>
        <label className="toggle">
          <input
            type="checkbox"
            checked={showHidden}
            onChange={(e) => setShowHidden(e.target.checked)}
          />
          reveal framing &amp; transport spans
        </label>
        <label
          className="toggle"
          title="internal application spans from the execution graph, as rows with durations and captured fields — defaults on for a system that declares an instrumentation contract"
        >
          <input
            type="checkbox"
            checked={showLattice}
            onChange={(e) => setLatticeOverride(e.target.checked)}
          />
          show instrumented lattice
        </label>
        <span className="hint">
          {rows.length} of {active.rows} spans shown
        </span>
      </div>

      {/* Never silently: the count, the composition, and the reason, always on
          screen. Revealed they are COUNTS AND LISTS, not rows — 4,268 extra
          rows would reproduce the failure this view exists to fix, and the
          3,082 unattributable ones have no honest place in any request's tree
          because graph nodes carry no correlation id. */}
      <details className="uvhidden">
        <summary>
          <b>{hidTotal.toLocaleString()}</b> execution-graph spans are not rows here (transport, framing and
          internal spans that made no instrumented call).
        </summary>
        <b>{model.hiddenTotals.transport.toLocaleString()}</b> transport and framing (HTTP/2, hyper, AWS
        SDK) and <b>{model.hiddenTotals.internal.toLocaleString()}</b> internal application spans that made
        no instrumented call.
        {unattrib > 0 && (
          <>
            {" "}
            <b>{unattrib.toLocaleString()}</b> of them belong to no request at all — the ledger
            anchors nothing in their trees and graph nodes carry no correlation id, so they cannot be
            placed.
          </>
        )}{" "}
        Tick <i>reveal framing &amp; transport spans</i> to count them per span, or open a span to
        list them by name and duration.
      </details>

      {showHidden && model.unattributed.length > 0 && (
        <div className="uvunattr">
          {model.unattributed.map((u) => (
            <details key={u.side}>
              <summary>
                {u.total.toLocaleString()} {u.side === "rec" ? "record" : "replay"}-side spans
                attributable to no request
              </summary>
              <table className="hiddentbl">
                <tbody>
                  {u.groups.slice(0, 25).map((g) => (
                    <tr key={`${g.name}|${g.target}`}>
                      <td className="mono">{g.name}</td>
                      <td className="hint">{g.target}</td>
                      <td className="num">×{g.count}</td>
                      <td className="num">{fmtMs(g.ms)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {u.groups.length > 25 && (
                <p className="hint">and {u.groups.length - 25} more span names.</p>
              )}
            </details>
          ))}
        </div>
      )}

      <div className="uvbody">
        <div className="uvtree" ref={treeRef}>
          <div className="uvhdr">
            <span className="uvname">span</span>
            <span className="uvdur rec">record</span>
            <span className="uvdur rep">replay</span>
          </div>
          {rows.length === 0 && <p className="hint uvempty">no span on a path to a finding.</p>}
          {rows.map((n) => (
            <Row
              key={n.key}
              n={n}
              selected={selectedNode?.key === n.key}
              collapsed={collapsed.has(n.key)}
              showHidden={showHidden}
              pr={overlay?.at.get(n.key)}
              quietRecording={quietRecording}
              onSelect={(x) => select(x)}
              onToggle={(k) =>
                setCollapsed((prev) => {
                  const next = new Set(prev);
                  if (next.has(k)) next.delete(k);
                  else next.add(k);
                  return next;
                })
              }
            />
          ))}
        </div>
        {selectedNode && (
          <SpanDetail
            // Folds open by finding only on first render; a fresh panel per span and instance re-applies that.
            key={`${selectedNode.key}|${wantSide}${wantNode ?? ""}`}
            node={selectedNode}
            selected={{ nodeId: wantNode, side: wantSide }}
            onPick={(nodeId, side) => select(selectedNode, { nodeId, side })}
            boundaryNotes={boundaryNotes}
            graphIndex={graphIndex}
            scorecard={scorecard}
            storyArgs={storyArgCalls(overlay?.at.get(selectedNode.key), evidence.calls)}
            story={
              overlay?.at.get(selectedNode.key) ? (
                <PrStory
                  at={overlay.at.get(selectedNode.key)!}
                  prCalls={evidence.calls}
                  mainCalls={mainCalls.data}
                  mainLoading={mainCalls.isFetching}
                  mainError={mainCalls.error ? String(mainCalls.error) : null}
                  onWantMain={against ? () => setWantMain(true) : undefined}
                />
              ) : null
            }
          />
        )}
      </div>
    </div>
  );
}
