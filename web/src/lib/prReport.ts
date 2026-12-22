// What a pull request's report says first, in words: the title, the verdict
// sentence, what changed per call, and how much of the changed code ran.
// Everything is read from the published delta and coverage; nothing here
// re-judges a difference.

import {
  deltaFamily,
  runParams,
  type CallRecord,
  type ChangeCoverageResponse,
  type Delta,
  type DeltaRow,
  type RunSummaryRow,
} from "./api";
import { callAtAddress, effectiveOf } from "./acknowledge";
import { diffArgs } from "./argdiff";
import { deltaRequestCounts } from "./comparison";
import { changeLabel } from "./prOverlay";
import { namedBinds } from "./sqlbinds";

const s = (n: number) => (n === 1 ? "" : "s");

/* ----------------------------------------------------------------- title --- */

/** The run's label without the "PR #N" it repeats: the page links the pull
 *  request itself, one line below. */
export function titleOf(run: Pick<RunSummaryRow, "params" | "run_id">): { title: string; queue: boolean } {
  const p = runParams(run as RunSummaryRow);
  const label = p?.label?.trim() ?? "";
  const m = /^(MQ · )?PR #\d+(?: · (.+))?$/.exec(label);
  const queue = label.startsWith("MQ · ");
  if (m) return { title: m[2]?.trim() || label.replace(/^MQ · /, ""), queue };
  if (label) return { title: label.replace(/^MQ · /, ""), queue };
  return { title: p?.github?.pr_number ? `PR #${p.github.pr_number}` : run.run_id, queue };
}

/* ------------------------------------------------------------ the calls --- */

export type FieldChange = {
  kind: "added" | "removed" | "changed";
  label: string;
  /** Every full path this label stands for. */
  paths: string[];
  /** Shown only for a bare null, boolean or number that is the same everywhere. */
  value?: string;
  requests: number;
};

export type CallGroup = {
  key: string;
  boundary: string;
  operation: string;
  where: string;
  rows: DeltaRow[];
  requests: string[];
  blocking: boolean;
};

export const isPrSpecific = (r: DeltaRow) => ["introduced", "changed"].includes(deltaFamily(r.bucket));

/** One group per call at one place. Finer than this (per connector, per flow)
 *  is the acknowledge page's unit, not a reader's. */
export function callGroups(rows: DeltaRow[]): CallGroup[] {
  const by = new Map<string, CallGroup>();
  for (const row of rows) {
    const a = row.address;
    if (a.kind !== "call") continue;
    const where = a.span_path.split(">").slice(-2).join(" › ");
    const key = `${a.boundary} | ${a.operation} | ${where}`;
    const g = by.get(key) ?? { key, boundary: a.boundary, operation: a.operation, where, rows: [], requests: [], blocking: false };
    g.rows.push(row);
    g.blocking ||= row.blocking;
    if (!g.requests.includes(a.correlation)) g.requests.push(a.correlation);
    by.set(key, g);
  }
  return [...by.values()].sort(
    (a, b) => Number(b.blocking) - Number(a.blocking) || b.requests.length - a.requests.length || a.key.localeCompare(b.key),
  );
}

export type CallIndex = Map<string, CallRecord[]>;
export function indexCalls(calls: CallRecord[]): CallIndex {
  const by: CallIndex = new Map();
  for (const c of calls) {
    const k = c.correlation_id ?? "";
    const list = by.get(k);
    if (list) list.push(c);
    else by.set(k, [c]);
  }
  return by;
}
const callOf = (r: DeltaRow, calls: CallIndex) => callAtAddress(r.address, calls.get(r.address.correlation) ?? []);

/** Main matched the recording on an introduced row, so the recording stands in
 *  for main there. Only a row main also moved needs main's own calls. */
export const needsMainCalls = (rows: DeltaRow[]) =>
  rows.some((r) => r.address.kind === "call" && isPrSpecific(r) && typeof r.m === "object");

function at(value: unknown, path: string): unknown {
  let cur = value;
  for (const seg of path.split(/[.[\]]+/).filter(Boolean)) cur = (cur as Record<string, unknown> | undefined)?.[seg];
  return cur;
}

/** The field as a reader names it: a header by its name, anything else by the
 *  last two steps of its path. The same body captured as text and as JSON
 *  gives the same label, so it is listed once. */
function labelOf(path: string, args: unknown): string {
  const listed = /^(.*headers\[\d+\])\.value$/i.exec(path);
  if (listed) {
    const entry = at(args, listed[1]) as { key?: unknown; name?: unknown } | undefined;
    const name = entry?.key ?? entry?.name;
    return typeof name === "string" ? `header ${name}` : "a header";
  }
  const header = /(?:^|\.)headers\.([^.]+)$/i.exec(path);
  if (header) return `header ${header[1]}`;
  const steps = path.split(".").map((x) => x.replace(/\((?:base64 )?json\)/g, ""));
  return steps.filter(Boolean).slice(-2).join(".") || "the whole value";
}

const bare = (v: unknown) => (v === null || typeof v === "boolean" || typeof v === "number" ? String(v) : undefined);

export type GroupDetail = {
  fields: FieldChange[];
  /** Requests on which main did not make this call, or this PR no longer does. */
  added: number;
  dropped: number;
  /** Requests on which exactly one call here gave way to exactly one other:
   *  the same call made differently, so its fields are compared too. */
  replaced: number;
  /** Requests whose difference could not be shown field by field. */
  unread: number;
  /** The table a database call touches, when every one here touches the same. */
  table?: string;
};

/** What differs from main inside a group. `mainCalls` undefined: not read. */
export function groupDetail(g: CallGroup, prCalls: CallIndex, mainCalls: CallIndex | undefined): GroupDetail {
  const fields = new Map<string, { change: FieldChange; on: Set<string>; values: Set<string | undefined> }>();
  const on = { added: new Set<string>(), dropped: new Set<string>(), unread: new Set<string>(), replaced: new Set<string>() };
  const tables = new Set<string>();
  const mainSide = (row: DeltaRow) => (row.m === "tape" ? callOf(row, prCalls)?.recorded : mainCalls && callOf(row, mainCalls)?.observed);
  const note = (id: string, before: unknown, after: unknown): boolean => {
    const [b, a] = [namedBinds(before), namedBinds(after)];
    // When the columns agree, what differs is elsewhere in the call.
    const byColumn = b && a ? diffArgs(b, a) : [];
    const leaves = byColumn.length > 0 ? byColumn : diffArgs(before, after);
    const table = (after as { table?: unknown } | null | undefined)?.table;
    if (typeof table === "string") tables.add(table);
    for (const leaf of leaves) {
      const kind = leaf.recorded === undefined ? "added" : leaf.candidate === undefined ? "removed" : "changed";
      const label = labelOf(leaf.path, after);
      const key = `${kind} ${label}`;
      const e = fields.get(key) ?? { change: { kind, label, paths: [], requests: 0 }, on: new Set<string>(), values: new Set<string | undefined>() };
      if (!e.change.paths.includes(leaf.path)) e.change.paths.push(leaf.path);
      e.on.add(id);
      e.values.add(kind === "added" ? bare(leaf.candidate) : kind === "removed" ? bare(leaf.recorded) : undefined);
      fields.set(key, e);
    }
    return leaves.length > 0;
  };
  const moved = new Map<string, { added: DeltaRow[]; dropped: DeltaRow[] }>();
  for (const row of g.rows) {
    const id = row.address.correlation;
    const what = changeLabel(row);
    if (what !== "call changed") {
      const m = moved.get(id) ?? { added: [], dropped: [] };
      m[what === "new call" ? "added" : "dropped"].push(row);
      moved.set(id, m);
      continue;
    }
    const pr = callOf(row, prCalls);
    const main = mainSide(row);
    const subject = pr?.comparison?.subject === "result" ? "result" : "args";
    if (!main || !pr?.observed || !note(id, main[subject], pr.observed[subject])) on.unread.add(id);
  }
  for (const [id, { added, dropped }] of moved) {
    const before = added.length === 1 && dropped.length === 1 ? mainSide(dropped[0]) : undefined;
    const after = before && callOf(added[0], prCalls)?.observed;
    if (before && after && note(id, before.args, after.args)) { on.replaced.add(id); continue; }
    if (added.length) on.added.add(id);
    if (dropped.length) on.dropped.add(id);
  }
  const rank = { added: 0, removed: 1, changed: 2 };
  return {
    fields: [...fields.values()]
      .map((e) => ({ ...e.change, requests: e.on.size, value: e.values.size === 1 ? [...e.values][0] : undefined }))
      .sort((a, b) => rank[a.kind] - rank[b.kind] || b.requests - a.requests || a.label.localeCompare(b.label)),
    added: on.added.size,
    dropped: on.dropped.size,
    replaced: on.replaced.size,
    unread: on.unread.size,
    table: tables.size === 1 ? [...tables][0] : undefined,
  };
}

/* --------------------------------------------------------------- verdict --- */

export type VerdictTone = "same" | "review" | "accepted" | "unknown";
export type PrVerdict = { tone: VerdictTone; title: string; detail: string | null };

function changePhrase(rows: DeltaRow[]): string {
  const calls = callGroups(rows).length;
  const responses = new Set(rows.flatMap((r) => (r.address.kind === "call" ? [] : [`${r.address.correlation} ${r.address.request_sequence ?? 0}`]))).size;
  return [calls ? `${calls} call${s(calls)}` : "", responses ? `${responses} response${s(responses)}` : ""].filter(Boolean).join(" and ");
}
const requestsIn = (rows: DeltaRow[]) => new Set(rows.map((r) => r.address.correlation)).size;

/** The one sentence at the top. "Same as main" is said only when no published
 *  row separates the two runs. */
export function verdictOf(d: Delta): PrVerdict {
  const total = d.covered_correlations;
  const of = (n: number) => `${n} of ${total} request${s(total)}`;
  const doubtful = [["main's run", d.sides.m.tape_verdict], ["this PR's run", d.sides.y.tape_verdict]] as const;
  const why = doubtful.filter(([, v]) => v?.inconclusive).map(([who, v]) => `The scorer could not judge ${who}: ${v?.reason}`);
  if (total === 0 || why.length > 0) {
    return {
      tone: "unknown",
      title: "This run can't say for sure what the PR changed",
      detail: total === 0 ? "No request was driven by both this PR's run and main's." : why.join(" "),
    };
  }
  const specific = d.rows.filter(isPrSpecific);
  const blocking = specific.filter((r) => r.blocking);
  const resolved = d.rows.filter((r) => deltaFamily(r.bucket) === "resolved");
  const missed = d.uncovered.m_only.length + d.uncovered.y_only.length;
  const notes = missed ? [`${missed} request${s(missed)} ran on only one side and ${missed === 1 ? "was" : "were"} not compared.`] : [];
  const responsesMoved = [...specific, ...resolved].some((r) => r.address.kind !== "call");
  if (!responsesMoved && specific.length > 0) notes.unshift("Responses to callers are the same as on main.");
  const say = (extra: (string | false)[] = []) => [...extra.filter(Boolean), ...notes].join(" ") || null;

  if (!d.verdict.pass) {
    if (blocking.length === 0) return { tone: "review", title: "This PR needs a review", detail: say([d.verdict.reason]) };
    const title = `This PR changes ${changePhrase(blocking)}, on ${of(requestsIn(blocking))}`;
    return effectiveOf(d) === "acknowledged"
      ? { tone: "accepted", title, detail: say(["Every change is acknowledged as intended."]) }
      : { tone: "review", title, detail: say() };
  }
  if (specific.length > 0) {
    return { tone: "same", title: "Nothing here blocks this PR", detail: say([`It does differ from main in ${changePhrase(specific)}, on ${of(requestsIn(specific))}, in ways the scorer doesn't count.`]) };
  }
  if (resolved.length > 0) {
    const n = requestsIn(resolved);
    return { tone: "same", title: "This PR adds no new difference", detail: say([`On ${of(n)}, it matches the recording again where main doesn't.`]) };
  }
  return { tone: "same", title: `This PR behaves the same as main on ${total === 1 ? "the 1 request" : `all ${total} requests`}${missed ? " both ran" : ""}`, detail: say() };
}

/** Requests on which main itself differs from the recording. */
export const alreadyOnMain = (d: Delta) => deltaRequestCounts(d).recVsMain;

/* -------------------------------------------------------- changed code ran --- */

export type ReachLine = { warn: boolean; lead?: string; text: string; items: boolean };

/** Warns only when changed code is known not to have run. "Can't be confirmed"
 *  is the usual case (the function has no span of its own), so it stays quiet. */
export function reachLine(c: ChangeCoverageResponse | undefined, error?: unknown): ReachLine | null {
  if (error) return { warn: false, text: "Whether the changed code ran could not be read.", items: false };
  if (!c) return null;
  if ("unavailable" in c) return { warn: false, text: `Whether the changed code ran wasn't assessed: ${c.unavailable}`, items: false };
  const n = c.items.length;
  if (n === 0) return { warn: false, text: c.caveats[0] ? `${c.caveats[0][0].toUpperCase()}${c.caveats[0].slice(1)}.` : "No changed code was found to check.", items: false };
  if (n === 1) {
    return c.never_ran > 0
      ? { warn: true, lead: "The 1 changed item never ran.", text: "", items: true }
      : { warn: false, text: c.unproven > 0 ? "Whether the 1 changed item ran can't be confirmed." : "The 1 changed item ran.", items: true };
  }
  const counts = `Of ${n} changed items, `;
  const parts = [
    n - c.never_ran - c.unproven > 0 ? `${n - c.never_ran - c.unproven} ran` : "",
    c.never_ran ? `${c.never_ran} never ran` : "",
    c.unproven ? `${c.unproven} can't be confirmed` : "",
  ].filter(Boolean);
  const list = parts.length > 1 ? `${parts.slice(0, -1).join(", ")} and ${parts[parts.length - 1]}` : parts[0];
  if (c.never_ran > 0) return { warn: true, lead: "Some of the changed code never ran.", text: `${counts}${list}.`, items: true };
  if (c.unproven > 0) return { warn: false, text: `${counts}${list}.`, items: true };
  return { warn: false, text: `All ${n} changed items ran.`, items: true };
}
