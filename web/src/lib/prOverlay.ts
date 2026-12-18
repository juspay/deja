// The pull request's delta laid over a run's call tree.
//
// The tree (lib/spine.ts) marks every call against the RECORDING. On a pull
// request run that is the wrong question: a call the PR changed and a call that
// differs from the recording exactly as it does on main carry the same red mark.
// This module answers the PR's question instead, from the published delta:
// which calls this pull request changed relative to main, and which differ the
// same way on main. It is a separate layer, so the tree's own model and its
// `?case=&node=` addresses are untouched.
//
// Rows are joined to tree nodes by `(correlation, span_path)` — the node key —
// and never fuzzily: a row whose path has no node climbs to the nearest
// ancestor that has one, and a row with no node in its request at all is
// counted at the request root, not dropped.

import { Delta, DeltaRow, DeltaSide, deltaFamily } from "./api";
import { ancestorKeys, CaseModel, SpineNode } from "./spine";

/** What the pull request did at a node, strongest first. */
export type PrMark = "pr" | "fixed" | "shared";

export const PR_LABEL: Record<PrMark, string> = {
  pr: "PR change",
  fixed: "PR fixes",
  shared: "as on main",
};

const RANK: Record<PrMark, number> = { pr: 0, fixed: 1, shared: 2 };

function markOfRow(r: DeltaRow): PrMark | null {
  const fam = deltaFamily(r.bucket);
  if (fam === "introduced" || fam === "changed") return "pr";
  if (fam === "resolved") return "fixed";
  if (fam === "inherited") return "shared";
  return null;
}

export type PrAt = { mark: PrMark; rows: DeltaRow[] };

export type PrOverlay = {
  /** Node key -> the delta rows anchored there and their strongest mark. */
  at: Map<string, PrAt>;
  /** Keys of every node on a path from a request's root to a PR change. */
  onPath: Set<string>;
  /** Per request: how many rows the PR changed, fixed, and shares with main. */
  perCase: Map<string, { pr: number; fixed: number; shared: number }>;
  /** Rows whose request has no tree at all here. Counted, never dropped. */
  unplaced: number;
};

function index(cases: CaseModel[]): Map<string, SpineNode> {
  const out = new Map<string, SpineNode>();
  const walk = (n: SpineNode) => {
    out.set(n.key, n);
    n.children.forEach(walk);
  };
  cases.forEach((c) => walk(c.root));
  return out;
}

/** The node a row belongs at: its exact span, else the nearest ancestor span
 *  the tree has, else the request root. Status and body rows are the request's
 *  own, so they sit at its root. */
function anchorOf(r: DeltaRow, nodes: Map<string, SpineNode>, roots: Map<string, SpineNode>): SpineNode | null {
  const root = roots.get(r.address.correlation);
  if (!root) return null;
  if (r.address.kind !== "call") return root;
  const segs = r.address.span_path.split(">");
  for (let i = segs.length; i > 0; i--) {
    const n = nodes.get(`${r.address.correlation}|${segs.slice(0, i).join(">")}`);
    if (n) return n;
  }
  return root;
}

export function overlayOf(d: Delta, cases: CaseModel[]): PrOverlay {
  const nodes = index(cases);
  const roots = new Map(cases.map((c) => [c.caseId, c.root]));
  const at = new Map<string, PrAt>();
  const onPath = new Set<string>();
  const perCase = new Map<string, { pr: number; fixed: number; shared: number }>();
  let unplaced = 0;
  for (const r of d.rows) {
    const mark = markOfRow(r);
    if (!mark) continue;
    const n = anchorOf(r, nodes, roots);
    if (!n) {
      unplaced += 1;
      continue;
    }
    const cur = at.get(n.key);
    if (cur) {
      cur.rows.push(r);
      if (RANK[mark] < RANK[cur.mark]) cur.mark = mark;
    } else at.set(n.key, { mark, rows: [r] });
    const counts = perCase.get(n.caseId) ?? { pr: 0, fixed: 0, shared: 0 };
    if (mark === "pr") counts.pr += 1;
    if (mark === "fixed") counts.fixed += 1;
    if (mark === "shared") counts.shared += 1;
    perCase.set(n.caseId, counts);
    // A fix is a change of this PR's too; its request must not open on a bare root.
    if (mark === "pr" || mark === "fixed") {
      onPath.add(n.key);
      ancestorKeys(n).forEach((k) => onPath.add(k));
    }
  }
  return { at, onPath, perCase, unplaced };
}

/** The visible rows when only the paths to this PR's changes are shown. A
 *  selected node is always kept, with its ancestors, so a deep link from
 *  elsewhere on the page is never hidden by the default. */
export function flattenPrPath(
  root: SpineNode,
  collapsed: Set<string>,
  onPath: Set<string>,
  keep: SpineNode | undefined,
): SpineNode[] {
  const keepKeys = new Set(keep ? [keep.key, ...ancestorKeys(keep)] : []);
  const out: SpineNode[] = [];
  const walk = (n: SpineNode) => {
    if (!onPath.has(n.key) && !keepKeys.has(n.key)) return;
    out.push(n);
    if (collapsed.has(n.key)) return;
    n.children.forEach(walk);
  };
  walk(root);
  return out;
}

/** One side of a delta address, in words: what that run produced there. */
export function sideText(s: DeltaSide, call: boolean): string {
  if (s === "tape") return "as recorded";
  if (s === "absent") return call ? "does not make this call" : "absent";
  return "differs from the recording";
}

/** The chip for a changed call, from what main and the PR actually did there —
 *  never from the bucket name: an "introduced" row is usually a call main made
 *  as recorded and the PR makes differently, not a new call. */
export function changeLabel(r: DeltaRow): string {
  if (r.address.kind !== "call") return r.address.kind === "status" ? "status changed" : "field changed";
  if (r.m === "absent" && r.y !== "absent") return "new call";
  if (r.y === "absent" && r.m !== "absent") return "dropped call";
  return "call changed";
}

/** What the row means for the pull request, as one sentence. */
export function verdictText(r: DeltaRow): string {
  const fam = deltaFamily(r.bucket);
  if (fam === "introduced") return "This pull request introduced this difference: main matched the recording here.";
  if (fam === "changed") return "Main already differed from the recording here; this pull request differs in another way.";
  if (fam === "resolved") return "Main differed from the recording here; this pull request is back on it.";
  if (fam === "inherited") return "Main differs from the recording the same way here, so this is not from this pull request.";
  return "Both runs match the recording here.";
}
