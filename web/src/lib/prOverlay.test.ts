import { describe, expect, it } from "vitest";
import type { Delta, DeltaRow } from "./api";
import type { CaseModel, SpineNode } from "./spine";
import { changeLabel, flattenPrPath, overlayOf, verdictText } from "./prOverlay";
import { routeOf } from "../components/UnifiedView";

const node = (caseId: string, path: string, children: SpineNode[] = []): SpineNode => ({
  key: `${caseId}|${path}`, caseId, path, name: path.split(">").pop()!, depth: path.split(">").length - 1,
  children, calls: [], http: [], recNodes: [], repNodes: [], recMs: null, repMs: null,
  hiddenRec: [], hiddenRep: [], presence: "both", scored: null, mark: null, worst: null,
});
const caseOf = (root: SpineNode): CaseModel => ({
  caseId: root.caseId, root, rows: 0, counts: {}, byNode: { rec: new Map(), rep: new Map() },
});
const call = (correlation: string, span_path: string, bucket: DeltaRow["bucket"], m: DeltaRow["m"] = "tape", y: DeltaRow["y"] = { hash: "y" }): DeltaRow => ({
  address: { kind: "call", correlation, span_path, boundary: "km", operation: "call_encryption_service", recorded_event: 1, occurrence: 0 },
  bucket, m, y, blocking: true,
});
const delta = (rows: DeltaRow[]) => ({ rows } as unknown as Delta);

// HTTP request > webhook > crypto > encrypt, and a sibling branch.
const encrypt = node("r1", "HTTP request>webhook>crypto>encrypt");
const crypto = node("r1", "HTTP request>webhook>crypto", [encrypt]);
const webhook = node("r1", "HTTP request>webhook", [crypto]);
const other = node("r1", "HTTP request>customer");
const root = node("r1", "HTTP request", [webhook, other]);
const cases = [caseOf(root)];

describe("the pull request's delta over the call tree", () => {
  it("anchors a row at its exact span and marks the path down to it", () => {
    const o = overlayOf(delta([call("r1", "HTTP request>webhook>crypto>encrypt", "introduced")]), cases);
    expect(o.at.get(encrypt.key)?.mark).toBe("pr");
    expect([...o.onPath].sort()).toEqual([root.key, webhook.key, crypto.key, encrypt.key].sort());
    expect(o.perCase.get("r1")).toEqual({ pr: 1, fixed: 0, shared: 0 });
  });

  it("climbs to the nearest span the tree has, and counts a row with no request tree instead of dropping it", () => {
    const o = overlayOf(delta([
      call("r1", "HTTP request>webhook>crypto>encrypt>send", "changed", { hash: "m" }),
      call("gone", "HTTP request>x", "introduced"),
    ]), cases);
    expect(o.at.get(encrypt.key)?.rows).toHaveLength(1);
    expect(o.unplaced).toBe(1);
  });

  it("keeps a shared difference off the PR path, and a PR change outranks it at the same span", () => {
    const o = overlayOf(delta([
      call("r1", "HTTP request>customer", "inherited", { hash: "m" }),
      call("r1", "HTTP request>webhook>crypto>encrypt", "inherited", { hash: "m" }),
      call("r1", "HTTP request>webhook>crypto>encrypt", "introduced"),
    ]), cases);
    expect(o.at.get(other.key)?.mark).toBe("shared");
    expect(o.onPath.has(other.key)).toBe(false);
    expect(o.at.get(encrypt.key)?.mark).toBe("pr");
  });

  it("counts a request the PR fixed, so it is not taken for one the PR left alone", () => {
    const o = overlayOf(delta([call("r1", "HTTP request>webhook>crypto>encrypt", "resolved", { hash: "m" }, "tape")]), cases);
    expect(o.at.get(encrypt.key)?.mark).toBe("fixed");
    expect(o.perCase.get("r1")).toEqual({ pr: 0, fixed: 1, shared: 0 });
  });

  it("shows only the path to the PR's changes, but never hides the selected node", () => {
    const o = overlayOf(delta([call("r1", "HTTP request>webhook>crypto>encrypt", "introduced")]), cases);
    expect(flattenPrPath(root, new Set(), o.onPath, undefined).map((n) => n.name)).toEqual(["HTTP request", "webhook", "crypto", "encrypt"]);
    expect(flattenPrPath(root, new Set(), o.onPath, other).map((n) => n.name)).toContain("customer");
  });

  it("names a change from what main and the PR did, not from the bucket", () => {
    // The real shape on the run this was built against: main as recorded, the PR different.
    expect(changeLabel(call("r1", "a", "introduced", "tape", { hash: "y" }))).toBe("call changed");
    expect(changeLabel(call("r1", "a", "introduced", "absent", { hash: "y" }))).toBe("new call");
    expect(changeLabel(call("r1", "a", "introduced", "tape", "absent"))).toBe("dropped call");
    expect(verdictText(call("r1", "a", "inherited", { hash: "m" }))).toContain("not from this pull request");
  });
});

describe("request tab names", () => {
  it("reads id-like path segments as {id} and leaves words alone", () => {
    expect(routeOf("/payments/pay_777a1lRHlT4TQ9/confirm")).toBe("/payments/{id}/confirm");
    expect(routeOf("/payments/20260806061140114")).toBe("/payments/{id}");
    expect(routeOf("/payments/list")).toBe("/payments/list");
    expect(routeOf(undefined)).toBeUndefined();
  });
});
