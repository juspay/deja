import { describe, expect, it, vi } from "vitest";
import { dashboardQueryClient } from "./queryClient";

/** How many times two views, one after the other, download `key`. */
async function downloads(key: string[], answer: () => unknown) {
  const qc = dashboardQueryClient();
  const queryFn = vi.fn(async () => answer());
  for (let view = 0; view < 2; view++) {
    await qc.fetchQuery({ queryKey: key, queryFn, retry: false }).catch(() => {});
    await new Promise((r) => setTimeout(r, 2));
  }
  return queryFn.mock.calls.length;
}

describe("what is kept in the tab's memory", () => {
  it("downloads a run's calls and response differences once", async () => {
    for (const key of [["calls", "r"], ["charged-calls", "r", "main", "y"], ["httpdiffs", "r"]]) {
      expect(await downloads(key, () => [])).toBe(1);
    }
  });
  it("asks again after a failed read", async () => {
    expect(await downloads(["calls", "r"], () => { throw new Error("not published yet"); })).toBe(2);
  });
  it("keeps a graph only when both sides are there", async () => {
    expect(await downloads(["graph", "r"], () => ({ record: [{}], replay: [{}] }))).toBe(1);
    expect(await downloads(["graph", "r"], () => ({ record: [], replay: [{}] }))).toBe(2);
    expect(await downloads(["graph", "r"], () => ({ record: [{}], replay: [] }))).toBe(2);
  });
  it("still re-reads the run and its delta, which change after the run ends", async () => {
    expect(await downloads(["run", "r"], () => ({}))).toBe(2);
    expect(await downloads(["delta", "r", "main"], () => ({}))).toBe(2);
  });
});
