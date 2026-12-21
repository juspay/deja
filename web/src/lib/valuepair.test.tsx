import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import { ValuePair } from "../components/JsonView";

const diffed = vi.fn();
vi.mock("../components/JsonDiff", () => ({
  JsonDiff: (p: { before: unknown; after: unknown }) => {
    diffed(p);
    return <pre data-diff />;
  },
}));

const html = (a: unknown, b: unknown) => renderToStaticMarkup(<ValuePair baseline={a} candidate={b} />);

describe("ValuePair says only what differs", () => {
  it("does not call a value missing on both sides an addition", () => {
    const out = html(undefined, undefined);
    expect(out).toContain("Neither side has a value");
    expect(out).not.toContain("only replayed has this");
  });
  it("shows equal values as one plain line, not a removal and an addition", () => {
    const out = html("same", "same");
    expect(out).toContain('class="dl same"');
    expect(out).not.toContain('class="dl del"');
    expect(out).not.toContain('class="dl add"');
  });
  it("still marks a changed value red and green", () => {
    const out = html("old", "new");
    expect(out).toContain('class="dl del"');
    expect(out).toContain('class="dl add"');
  });
});

describe("a document diff costs nothing until it is read", () => {
  it("does not run the line diff while rendering, however large the documents", () => {
    diffed.mockClear();
    const big = Array.from({ length: 20_000 }, (_, i) => ({ i }));
    const start = performance.now();
    const out = html(big, [...big, { i: -1 }]);
    expect(diffed).not.toHaveBeenCalled();
    expect(out).not.toContain("data-diff");
    expect(performance.now() - start).toBeLessThan(1000);
  });

  it("sizes a large unparsed body without overflowing the stack", () => {
    // A non-JSON body keeps its bytes as one number per byte; 200k of them once overflowed a spread.
    const body = (fill: number) => ({ json: null, raw_bytes: new Array(200_000).fill(fill) });
    expect(() => html(body(1), body(2))).not.toThrow();
  });
});
