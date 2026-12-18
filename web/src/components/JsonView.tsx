import React from "react";
import { expandDocuments, highlightString } from "../lib/argdiff";
import { JsonDiff } from "./JsonDiff";

/* Compact, collapsible JSON value renderer. Big values (SQL, request bodies)
   are clamped to a few lines with a click-to-expand. Pure presentational. */
export function JsonView({ value, clamp = true }: { value: unknown; clamp?: boolean }) {
  const [open, setOpen] = React.useState(!clamp);
  if (value === undefined) return <span className="hint">—</span>;
  const text =
    typeof value === "string" ? value : JSON.stringify(value, null, 2);
  const big = text.length > 160 || text.includes("\n");
  if (!big) return <code className="jsonline">{text}</code>;
  return (
    <pre
      className={`jsonblock ${open ? "" : "clamped"}`}
      onClick={() => setOpen((o) => !o)}
      title={open ? "click to collapse" : "click to expand"}
    >
      {text}
    </pre>
  );
}

/* Two values compared the way a code review shows a change: the old side in
   red, the new side in green. Documents (objects, arrays, and JSON or base64
   JSON carried in a string) open into the app's split diff, with unchanged
   lines folded; a single value reads as a `−` line and a `+` line with the
   changed part marked; a value only one side has is all removed or all added.
   Every comparison of two captured values on the page goes through here. */
export function ValuePair({
  baseline,
  candidate,
  labels = ["recorded", "replayed"],
}: {
  baseline: unknown;
  candidate: unknown;
  /** The two sides' names, old side first. */
  labels?: [string, string];
}) {
  const [a, b, decoded] = React.useMemo(() => {
    const x = expandDocuments(baseline);
    const y = expandDocuments(candidate);
    return [x.value, y.value, x.decoded || y.decoded] as const;
  }, [baseline, candidate]);
  const note = decoded ? <p className="hint diffnote">Encoded payloads are shown decoded.</p> : null;

  if (a === undefined || b === undefined) {
    const only = a === undefined ? b : a;
    const kind = a === undefined ? "add" : "del";
    return (
      <div className={`onlyside ${kind}`}>
        <div className="onlyhdr">
          {kind === "add" ? `+ only ${labels[1]} has this · ${labels[0]}: nothing` : `− only ${labels[0]} has this · ${labels[1]}: nothing`}
        </div>
        {only === undefined ? null : <JsonView value={only} clamp={false} />}
        {note}
      </div>
    );
  }
  if (isDocument(a) || isDocument(b)) {
    return (
      <>
        <JsonDiff before={a} after={b} labels={labels} indent={1} />
        {note}
      </>
    );
  }
  const sa = scalarText(a, typeof a !== typeof b);
  const sb = scalarText(b, typeof a !== typeof b);
  const h = sa === sb ? null : highlightString(sa, sb);
  return (
    <div className="linediff">
      <div className="dl del">
        <span className="dsign">−</span>
        <span className="dlbl">{labels[0]}</span>
        <span className="dtext">
          {h ? (
            <>
              {h.before}
              <del>{h.recordedMid}</del>
              {h.after}
            </>
          ) : (
            sa
          )}
        </span>
      </div>
      <div className="dl add">
        <span className="dsign">+</span>
        <span className="dlbl">{labels[1]}</span>
        <span className="dtext">
          {h ? (
            <>
              {h.before}
              <ins>{h.candidateMid}</ins>
              {h.after}
            </>
          ) : (
            sb
          )}
        </span>
      </div>
    </div>
  );
}

function isDocument(v: unknown): boolean {
  return typeof v === "object" && v !== null;
}

/* A single value as text. Strings print bare unless the two sides differ in
   type, where `5` and `"5"` would otherwise read the same. */
function scalarText(v: unknown, quote: boolean): string {
  return typeof v === "string" && !quote ? v : JSON.stringify(v) ?? String(v);
}
