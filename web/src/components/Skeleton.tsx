import React from "react";
import { useIsFetching } from "@tanstack/react-query";

/**
 * What a page shows while it waits: grey bars in the shape of what is coming,
 * so nothing jumps when it lands. A skeleton is only ever "not read yet".
 * Failures and empty results keep their own words, and never look like this.
 */

/** One grey bar standing for a line of text. */
export function Bar({ w = "100%", h = 12 }: { w?: number | string; h?: number }) {
  return <span className="skel" aria-hidden="true" style={{ width: w, height: h }} />;
}

/** The bars, with what is being read said once to a screen reader. */
function Shape({ label, className = "", children }: { label: string; className?: string; children: React.ReactNode }) {
  return (
    <div className={`skel-shape ${className}`} role="status" aria-busy="true">
      <span className="sr-only">{label}</span>
      {children}
    </div>
  );
}

/** A spinner and what is being read. `slow` appears only when the wait turns
 *  out to be a long one; its room is kept, so nothing moves when it does. */
export function LoadingLine({ children, slow }: { children: React.ReactNode; slow?: string }) {
  return (
    <p className="loading-line" role="status">
      <span className="spinner" aria-hidden="true" />
      <span>{children}{slow && <span className="slow"> {slow}</span>}</span>
    </p>
  );
}

/** Uneven widths, so rows read as text rather than as a table of blocks. */
const WIDTHS = ["72%", "54%", "63%", "46%", "68%", "58%"];

export function RowsSkeleton({ rows = 6, label = "Loading" }: { rows?: number; label?: string }) {
  return (
    <Shape label={label} className="skel-rows">
      {Array.from({ length: rows }, (_, i) => (
        <div key={i}><Bar w={WIDTHS[i % WIDTHS.length]} /><Bar w={72} /></div>
      ))}
    </Shape>
  );
}

/** A whole page whose shape isn't worth copying: a title, then rows. */
export function PageSkeleton() {
  return (
    <div className="skel-page">
      <Bar w={220} h={22} />
      <RowsSkeleton />
    </div>
  );
}

export function VerdictSkeleton({ label = "Comparing with main" }: { label?: string }) {
  return (
    <Shape label={label} className="rp-verdict loading">
      <Bar w="58%" h={20} />
      <Bar w="40%" />
    </Shape>
  );
}

/** The changed fields of one call, before the calls have been read. Not a
 *  status of its own: there is one per call, and the line above them speaks. */
export function FieldsSkeleton() {
  return (
    <div className="skel-shape skel-fields">
      <span className="sr-only">Reading what differs</span>
      <Bar h={26} />
      <Bar w="38%" />
    </div>
  );
}

export function ReportSkeleton() {
  return (
    <>
      <Shape label="Loading the report" className="rhead">
        <Bar w="64%" h={24} />
        <Bar w="42%" />
      </Shape>
      <VerdictSkeleton />
      <RowsSkeleton rows={3} label="Loading the sections" />
    </>
  );
}

/** The call graph: its request tabs, then the tree beside the detail. */
export function GraphSkeleton() {
  return (
    <Shape label="Loading the requests and call graph" className="skel-graph">
      <div className="tabs">{[0, 1, 2, 3, 4].map((i) => <Bar key={i} w={132} h={36} />)}</div>
      <div className="tree">
        {[0, 1, 2, 3, 2, 3, 1, 2].map((depth, i) => (
          <div key={i} style={{ paddingLeft: depth * 16 }}><Bar w={WIDTHS[i % WIDTHS.length]} /></div>
        ))}
      </div>
      <div className="side"><Bar w="50%" h={16} /><Bar w="80%" /><Bar w="66%" /><Bar h={72} /></div>
    </Shape>
  );
}

/** The thin bar under the header while anything is being read for the first
 *  time. A poll refreshing what is already shown does not count. */
export function LoadingBar() {
  const reading = useIsFetching({ predicate: (q) => q.state.status === "pending" });
  return reading > 0 ? <div className="loading-bar" aria-hidden="true" /> : null;
}
