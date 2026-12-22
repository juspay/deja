import { RunResult, failureLead } from "../lib/result";

/** The run result as a chip. One vocabulary, five words, used everywhere. */
export function ResultChip({ result }: { result: RunResult }) {
  return (
    <span className={`rchip tone-${result.tone}`} title={result.headline}>
      {result.label}
    </span>
  );
}

/** A long failure message leads with what happened and the crash's own error;
 *  the explanation stays one click away, whole. */
function VerdictDetail({ text }: { text: string }) {
  const { lead, firstError, rest } = failureLead(text);
  if (!rest) return <pre className="verdict-detail">{text}</pre>;
  return (
    <div className="verdict-detail">
      <div className="lead">{lead}</div>
      {firstError && <div className="lead first-error">{firstError}</div>}
      <details>
        <summary>full message</summary>
        {text}
      </details>
    </div>
  );
}

/**
 * The verdict, stated once, at the top of the report.
 *
 * Everything it says comes from `resultOf(run)` — the run row alone. It cannot
 * render green without `scorecard.verdict.pass === true`, and it always shows
 * the server's own sentence (`verdict.reason` or `failure.message`) rather than
 * a sentence the client made up from array lengths.
 */
export function VerdictBanner({ result }: { result: RunResult }) {
  return (
    <div className={`verdict tone-${result.tone}`}>
      <div className="verdict-top">
        <ResultChip result={result} />
        <span className="verdict-headline">{result.headline}</span>
      </div>
      {result.guard && <div className="verdict-guard">{result.guard}</div>}
      {result.detail && <VerdictDetail text={result.detail} />}
    </div>
  );
}
