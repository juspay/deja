import React from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "react-router-dom";
import { api, RunRow, runParams } from "../lib/api";
import { useDebug, withDebug } from "../lib/debug";
import { needsSignIn, useMe } from "../lib/me";

/**
 * RE-RUN A RUN THAT INFRASTRUCTURE FAILED. `POST /runs/{id}/rerun`.
 *
 * The same candidate image, recording, scope and system — not `/replay`, which
 * replays a pull request's current head on the newest recording. The server
 * decides whether the failure was the platform's and what a re-run repeats
 * (`run.rerun`, the same reading its endpoint enforces); this shows that
 * decision and asks for one confirmation, like kill.
 *
 * Nothing renders on a run that cannot be re-run, and once it has been the
 * re-run is a link here and "re-run of" on its own report.
 */
export function RerunRun({ run }: { run: RunRow }) {
  const offer = run.rerun;
  const qc = useQueryClient();
  const navigate = useNavigate();
  const debug = useDebug();
  const me = useMe();
  const [armed, setArmed] = React.useState(false);

  const rerun = useMutation({
    mutationFn: () => api.rerunRun(run.run_id),
    onSuccess: (res) => {
      setArmed(false);
      void qc.invalidateQueries({ queryKey: ["runs"] });
      // Every cached report: the other run of the pair may have been re-run too.
      void qc.invalidateQueries({ queryKey: ["run"] });
      if (res.run_id) navigate(withDebug(`/r/${res.run_id}`, debug));
    },
  });

  if (!offer) return null;
  const latest = offer.reruns[0];
  if (!offer.eligible && !latest) return null;

  // A failed baseline comes with its candidate, and the other way round.
  const other =
    offer.baseline && offer.baseline !== run.run_id
      ? "its baseline"
      : offer.candidate && offer.candidate !== run.run_id
        ? "its candidate"
        : null;
  const pullRequest = !!runParams(run)?.github || other === "its candidate";

  return (
    <div className="killwrap">
      <div className="killrow">
        {latest && (
          <Link className="btn rerunbtn" to={withDebug(`/r/${latest.run_id}`, debug)}>
            re-run ({latest.state}) →
          </Link>
        )}
        {offer.eligible && !armed && (
          <button
            type="button"
            className="btn rerunbtn"
            title={`failed because ${offer.why}`}
            onClick={() => {
              if (needsSignIn(me.data)) return;
              setArmed(true);
            }}
          >
            {rerun.error ? "retry re-run" : "re-run"}
          </button>
        )}
        {offer.eligible && armed && (
          <>
            <button
              type="button"
              className="btn rerunbtn armed"
              disabled={rerun.isPending}
              onClick={() => rerun.mutate()}
            >
              {rerun.isPending ? "starting…" : "confirm re-run"}
            </button>
            <button type="button" className="btn killcancel" onClick={() => setArmed(false)}>
              cancel
            </button>
            <span className="hint killarmed">
              Repeats this run{other ? ` and ${other}` : ""} with the same image, recording and
              scope: it failed because {offer.why}.
              {pullRequest &&
                " The pull request's check is not updated: comment /acknowledged on it once the re-run finishes."}
            </span>
          </>
        )}
      </div>
      {rerun.error && (
        <p className="err killnote">
          <b>Re-run failed.</b> {String((rerun.error as Error).message)}
        </p>
      )}
    </div>
  );
}
