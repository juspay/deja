import { QueryClient } from "@tanstack/react-query";
import type { RunGraph } from "./api";

/** The dashboard's query client. Nothing rewrites a scored run's files, so what
 *  is read from them is kept while the tab uses it instead of being downloaded
 *  again by each view. A failed read is not kept. The run and its delta are not
 *  listed: both change after the run ends. */
export function dashboardQueryClient(): QueryClient {
  const qc = new QueryClient({
    defaultOptions: { queries: { refetchOnWindowFocus: false, retry: 1 } },
  });
  for (const key of ["calls", "charged-calls", "httpdiffs"]) {
    qc.setQueryDefaults([key], { staleTime: Infinity });
  }
  // The graph answers with an empty side, not an error, when a file isn't there yet.
  qc.setQueryDefaults(["graph"], {
    staleTime: (q) => {
      const graph = q.state.data as RunGraph | undefined;
      return graph?.record.length && graph.replay.length ? Infinity : 0;
    },
  });
  return qc;
}
