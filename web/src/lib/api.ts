// Thin API client. Every mutating request carries X-Deja-Actor (decision 8:
// auth-light but audit-ready); the actor name persists in localStorage.

// The serialized `CandidateSpec` enum (crates/deja-orchestrator/src/lib.rs:28).
// Live runs carry 28 `prebuilt_image` and 1 `repo_sha`; the other three arms are
// declared server-side and unreached so far.
export type CandidateSpecRow =
  | { kind: "prebuilt_image"; image: string }
  | { kind: "local_path"; binary_or_source: string }
  | { kind: "repo_sha"; repo: string; sha: string }
  | { kind: "repo_branch"; repo: string; branch: string }
  | { kind: "repo_pr"; repo: string; pr: number }
  | { kind: string; [k: string]: unknown };

// What a run was asked to do, as persisted on the run row
// (`RunParams`, crates/deja-orchestrator/src/lib.rs). Values are RESOLVED: the
// correlation filter as normalized, the workload with its defaults applied, and
// the recording id as the concrete session once an s3_source prefix resolved
// one. `null` for rows created before the request was persisted — those carry
// `{"workload": null}` and no request at all.
export type RunParams = {
  mode: "record" | "replay";
  candidate_spec: CandidateSpecRow;
  /** Which system the run drives. Absent means the deployment's DEFAULT system,
   *  which this app deliberately does not name: the set of systems and which of
   *  them is default are the orchestrator's to state, and it states them at
   *  `/api/v1/systems`. Hard-coding a name here made adding a system a change in
   *  two repositories and two languages. */
  system_under_test?: string;
  candidate_repo?: string;
  recording_id: string | null;
  s3_source?: { path: string; region?: string; endpoint?: string };
  /** Absent = the entire session was driven, which is a real answer. */
  correlation_filter?: string[];
  workload?: unknown;
  expectation?: string;
  /** The run this one is measured against, three-way with the tape as
   *  ancestor: main at the merge-base on the same recording. Set by the
   *  pipeline that created both runs. */
  delta_against?: string;
  /** Immutable system policy selected at admission; absent only on legacy runs. */
  boundary_policy?: BoundaryPolicySnapshot;
  /** Why the run exists when it is not a candidate under test: `baseline`. */
  purpose?: string;
  /** What the candidate is, in the creator's words: a PR number and title,
   *  or the main commit a baseline stands for. Displayed, never parsed —
   *  except for the merge-queue prefix, see `lib/scope.ts`. */
  label?: string;
  /** The pull request a PR or merge-queue run stands for. Absent on
   *  baselines, nightly and manual runs. */
  github?: GithubRef;
};

/** The request a row carries, or null when it predates the record.
 *
 * Takes `Pick<RunRow, "params">` rather than a whole row: it reads one field,
 * and the list's `RunSummaryRow` is deliberately not a `RunRow`. Asking for
 * only what it reads lets both shapes through without a cast. */
export function runParams(run: Pick<RunRow, "params">): RunParams | null {
  const p = run.params as Partial<RunParams> | null | undefined;
  return p && p.candidate_spec ? (p as RunParams) : null;
}

export type RunRow = {
  run_id: string;
  mode: "record" | "replay";
  recording_id: string | null;
  candidate: CandidateSpecRow;
  candidate_sha256: string | null;
  params: Partial<RunParams> & { [k: string]: unknown };
  state: string;
  verdict: "pass" | "fail" | "inconclusive" | null;
  /** What the run changed relative to the baseline it was created against
   *  (params.delta_against): pass, fail, or pending while the baseline is
   *  still being scored. Absent for a run that names no baseline. */
  /** `unknown`: the acknowledgements could not be laid over the delta, so
   *  the bare comparison was not written as a decision. */
  delta_verdict?: "pass" | "fail" | "acknowledged" | "unknown" | "pending" | "refused" | null;
  scorecard: Scorecard | null;
  failure: { message?: string } | null;
  expectation: string | null;
  created_by: string;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  live?: {
    status: string;
    stage: string | null;
    step: number;
    steps_total: number;
    stage_updated_ms: number;
    failure_reason: string | null;
    candidate_image: { docker_image: string; source_ref: string } | null;
  };
};

/**
 * The five scalars a run's RESULT is decided from, without the scorecard.
 *
 * Exactly what `resultOf` reads and nothing else, so the list can render a
 * verdict without the megabytes behind it. `null` for the whole digest means
 * NO SCORECARD — which `resultOf` reports as "completed but produced no
 * scorecard", a different and louder thing than a scorecard saying nothing.
 */
export type ScorecardDigest = {
  pass: boolean | null;
  inconclusive: boolean | null;
  reason: string | null;
  total_correlations: number | null;
  matched_correlations: number | null;
};

/**
 * A run as the LIST returns it: every RunRow field except `scorecard`, plus the
 * digest above.
 *
 * `GET /api/v1/runs` does not send scorecards. It used to, and on 2026-09-17
 * that made the response 46.5 MB — 97.5% of it scorecard, 36.8 MB of that
 * `per_correlation` — which this page then re-fetched every five seconds from
 * every open tab on every machine until the orchestrator was OOMKilled ten
 * times over, two minutes of life apiece.
 *
 * If you need a scorecard here, do NOT widen this type: fetch the one run
 * (`api.run(id)`), which still carries it whole. Widening it is the change that
 * caused the outage.
 */
export type RunSummaryRow = Omit<RunRow, "scorecard"> & {
  scorecard_digest: ScorecardDigest | null;
};

/** One bounded page after server-side system/search filtering. */
export type RunPage = {
  rows: RunSummaryRow[];
  next_cursor: string | null;
};

export type RunPageQuery = { system?: string; q?: string; cursor?: string; limit?: number };

export type SessionManifest = {
  status: string;
  counts: {
    landing_objects: number;
    lines_in: number;
    events: number;
    duplicates_dropped: number;
    correlations: number;
  };
  instances: { instance_id: string; gaps: [number, number][]; duplicates_dropped: number }[];
  code: { sha: string | null; deja_version: string | null }[];
};

export type RecordingRow = {
  recording_id: string;
  kind: string;
  source_path: string | null;
  event_count: number | null;
  correlation_count: number | null;
  byte_size: number | null;
  status: string;
  created_by: string;
  created_at: string;
  manifest: SessionManifest | null;
};

export type StageRow = {
  id: number;
  stage: string;
  status: "running" | "ok" | "failed";
  step: number | null;
  steps_total: number | null;
  started_at: string;
  finished_at: string | null;
};

export type ArtifactRow = {
  id: number;
  run_id: string | null;
  recording_id: string | null;
  kind: string;
  uri: string;
  bytes: number | null;
  created_at: string;
};

/**
 * What killing a run actually removed (`POST /runs/{id}/kill`).
 *
 * The server reports rather than claims: `job_deleted` is null when the Job was
 * already gone, which is SUCCESS and not a failure — the endpoint is idempotent.
 * `problems` holds what it could not remove, non-fatally, so one stuck pod never
 * blocks reclaiming the rest. A caller must render `problems` — a 200 with
 * problems is a partial kill, not a clean one.
 */
export type KillReport = {
  run_id: string;
  /** The Job name, when one was still there. Null = already gone. */
  job_deleted: string | null;
  /** Pods deleted directly — normally empty, since deleting the Job takes them. */
  pods_deleted: string[];
  /** Non-fatal problems. Never swallowed. */
  problems: string[];
};

export type AuditRow = {
  id: number;
  ts: string;
  actor: string;
  action: string;
  object_type: string;
  object_id: string;
  params: Record<string, unknown>;
};

export type Scorecard = {
  verdict: { pass: boolean; inconclusive: boolean; reason: string };
  policy_digest?: string;
  /** Published scorer decisions. Absent on runs scored before this format. */
  http_comparison?: HttpComparison;
  summary: {
    matched_correlations: number;
    total_correlations: number;
    http_status_mismatches: number;
    http_body_mismatches: number;
    side_effect_divergences: number;
    // BLOCKING omissions/novel calls — what the verdict acts on, and a fold of
    // per_boundary's `OmittedCall` / `NovelCall`. The `_tolerated` counterparts
    // are the rest: uncorrelated background work and non-blocking boundaries.
    // The `/calls` ledger's `omitted` rows are the two added together, so a
    // count taken there will not match the headline unless it filters
    // `blocking`.
    omitted_calls?: number;
    omitted_calls_tolerated?: number;
    novel_calls?: number;
    novel_calls_tolerated?: number;
    // A non-zero value_divergences means an Execute boundary ran during replay
    // and produced a value differing from the recorded baseline. Lookup /
    // Substitute boundaries serve recorded values.
    value_divergences?: number;
    inconclusive_seed_gaps?: number;
    environmental_misses?: number;
    recovered_rank5_calls?: number;
    matched_side_effect_calls?: number;
    resolved_by_rank: Record<string, number>;
  };
  // The correlations this run was scoped to. On the live recording that is 3 of
  // 42,310 — a fact the trust strip states rather than leaving the reader to
  // read "0/3 matched" as "0 of everything".
  correlation_scope?: string[];
  // The scorer's own caveats, e.g. "correlation scope: 3 id(s) driven; excluded
  // 42307 recorded events outside the subset". Rendered nowhere before this.
  warnings?: string[];
  per_boundary?: Record<
    string,
    {
      matched?: number;
      diverged?: number;
      tier?: string;
      kinds?: Record<string, number>;
      [k: string]: unknown;
    }
  >;
  per_correlation?: {
    correlation_id: string;
    passed?: boolean;
    inconclusive?: boolean;
    http_status_match?: boolean;
    http_body_match?: boolean;
    side_effect_divergences?: number;
    // The scored-span shape section: present only when the run declared
    // `scored_span_namespaces` and this correlation carries namespaced spans.
    span_shape?: CorrelationSpanShape;
  }[];
};

/** One scored span occurrence from the span-shape check (see the scorer's
 * `span_shape` module): the run's declared instrumentation contract, compared
 * recorded-vs-replayed outside the event-bearing skeleton. */
export type SpanShapeOutcome = {
  path: string;
  span_name: string;
  k: number;
  status: "matched" | "missing" | "novel" | "field_diverged";
  record_node_id?: number;
  replay_node_id?: number;
  field_diffs?: { key: string; recorded?: unknown; replayed?: unknown }[];
};

export type CorrelationSpanShape = {
  matched: number;
  missing: number;
  novel: number;
  field_diverged: number;
  outcomes: SpanShapeOutcome[];
};

// One side (recorded or observed) of a reconciled boundary call.
export type CallSide = {
  args?: unknown;
  result?: unknown;
  is_error?: boolean;
  call_file?: string;
  call_line?: number;
  call_column?: number;
  // The wire name. `logical_span_path` was never emitted by any producer:
  // measured 535 occurrences of `span_path` and 0 of `logical_span_path` in the
  // live /calls payload for run-18c89f82e67728b9.
  span_path?: string;
  graph_node_id?: number;
};

// A reconciled side-effect call: identity + classification + both sides.
export type CallRecord = {
  correlation_id?: string;
  source_event_global_sequence?: number;
  boundary: string;
  trait_name: string;
  method_name: string;
  // matched | recovered | novel | omitted | environmental | deterministic |
  // value_diverged
  kind: string;
  blocking: boolean;
  // For a value_diverged row: true on the ORIGIN (executed read whose real value
  // differed — the cause), false on the CONSEQUENCE (downstream write). Absent
  // on every other kind.
  origin?: boolean;
  // The candidate's request STOPPED at this call: a Substitute boundary missed
  // the tape and failed closed, so there is no replayed result — the finding is
  // in the arguments. Absent when the call went through.
  stopped?: boolean;
  resolved_rank?: number;
  recorded?: CallSide;
  observed?: CallSide;
  comparison?: ValueComparison;
};

export type JsonFieldDiff = { json_path: string; baseline: unknown; candidate: unknown };

export type ClauseSource = "default" | "recorder" | "document" | "both";
export type ValueAbsorption =
  | { kind: "canon"; source: "default" | "recorder" }
  | { kind: "document_text"; source: "default" | "recorder" | null }
  | { kind: "args_identity" | "approved_noise" | "db_infrastructure" | "served_recorded_error" };
export type ValueComparison = {
  version: number;
  subject: "arguments" | "result";
  verdict: { kind: "equal" | "diverged" } | { kind: "absorbed"; reason: ValueAbsorption };
  candidate_identity?: string;
  candidate_alternatives?: string[];
};
export type HttpBodyClassification = {
  blocking: (JsonFieldDiff & { candidate_identity: string })[];
  blocking_leaf_count: number;
  schema_derived_paths: string[];
  order_only_paths: string[];
  canon_absorbed: [string, ClauseSource][];
  canon_conflicts: string[];
  kernel_equivalent_paths: string[];
  embedded_document_paths: string[];
  document_text_paths: string[];
  race_absorbed_paths?: string[];
  hidden_form_paths?: string[];
  /** Stored evidence could not be given safe comparison addresses. */
  unavailable_reason?: string;
};
export type HttpComparison = {
  version: number;
  responses: { correlation_id: string; request_sequence: number; body: HttpBodyClassification }[];
};

// Did the replay reach what the candidate changed? Computed by the orchestrator
// from the git host's compare of the candidate against its base branch and the
// run's own replay graph and call ledger; never part of the verdict.
export type ChangeReach =
  | "not_exercised"
  | "exercised"
  | "flow_ran"
  | "flow_ran_weak"
  | "module_ran"
  | "unknown";

export type ChangedItem = {
  path: string;
  item: string;
  lines: string;
  connector?: string;
  flow?: string;
  reach: ChangeReach;
  why: string;
};

export type ChangeCoverage = {
  system: string;
  repo: string;
  base_ref: string;
  merge_base: string;
  head: string;
  driven_requests: number;
  items: ChangedItem[];
  never_ran: number;
  unproven: number;
  caveats: string[];
};

// The endpoint answers with the assessment, or with why there is none.
export type ChangeCoverageResponse = ChangeCoverage | { unavailable: string };

export type HttpDiff = {
  correlation_id: string;
  request_sequence: number;
  request_path: string;
  status_baseline: number;
  status_candidate: number;
  status_match: boolean;
  body_diff: JsonFieldDiff[];
  /** Address format supplied by the HTTP-diffs endpoint, independent of raw storage. */
  body_diff_address_version?: number;
  body_diff_address_error?: string;
  // Full recorded + replayed bodies (present once the kernel persists them) —
  // enables a true side-by-side before/after with unchanged context.
  baseline_body?: unknown;
  candidate_body?: unknown;
  transport_error?: string | null;
};

// Raw execution-graph node (record or replay side).
export type GraphNode = {
  node_id: number;
  parent_id: number | null;
  causal_parent_ids: number[];
  sequence: number;
  span_name: string;
  target: string;
  level: string;
  fields: Record<string, unknown>;
  started_ns: number;
  closed_ns: number | null;
};

export type RunGraph = {
  record: GraphNode[];
  replay: GraphNode[];
  /** Why the record side is empty, when it is empty for a stated reason (the
   * tape refused to scope) rather than because the run had no cascade. */
  record_note?: string | null;
};

/** Who the server says is signed in. `null` until the probe has answered. */
export type Me = {
  configured: boolean;
  authenticated: boolean;
  email?: string;
  name?: string;
  picture?: string;
  roles?: string[];
};

let signedIn: Me | null = null;

/** Remember the probe's answer, so `actor()` can prefer the verified email. */
/** The event the sign-in dialog listens for: fired by a gated action tried
 *  without a session, and by the pages before they even send one. */
export const SIGN_IN_EVENT = "deja:sign-in-required";

export function askToSignIn() {
  window.dispatchEvent(new CustomEvent(SIGN_IN_EVENT));
}

export function rememberMe(m: Me) {
  signedIn = m;
}

export function currentMe(): Me | null {
  return signedIn;
}

/**
 * The actor for this browser: the signed-in email when sign-in is on and a
 * session exists, else the typed name. The gated routes ignore the header
 * once sign-in is on; the ungated ones (creating a run) still record it.
 */
export function actor(): string {
  if (signedIn?.authenticated && signedIn.email) return signedIn.email;
  return localStorage.getItem("deja-actor") || "";
}

export function setActor(name: string) {
  localStorage.setItem("deja-actor", name);
}

/**
 * A failed request, carrying the HTTP status alongside the server's message.
 *
 * It is a plain `Error` with a field, not a subclass: every existing consumer
 * renders `String(error)`, and a subclass would change that string everywhere by
 * changing `name`. `status` lets a caller tell "no such thing" (404) from "could
 * not look" (5xx / network) — a distinction this app treats as load-bearing.
 */
export type ApiError = Error & { status?: number };

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const resp = await fetch(path, init);
  if (!resp.ok) {
    // A gated action without a session: ask the person to sign in, in
    // place, rather than navigating them away from what they were doing.
    if (resp.status === 401 && signedIn?.configured && !signedIn.authenticated && window.location.pathname !== "/login") {
      askToSignIn();
    }
    let detail = `${resp.status}`;
    try {
      const body = (await resp.json()) as { error?: string };
      if (body.error) detail = body.error;
    } catch {
      /* non-JSON error */
    }
    const err: ApiError = new Error(detail);
    err.status = resp.status;
    throw err;
  }
  // AN UNROUTED /api/v1 PATH IS NOT A 404 HERE. The SPA fallback owns every URL
  // the API router does not claim, and it answers index.html with 200 — so an
  // endpoint this build knows about and the deployed orchestrator does not comes
  // back as HTML, and `resp.json()` would fail with "Unexpected token '<'".
  // Naming it is the difference between "this orchestrator has no such endpoint"
  // and an unreadable parse error. No `status` is set: the route being absent
  // says nothing about the thing that was asked for.
  const ctype = resp.headers.get("content-type") ?? "";
  if (!ctype.includes("json")) {
    throw new Error(
      `${path} is not served by this orchestrator (answered ${ctype || "no content-type"}, not JSON)`,
    );
  }
  return (await resp.json()) as T;
}

/** One system this orchestrator can replay, as it resolved from the deployment.
 *
 * Every field here is something the environment declared. `configured` false
 * means the system is named but cannot run — reported rather than hidden,
 * because a missing row is indistinguishable from a system nobody has heard of.
 * `error` is set when a declaration could not be parsed, and such a system must
 * not be offered as a choice. */
export type SystemRow = {
  name: string;
  is_default: boolean;
  configured: boolean;
  s3_bucket?: string | null;
  /** Directory inside the bucket this system's roots sit under; null is the bucket root. */
  s3_prefix?: string | null;
  recording_root?: string | null;
  manages_stores: boolean;
  manages_stores_declared?: boolean | null;
  has_code_bundle: boolean;
  job_template_key?: string | null;
  candidate_image_repo?: string | null;
  instance_pattern?: string | null;
  scored_span_namespaces: string[];
  /** Slot name → the env var the candidate reads it from, derived from
   *  candidate_env_prefix or overridden per slot. */
  candidate_env?: Record<string, string>;
  candidate_config_files?: string[] | null;
  code_bundle_uri_env?: string | null;
  warnings?: string[];
  error?: string | null;
};

export const api = {
  systems: () => request<{ systems: SystemRow[] }>("/api/v1/systems"),
  recordings: () => request<RecordingRow[]>("/api/v1/recordings"),
  runs: () => request<RunSummaryRow[]>("/api/v1/runs"),
  runsPage: (query: RunPageQuery) => {
    const params = new URLSearchParams();
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined && value !== "") params.set(key, String(value));
    }
    return request<RunPage>(`/api/v1/runs/page?${params}`);
  },
  run: (id: string) => request<RunRow>(`/api/v1/runs/${id}`),
  stages: (id: string) => request<StageRow[]>(`/api/v1/runs/${id}/stages`),
  logs: (id: string, afterSeq = -1) =>
    request<{ stage: string; seq: number; lines: string }[]>(
      `/api/v1/runs/${id}/logs?after_seq=${afterSeq}`,
    ),
  artifacts: (id: string) => request<ArtifactRow[]>(`/api/v1/runs/${id}/artifacts`),
  // DO NOT use this to decide a run's result — use `resultOf(run)` over the
  // scorecard the run row embeds. This endpoint SYNTHESISES a scorecard when no
  // artifact exists: on a run that died in stage 1 it returns 200 with
  // `correlation_scope: [3 ids]`, `total_correlations: 0` and
  // `inconclusive: true`, which reads as "3 correlations matched 0 of 42,310".
  // No consumer in this app today; kept as raw API surface.
  scorecard: (id: string) => request<Scorecard>(`/api/v1/runs/${id}/scorecard`),
  calls: (id: string) => request<CallRecord[]>(`/api/v1/runs/${id}/calls`),
  httpDiffs: (id: string) => request<HttpDiff[]>(`/api/v1/runs/${id}/http-diffs`),
  graph: (id: string) => request<RunGraph>(`/api/v1/runs/${id}/graph`),
  changeCoverage: (id: string) =>
    request<ChangeCoverageResponse>(`/api/v1/runs/${id}/change-coverage`),
  delta: (id: string, against: string) =>
    request<DeltaResponse>(
      `/api/v1/runs/${id}/delta?against=${encodeURIComponent(against)}`,
    ),
  audit: () => request<AuditRow[]>("/api/v1/audit"),
  me: () => request<Me>("/api/v1/auth/me"),
  logout: () => fetch("/auth/logout", { method: "POST", credentials: "same-origin" }),

  /** The pull request's acknowledgements, withdrawn ones included; 404 when
   *  the run names no pull request. */
  acknowledgements: (id: string) =>
    request<{ github: GithubRef; acknowledgements: Acknowledgement[] }>(
      `/api/v1/runs/${id}/acknowledgements`,
    ),
  /** Propose rows of this run's delta as intended. The server keys them by
   *  shape, so the same shape in many requests is one acknowledgement. */
  proposeAcknowledgements: (id: string, rows: DeltaAddress[], note: string) => {
    const who = actor();
    if (!who) throw new Error("set your actor name first (top right)");
    return request<{ ids: number[] }>(`/api/v1/runs/${id}/acknowledgements`, {
      method: "POST",
      headers: { "content-type": "application/json", "X-Deja-Actor": who },
      body: JSON.stringify({ rows, note }),
    });
  },
  /** A second person confirms; the proposer's own confirmation is refused. */
  confirmAcknowledgement: (ackId: number) => {
    const who = actor();
    if (!who) throw new Error("set your actor name first (top right)");
    return request<{ ok: true }>(`/api/v1/acknowledgements/${ackId}/confirm`, {
      method: "POST",
      headers: { "X-Deja-Actor": who },
    });
  },
  withdrawAcknowledgement: (ackId: number) => {
    const who = actor();
    if (!who) throw new Error("set your actor name first (top right)");
    return request<{ ok: true }>(`/api/v1/acknowledgements/${ackId}`, {
      method: "DELETE",
      headers: { "X-Deja-Actor": who },
    });
  },

  createRun: (spec: Record<string, unknown>) => {
    const who = actor();
    if (!who) throw new Error("set your actor name first (top right)");
    return request<{ run_id: string; status: string }>("/api/v1/runs", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "X-Deja-Actor": who,
      },
      body: JSON.stringify(spec),
    });
  },

  /**
   * Stop a run and reclaim its pod. Mutating, so it carries the actor header
   * like `createRun`.
   *
   * Fails with 400 "kill is only supported for the k8s executor" on a compose
   * deployment. That is a real answer and is shown as one — the caller must not
   * present a refusal as a kill.
   */
  killRun: (id: string) => {
    const who = actor();
    if (!who) throw new Error("set your actor name first (top right)");
    return request<KillReport>(`/api/v1/runs/${id}/kill`, {
      method: "POST",
      headers: { "X-Deja-Actor": who },
    });
  },
};
export type NoiseTarget =
  | { kind: "scalar"; json_pointer: string }
  | { kind: "header_group"; json_pointer: string }
  | { kind: "header_value"; json_pointer: string; name: string };

export type BoundaryRule = {
  selector: { boundary: string; trait_name: string; method_name: string };
  /** Optional JSON Pointer to a base64 UTF-8 JSON document in the arguments. */
  source_path?: string | null;
  target: NoiseTarget;
};

export type BoundaryPolicySnapshot = {
  revision_id: number | null;
  digest: string;
  rules: BoundaryRule[];
};

export type BoundaryPolicyRevision = {
  id: number;
  base_revision_id: number | null;
  system: string;
  snapshot: BoundaryPolicySnapshot;
  reason: string;
  proposed_by: string;
  confirmed_by?: string | null;
  created_at: string;
  activated_at?: string | null;
};

export type BoundaryPolicyPreview = {
  run_id: string;
  total_rows: number;
  would_absorb: number;
  would_remain_blocking: number;
  examples: {
    correlation_id: string | null;
    boundary: string;
    trait_name: string;
    method_name: string;
    classification: string;
  }[];
};

export const boundaryPolicyApi = {
  get: (system: string) =>
    request<{ active: BoundaryPolicyRevision | null; revisions: BoundaryPolicyRevision[] }>(
      `/api/v1/systems/${encodeURIComponent(system)}/boundary-policy`,
    ),
  preview: (system: string, run_id: string, rules: BoundaryRule[]) =>
    request<BoundaryPolicyPreview>(
      `/api/v1/systems/${encodeURIComponent(system)}/boundary-policy/preview`,
      { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ run_id, rules }) },
    ),
  propose: (
    system: string,
    action: "append" | "revoke",
    rule: BoundaryRule,
    reason: string,
    expected_active_revision: number | null,
  ) =>
    request<BoundaryPolicyRevision>(
      `/api/v1/systems/${encodeURIComponent(system)}/boundary-policy/revisions`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ action, rule, reason, expected_active_revision }),
      },
    ),
  activate: (system: string, id: number, expected_active_revision: number | null) =>
    request<BoundaryPolicyRevision>(
      `/api/v1/systems/${encodeURIComponent(system)}/boundary-policy/revisions/${id}/activate`,
      { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ expected_active_revision }) },
    ),
};

// ===========================================================================
// THE BUCKET INDEX — appended, so nothing above moves.
//
// `GET /api/v1/recordings` above lists the CATALOG: recordings that have been
// pulled, which is a property of what has been replayed rather than of what
// exists. A recording made an hour ago is absent from it until something drives
// it. `GET /api/v1/recordings/available` lists the landing area itself. Live,
// the first returns 2 and the second returns 7.
// ===========================================================================

/**
 * What a recording's id claims about its own provenance, parsed server-side so
 * two readers cannot disagree about the shape.
 *
 * Null on every recording made before ids carried a revision — the normal past,
 * not an error. When present the facts also live authoritatively in the
 * recording's envelopes (`code.sha`, `instance_id`).
 */
export type RecordingIdentity = {
  /** Short git sha of the recorded system. (hyperswitch `rec-…` shape) */
  revision?: string;
  /** `MMDDhhmm` UTC — when recording began. No year. */
  recorded_at?: string;
  /** Discriminator, so two pods starting in the same minute stay distinct. */
  instance?: string;
  /** Nanoseconds since epoch at recorder boot (the UCS `run-<nanos>` shape). */
  booted_at_nanos?: string;
};

/**
 * Why a listed recording has no seal covering everything it has landed.
 *
 * Tagged on `reason`, mirroring the server's `SealPending`. A recording still
 * being written is fine and self-correcting; one that stopped being written and
 * still has no seal is a question for the sealer's ledger. The two used to
 * arrive as the same `sealed: false`.
 *
 * Two of the four reasons are absences of a measurement rather than states of
 * the recording, and they are reasons precisely so that nothing downstream has
 * to invent the missing number.
 */
export type SealPending =
  | {
      reason: "still_writing";
      quiet_for_secs: number;
      quiet_after_secs: number;
      objects: number;
    }
  | {
      reason: "quiet_but_not_sealed";
      quiet_for_secs: number;
      quiet_after_secs: number;
      objects: number;
    }
  /** The listing carried no write time, so which of the two above applies is
   *  not knowable from it. Named rather than guessed. */
  | { reason: "age_unknown"; objects: number }
  /** The age is known and the window is not: the orchestrator is not told what
   *  silence the sealer waits for (`DEJA_SEAL_QUIET_SECS` is set on the sealing
   *  job), so it reports the age and declines to judge it. THE ORDINARY CASE
   *  today — render it as "age known, threshold not published here", never by
   *  supplying a threshold of your own. */
  | { reason: "threshold_unknown"; quiet_for_secs: number; objects: number };

/** One session found in the bucket. */
export type AvailableRecording = {
  /** The session id, minted ONCE PER ROUTER PROCESS — so this names a pod's
   *  entire lifetime, not a bounded window of traffic. */
  recording_id: string;
  /** Daily partitions holding objects, sorted ascending. */
  dates: string[];
  latest_date: string | null;
  /** LANDING OBJECTS — gzipped envelope batches, not requests. */
  objects: number;
  /** Whether the catalog already holds it. Degrades to false (never an error)
   *  when the catalog itself cannot be read, so the bucket stays visible. */
  pulled: boolean;
  identity: RecordingIdentity | null;
  /** Which recorded system minted the session. Derived from the `inst=` pod
   *  names when the scan captured any (authoritative); the id shape decides
   *  only the unambiguous rec-<sha>-… case. Null = genuinely unknown — the
   *  run-<nanos> shape alone is ambiguous (old router recorders minted it
   *  too), and a wrong badge once sent a router tape into a prism replay. */
  system?: string | null;
  /** The bucket the session was found in. With a `?system=` scoped listing
   *  this differs from the default bucket, and a replay needs it to build
   *  `s3_source` (`s3://{bucket}/{prefix}`). */
  bucket?: string;
  /** `inst=` discriminators under the session — for a UCS session this is the
   *  recorder's pod name, the only identity its id does not carry. */
  instances?: string[];
  /** The prefix the orchestrator would ingest from — reported so a run can be
   *  reproduced by hand, NOT so a caller has to supply it. Bucket-relative: a
   *  `s3_source.path` needs `bucket/` in front of it. */
  prefix: string;
  /** Whether the compactor has sealed this session. */
  sealed?: boolean;
  /** Correlations the seal counted — test cases in the recording.
   *
   *  NULL WHEN UNSEALED, and that is not zero. "Not counted yet" and "counted,
   *  and there are none" are different answers, and a client that renders the
   *  first as `0` tells a reader a live recording is worthless. Render null as
   *  unknown. */
  correlations?: number | null;
  /** Boundary events the seal counted. Null when unsealed, same rule. */
  events?: number | null;
  /** Capture gaps the seal found — `global_sequence` ranges the recorder
   *  allocated and the tape never received. Null when unsealed. */
  gaps?: number | null;
  /** Seconds since this session's newest landing object, from the listing.
   *  Null when the listing carried no write time — not zero, which would read
   *  as "written this second". */
  quiet_for_secs: number | null;
  /** The silence the sealer waits for before it treats a recording as
   *  finished, AS DECLARED TO THE ORCHESTRATOR.
   *
   *  NULL IS THE NORMAL ANSWER, and it is not a gap in the data.
   *  `DEJA_SEAL_QUIET_SECS` is set where the sealer runs, and a deployment has
   *  no reason to set it on the service that lists — so this process usually
   *  does not know the window and says so. Do not substitute a default: the
   *  library's is 900s and sandbox's sealer applies 120s, so a rendered default
   *  would be wrong by more than seven times and wrong confidently. Render null
   *  as "not published here". */
  quiet_after_secs: number | null;
  /** WHY no seal covers everything this session has landed, or null when one
   *  does.
   *
   *  `sealed: false` was the whole answer, and it says the same thing about
   *  two states a reader has to act on differently. `still_writing` is the
   *  steady state of a live recorder and corrects itself. `quiet_but_not_sealed`
   *  means the recording stopped growing and still has no seal — either the
   *  next pass will write one or a pass has already refused it, which the
   *  sealer's ledger says and a listing cannot. Do not render either as
   *  "skipped".
   *
   *  `quiet_for_secs` says how close to sealing a recording is and NOT how long
   *  it has been accruing: on `still_writing` it is below `quiet_after_secs` by
   *  construction, so a session that began an hour ago and one that began a
   *  week ago report the same small number at the same flush rate. `objects` is
   *  the field that separates those. */
  seal_pending: SealPending | null;
  /**
   * The deployment-day this session belongs to: `<revision>-<MMDD>`.
   *
   * Derived by the server from the id, which has always carried the minute the
   * recording started — so this mints nothing and every described recording has
   * one. It is the unit a replay actually wants: a pod's recording is an
   * arbitrary slice, because pods are replaced every thirty minutes and the
   * traffic a deployment served in a day is spread across dozens of them.
   *
   * NULL IS A REAL ANSWER and not a gap in the data. A boot-derived id
   * (`run-<nanos>`) carries no day, so the server declines to group it rather
   * than guessing one from when it last wrote — which for a session straddling
   * midnight is not the day it belongs to. Render those as themselves; do not
   * invent a group for them.
   */
  group?: string | null;
};

export type AvailableRecordingsPage = {
  recordings: AvailableRecording[];
  /** Sessions in the bucket, before paging — compare against the page length. */
  total: number;
  offset: number;
  limit: number;
};

/**
 * List the bucket, newest first (by last partition, then by id, so the order is
 * total). The server clamps `limit` to 1..200.
 *
 * This LISTS S3, so it is slow (~1.8s against the live bucket) and it can fail
 * with a 502 — which a caller must render as a failure to look, never as an
 * empty list, because an empty list reads as "no recordings exist".
 */
export const availableRecordings = (limit = 200, offset = 0, system?: string) =>
  request<AvailableRecordingsPage>(
    `/api/v1/recordings/available?limit=${limit}&offset=${offset}` +
      (system ? `&system=${encodeURIComponent(system)}` : ""),
  );

// ===========================================================================
// THE CORRELATIONS INDEX — appended, so nothing above moves.
//
// `GET /api/v1/recordings/{id}/correlations` answers "which test cases does
// this recording hold", from the sealed index (manifest + sidecar) rather than
// from the tape. It is the ONLY endpoint that can name a recording's
// correlations; the catalog carries a count and no ids, and the bucket listing
// carries neither.
// ===========================================================================

/**
 * One row of the sealed correlations index, as the endpoint actually sends it.
 *
 * MIRRORS `deja_compactor::CorrelationSummary`, because the handler serialises
 * those rows straight into `correlations` — it does not project them down to
 * ids. This field was typed `string[]` here and TypeScript raised nothing,
 * which is the point worth keeping: a hand-written wire type checks the client
 * against its own guess, never against the server. The guess reached the
 * picker, which rendered a row object as a React child, and the page died with
 * "Objects are not valid as a React child" listing exactly these keys.
 */
export type CorrelationRow = {
  /** Null on the row that accounts for UNCORRELATED events — ambient traffic
   *  shared across cases, which is not a test case and cannot be driven. The
   *  server withholds that row from this endpoint; the type still admits null
   *  because the sidecar carries it and the field is `Option<String>`. */
  correlation_id: string | null;
  /** Boundary events on this correlation. */
  events: number;
  /** The correlation's span in the recording's global sequence. */
  gseq_min: number;
  gseq_max: number;
  /** Distinct `boundary` values observed, sorted. EVIDENCE, not a verdict:
   *  drivability is decided by matching these against the ingress boundary of
   *  the system that produced the recording. */
  boundaries: string[];
  /** Distinct `role` values observed, sorted. Empty on recorders that do not
   *  stamp roles — which is not the same as "no ingress". */
  roles: string[];
  /** `boundaries` is truncated, so a boundary's ABSENCE from it proves
   *  nothing. Said out loud so a reader never reads a capped set as a "no". */
  boundaries_truncated: boolean;
};

/**
 * The recording's correlation index rows, in the recording's own order.
 *
 * THREE ANSWERS, and they must stay three. A recording can be sealed (the index
 * is final and `correlations` is authoritative), present but not yet sealed (the
 * manifest is written last, so its absence IS "not sealed" — the ids are not
 * knowable cheaply and `correlations` is null), or unknown (404). The middle
 * one is not "no correlations" and must never be rendered as one.
 *
 * `status` mirrors `SessionManifest.status`, whose sealed value is the literal
 * `"sealed"`. `sealed` is accepted as well because the ingest path spells the
 * same fact as a bool (`s3::IngestReport.sealed`); either is enough.
 *
 * ORDER IS THE SERVER'S. Correlation ids are time-ordered, so the index's own
 * ascending order is arrival order — the first entry is the earliest request.
 * A client must not re-sort: it could only disagree with the index.
 */
export type RecordingCorrelations = {
  recording_id: string;
  /** `"sealed"` when the index is final. */
  status?: string;
  /** The same fact as a bool, if the server spells it that way. */
  sealed?: boolean;
  /** How many the recording holds. Null when that is not known yet. */
  total: number | null;
  /**
   * A PAGE of the index, earliest first — ROWS, not ids.
   *
   * Null when the recording has only landed (the server sends an explicit
   * `null` there), and ABSENT on a seal written before the index sidecar
   * existed. Neither is a recording without correlations, so neither may be
   * rendered as an empty list.
   */
  correlations?: CorrelationRow[] | null;
};

/**
 * Page the correlations index, from the start.
 *
 * The page exists because the index is not always small — the live catalog has
 * recordings holding 42,310 and 170,568 correlations, and shipping 170k ids to a
 * browser to populate a picker would be absurd. Offset 0 with the server's order
 * means the head of the page is the head of the index, which is what makes "the
 * first N" answerable without reading the whole thing.
 */
export const recordingCorrelations = (id: string, limit = 1000, offset = 0) =>
  request<RecordingCorrelations>(
    `/api/v1/recordings/${encodeURIComponent(id)}/correlations?limit=${limit}&offset=${offset}`,
  );

// ---------------------------------------------------------------------------
// Behaviour delta — what a run changed relative to ANOTHER run of the same
// tape, three-way against the tape. `GET /runs/{y}/delta?against={m}`.
// Never part of the tape-relative verdict; shown beside it.

export type DeltaAddress =
  | {
      kind: "call";
      correlation: string;
      span_path: string;
      boundary: string;
      operation: string;
      /** The recorded event this call paired to; absent for a novel call. */
      recorded_event?: number;
      occurrence: number;
    }
  | { kind: "status"; correlation: string; request_sequence: number }
  | { kind: "body"; correlation: string; request_sequence?: number; json_path: string };

/** What one side produced at an address: it reproduced the tape, never
 *  reached the address, or produced something else (hashed). */
export type DeltaSide = "tape" | "absent" | { hash: string };

export type DeltaBucket =
  | "clean"
  | "inherited"
  | "introduced"
  | "resolved"
  | "changed"
  | "inherited_novel"
  | "introduced_novel"
  | "resolved_novel"
  | "inherited_omission"
  | "introduced_omission"
  | "resolved_omission";

export type DeltaFamily = "clean" | "inherited" | "introduced" | "resolved" | "changed";

export type DeltaRow = {
  address: DeltaAddress;
  bucket: DeltaBucket;
  m: DeltaSide;
  y: DeltaSide;
  blocking: boolean;
  lane?: { connector: string; flow: string } | null;
  /** Laid over a charged row when the pull request has an acknowledgement
   *  for its shape. Absent from an older server and on uncharged rows. */
  acknowledgement?: RowAcknowledgement | null;
};

export type AcknowledgementState = "proposed" | "acknowledged" | "stale";

export type RowAcknowledgement = {
  id: number;
  state: AcknowledgementState;
  /** The confirmer when confirmed, else the proposer. */
  by: string;
  note: string;
  /** The value differs from the one acknowledged; shown, not held against the row. */
  value_changed: boolean;
};

/** The verdict once acknowledgements are counted. */
export type EffectiveVerdict = "pass" | "acknowledged" | "fail";

export type GithubRef = { repo: string; pr_number: number; head_sha: string; change_id?: string };

/** One acknowledgement as stored: a shape of divergence on one pull request. */
export type Acknowledgement = {
  id: number;
  repo: string;
  pr_number: number;
  change_id: string;
  lane: { connector: string; flow: string } | null;
  pattern:
    | { kind: "call"; span_path: string; boundary: string; operation: string }
    | { kind: "status" }
    | { kind: "body"; json_path: string };
  value_hash: string | null;
  note: string;
  origin_run_id: string;
  proposed_by: string;
  proposed_at: string;
  acknowledged_by: string | null;
  acknowledged_at: string | null;
  withdrawn_by: string | null;
  withdrawn_at: string | null;
};

export type DeltaLane = {
  lane: { connector: string; flow: string };
  requests: number;
  /** Bucket family → addresses. */
  buckets: Partial<Record<DeltaFamily, number>>;
  /** Bucket family → requests. Absent from an older server. */
  requests_by_family?: Partial<Record<DeltaFamily, number>>;
};

export type DeltaSideInfo = {
  run: string;
  tape_verdict: { pass: boolean; inconclusive: boolean; reason: string } | null;
  candidate: Record<string, unknown> | null;
};

export type Delta = {
  m_run: string;
  y_run: string;
  canon_version: number;
  /** Absent on historical deltas. Determines where response values are read. */
  http_comparison_mode?: "classified" | "legacy" | (string & {});
  verdict: {
    pass: boolean;
    /** Addresses by family: response fields and calls. */
    introduced: number;
    changed: number;
    inherited: number;
    resolved: number;
    /** Requests with at least one address in the family: the unit the tape
     *  verdict counts in. Absent from an older server. */
    introduced_requests?: number;
    changed_requests?: number;
    inherited_requests?: number;
    resolved_requests?: number;
    reason: string;
    /** Blocking charged rows covered by a confirmed acknowledgement, by a
     *  proposal only, or by one given on an earlier version of the change.
     *  Absent from an older server. */
    acknowledged?: number;
    proposed?: number;
    stale?: number;
    /** What consumers gate on once acknowledgements count; absent when the
     *  run names no pull request, or when the overlay failed. */
    effective?: EffectiveVerdict;
    /** Why the acknowledgements could not be laid over this delta; the
     *  verdict above is then the pure three-way, not a decision. */
    overlay_failure?: string;
    /** Acknowledgements the server could not decode and did not apply. */
    unread_acknowledgements?: number;
  };
  buckets: Partial<Record<DeltaBucket, number>>;
  lanes: DeltaLane[];
  rows: DeltaRow[];
  clean: number;
  /** Correlations both runs drove: the comparison's domain. */
  covered_correlations: number;
  /** Bucket family → requests with at least one address in it; `clean` is
   *  requests in no other family. Absent from an older server. */
  requests?: Partial<Record<DeltaFamily, number>>;
  /** The lane of every covered request, clean ones included. */
  request_lanes?: Record<string, { connector: string; flow: string }>;
  /** Requests only one run drove; their addresses are outside every bucket. */
  uncovered: { m_only: string[]; y_only: string[]; addresses: number };
  tape: string | null;
  sides: { m: DeltaSideInfo; y: DeltaSideInfo };
};

/** Why there is no delta: `pending` clears on its own, `refused` never will. */
export type DeltaUnavailable = {
  unavailable: string;
  /** `tape_mismatch`: the two runs read different tapes. A refusal, and a
   *  data-integrity warning rather than "not applicable". */
  unavailable_kind?: "pending" | "refused" | "tape_mismatch";
};
export type DeltaResponse = Delta | DeltaUnavailable;

/**
 * The unavailability a delta response carries, if any. A response that names
 * no kind is read as refused, so nothing polls on an answer it cannot tell
 * will change.
 */
export function deltaUnavailable(
  r: DeltaResponse | undefined,
): { why: string; pending: boolean; tapeMismatch: boolean } | null {
  if (!r || !("unavailable" in r)) return null;
  return {
    why: r.unavailable,
    pending: r.unavailable_kind === "pending",
    tapeMismatch: r.unavailable_kind === "tape_mismatch",
  };
}

export function deltaFamily(b: DeltaBucket): DeltaFamily {
  if (b === "clean" || b === "changed") return b;
  return b.split("_")[0] as DeltaFamily;
}

// ===========================================================================
// DEPLOYMENTS — `/api/v1/cd/*`, appended so nothing above moves.
//
// What runs where, as the CD pipeline posts it and the reconcile job observes
// it. Reads need no actor; the writes are the pipeline's (service token) and
// have no client here. `cd.config` is the one route that answers 200 with
// `enabled: false` when the orchestrator has no `[cd]` block; every other
// `/cd/*` read answers 404 then, and an orchestrator older than this build
// answers HTML (see `request`). The pages treat all three as "off".
// ===========================================================================

/** A system's pause switch, when it is paused. */
export type CdControl = {
  system: string;
  paused: boolean;
  reason: string | null;
  changed_by: string;
  changed_at: string;
};

export type CdConfig =
  | { enabled: false }
  | {
      enabled: true;
      beta?: boolean;
      systems: string[];
      environments: string[];
      promotable: string[];
      /** The paused systems only; a system absent here is running. */
      paused?: Record<string, CdControl>;
    };

export type CdVersionPr = {
  repo: string;
  pr_number: number;
  title: string | null;
  author: string | null;
  merged_at: string | null;
};

/** One thing a system can run: a merge (`<sha10>`, one pull request) or a
 *  release (CalVer, tagged on a merge named by `released_from`). */
export type CdVersionRow = {
  system: string;
  version: string;
  kind: string;
  commit_sha: string | null;
  image_tag: string | null;
  chart: string | null;
  released_from: string | null;
  merged_at: string | null;
  created_at: string;
  prs: CdVersionPr[];
};

/** One row of an environment's append-only deployment log. */
export type CdDeploymentRow = {
  id: number;
  system: string;
  environment: string;
  version: string;
  state: string;
  requested_by: string;
  request_id: number | null;
  jenkins_build: string | null;
  detail: Record<string, unknown>;
  at: string;
};

/** The newest row a version has on one environment. */
export type CdVersionWhere = CdDeploymentRow;

/** One promotion replay: a version replayed against the release the next
 *  environment runs (a pair of runs on one tape, three-way). Append-only
 *  like the deployment log: `requested` when the job starts, then `done`,
 *  `failed` or `skipped` with a reason. `run_state` and `run_delta_verdict`
 *  are the candidate run's own, read at query time; `verdict` is the word
 *  the job read when it finished. */
export type CdPromotionReplayRow = {
  id: number;
  system: string;
  version: string;
  against_version: string;
  against_commit: string | null;
  state: string;
  candidate_run: string | null;
  baseline_run: string | null;
  verdict: string | null;
  reason: string | null;
  requested_by: string;
  jenkins_build: string | null;
  detail: Record<string, unknown>;
  at: string;
  run_state: string | null;
  /** The candidate run's own delta verdict, only while that run is still measured against
   *  this row's baseline run; null once a maintainer re-pointed it elsewhere. */
  run_delta_verdict: string | null;
  /** What the candidate run is measured against now. */
  run_delta_against: string | null;
};

/** What a request recorded for one step: who or which build posted it and when, and the reason when it ended there. */
export type CdPromotionStep = { reason?: string | null; jenkins_build?: string | null; by?: string; at?: string };

/** A promotion request, as deja keeps it (migration 0013). */
export type CdPromotion = {
  id: number;
  system: string;
  environment: string;
  from_version: string;
  release: string | null;
  state: string;
  requested_by: string;
  note: string | null;
  evidence: Record<string, unknown>;
  step_detail: Record<string, CdPromotionStep | undefined>;
  picked_by_build: string | null;
  created_at: string;
  updated_at: string;
  finished_at: string | null;
};

export type CdPromotionCheck = { id: string; ok: boolean; why: string };

export type CdEnvironment = {
  environment: string;
  /** The newest row of any state: what is happening. */
  latest: CdDeploymentRow | null;
  /** The newest `live`/`rolled_back` row: what runs. */
  live: CdDeploymentRow | null;
  latest_version: CdVersionRow | null;
  live_version: CdVersionRow | null;
  /** The environment this one promotes to; null for the last one. */
  next_environment: string | null;
  /** The live version's promotion replay against what the next environment
   *  runs now, when there is one. */
  live_promotion_replay: CdPromotionReplayRow | null;
};

/** A merge's "what it changed": its merge-queue run (the queue sha against
 *  main's base), else its newest pull-request run measured against a
 *  baseline, with that run's delta verdict. */
export type CdQueueSummary = {
  run_id: string;
  source: "queue" | "pr";
  delta_against: string;
  verdict?: Delta["verdict"];
  unavailable?: DeltaUnavailable;
};

/** One merge a promotion carries, as `/cd/versions/{v}/promotion-preview` lists it. */
export type CdCarried = {
  version: CdVersionRow;
  queue: CdQueueSummary | null;
  /** The charged rows of its queue run's delta: what this merge changed. */
  queue_rows: DeltaRow[];
  /** Its own promotion replay against what the target runs. */
  promotion_replay: CdPromotionReplayRow | null;
};

export type CdAttributedRow = DeltaRow & {
  /** Later merges whose queue run showed the same shape. */
  also_changed_by: string[];
};

/** The picked version's promotion delta, laid on the merges: `groups` oldest
 *  first as the server attributes them. */
export type CdPromotionDiff =
  | (Pick<Delta, "verdict" | "buckets" | "lanes" | "requests" | "covered_correlations" | "uncovered" | "clean" | "tape" | "sides"> & {
      groups: { version: string; rows: CdAttributedRow[] }[];
      unattributed: DeltaRow[];
      fixed: DeltaRow[];
    })
  | DeltaUnavailable;

export type CdPromotionPreview = {
  version: CdVersionRow;
  environment: string;
  target_live: CdVersionRow | null;
  /** False when the merges that ride along cannot be known (the target's
   *  release names no merge); `carried` then holds the picked version alone. */
  carried_known: boolean;
  /** How many merges are listed at most when `carried_known` is false. */
  carried_at_most?: number;
  carried: CdCarried[];
  promotion_replay: CdPromotionReplayRow | null;
  diff: CdPromotionDiff;
};

const sys = (system: string) => `system=${encodeURIComponent(system)}`;

export const cdApi = {
  config: () => request<CdConfig>("/api/v1/cd/config"),
  /** What promoting a version to an environment would do: the merges that
   *  ride along with their verdicts, and the promotion delta by merge. */
  promotionPreview: (system: string, version: string, environment: string) =>
    request<CdPromotionPreview>(
      `/api/v1/cd/versions/${encodeURIComponent(version)}/promotion-preview?${sys(system)}&environment=${encodeURIComponent(environment)}`,
    ),
  promotionCheck: (system: string, environment: string, version: string) =>
    request<{ ok: boolean; from: string; target_live: string | null; checks: CdPromotionCheck[] }>(
      `/api/v1/cd/environments/${encodeURIComponent(environment)}/promotion-check?${sys(system)}&version=${encodeURIComponent(version)}`,
    ),
  promote: (system: string, environment: string, version: string, note: string) =>
    request<CdPromotion>(`/api/v1/cd/environments/${encodeURIComponent(environment)}/promotions`, {
      method: "POST",
      credentials: "same-origin",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ system, version, note }),
    }),
  promotions: (system: string, environment: string, limit = 10) =>
    request<CdPromotion[]>(`/api/v1/cd/promotion-requests?${sys(system)}&environment=${encodeURIComponent(environment)}&limit=${limit}`),
  /** Every environment's requests, newest first. */
  promotionsAll: (system: string, limit = 50) => request<CdPromotion[]>(`/api/v1/cd/promotion-requests?${sys(system)}&limit=${limit}`),
  promotion: (id: number) => request<CdPromotion>(`/api/v1/cd/promotion-requests/${id}`),
  cancelPromotion: (id: number) =>
    request<CdPromotion>(`/api/v1/cd/promotion-requests/${id}`, { method: "DELETE", credentials: "same-origin" }),
  markPromotionFailed: (id: number, reason: string) =>
    request<CdPromotion>(`/api/v1/cd/promotion-requests/${id}/fail`, {
      method: "POST",
      credentials: "same-origin",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ reason }),
    }),
  /** Pause or resume a system's pipeline: a signed-in maintainer only. */
  setPause: (system: string, paused: boolean, reason: string) =>
    request<CdControl>("/api/v1/cd/pause", {
      method: "POST",
      credentials: "same-origin",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ system, paused, reason }),
    }),
  environments: (system: string) =>
    request<{ system: string; environments: CdEnvironment[] }>(`/api/v1/cd/environments?${sys(system)}`),
  environmentDeployments: (system: string, environment: string, limit = 200) =>
    request<CdDeploymentRow[]>(
      `/api/v1/cd/environments/${encodeURIComponent(environment)}/deployments?${sys(system)}&limit=${limit}`,
    ),
  versions: (system: string, limit = 200) =>
    request<{ system: string; versions: { version: CdVersionRow; where: CdVersionWhere[]; promotion_replay: CdPromotionReplayRow | null }[] }>(
      `/api/v1/cd/versions?${sys(system)}&limit=${limit}`,
    ),
  version: (system: string, version: string) =>
    request<{ version: CdVersionRow; deployments: CdDeploymentRow[]; promotion_replays: CdPromotionReplayRow[] }>(
      `/api/v1/cd/versions/${encodeURIComponent(version)}?${sys(system)}`,
    ),
  pullRequest: (owner: string, repo: string, number: number) =>
    request<{ repo: string; pr_number: number; versions: { version: CdVersionRow; where: CdVersionWhere[] }[] }>(
      `/api/v1/cd/pull-requests/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/${number}`,
    ),
};
