//! Replay-harness API service entry.
//!
//! axum server hosting one API surface (`/api/v1`) plus the embedded
//! dashboard SPA. Nothing lives outside `/api/v1`, so the SPA owns the whole
//! page URL space via the fallback — no content negotiation anywhere.
//!
//!   GET  /api/v1/healthz                  → liveness
//!   GET  /api/v1/recordings               → recordings catalog
//!   POST /api/v1/runs                     → create a run (spawns the worker)
//!   GET  /api/v1/runs                     → run list
//!   POST /api/v1/runs/{id}/events         → push-back ingest (out-of-process runner)
//!   POST /api/v1/runs/{id}/kill           → stop a run, delete its Job + pods
//!   GET  /api/v1/runs/{id}                → store row + live worker snapshot
//!   GET  /api/v1/runs/{id}/stages         → stage history
//!   GET  /api/v1/runs/{id}/logs           → persisted worker logs
//!   GET  /api/v1/runs/{id}/artifacts      → registered artifacts
//!   GET  /api/v1/runs/{id}/scorecard      → divergence scorecard
//!   GET  /api/v1/runs/{id}/stream         → SSE run progress
//!   GET  /api/v1/artifacts/{id}/raw       → stream an artifact file
//!   GET  /api/v1/audit                    → append-only audit log
//!
//! The lifecycle worker (compose up → record/replay → score → tear down) is
//! spawned per run by the create handler; this binary hosts the API and
//! persists/serves run state.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::{Extension, Path, State},
    http::{header, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::{
        sse::{Event, Sse},
        IntoResponse, Response,
    },
    routing::{delete, get, post, put, MethodRouter},
    Router,
};
use deja_orchestrator::executor::{ExecutorKind, InClusterConfig, K8sExecutorConfig};
use deja_orchestrator::{
    api::runs, artifact_kinds, divergence, HarnessRoot, Run, RunId, RunStatus,
};
use deja_store::Store;
use sha2::{Digest, Sha256};
use tower_http::compression::{
    predicate::{DefaultPredicate, NotForContentType, Predicate},
    CompressionLayer, CompressionLevel,
};

/// The built dashboard SPA (web/dist), embedded at compile time so the
/// orchestrator stays a single deployable binary. `npm run build` in web/
/// refreshes it; the dist is committed so cargo builds never need node.
#[derive(rust_embed::RustEmbed)]
#[folder = "../../web/dist"]
struct WebAssets;

#[derive(Clone)]
struct AppState {
    root: Arc<HarnessRoot>,
    store: Option<Arc<Store>>,
    /// Explicit `DEJA_DB_URL` opts into authoritative maintainer rule storage.
    /// The optional localhost dashboard store does not change file-only replay.
    noise_store_configured: bool,
    mutation_auth: MutationAuth,
    executor: Arc<ExecutorSelection>,
    /// Sign-in for the gated actions (acknowledging, later promoting). Off
    /// unless the configuration's `[auth]` block says otherwise.
    auth: Arc<deja_orchestrator::auth::AuthState>,
    /// Verdict restates in flight, one per pull request.
    restates: Arc<Restates>,
    /// Deployment tracking, from the configuration's `[cd]` block. `None`
    /// when no block is declared: the endpoints say so and write nothing.
    cd: Option<Arc<deja_orchestrator::cd::CdConfig>>,
    /// One process-wide lock serializes baseline re-points with file-side
    /// RunEvent read-modify-writes, preventing either snapshot from overwriting
    /// the other's changes. Store-only events do not need the file lock. The
    /// run scheduler takes it too, to write a queued run's position.
    repoints: Arc<tokio::sync::Mutex<()>>,
    /// Serializes re-runs, so two presses on one failed run start it once.
    reruns: Arc<tokio::sync::Mutex<()>>,
}

/// Which executor drives runs, resolved ONCE at startup. K8s carries the
/// in-cluster access + the Job/template coordinates (all from env). Arc-wrapped
/// in `AppState` so per-request clones don't copy the CA bundle; the K8s payload
/// is boxed so the enum stays small.
enum ExecutorSelection {
    Compose,
    K8s(Box<K8sExecutor>),
}

struct K8sExecutor {
    incluster: InClusterConfig,
    cfg: K8sExecutorConfig,
    /// How many runs may RUN at once; `0` = no scheduling, which is the create
    /// endpoint launching Jobs that start immediately, as it always did.
    /// Resolved once at startup so the queue the endpoint creates into and the
    /// queue the scheduler drains are the same one.
    scheduler_capacity: usize,
}

impl ExecutorSelection {
    /// Resolve from `DEJA_EXECUTOR`. For k8s, the in-cluster config + Job
    /// coordinates are read now and any failure is fatal — better to refuse to
    /// start than to silently fall back to the compose executor in a cluster.
    fn from_env() -> Result<Self, String> {
        match ExecutorKind::from_env().map_err(|e| e.to_string())? {
            ExecutorKind::Compose => Ok(ExecutorSelection::Compose),
            ExecutorKind::K8s => {
                let incluster = InClusterConfig::from_env().map_err(|e| e.to_string())?;
                let cfg = K8sExecutorConfig::from_env();
                Ok(ExecutorSelection::K8s(Box::new(K8sExecutor {
                    incluster,
                    cfg,
                    scheduler_capacity: deja_orchestrator::executor::scheduler_capacity_from_env(),
                })))
            }
        }
    }
}

#[derive(Clone)]
struct MutationAuth {
    service_token: Option<Arc<str>>,
}

impl MutationAuth {
    fn from_env() -> Self {
        let service_token = std::env::var("DEJA_API_SERVICE_TOKEN")
            .ok()
            .map(|token| token.trim().to_owned())
            .filter(|token| !token.is_empty())
            .map(Arc::<str>::from);
        Self { service_token }
    }
}

#[derive(Clone, Debug)]
struct AuthenticatedActor(String);

/// The sign-in issuer's stable id for the actor, beside the name: set by
/// `require_session` from the session cookie, `None` for a typed name or the
/// pipeline's token. What a decision is recorded under, since an email can
/// be renamed or handed to someone else.
#[derive(Clone, Debug)]
struct ActorSubject(Option<String>);

#[tokio::main]
async fn main() {
    // rustls 0.23 refuses to auto-select a CryptoProvider when both aws-lc-rs
    // and ring are in the dependency tree (they are, transitively). The k8s
    // executor's apiserver client (UreqTransport) builds a rustls ClientConfig,
    // which panics without a process-level provider — install one explicitly.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let bind_addr = std::env::var("HARNESS_BIND").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let root_dir =
        std::env::var("HARNESS_STATE_DIR").unwrap_or_else(|_| "./harness-state".to_string());
    let root = match HarnessRoot::new(&root_dir) {
        Ok(r) => Arc::new(r),
        Err(err) => {
            eprintln!("deja-orchestrator: HARNESS_STATE_DIR setup failed: {err}");
            std::process::exit(1);
        }
    };
    let executor = match ExecutorSelection::from_env() {
        Ok(e) => {
            match &e {
                ExecutorSelection::Compose => eprintln!("deja-orchestrator: executor = compose"),
                ExecutorSelection::K8s(k) => eprintln!(
                    "deja-orchestrator: executor = k8s (jobs ns {}, template {}/{})",
                    k.cfg.jobs_namespace, k.cfg.template_namespace, k.cfg.template_configmap
                ),
            }
            Arc::new(e)
        }
        Err(err) => {
            eprintln!("deja-orchestrator: executor config failed: {err}");
            std::process::exit(1);
        }
    };
    // Sweep the hydrated-artifact cache at boot, not only on the next view.
    // The cache is the reason this volume fills, so a deployment that fixes it
    // should reclaim on restart rather than waiting for someone to open a run —
    // which on a full volume is the one thing nobody can do. After the
    // executor, because only it says whether these files are a cache at all, and
    // before the store, whose migration lock has no timeout.
    evict_cached_artifacts(&root, "", LocalArtifacts::of(&executor));

    // Optional Postgres store: dashboard state, stage history, audit. Runs
    // still execute without it (file-backed worker state); store-backed
    // surfaces return 503 until it is up (demo/lib.sh boots the orchestrator
    // pg).
    let noise_store_configured = std::env::var_os("DEJA_DB_URL").is_some();
    let db_url =
        std::env::var("DEJA_DB_URL").unwrap_or_else(|_| deja_store::DEFAULT_DB_URL.to_string());
    let store = match Store::connect(&db_url).await {
        Ok(s) => {
            eprintln!("deja-orchestrator: store connected + migrated ({db_url})");
            Some(Arc::new(s))
        }
        Err(err) => {
            eprintln!(
                "deja-orchestrator: store unavailable ({db_url}): {err} — running file-only; \
                 start it with: docker compose -p deja-orchestrator -f demo/docker-compose.orchestrator.yml up -d"
            );
            None
        }
    };
    // A declared [auth] block that does not resolve is a refusal to start,
    // not a warning: running without the gate the deployment asked for would
    // reopen the acknowledgement routes to a typed name, and the only trace
    // would be one line here that nobody reads.
    let auth = match deja_orchestrator::auth::AuthState::from_settings() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("deja-orchestrator: refusing to start: {e}");
            std::process::exit(2);
        }
    };
    if auth.enabled() {
        let cfg = auth.config();
        eprintln!(
            "deja-orchestrator: sign-in on (Google), accounts ending in {}, {} role list(s)",
            cfg.domains.join(", "),
            cfg.roles.len()
        );
    } else if auth.declared() {
        // A block with the client, the secrets and the lists, and no
        // `enabled = true`: said out loud, since everything else about the
        // deployment says sign-in was meant.
        eprintln!(
            "deja-orchestrator: an [auth] block is declared but auth.enabled is not true; running with sign-in OFF (typed names)"
        );
    }
    {
        // The lists and the switch are re-read on a timer, so a changed
        // configuration applies on the next request without a restart.
        let auth = auth.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(deja_orchestrator::auth::RELOAD_EVERY).await;
                if let Err(e) = auth.reload() {
                    eprintln!(
                        "deja-orchestrator: [auth] reload failed, keeping the last good lists: {e}"
                    );
                }
            }
        });
    }
    // The same document as [auth], read once: the environment list is
    // deployment shape, not a setting that moves while a page is open.
    let cd = match deja_orchestrator::settings::load() {
        Ok(s) => deja_orchestrator::cd::CdConfig::from_settings(&s).map(Arc::new),
        Err(e) => {
            // Already refused above if it mattered for sign-in; here it only
            // means deployment tracking is off.
            eprintln!("deja-orchestrator: [cd] not read ({e}); deployment tracking off");
            None
        }
    };
    match &cd {
        Some(c) => eprintln!(
            "deja-orchestrator: deployment tracking on for {} across {}",
            c.systems.join(", "),
            c.environments.join(" → ")
        ),
        None => eprintln!("deja-orchestrator: no [cd] block; deployment tracking off"),
    }
    let state = AppState {
        root: root.clone(),
        store,
        noise_store_configured,
        mutation_auth: MutationAuth::from_env(),
        executor,
        auth,
        restates: Arc::default(),
        cd,
        repoints: Arc::default(),
        reruns: Arc::default(),
    };

    // Restart-durable reconciler (#34 V3/V7). The per-launch watcher in
    // `spawn_k8s_run` is lost if this process restarts, leaving its run hung in
    // a non-terminal state. When the executor is k8s, run a background loop that
    // re-derives each non-terminal run's verdict from its Job and settles it
    // (idempotent via the store's terminal guard). It needs the store as the run
    // registry — without one there is nothing to reconcile, so log and skip.
    if let ExecutorSelection::K8s(k) = &*state.executor {
        match &state.store {
            Some(store) => {
                deja_orchestrator::executor::reconcile::spawn(
                    store.clone(),
                    k.incluster.clone(),
                    k.cfg.clone(),
                );
                // The run scheduler. Off unless the environment declares a
                // capacity, in which case `v1_create_run` creates each Job
                // SUSPENDED and this loop resumes it when the pool has room.
                deja_orchestrator::executor::scheduler::spawn(
                    store.clone(),
                    deja_orchestrator::executor::scheduler::LiveRecords {
                        root: state.root.clone(),
                        lock: state.repoints.clone(),
                    },
                    k.incluster.clone(),
                    k.cfg.clone(),
                    k.scheduler_capacity,
                );
            }
            None => eprintln!(
                "deja-orchestrator: k8s reconciler disabled — no store (the reconciler needs \
                 the run registry to know which runs to settle)"
            ),
        }
    }

    let app = app_router(state);

    let listener = match tokio::net::TcpListener::bind(&bind_addr).await {
        Ok(l) => l,
        Err(err) => {
            eprintln!("deja-orchestrator: bind {bind_addr} failed: {err}");
            std::process::exit(1);
        }
    };
    eprintln!(
        "deja-orchestrator: listening on http://{bind_addr} (state: {})",
        root.root.display()
    );

    if let Err(err) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        eprintln!("deja-orchestrator: server error: {err}");
        std::process::exit(1);
    }
}

fn app_router(state: AppState) -> Router {
    // Human create: audited via X-Deja-Actor, no service token (this endpoint is
    // internal-only, so reachability is the access boundary). The service secret
    // stays scoped to inter-service callbacks below.
    let create_run = post(v1_create_run).route_layer(middleware::from_fn(require_human_auth));
    // Killing a run is a human action like creating one: same auth, and audited.
    let kill_run_route = post(v1_kill_run).route_layer(middleware::from_fn(require_human_auth));
    let repoint_baseline =
        put(v1_repoint_baseline).route_layer(middleware::from_fn(require_human_auth));
    // Acknowledging a divergence is a human action, twice over: one person
    // proposes, another confirms. Same auth as creating a run, and audited.
    // ...and the one place a person has to be signed in once sign-in is on:
    // a bearer token if presented, else the session cookie, else (sign-in
    // off) the typed name. See require_session.
    let gated = middleware::from_fn_with_state(state.clone(), require_session);
    let propose_acknowledgements = post(v1_propose_acknowledgements).route_layer(gated.clone());
    let confirm_acknowledgement = post(v1_confirm_acknowledgement).route_layer(gated.clone());
    // A re-run starts work on the shared cluster in someone's name: a signed-in
    // person when sign-in is on, like acknowledging. It grants nothing creating
    // a run does not, so no role.
    let rerun_run = post(v1_rerun_run).route_layer(gated.clone());
    let withdraw_acknowledgement = delete(v1_withdraw_acknowledgement).route_layer(gated);
    // Push-back ingest: an out-of-process lifecycle runner (the k8s Job) reports
    // RunEvents here and authenticates with the service token (require_service_auth).
    let ingest_run_event = post(v1_ingest_run_event).route_layer(middleware::from_fn_with_state(
        state.mutation_auth.clone(),
        require_service_auth,
    ));
    // Deployment facts come from the pipeline (Jenkins) only, under the same
    // service token: a version it built, a deployment it made, what Argo
    // reports. Deployments is in beta: reading them takes the same token or
    // a signed-in maintainer (require_cd_reader), and the pause switch is a
    // signed-in maintainer's alone.
    let service = middleware::from_fn_with_state(state.mutation_auth.clone(), require_service_auth);
    let reader = middleware::from_fn_with_state(state.clone(), require_cd_reader);
    let cd_read = |h: MethodRouter<AppState>| h.route_layer(reader.clone());
    let post_cd_version = post(v1_cd_post_version).route_layer(service.clone());
    let post_cd_deployment = post(v1_cd_post_deployment).route_layer(service.clone());
    let post_cd_observed = post(v1_cd_post_observed).route_layer(service.clone());
    let post_cd_promotion_replay = post(v1_cd_post_promotion_replay).route_layer(service);
    let session = || middleware::from_fn_with_state(state.clone(), require_session);
    let promote = post(v1_cd_promote).route_layer(session());
    let promotions = cd_read(get(v1_cd_promotions_list));
    let promotion_step = post(v1_cd_promotion_step).route_layer(middleware::from_fn_with_state(
        state.mutation_auth.clone(),
        require_service_auth,
    ));
    let promotion_cancel = delete(v1_cd_promotion_cancel).route_layer(session());
    let promotion_fail = post(v1_cd_promotion_mark_failed).route_layer(session());
    let cd_pause = cd_read(get(v1_cd_pause)).merge(post(v1_cd_set_pause).route_layer(
        middleware::from_fn_with_state(state.clone(), require_session),
    ));
    // A system-wide replay policy is a maintainer act, not a PR-author
    // acknowledgement or a pipeline token operation. All reads and writes
    // here require a verified signed-in maintainer session.
    let policy_guard =
        middleware::from_fn_with_state(state.clone(), require_boundary_policy_maintainer);
    let policy_route = |h: MethodRouter<AppState>| h.route_layer(policy_guard.clone());

    let api_v1 = Router::new()
        .route("/healthz", get(healthz))
        .route("/systems", get(v1_systems))
        .route(
            "/systems/{system}/boundary-policy",
            policy_route(get(v1_boundary_policy)),
        )
        .route(
            "/systems/{system}/boundary-policy/preview",
            policy_route(post(v1_boundary_policy_preview)),
        )
        .route(
            "/systems/{system}/boundary-policy/revisions",
            policy_route(post(v1_boundary_policy_propose)),
        )
        .route(
            "/systems/{system}/boundary-policy/revisions/{id}/activate",
            policy_route(post(v1_boundary_policy_activate)),
        )
        .route("/recordings", get(v1_list_recordings))
        .route("/recordings/available", get(v1_available_recordings))
        .route(
            "/recordings/{id}/correlations",
            get(v1_recording_correlations),
        )
        .route("/runs", create_run.get(v1_list_runs))
        .route("/runs/page", get(v1_run_page))
        .route("/runs/{run_id}/events", ingest_run_event)
        .route("/runs/{run_id}/kill", kill_run_route)
        .route("/runs/{run_id}/baseline", repoint_baseline)
        .route("/runs/{run_id}/rerun", rerun_run)
        .route("/runs/{run_id}", get(v1_get_run))
        .route("/runs/{run_id}/stages", get(v1_run_stages))
        .route("/runs/{run_id}/logs", get(v1_run_logs))
        .route("/runs/{run_id}/artifacts", get(v1_run_artifacts))
        .route("/runs/{run_id}/scorecard", get(v1_scorecard))
        .route("/runs/{run_id}/calls", get(v1_calls))
        .route("/runs/{run_id}/http-diffs", get(v1_http_diffs))
        .route("/runs/{run_id}/graph", get(v1_graph))
        .route("/runs/{run_id}/change-coverage", get(v1_change_coverage))
        .route("/runs/{run_id}/tree", get(v1_tree))
        .route("/runs/{run_id}/delta", get(v1_delta))
        .route("/runs/{run_id}/delta/calls", get(v1_delta_calls))
        .route(
            "/runs/{run_id}/acknowledgements",
            propose_acknowledgements.get(v1_list_acknowledgements),
        )
        .route("/acknowledgements/{id}/confirm", confirm_acknowledgement)
        .route("/acknowledgements/{id}", withdraw_acknowledgement)
        .route("/runs/{run_id}/stream", get(run_stream))
        .route("/artifacts/{id}/raw", get(v1_artifact_raw))
        .route("/audit", get(v1_audit))
        .route("/auth/me", get(v1_auth_me))
        .route("/cd/config", cd_read(get(v1_cd_config)))
        .route("/cd/pause", cd_pause)
        .route(
            "/cd/environments/{env}/promotion-check",
            cd_read(get(v1_cd_promotion_check)),
        )
        .route("/cd/environments/{env}/promotions", promote)
        .route("/cd/promotion-requests", promotions)
        .route(
            "/cd/promotion-requests/{id}",
            cd_read(get(v1_cd_promotion_get)).merge(promotion_cancel),
        )
        .route("/cd/promotion-requests/{id}/fail", promotion_fail)
        .route("/cd/promotion-requests/{id}/{step}", promotion_step)
        .route(
            "/cd/versions",
            cd_read(get(v1_cd_versions)).merge(post_cd_version),
        )
        .route("/cd/versions/{version}", cd_read(get(v1_cd_version)))
        .route(
            "/cd/versions/{version}/promotion-replays",
            cd_read(get(v1_cd_version_promotion_replays)).merge(post_cd_promotion_replay),
        )
        .route(
            "/cd/versions/{version}/promotion-preview",
            cd_read(get(v1_cd_promotion_preview)),
        )
        .route("/cd/deployments", post_cd_deployment)
        .route("/cd/environments", cd_read(get(v1_cd_environments)))
        .route("/cd/environments/{env}/observed", post_cd_observed)
        .route(
            "/cd/environments/{env}/deployments",
            cd_read(get(v1_cd_environment_deployments)),
        )
        .route(
            "/cd/pull-requests/{owner}/{repo}/{number}",
            cd_read(get(v1_cd_pull_request)),
        );

    Router::new()
        .nest("/api/v1", api_v1)
        // The sign-in flow lives at the root, as the redirect URI registered
        // with Google names it: /auth/callback on this host.
        .route("/auth/login/start", get(auth_login_start))
        .route("/auth/callback", get(auth_callback))
        .route("/auth/logout", post(auth_logout))
        // SPA: real assets by path; any other GET falls back to index.html
        // (client-side routing). The API is entirely under /api/v1, so the
        // page URL space (/runs/..., /recordings, ...) is the SPA's alone.
        .fallback(get(spa_fallback))
        .layer(compression())
        .with_state(state)
}

/// Compresses every response the client accepts it for, at the fastest level:
/// a run's calls are tens of megabytes of JSON, and the wait is the download.
/// Images and the dashboard's fonts are compressed already, and an event of
/// the SSE run stream would sit in the encoder instead of arriving as it
/// happens, so those pass through.
fn compression() -> CompressionLayer<impl Predicate> {
    CompressionLayer::new()
        .quality(CompressionLevel::Fastest)
        .compress_when(DefaultPredicate::new().and(NotForContentType::const_new("font/")))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    // k8s terminates pods with SIGTERM, not SIGINT — awaiting only ctrl_c means
    // graceful shutdown never fires in-cluster (the pod is SIGKILLed at the end
    // of its grace period instead, cutting any in-flight push-back ingest). Wait
    // on both. (V5)
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            // If the handler can't be installed, never resolve this arm so
            // ctrl_c still governs shutdown rather than shutting down at once.
            Err(e) => {
                eprintln!("deja-orchestrator: cannot install SIGTERM handler: {e}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    eprintln!("deja-orchestrator: shutting down");
}

// ---------------------------------------------------------------------------
// /api/v1 handlers
// ---------------------------------------------------------------------------

async fn healthz() -> Response {
    json_ok(serde_json::json!({ "status": "ok" }))
}

/// Shorthand: the Postgres store, or a 503 telling the operator how to start it.
#[allow(clippy::result_large_err)] // the Err is an axum Response; cold path
fn require_store(st: &AppState) -> Result<Arc<Store>, Response> {
    st.store.clone().ok_or_else(|| {
        error_resp(
            503,
            "store unavailable — start it: docker compose -p deja-orchestrator -f demo/docker-compose.orchestrator.yml up -d",
        )
    })
}

/// Human-facing mutations (`POST /runs`): identify the caller via `X-Deja-Actor`
/// for the audit trail, but do NOT require the service token. The orchestrator is
/// internal-only, so network reachability is the access boundary; keeping the
/// service token off this path means operators never handle it (it stays scoped
/// to inter-service callbacks — see `require_service_auth`). Stronger human authn
/// (SSO at the ingress) is a deliberate follow-up, not this layer's job.
async fn require_human_auth(mut req: Request<axum::body::Body>, next: Next) -> Response {
    let Some(actor) = actor_from_headers(req.headers()) else {
        return error_resp(401, "X-Deja-Actor header required for mutating requests");
    };
    req.extensions_mut().insert(AuthenticatedActor(actor));
    next.run(req).await
}

/// Inter-service callbacks (`POST /runs/{id}/events`): the out-of-process runner
/// authenticates with the shared `DEJA_API_SERVICE_TOKEN` (plus `X-Deja-Actor`
/// for audit). The token is provisioned to services only; human clients never
/// need it. When no token is configured (local/dev) the actor alone suffices.
async fn require_service_auth(
    State(auth): State<MutationAuth>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let Some(actor) = actor_from_headers(req.headers()) else {
        return error_resp(401, "X-Deja-Actor header required for mutating requests");
    };

    if let Some(expected) = auth.service_token.as_deref() {
        let Some(supplied) = bearer_token(req.headers()) else {
            return error_resp(401, "Authorization: Bearer token required");
        };
        if !service_token_matches(expected, supplied) {
            return error_resp(401, "invalid bearer token");
        }
    }

    req.extensions_mut().insert(AuthenticatedActor(actor));
    next.run(req).await
}

// ---------------------------------------------------------------------------
// Sign-in: the gate on the actions that need a person, and the Google flow.
// The model is deja_orchestrator::auth; this is its HTTP.
// ---------------------------------------------------------------------------

/// The gate on acknowledging (and later promoting). Precedence: a bearer
/// token, if presented, is authoritative and never falls through, so a CI
/// job with a revoked token gets a clear 401; else the session cookie, whose
/// verified email is the actor; else, only with sign-in off, the typed name
/// header that every other human action still uses.
async fn require_session(
    State(st): State<AppState>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if let Some(supplied) = bearer_token(req.headers()) {
        return match st.mutation_auth.service_token.as_deref() {
            Some(expected) if service_token_matches(expected, supplied) => {
                req.extensions_mut()
                    .insert(AuthenticatedActor(SERVICE_ACTOR.to_owned()));
                req.extensions_mut().insert(ActorSubject(None));
                next.run(req).await
            }
            _ => error_resp(401, "invalid bearer token"),
        };
    }
    if let Some(session) = session_from_headers(&st, req.headers()) {
        // The domain gate again, not only at login: an account moved out of
        // the allowed domains is out as soon as the list changes, not when
        // its cookie expires.
        if !st.auth.config().domain_allowed(&session.email) {
            return error_resp(401, "this account is no longer allowed to sign in");
        }
        req.extensions_mut()
            .insert(AuthenticatedActor(session.email));
        req.extensions_mut()
            .insert(ActorSubject(Some(session.sub).filter(|s| !s.is_empty())));
        return next.run(req).await;
    }
    if !st.auth.enabled() {
        return match actor_from_headers(req.headers()) {
            Some(actor) => {
                req.extensions_mut().insert(AuthenticatedActor(actor));
                req.extensions_mut().insert(ActorSubject(None));
                next.run(req).await
            }
            None => error_resp(401, "X-Deja-Actor header required for mutating requests"),
        };
    }
    error_resp(401, "sign in to do this")
}

/// Deployments is in beta, for maintainers: every read under `/cd` takes
/// the pipeline's bearer token (the Jenkins jobs read what they act on), or
/// a signed-in person holding `maintainer`. With sign-in not configured
/// there is no maintainer to recognise, so only the token reads.
async fn require_cd_reader(
    State(st): State<AppState>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if let Some(supplied) = bearer_token(req.headers()) {
        return match st
            .mutation_auth
            .service_token
            .as_deref()
            .filter(|expected| service_token_matches(expected, supplied))
        {
            Some(_) => {
                req.extensions_mut()
                    .insert(AuthenticatedActor(SERVICE_ACTOR.to_owned()));
                req.extensions_mut().insert(ActorSubject(None));
                next.run(req).await
            }
            None => error_resp(401, "invalid bearer token"),
        };
    }
    let cfg = st.auth.config();
    if !cfg.enabled {
        return error_resp(
            401,
            "Deployments is in beta for maintainers and environment upgraders, and sign-in is not configured on this deployment",
        );
    }
    let Some(session) = session_from_headers(&st, req.headers()) else {
        return error_resp(
            401,
            "Deployments is in beta for maintainers and environment upgraders: sign in",
        );
    };
    if !cfg.domain_allowed(&session.email) {
        return error_resp(401, "this account is no longer allowed to sign in");
    }
    if !reads_deployments(&cfg, &session.email) {
        return error_resp(
            403,
            "Deployments is in beta for maintainers and environment upgraders only",
        );
    }
    req.extensions_mut()
        .insert(AuthenticatedActor(session.email));
    req.extensions_mut()
        .insert(ActorSubject(Some(session.sub).filter(|s| !s.is_empty())));
    next.run(req).await
}

async fn require_boundary_policy_maintainer(
    State(st): State<AppState>,
    mut req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let cfg = st.auth.config();
    if !cfg.enabled {
        return error_resp(401, "boundary policy needs configured sign-in");
    }
    // A service token or a typed actor cannot make a system-wide policy
    // decision. Only the verified session carries a stable sign-in subject.
    let Some(session) = session_from_headers(&st, req.headers()) else {
        return error_resp(401, "sign in as a maintainer to manage boundary policy");
    };
    if !cfg.domain_allowed(&session.email) {
        return error_resp(401, "this account is no longer allowed to sign in");
    }
    if !cfg.has_role(&session.email, deja_orchestrator::auth::ROLE_MAINTAINER) {
        return error_resp(403, "boundary policy is for maintainers only");
    }
    if session.sub.is_empty() {
        return error_resp(401, "sign-in has no stable subject");
    }
    if !st.noise_store_configured {
        return error_resp(503, "maintainer rule storage needs an explicit DEJA_DB_URL");
    }
    req.extensions_mut()
        .insert(AuthenticatedActor(session.email));
    req.extensions_mut().insert(ActorSubject(Some(session.sub)));
    next.run(req).await
}

/// Who reads Deployments while it is in beta: a maintainer, or anyone who may
/// promote to some environment (`<environment>_upgrader`). An upgrader has to
/// see what runs where and the checks before pressing Promote; what they may
/// change is decided per action (`promote_refusal`, `pause_refusal`), not here.
fn reads_deployments(cfg: &deja_orchestrator::auth::AuthConfig, email: &str) -> bool {
    cfg.roles_for(email)
        .iter()
        .any(|r| r == deja_orchestrator::auth::ROLE_MAINTAINER || r.ends_with("_upgrader"))
}

/// Why a pause or resume is refused, or None. A person's act: a signed-in
/// maintainer, never the pipeline's token, so every flip names someone.
fn pause_refusal(
    cfg: &deja_orchestrator::auth::AuthConfig,
    actor: &str,
    actor_sub: Option<&str>,
) -> Option<&'static str> {
    if !cfg.enabled {
        return Some("pausing needs sign-in, which is not configured on this deployment");
    }
    if actor == SERVICE_ACTOR || actor_sub.filter(|s| !s.is_empty()).is_none() {
        return Some("pausing needs a signed-in person");
    }
    if !cfg.has_role(actor, deja_orchestrator::auth::ROLE_MAINTAINER) {
        return Some("only a maintainer may pause or resume the pipeline");
    }
    None
}

fn session_from_headers(
    st: &AppState,
    headers: &HeaderMap,
) -> Option<deja_orchestrator::auth::session::Session> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    let value = deja_orchestrator::auth::session::cookie_value(
        raw,
        deja_orchestrator::auth::SESSION_COOKIE,
    )?;
    st.auth.signer.verify_session(value).ok()
}

/// The scheme and host the browser used, as the ingress reports them.
fn request_origin(headers: &HeaderMap) -> (String, String) {
    let h = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.split(',').next().unwrap_or("").trim().to_owned())
            .filter(|v| !v.is_empty())
    };
    let scheme = h("x-forwarded-proto").unwrap_or_else(|| "http".to_owned());
    let host = h("x-forwarded-host")
        .or_else(|| h("host"))
        .unwrap_or_else(|| "localhost".to_owned());
    (scheme, host)
}

fn set_cookie(name: &str, value: &str, max_age: Option<u64>, secure: bool) -> String {
    let mut c = format!("{name}={value}; Path=/; HttpOnly; SameSite=Lax");
    if let Some(a) = max_age {
        c.push_str(&format!("; Max-Age={a}"));
    }
    if secure {
        c.push_str("; Secure");
    }
    c
}

fn redirect_with_cookies(location: &str, cookies: &[String]) -> Response {
    let mut b = Response::builder()
        .status(StatusCode::SEE_OTHER)
        .header(header::LOCATION, location);
    for c in cookies {
        b = b.header(header::SET_COOKIE, c);
    }
    b.body(axum::body::Body::empty())
        .unwrap_or_else(|_| error_resp(500, "redirect"))
}

type Query = axum::extract::Query<std::collections::HashMap<String, String>>;

/// `GET /auth/login/start?return_url=/r/…`: sign the state cookie and send
/// the browser to Google.
async fn auth_login_start(
    State(st): State<AppState>,
    headers: HeaderMap,
    axum::extract::Query(q): Query,
) -> Response {
    use deja_orchestrator::auth::{self, google, session};
    let cfg = st.auth.config();
    if !cfg.enabled {
        return error_resp(404, "sign-in is not configured on this deployment");
    }
    let return_url = auth::safe_return_url(q.get("return_url").map(String::as_str));
    let state = session::random_nonce();
    let id_nonce = session::random_nonce();
    let cookie = st.auth.signer.sign_state(&state, &id_nonce, &return_url);
    let (scheme, host) = request_origin(&headers);
    let redirect_uri = format!("{scheme}://{host}/auth/callback");
    let url = google::authorization_url(
        &st.auth.endpoints,
        &cfg.client_id,
        &redirect_uri,
        &state,
        &id_nonce,
    );
    redirect_with_cookies(
        &url,
        &[set_cookie(
            auth::STATE_COOKIE,
            &cookie,
            Some(session::STATE_MAX_AGE.as_secs()),
            cfg.cookie_secure,
        )],
    )
}

/// `GET /auth/callback?code=&state=`: the state check, the code exchange,
/// the ID-token verification (signature, audience, issuer, expiry, nonce),
/// the domain gate, then the session cookie and the way back.
async fn auth_callback(
    State(st): State<AppState>,
    headers: HeaderMap,
    axum::extract::Query(q): Query,
) -> Response {
    use deja_orchestrator::auth::{self, google, session};
    let cfg = st.auth.config();
    if !cfg.enabled {
        return error_resp(404, "sign-in is not configured on this deployment");
    }
    let (scheme, host) = request_origin(&headers);
    let secure = cfg.cookie_secure;
    let clear_state = set_cookie(auth::STATE_COOKIE, "", Some(0), secure);
    let fail = |code: &str| {
        redirect_with_cookies(
            &format!("/login?error={code}"),
            std::slice::from_ref(&clear_state),
        )
    };
    let state_cookie = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| session::cookie_value(raw, auth::STATE_COOKIE).map(str::to_owned));
    let Some(state_cookie) = state_cookie else {
        return fail("state_mismatch");
    };
    let sent_state = q.get("state").map(String::as_str).unwrap_or("");
    let Ok((return_url, id_nonce)) = st.auth.signer.verify_state(&state_cookie, sent_state) else {
        return fail("state_mismatch");
    };
    let Some(code) = q.get("code").cloned().filter(|c| !c.is_empty()) else {
        return fail("exchange");
    };
    let redirect_uri = format!("{scheme}://{host}/auth/callback");
    let auth_state = st.auth.clone();
    let (client_id, client_secret) = (cfg.client_id.clone(), cfg.client_secret.clone());
    // Both the exchange and a key fetch are blocking HTTP; off the runtime.
    let verified = tokio::task::spawn_blocking(move || {
        let id_token = google::exchange_code(
            &auth_state.endpoints,
            &client_id,
            &client_secret,
            &code,
            &redirect_uri,
        )
        .map_err(|e| ("exchange", e))?;
        auth_state
            .verifier
            .verify(&id_token, Some(&id_nonce))
            .map_err(|e| ("verify", e))
    })
    .await;
    let claims = match verified {
        Ok(Ok(c)) => c,
        Ok(Err((code, why))) => {
            eprintln!("deja-orchestrator: sign-in failed at {code}: {why}");
            return fail(code);
        }
        Err(e) => {
            eprintln!("deja-orchestrator: sign-in task failed: {e}");
            return fail("verify");
        }
    };
    let email = claims.email.unwrap_or_default();
    if !cfg.domain_allowed(&email) {
        eprintln!("deja-orchestrator: sign-in refused: account not in the allowed domains");
        return fail("domain");
    }
    let session = st.auth.signer.new_session(
        &claims.sub,
        &email,
        &claims.name,
        &claims.picture,
        cfg.session_duration,
    );
    let cookie = st.auth.signer.sign_session(&session);
    if let Some(store) = &st.store {
        let _ = store
            .audit(
                &email,
                "auth.login",
                "session",
                &email,
                &serde_json::json!({}),
            )
            .await;
    }
    redirect_with_cookies(
        &return_url,
        &[
            set_cookie(
                auth::SESSION_COOKIE,
                &cookie,
                Some(cfg.session_duration.as_secs()),
                secure,
            ),
            clear_state,
        ],
    )
}

/// `POST /auth/logout`: forget the session.
async fn auth_logout(State(st): State<AppState>) -> Response {
    let mut r = json_ok(serde_json::json!({ "ok": true }));
    let cleared = set_cookie(
        deja_orchestrator::auth::SESSION_COOKIE,
        "",
        Some(0),
        st.auth.config().cookie_secure,
    );
    if let Ok(v) = cleared.parse() {
        r.headers_mut().insert(header::SET_COOKIE, v);
    }
    r
}

/// `GET /api/v1/auth/me`: what the viewer draws its header from. Never 401:
/// an anonymous visitor gets `authenticated: false` and decides what to show.
async fn v1_auth_me(State(st): State<AppState>, headers: HeaderMap) -> Response {
    let cfg = st.auth.config();
    if !cfg.enabled {
        return json_ok(serde_json::json!({ "configured": false, "authenticated": false }));
    }
    match session_from_headers(&st, &headers) {
        // The same gate the actions apply: an account that left the allowed
        // domains is told so here, not at the first press of a button.
        Some(s) if !cfg.domain_allowed(&s.email) => json_ok(serde_json::json!({
            "configured": true,
            "authenticated": false,
            "reason": "this account is no longer allowed to sign in",
        })),
        Some(s) => json_ok(serde_json::json!({
            "configured": true,
            "authenticated": true,
            "email": s.email,
            "name": s.name,
            "picture": s.picture,
            "roles": cfg.roles_for(&s.email),
        })),
        None => json_ok(serde_json::json!({ "configured": true, "authenticated": false })),
    }
}

fn actor_from_headers(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-deja-actor")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|actor| !actor.is_empty())
        .map(str::to_owned)
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

fn service_token_matches(expected: &str, supplied: &str) -> bool {
    let expected_digest = Sha256::digest(expected.as_bytes());
    let supplied_digest = Sha256::digest(supplied.as_bytes());
    expected_digest
        .iter()
        .zip(supplied_digest.iter())
        .fold(0_u8, |acc, (left, right)| acc | (left ^ right))
        == 0
}

/// `POST /api/v1/runs` — create a run and spawn its lifecycle worker.
///
/// Requests reach this handler only after `require_human_auth` resolved an
/// `AuthenticatedActor` from `X-Deja-Actor` (the audit identity). This is a
/// human-facing endpoint, so it does NOT require the service token — that token
/// is scoped to inter-service callbacks (`require_service_auth`) so operators
/// never handle it. The endpoint is internal-only; SSO in front is a follow-up.
async fn v1_create_run(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    body: axum::body::Bytes,
) -> Response {
    let actor = actor.0;
    let raw: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return error_resp(400, &format!("parse RunSpec: {e}")),
    };
    let body_has_boundary_policy = raw.get("boundary_policy").is_some();
    let expectation = raw
        .get("expectation")
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    let spec: deja_orchestrator::RunSpec = match serde_json::from_value(raw) {
        Ok(s) => s,
        Err(e) => return error_resp(400, &format!("parse RunSpec: {e}")),
    };
    // Refuse an oversized filter HERE, where the caller is still listening. The
    // lifecycle refuses it too — that is the gate no caller can go around — but
    // a request that will never be honoured should fail as a 400 now rather than
    // as a failed run several minutes later.
    if let Err(e) =
        deja_orchestrator::scope::check_requested_correlations(spec.correlation_filter.as_deref())
    {
        return error_resp(400, &e);
    }
    // A baseline is named by run id; a value that is not one would only be
    // discovered when the report asks for the delta.
    if let Some(against) = spec.delta_against.as_deref() {
        if let Err(e) = against.parse::<RunId>() {
            return error_resp(400, &format!("delta_against: {e}"));
        }
    }
    let mut spec = spec;
    // Callers never choose maintainer decisions. A rule-store outage uses the
    // same strict, file-only replay admission as an unconfigured store.
    if body_has_boundary_policy {
        return error_resp(
            400,
            "boundary_policy is selected by the maintainer, not the caller",
        );
    }
    if spec.rerun_of.is_some() {
        return error_resp(
            400,
            "rerun_of is set by POST /runs/{id}/rerun, not the caller",
        );
    }
    spec.boundary_policy = match active_boundary_policy(&st, &spec).await {
        Ok(policy) => policy,
        Err(resp) => return resp,
    };
    match admit_run(&st, spec, expectation, &actor).await {
        Ok(run) => json_ok(
            serde_json::to_value(&runs::CreateRunResponse {
                run_id: run.run_id,
                status: run.status,
            })
            .unwrap_or_default(),
        ),
        Err(resp) => resp,
    }
}

/// The maintainer's active noise rules for a replay of `spec`'s system, as the
/// snapshot a run is admitted under; `None` when there are none to apply.
async fn active_boundary_policy(
    st: &AppState,
    spec: &deja_orchestrator::RunSpec,
) -> Result<Option<deja_orchestrator::policy::BoundaryPolicySnapshot>, Response> {
    if spec.mode != deja_orchestrator::RunMode::Replay || !st.noise_store_configured {
        return Ok(None);
    }
    let active = if let Some(store) = &st.store {
        match store.boundary_policy_active(spec.system()).await {
            Ok(active) => active,
            Err(e) => {
                eprintln!(
                    "deja-orchestrator: read noise rules for {} failed: {e}; \
                         replaying without maintainer allowances",
                    spec.system()
                );
                None
            }
        }
    } else {
        eprintln!(
            "deja-orchestrator: noise rule store unavailable for {}; \
                 replaying without maintainer allowances",
            spec.system()
        );
        None
    };
    if let Some(row) = active {
        let document: deja_orchestrator::policy::BoundaryPolicyDocument =
            match serde_json::from_value(row.document) {
                Ok(document) => document,
                Err(e) => return Err(error_resp(503, &format!("invalid active noise rules: {e}"))),
            };
        let digest = match document.canonical_digest() {
            Ok(digest) => digest,
            Err(why) => {
                return Err(error_resp(
                    503,
                    &format!("invalid active noise rules: {why}"),
                ))
            }
        };
        if digest != row.digest {
            return Err(error_resp(
                503,
                "active noise rule digest does not match its document",
            ));
        }
        // No approved rules must not invent a policy digest. Untouched
        // systems can keep their prior baseline identity; the generic
        // encoded-JSON comparison remains a separate scorer change.
        if !document.rules.is_empty() {
            return Ok(Some(deja_orchestrator::policy::BoundaryPolicySnapshot {
                revision_id: Some(row.id),
                digest,
                rules: document.rules,
            }));
        }
    }
    Ok(None)
}

/// Admit a run whose request is settled — the boundary policy chosen, the
/// caller's input checked — and start it: persist it, record it, and hand it to
/// the executor. The half of creating a run that a re-run shares.
async fn admit_run(
    st: &AppState,
    mut spec: deja_orchestrator::RunSpec,
    expectation: Option<String>,
    actor: &str,
) -> Result<Run, Response> {
    // Queued Kubernetes runs are discovered only through the Deja run-store
    // row. Unlike Compose, they cannot start file-only without stranding a
    // suspended Job that the capacity scheduler cannot see.
    let queued_k8s = matches!(&*st.executor, ExecutorSelection::K8s(k) if k.scheduler_capacity > 0);
    if queued_k8s && st.store.is_none() {
        return Err(error_resp(
            503,
            "Kubernetes queue needs Deja DB; retry after recovery",
        ));
    }
    if let Err(e) = admit_github(&mut spec) {
        return Err(error_resp(400, &format!("github: {e}")));
    }
    let run = match runs::persist_new(&st.root, spec) {
        Ok(run) => run,
        Err(e) => return Err(error_resp(500, &format!("create run: {e}"))),
    };
    let reject_unregistered_queue = |error: &str| {
        if let Err(cleanup) = remove_unadmitted_run(&st.root, &run.run_id) {
            eprintln!(
                "deja-orchestrator: remove unadmitted queued run {}: {cleanup}",
                run.run_id
            );
        }
        error_resp(
            503,
            &format!("Kubernetes queue needs Deja DB; retry after recovery: {error}"),
        )
    };
    let ctx = if let Some(store) = &st.store {
        let candidate = serde_json::to_value(&run.spec.candidate_spec).unwrap_or_default();
        let params =
            deja_orchestrator::RunParams::resolved(&run.spec, expectation.as_deref()).to_json();
        let mut file_only = false;
        if run.spec.mode == deja_orchestrator::RunMode::Replay && st.noise_store_configured {
            // Catalog and audit are best-effort during a Deja DB outage.
            // The run file already pins any successfully loaded rule snapshot.
            if let Err(e) = store
                .insert_run_with_audit(
                    &run.run_id,
                    runs::mode_str(run.spec.mode),
                    run.spec.recording_id.as_deref(),
                    &candidate,
                    &params,
                    expectation.as_deref(),
                    actor,
                    &serde_json::json!({ "spec": run.spec, "expectation": expectation }),
                )
                .await
            {
                if queued_k8s {
                    return Err(reject_unregistered_queue(&e.to_string()));
                }
                eprintln!(
                    "deja-orchestrator: create run store transaction failed for {}: {e}; \
                     continuing file-only",
                    run.run_id
                );
                file_only = true;
            }
        } else {
            // Legacy file-only replay and recording admission retain their
            // best-effort catalog writes when rule storage was not configured.
            if let Err(e) = store
                .insert_run(
                    &run.run_id,
                    runs::mode_str(run.spec.mode),
                    run.spec.recording_id.as_deref(),
                    &candidate,
                    &params,
                    expectation.as_deref(),
                    actor,
                )
                .await
            {
                if queued_k8s {
                    return Err(reject_unregistered_queue(&e.to_string()));
                }
                eprintln!("deja-orchestrator: store insert_run failed: {e}");
            }
            let _ = store
                .audit(
                    actor,
                    "run.create",
                    "run",
                    &run.run_id,
                    &serde_json::json!({ "spec": run.spec, "expectation": expectation }),
                )
                .await;
        }
        if file_only {
            deja_orchestrator::lifecycle::StoreCtx::disabled(&run.run_id)
        } else {
            deja_orchestrator::lifecycle::StoreCtx::new(
                &run.run_id,
                Some((tokio::runtime::Handle::current(), store.clone())),
            )
        }
    } else {
        deja_orchestrator::lifecycle::StoreCtx::disabled(&run.run_id)
    };
    match &*st.executor {
        ExecutorSelection::Compose => runs::spawn_worker(&st.root, &run.run_id, ctx),
        // Scheduling on: the run is ACCEPTED and its Job created SUSPENDED —
        // the scheduler resumes it when the pool has room. Starting it here
        // would be the burst the queue exists to prevent, and a running Job
        // spends its `activeDeadlineSeconds` waiting for a node.
        ExecutorSelection::K8s(k) if k.scheduler_capacity > 0 => runs::spawn_k8s_run_queued(
            &st.root,
            run.clone(),
            ctx,
            k.incluster.clone(),
            k.cfg.clone(),
        ),
        ExecutorSelection::K8s(k) => runs::spawn_k8s_run(
            &st.root,
            run.clone(),
            ctx,
            k.incluster.clone(),
            k.cfg.clone(),
        ),
    }
    Ok(run)
}

/// `POST /api/v1/runs/{run_id}/kill` — stop a run and reclaim its pod.
///
/// A replay pod holds a candidate, a runner and two stores, and it is kept after
/// the Job finishes so its logs can be read — so a run left running, or one whose
/// Job outlives a failure, sits on that for hours. This deletes the Job and
/// sweeps any pod the cascade misses, then records the run as failed.
///
/// Idempotent: killing an already-dead run reports nothing removed and still
/// succeeds, so it is always safe to press again.
async fn v1_kill_run(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    run_id: RunId,
) -> Response {
    let ExecutorSelection::K8s(k) = &*st.executor else {
        return error_resp(400, "kill is only supported for the k8s executor");
    };
    let incluster = k.incluster.clone();
    let namespace = k.cfg.jobs_namespace.clone();
    let store = st.store.clone();
    let handle = tokio::runtime::Handle::current();
    let (id, who) = (run_id.clone(), actor.0.clone());

    // Off the async runtime: the apiserver client is blocking, and settling the
    // run goes through the same StoreCtx the worker thread uses, which drives its
    // async writes with `Handle::block_on` — that panics if called on a runtime
    // thread, taking the connection down with it.
    let report = match tokio::task::spawn_blocking(move || {
        let transport = deja_orchestrator::executor::UreqTransport::new(&incluster)
            .map_err(|e| format!("k8s client: {e}"))?;
        let api = deja_orchestrator::executor::KubeApi::new(transport);
        let report = deja_orchestrator::executor::kill_run(&api, &namespace, &id)
            .map_err(|e| format!("kill run: {e}"))?;
        // Settle the run so it stops showing as in-flight. The store's terminal
        // guard makes this a no-op if the runner already reported a verdict.
        let ctx = match &store {
            Some(s) => deja_orchestrator::lifecycle::StoreCtx::new(
                &id,
                Some((handle, std::sync::Arc::clone(s))),
            ),
            None => deja_orchestrator::lifecycle::StoreCtx::disabled(&id),
        };
        ctx.finish(false, Some(&format!("killed by {who}")));
        Ok::<_, String>(report)
    })
    .await
    {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => return error_resp(500, &e),
        Err(e) => return error_resp(500, &format!("kill task: {e}")),
    };

    if let Some(store) = &st.store {
        let _ = store
            .audit(
                &actor.0,
                "run.kill",
                "run",
                &run_id,
                &serde_json::json!({ "job_deleted": report.job_deleted,
                                     "pods_deleted": report.pods_deleted,
                                     "problems": report.problems }),
            )
            .await;
    }

    json_ok(serde_json::json!({
        "run_id": run_id.as_str(),
        "job_deleted": report.job_deleted,
        "pods_deleted": report.pods_deleted,
        "problems": report.problems,
    }))
}

/// `POST /api/v1/runs/{run_id}/events` — push-back ingest for an
/// out-of-process lifecycle runner (the k8s Job). The event is mirrored into
/// the file-backed run record (so `GET /runs/{id}` and the SSE stream see it
/// even store-less) and applied to the Postgres store through the SAME
/// mapping the in-process worker uses. Store failures are best-effort (logged,
/// 202 regardless) — matching the in-process transport's semantics.
async fn v1_ingest_run_event(
    State(st): State<AppState>,
    run_id: RunId,
    body: axum::body::Bytes,
) -> Response {
    use deja_orchestrator::lifecycle::store_ctx::{apply_run_event, RunEvent};

    let ev: RunEvent = match serde_json::from_slice(&body) {
        Ok(ev) => ev,
        Err(e) => return error_resp(400, &format!("parse RunEvent: {e}")),
    };

    // File-side mirror: the run record must exist (the orchestrator created it
    // before launching the Job) — an unknown id is a 404, not an upsert.
    // Serialize file mutations with re-points from before reading the record:
    // otherwise a stale snapshot could erase the re-point's baseline.
    let file_mutation = matches!(
        &ev,
        RunEvent::Stage { .. }
            | RunEvent::State { .. }
            | RunEvent::Finish { .. }
            | RunEvent::Recording { .. }
    );
    let _file_mutation_guard = if file_mutation {
        Some(st.repoints.lock().await)
    } else {
        None
    };
    let run_path = st.root.run_path(&run_id);
    let mut run: Run = match deja_orchestrator::read_json(&run_path) {
        Ok(run) => run,
        Err(_) => return error_resp(404, &format!("unknown run {run_id}")),
    };

    // V4 terminal-guard: push-back is at-least-once and may reorder. A terminal
    // status (Completed/Failed) is the settled verdict — the FIRST one wins. A
    // stale `state`/`stage` delivered afterwards must not resurrect the run, and
    // a second, conflicting `finish` must not flip the verdict. Drop such events
    // before they touch either the file mirror or the store (accepted, ignored).
    if matches!(run.status, RunStatus::Completed | RunStatus::Failed) {
        match &ev {
            RunEvent::Stage { .. } | RunEvent::State { .. } => {
                eprintln!(
                    "deja-orchestrator: dropping post-terminal progress event for {run_id} \
                     (settled {:?})",
                    run.status
                );
                return StatusCode::ACCEPTED.into_response();
            }
            RunEvent::Finish { ok, .. } => {
                let incoming = if *ok {
                    RunStatus::Completed
                } else {
                    RunStatus::Failed
                };
                if incoming != run.status {
                    eprintln!(
                        "deja-orchestrator: conflicting finish for {run_id}: keeping settled \
                         {:?}, ignoring {incoming:?}",
                        run.status
                    );
                }
                return StatusCode::ACCEPTED.into_response();
            }
            // Recording/Log/Result/Artifact after terminal are harmless — a
            // trailing artifact or log line still belongs to this run.
            _ => {}
        }
    }

    let file_side_changed = match &ev {
        RunEvent::Stage { stage, step, total } => {
            run.stage = Some(stage.clone());
            run.step = *step;
            run.steps_total = *total;
            run.stage_updated_ms = deja_orchestrator::now_ms();
            true
        }
        RunEvent::State { state } => {
            match serde_json::from_value::<RunStatus>(serde_json::json!(state)) {
                Ok(status) => {
                    run.status = status;
                    true
                }
                Err(_) => return error_resp(400, &format!("unknown run state '{state}'")),
            }
        }
        RunEvent::Finish { ok, failure } => {
            run.status = if *ok {
                RunStatus::Completed
            } else {
                RunStatus::Failed
            };
            run.failure_reason = failure.clone();
            run.stage_updated_ms = deja_orchestrator::now_ms();
            true
        }
        RunEvent::Recording { recording_id } => {
            run.recording_id = Some(recording_id.clone());
            true
        }
        // Log/CandidateSha/Result/CatalogUpsert/Artifact live in the store only.
        _ => false,
    };
    if file_side_changed {
        if let Err(e) = deja_orchestrator::write_json(&run_path, &run) {
            return error_resp(500, &format!("persist run: {e}"));
        }
    }
    drop(_file_mutation_guard);

    if let Some(store) = &st.store {
        if let Err(e) = apply_run_event(store, &run_id, &ev).await {
            eprintln!("deja-orchestrator: run-event store write failed for {run_id}: {e}");
        }
        // This run's own delta, and those measured against it. Off the
        // ingest path.
        if settles_deltas(&ev) {
            tokio::spawn(settle_deltas_for(st.clone(), run_id.to_string()));
        }
    }
    StatusCode::ACCEPTED.into_response()
}

/// `GET /api/v1/recordings` — the recordings catalog (Postgres-backed).
async fn v1_list_recordings(State(st): State<AppState>) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.list_recordings(200).await {
        Ok(rows) => json_ok(serde_json::to_value(&rows).unwrap_or_default()),
        Err(e) => error_resp(500, &format!("list recordings: {e}")),
    }
}

/// Which bucket and key root a listing request scans, for an optional
/// `?system=`.
///
/// Absent, or naming the DEFAULT system, scans the deployment's own bucket —
/// naming the default has to mean what omitting it means. It did not: a
/// `?system=hyperswitch` was refused with a 400 while no parameter at all
/// returned 200 over the same bucket, so the default system was reachable only
/// by staying silent about it. That made a caller declaring the system it
/// replays impossible for the one system every existing caller uses, which is
/// backwards. The exemption here is the same one `candidate_binding_for` and
/// `config_source_for` already make.
///
/// Any OTHER system must have its bucket configured, and is refused by name if
/// it does not. The variable is the whitelist: scanning the default bucket and
/// labelling the rows with another system's name would be a wrong answer
/// wearing a confident label, which is worse than a refusal that says what to
/// set. Its root override is optional and only consulted once its bucket
/// resolves.
fn scan_scope(
    system: Option<&str>,
) -> Result<(deja_orchestrator::system::RecordingBucket, String), String> {
    // Naming nothing means the default system, and the default system resolves
    // through the same registry as every other — declared, not special.
    // Delegates so that this endpoint, the correlation endpoint and the replay
    // pull path cannot disagree about where a recording is.
    deja_orchestrator::system::recording_scope(
        system.unwrap_or_else(|| deja_orchestrator::default_system()),
    )
}

/// `GET /api/v1/recordings/available` — what is in the bucket, newest first.
///
/// The catalog above lists recordings that have been PULLED, which is a
/// property of what has been replayed rather than of what exists; a recording
/// made an hour ago does not appear there until something drives it. This
/// lists the landing area itself, so choosing a recording is choosing from
/// what was recorded.
///
/// Nothing here takes a path. Where recordings land, and how the keys are
/// partitioned, belong to the deployment (`DEJA_S3_BUCKET`,
/// `DEJA_RECORDING_ROOT`) — a caller names a recording and the orchestrator
/// resolves the rest.
///
/// `?limit=` and `?offset=` page the result; `pulled` says whether the catalog
/// already has it, so a picker can show what is ready versus what will be
/// fetched on first use.
/// The systems this deployment can replay, with the configuration each
/// resolves to.
///
/// A discovery endpoint exists so that no CLIENT has to know the set. The
/// dashboard used to carry it three times over — a two-option `<select>`, a
/// TypeScript union that could not express a third system, and prism's own span
/// namespaces written into a React component — so adding a system meant editing
/// the browser as well as the orchestrator, in a language where the compiler
/// enforced the omission. Everything below is data the deployment already
/// stated; this only puts it where a caller can read it.
///
/// `configured` is the honest field: a system in this list may still be missing
/// what it needs to run. Naming it here and saying it is unconfigured is a
/// better answer than omitting it, which is indistinguishable from a system
/// nobody has heard of.
async fn v1_systems() -> Response {
    let systems: Vec<serde_json::Value> = deja_orchestrator::system::registry()
        .into_iter()
        .map(|s| {
            // Unusable if its declaration did not parse, whatever else resolved.
            let configured = s.error.is_none() && (s.is_default || s.s3_bucket.is_some());
            serde_json::json!({
                "name": s.name,
                "is_default": s.is_default,
                "configured": configured,
                "s3_bucket": s.s3_bucket,
                "s3_prefix": s.s3_prefix,
                "recording_root": s.recording_root,
                "manages_stores": s.manages_stores,
                "manages_stores_declared": s.manages_stores_declared,
                "has_code_bundle": s.has_code_bundle,
                "job_template_key": s.job_template_key,
                "candidate_image_repo": s.candidate_image_repo,
                "instance_pattern": s.instance_pattern,
                "main_instance_prefix": s.main_instance_prefix,
                "scored_span_namespaces": s.scored_span_namespaces,
                // Reported so a deployment can see the canon the scorer will
                // apply, rather than inferring it from a verdict that stopped
                // blocking.
                "reply_canons": s.reply_canons,
                // The five variable names a candidate reads, as derived from
                // the declared prefix (or overridden per slot). Exposed so the
                // derivation is observable on a deployment, not only asserted
                // in a test: "prism reads CS__DEJA__RUN_ID" is a fact worth
                // reading off the running orchestrator.
                "candidate_env": s.candidate_env,
                "candidate_config_files": s.candidate_config_files,
                "code_bundle_uri_env": s.code_bundle_uri_env,
                // Declarations this deployment made that are not being used.
                // Empty is the normal answer; a non-empty one is a
                // configuration mistake that would otherwise be invisible,
                // because every one of them degrades to a working default.
                "warnings": s.warnings,
                // Present only when the deployment stated something the
                // orchestrator could not honour. Such a system must not be run.
                "error": s.error,
            })
        })
        .collect();
    json_ok(serde_json::json!({ "systems": systems }))
}

async fn v1_available_recordings(
    State(st): State<AppState>,
    axum::extract::Query(q): axum::extract::Query<AvailableQuery>,
) -> Response {
    let mut cfg = deja_orchestrator::s3::S3Config::from_env();
    let system_scope = q.system.as_deref().filter(|s| !s.trim().is_empty());
    let root = match scan_scope(system_scope) {
        Ok((location, root)) => {
            location.apply(&mut cfg);
            root
        }
        Err(message) => return error_resp(400, &message),
    };
    let scan_bucket = cfg.bucket.clone();
    // The SCANNED config, bucket and prefix together, for the manifest
    // enrichment below and for spelling each row's prefix in full.
    let scanned = cfg.clone();
    let mut found = match tokio::task::spawn_blocking(move || {
        deja_compactor::list_landed_recordings(&cfg, &root)
    })
    .await
    {
        Ok(Ok(found)) => found,
        Ok(Err(e)) => return error_resp(502, &format!("list recordings in bucket: {e}")),
        Err(e) => return error_resp(500, &format!("list recordings in bucket: {e}")),
    };

    // Which of them the catalog already holds. A failure to read the catalog
    // must not hide the bucket's contents, so it degrades to "unknown" rather
    // than failing the request.
    let pulled: std::collections::HashSet<String> = match require_store(&st) {
        Ok(store) => store
            .list_recordings(500)
            .await
            .map(|rows| rows.iter().map(|r| r.recording_id.clone()).collect())
            .unwrap_or_default(),
        Err(_) => Default::default(),
    };

    // Selection filters. Both default OFF, so every existing caller sees exactly
    // what it saw before. A caller that wants a recording it can actually drive
    // asks for it, and is refused BY NAME when the deployment has not declared
    // enough to answer — never served the unfiltered list as if the question had
    // been honoured.
    if q.require_revision.unwrap_or(false) {
        found.retain(|r| {
            matches!(
                deja_orchestrator::parse_recording_id(&r.session_id),
                deja_orchestrator::RecordingIdentity::Described { .. }
            )
        });
    }
    if let Some(wanted) = q.group.as_deref().map(str::trim).filter(|g| !g.is_empty()) {
        found.retain(|r| {
            group_of(&deja_orchestrator::parse_recording_id(&r.session_id)).as_deref()
                == Some(wanted)
        });
    }
    if q.main_instances.unwrap_or(false) {
        // Matched rather than `unwrap_or_else`: that unifies this borrow of
        // `q.system` with the `&'static str` the default returns, which asks the
        // query string to live forever. A match lets the static coerce down
        // instead.
        let scoped: &str = match system_scope {
            Some(s) => s,
            None => deja_orchestrator::default_system(),
        };
        let Some(prefix) = deja_orchestrator::system::system_config(scoped).main_instance_prefix
        else {
            return error_resp(
                400,
                &format!(
                    "system `{scoped}` declares no `main_instance_prefix`, so which pods are its \
                     primary deployment is not knowable here: declare \
                     `systems.{scoped}.main_instance_prefix` or drop `main_instances`"
                ),
            );
        };
        // Non-emptiness is asserted separately and first. `all` over an empty
        // list is TRUE, so a recording whose `inst=` partitions the scan could
        // not read would otherwise pass a test it was never measured against —
        // and pass it precisely when we know least about it.
        found.retain(|r| from_main_deployment(r, &prefix));
    }

    // Re-order now that ids can be parsed here. This must happen BEFORE the page
    // is cut: a page taken from the wrong order does not merely mis-sort, it can
    // drop the newest recording off the end of the page entirely, which is what
    // it did in sandbox.
    found.sort_by_cached_key(selection_order_key);
    found.reverse();

    let total = found.len();
    let offset = q.offset.unwrap_or(0);
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let page_rows: Vec<deja_compactor::LandedRecording> =
        found.into_iter().skip(offset).take(limit).collect();

    // What each recording HOLDS, for the rows actually being returned.
    //
    // Until now this endpoint could offer only `objects` — a count of S3 objects
    // — and every caller choosing a recording had to guess from it whether the
    // tape was worth replaying. It is a bad proxy in both directions: the
    // recording that broke five PR replays was picked because it was in the
    // pulled catalog, and a two-object tape in this very bucket holds twelve
    // correlations. `correlations` is the number the choice actually wants — how
    // many recorded test cases are in there — and the seal already knows it, so
    // reporting it costs one small GET per row and never touches a data part.
    //
    // How many of them are DRIVABLE is a further question, and deliberately not
    // answered here: it depends on the recorded system's ingress convention,
    // which this endpoint does not know. The correlation index carries the
    // per-correlation boundaries a caller needs to decide it (see
    // `CorrelationSummary::boundaries`); a count on this row would have to pick a
    // convention and would be wrong for every system that does not share it.
    //
    // Enrichment, not a precondition: a recording that is not sealed keeps every
    // field it had, and reports its seal facts as null rather than as zero. Zero
    // correlations and "not counted yet" are different answers, and a picker that
    // rendered the second as the first would hide good recordings as empty ones.
    let ids: Vec<String> = page_rows.iter().map(|r| r.session_id.clone()).collect();
    // The SCANNED bucket, not the deployment's default. The rows above came from
    // whichever bucket `scan_scope` resolved for the named system, so reading
    // their manifests from `from_env()` would look for a prism recording's seal
    // in hyperswitch-art — finding nothing, and reporting every prism row as
    // unsealed with null counts. That failure is silent: "not sealed" is a valid
    // answer, so nothing downstream could tell it from the truth.
    let cfg_for_manifests = scanned.clone();
    // This listing does not distinguish "not sealed" from "could not tell" —
    // read_manifests preserves that per-recording, a replay's membership check
    // needs it, this enrichment does not.
    let manifests: Vec<Option<deja_compactor::SessionManifest>> =
        tokio::task::spawn_blocking(move || {
            deja_compactor::read_manifests(&cfg_for_manifests, &ids)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
        .into_iter()
        .map(|r| r.ok().flatten())
        .collect();

    let page: Vec<serde_json::Value> = page_rows
        .into_iter()
        .enumerate()
        .map(|(i, r)| {
            let manifest = manifests.get(i).and_then(Option::as_ref);
            // The id's provenance is parsed HERE, not by the client: a
            // recording made before ids carried a revision reports none, and
            // that difference should be one field rather than every reader
            // reimplementing the same two shapes.
            let identity = deja_orchestrator::parse_recording_id(&r.session_id);
            // Which system minted the session. The `inst=` pod names are the
            // authoritative signal when the scan captured any (the UCS pods
            // carry the pattern below; router pods do not). The id SHAPE alone
            // decides only the unambiguous case: rec-<sha>-<time>-<inst> is
            // the hyperswitch recorder's. run-<nanos> is NOT prism-specific —
            // the router recorder minted the same shape before ids carried a
            // revision, and a router tape wearing it was once badged "prism"
            // and replayed against a prism candidate: every request's
            // connection reset. Ambiguous stays null; a wrong label is worse
            // than none.
            let system: Option<String> = if let Some(system) = system_scope {
                // Scoped scan: the SOURCE BUCKET names the system — that is
                // the whole point of keeping the buckets separate.
                Some(system.to_owned())
            } else if !r.instances.is_empty() {
                // Match every registered system's declared pod-name pattern. No
                // match is UNKNOWN, not the default system: this arm used to
                // return hyperswitch for any pod name it did not recognise,
                // which made a third system silently mislabelled rather than
                // merely unconfigured, against what the comment above says.
                deja_orchestrator::system::system_from_instances(&r.instances)
            } else if matches!(
                identity,
                deja_orchestrator::RecordingIdentity::Described { .. }
            ) {
                // The id SHAPE is positive evidence for exactly one system: the
                // `rec-<revision>-<time>-<instance>` form is the default
                // recorder's. No other shape identifies its minter.
                Some(deja_orchestrator::default_system().to_owned())
            } else {
                None
            };
            let described = match &identity {
                deja_orchestrator::RecordingIdentity::Described {
                    revision,
                    recorded_at,
                    instance,
                } => serde_json::json!({
                    "revision": revision,
                    "recorded_at": recorded_at,
                    "instance": instance,
                }),
                deja_orchestrator::RecordingIdentity::BootDerived { booted_at_nanos } => {
                    serde_json::json!({ "booted_at_nanos": booted_at_nanos })
                }
                deja_orchestrator::RecordingIdentity::Opaque => serde_json::Value::Null,
            };
            // An id that names no revision is not the same as a recording whose
            // revision is unknown. The envelopes carry `code.sha`, the seal
            // already collected it, and this endpoint already holds the
            // manifest for the row — so report it rather than making every
            // reader open the tape to find out. Purely additive: it fills a
            // field that was null, and never overrides what an id did say,
            // because the two spell a sha at different lengths and reconciling
            // them is a separate question from filling a gap.
            let described = match (described, manifest.and_then(manifest_revision)) {
                (serde_json::Value::Null, Some(revision)) => serde_json::json!({
                    "revision": revision,
                    "revision_source": "manifest",
                }),
                (serde_json::Value::Object(mut o), Some(revision))
                    if !o.contains_key("revision") =>
                {
                    o.insert("revision".into(), revision.into());
                    o.insert("revision_source".into(), "manifest".into());
                    serde_json::Value::Object(o)
                }
                (other, _) => other,
            };
            serde_json::json!({
                "recording_id": r.session_id,
                // The deployment-and-day this belongs to, from the ID. Null
                // when the id does not carry both a revision and a start date —
                // which is NOT the same condition as `identity.revision` being
                // null, because that field can be answered from the manifest
                // and the manifest does not supply a day. See `group_of`.
                "group": group_of(&identity),
                "dates": r.dates,
                "latest_date": r.latest_date(),
                "objects": r.objects,
                "pulled": pulled.contains(&r.session_id),
                // Null for a recording whose id names no revision; its envelopes
                // still carry `code.sha` and `instance_id`.
                "identity": described,
                // Which recorded system minted the session, from the id shape;
                // null when the shape names neither.
                "system": system,
                // The bucket the session was FOUND in — with the scoped scan
                // this differs from the default, and a replay of the session
                // needs it to build `s3_source` (`s3://{bucket}/{prefix}`).
                "bucket": scan_bucket,
                // The `inst=` discriminators under the session — for a UCS
                // session this is the recorder's pod name, the only identity
                // its id does not carry.
                "instances": r.instances,
                // The prefix the orchestrator would ingest from. Reported so a
                // run can be reproduced by hand, not so a caller has to supply it.
                // In full, since it is read beside `bucket` as an `s3://` path.
                "prefix": scanned.bucket_key(&r.prefix),
                // Seal facts. Null, never zero, when the recording is unsealed.
                "sealed": manifest.is_some(),
                "correlations": manifest.map(|m| m.counts.correlations),
                "events": manifest.map(|m| m.counts.events),
                // `sealed_instances`, not `instances`, and the prefix is load
                // bearing: the LISTING also reports instances — the `inst=` pod
                // names it can read straight off the keys — and that is a
                // different fact from this one, which is how many producers the
                // SEAL recorded per-instance coverage for. Both are worth having
                // and they can disagree (a pod that wrote objects the seal has
                // not covered yet). Sharing the key would not fail: `json!` keeps
                // the last of two identical keys, so one of the two facts would
                // vanish silently and readers would get a list or a number
                // depending on which line came last.
                "sealed_instances": manifest.map(|m| m.instances.len()),
                // Capture gaps: `global_sequence` ranges the recorder allocated
                // whose events never reached the tape. Already computed at seal
                // time and, until now, surfaced nowhere — it is the evidence the
                // tail-truncation work was reconstructing from ledger sequence
                // numbers by hand.
                "gaps": manifest.map(|m| m.instances.iter().map(|i| i.gaps.len()).sum::<usize>()),
            })
        })
        .collect();

    json_ok(serde_json::json!({
        "recordings": page,
        "total": total,
        "offset": offset,
        "limit": limit,
    }))
}

/// The order a caller means by "newest first".
///
/// The compactor's listing sorts by write DATE and then by session id, and it
/// cannot do better: it carries no deja dependency, so it cannot parse an id.
/// That tiebreak sorts `rec-<revision>-<time>-<instance>` on the REVISION hex,
/// so the moment two revisions are live the order stops tracking time — sandbox
/// had `rec-72b65cb-…0800` sorted above `rec-4157177-…1400`, six hours newer,
/// and the pipeline replayed the older tape without anything reporting a fault.
///
/// A total key rather than a hand-written comparator. The shapes here
/// (`Described`, `BootDerived`, `Opaque`) make a pairwise rule easy to write
/// non-transitively, and an inconsistent comparator does not fail loudly: it
/// yields a wrong order at some list lengths and not others.
///
/// `None` sorts below `Some`, so within one date a recording that names its
/// time comes before one that does not. For a system whose ids are ALL
/// boot-derived — prism mints `run-<nanos>` for every recording — every middle
/// element is `None` and the session id decides, and a fixed-width nanosecond
/// epoch sorts lexically exactly as it sorts numerically. That case was already
/// correct and stays correct.
/// Whether every instance that wrote this recording belongs to the system's
/// primary deployment.
///
/// Non-emptiness is asserted separately and FIRST, because `all` over an empty
/// list is true: a recording whose `inst=` partitions the scan could not read
/// would otherwise pass a test it was never measured against, and pass it
/// exactly when we know least about it.
///
/// The match is anchored with `starts_with` rather than `contains` for a reason
/// that is not stylistic: the custom deployments are named
/// `sbx-custom-cug-hyperswitch-server-…`, which CONTAINS the main deployment's
/// name `sbx-hyperswitch-server`. A substring test — which is what the
/// neighbouring `instance_pattern` does, for a different question — admits
/// precisely the pods this one exists to exclude.
/// The revision a sealed recording's ENVELOPES claim, when they claim exactly
/// one.
///
/// The manifest's `code` is the distinct code identities seen across the
/// session's envelopes, which is where the revision authoritatively lives —
/// `parse_recording_id`'s own documentation says so: "An id is a convenience,
/// and the recording's envelopes carry the same facts authoritatively."
///
/// Zero or several read as UNKNOWN rather than as a pick. A recording whose
/// envelopes disagree about which code produced them has no single revision,
/// and naming one of them would be a confident lie in exactly the case where a
/// caller most needs to know it cannot compare a candidate to this tape.
fn manifest_revision(manifest: &deja_compactor::SessionManifest) -> Option<String> {
    let distinct: std::collections::BTreeSet<&str> = manifest
        .code
        .iter()
        .filter_map(|c| c.sha.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    match distinct.len() {
        1 => distinct.into_iter().next().map(str::to_owned),
        _ => None,
    }
}

/// The deployment-and-day a recording belongs to, or `None` when its id does not
/// name BOTH a revision and a start date.
///
/// Both, and the distinction is live rather than theoretical. A row's
/// `identity.revision` can come from the MANIFEST when the id does not carry
/// one (`revision_source: "manifest"`), so a boot-derived recording can report
/// a revision and still have no group — `run-1789076520165195354` does exactly
/// that today, with revision `28d8299` and 59 correlations. The manifest
/// supplies the revision; nothing supplies the day, because the id has no start
/// date and the recording's own `latest_date` is the day it last WROTE, which
/// for a session straddling midnight is not the day it belongs to.
///
/// Grouping it by the wrong day would put a recording in a selection whose
/// scope nobody named, which is worse than leaving it ungroupable: the pipeline
/// already excludes these on the main-deployment test, so nothing is lost by
/// declining to guess.
///
/// `<revision>-<MMDD>`, derived rather than stored. The id ALREADY carries the
/// minute a recording started, so the day is a prefix of something every
/// recording has had all along — no new id shape, nothing to mint, and every
/// recording ever sealed is groupable the moment this ships.
///
/// This is the unit a replay actually wants. A pod's recording is an arbitrary
/// slice: pods are replaced every thirty minutes, so "the traffic this
/// deployment served that day" is spread across dozens of them — 82 on the day
/// this was measured — and picking one is picking a fraction for no reason a
/// caller could state.
fn group_of(identity: &deja_orchestrator::RecordingIdentity) -> Option<String> {
    match identity {
        deja_orchestrator::RecordingIdentity::Described {
            revision,
            recorded_at,
            ..
        } => Some(format!(
            "{revision}-{}",
            &recorded_at[..4.min(recorded_at.len())]
        )),
        _ => None,
    }
}

fn from_main_deployment(r: &deja_compactor::LandedRecording, prefix: &str) -> bool {
    !r.instances.is_empty() && r.instances.iter().all(|i| i.starts_with(prefix))
}

fn selection_order_key(
    r: &deja_compactor::LandedRecording,
) -> (Option<String>, Option<String>, String) {
    let recorded_at = match deja_orchestrator::parse_recording_id(&r.session_id) {
        deja_orchestrator::RecordingIdentity::Described { recorded_at, .. } => Some(recorded_at),
        _ => None,
    };
    (
        r.latest_date().map(str::to_owned),
        recorded_at,
        r.session_id.clone(),
    )
}

#[derive(serde::Deserialize)]
struct AvailableQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    /// Keep only recordings whose id names the revision that produced them.
    ///
    /// `run-<nanos>` is NOT merely a legacy spelling — it is what the prism
    /// recorder mints for every recording it makes — so this is a per-caller
    /// question rather than something the endpoint may decide. A router replay
    /// needs the revision (it is what makes a candidate comparable and what the
    /// candidate-migrations fetch resolves against) and asks for it; a prism
    /// caller must not, or it would filter away everything prism records.
    require_revision: Option<bool>,
    /// Keep only recordings written entirely by the system's primary
    /// deployment, per its declared `main_instance_prefix`.
    main_instances: Option<bool>,
    /// Keep only the members of one deployment-and-day, `<revision>-<MMDD>`.
    ///
    /// The members ARE the recording: replaying a deployment's day means
    /// driving all of them as one run rather than picking one pod's slice. So
    /// this is how a caller turns a group it has chosen into the list it needs,
    /// having chosen it from the `group` field on the rows.
    group: Option<String>,
    /// Which system's recordings to list. Absent = the default bucket
    /// (`DEJA_S3_BUCKET`). A named system scans ITS bucket
    /// (`DEJA_<SYSTEM>_S3_BUCKET`, root `DEJA_<SYSTEM>_RECORDING_ROOT`
    /// default `landing/v1`) — the separate-buckets posture: prism tapes
    /// carry payment payloads on a tighter retention and never mix into the
    /// default bucket, so the LISTING goes to them instead.
    system: Option<String>,
}

/// What the store can say about one recording's correlations.
///
/// Three answers, kept apart on purpose. "Sealed, and here they are" and "it is
/// there but nothing has ingested it yet, so the list is not knowable cheaply"
/// and "no such recording" are three different facts, and a caller that flattens
/// them tells a user something false — most damagingly by rendering the middle
/// one as a recording with zero correlations, i.e. as nothing worth running.
enum RecordingCorrelations {
    Sealed(Vec<deja_orchestrator::s3::CorrelationSummary>),
    /// Sealed, but the index sidecar is absent — a seal written before it
    /// existed. The manifest still knows how many correlations it covered, so
    /// the count is answerable even though the rows are not.
    SealedWithoutIndex {
        correlations: usize,
    },
    /// In the landing area, not yet compacted into a sealed session.
    Landing {
        prefix: String,
    },
    Unknown,
}

#[derive(serde::Deserialize)]
struct CorrelationsQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    /// Case-insensitive substring match on the correlation id.
    q: Option<String>,
    /// Which system's recordings to look in. Absent means the default system,
    /// exactly as it does on `/recordings/available` — the two endpoints answer
    /// questions about the same recording and must resolve it the same way.
    system: Option<String>,
}

/// `GET /api/v1/recordings/{id}/correlations` — the recorded test cases in a
/// recording, in the order they happened.
///
/// Cheap by construction: this reads the sealed session's manifest and its
/// correlations index, and never a data part. Learning that a recording holds
/// 455 correlations costs two small GETs instead of the 119 MB the tape itself
/// is — which is the point of sealing the index next to the data. `q` filters
/// the rows already in hand, so searching costs nothing beyond that.
///
/// Rows are in TAPE ORDER — each correlation's first appearance — and paging
/// never reorders them. That matters beyond presentation: a run that names no
/// correlations drives the first [`deja_orchestrator::scope::max_correlations_per_run`]
/// in this same order, so the head of page zero IS what such a run will drive.
/// Any other default ordering here would show one set and run another.
async fn v1_recording_correlations(
    State(st): State<AppState>,
    Path(id): Path<String>,
    axum::extract::Query(q): axum::extract::Query<CorrelationsQuery>,
) -> Response {
    if id.trim().is_empty() {
        return error_resp(400, "recording id is required");
    }
    // Resolved through the same `scan_scope` as the listing, so this endpoint
    // and the one that offered the recording agree on where it is — and scoped
    // to the system the caller named, so a recording the listing reported in
    // another system's bucket is readable here rather than answering "is not in
    // s3://<default>/landing/v1" about a recording that exists.
    let mut cfg = deja_orchestrator::s3::S3Config::from_env();
    let root = match scan_scope(q.system.as_deref().filter(|s| !s.trim().is_empty())) {
        Ok((location, root)) => {
            location.apply(&mut cfg);
            root
        }
        Err(message) => return error_resp(400, &format!("{message} (reading correlations)")),
    };
    let searched = cfg.uri(&root);
    let spelled = cfg.clone();
    let scanned = root.clone();
    let wanted = id.clone();
    let found = match tokio::task::spawn_blocking(move || -> Result<_, String> {
        use deja_compactor::CorrelationIndex;
        let landing = |cfg: &_| -> Result<RecordingCorrelations, String> {
            Ok(
                match deja_compactor::locate_landing_prefix(cfg, &wanted, &scanned)? {
                    Some(prefix) => RecordingCorrelations::Landing { prefix },
                    None => RecordingCorrelations::Unknown,
                },
            )
        };
        match deja_orchestrator::s3::read_correlation_index(&cfg, &wanted)? {
            CorrelationIndex::Rows(rows) => Ok(RecordingCorrelations::Sealed(rows)),
            // Sealed before the index sidecar existed. The recording is real and
            // the landing area can still say what is in it, so this reads it
            // from there rather than failing — a missing index is a fact about
            // the seal, not about the recording.
            // NOT the landing fallback: we can prove this recording was sealed,
            // so answering "unknown" when its landing objects have since been
            // cleaned up would deny a recording we hold the manifest for. The
            // count is what the manifest knows; the rows are what it lost.
            CorrelationIndex::SealedWithoutIndex { correlations } => {
                Ok(RecordingCorrelations::SealedWithoutIndex { correlations })
            }
            // Not sealed. Whether that means "not ingested yet" or "no such
            // recording" is a question only the landing area can answer, and
            // they must not come back as the same thing.
            CorrelationIndex::NotSealed => landing(&cfg),
        }
    })
    .await
    {
        Ok(Ok(found)) => found,
        Ok(Err(e)) => return error_resp(502, &format!("read correlations: {e}")),
        Err(e) => return error_resp(500, &format!("read correlations: {e}")),
    };

    let offset = q.offset.unwrap_or(0);
    let limit = q.limit.unwrap_or(1000).clamp(1, 5000);
    let needle = q.q.as_deref().map(str::to_lowercase);

    match found {
        RecordingCorrelations::Sealed(rows) => {
            // The index also carries a row for UNCORRELATED events — ambient
            // background traffic, shared across cases. It is accounted for
            // there because its events are real, but it is not a test case and
            // nothing can drive it, so it is not offered as one.
            let cases: Vec<&deja_orchestrator::s3::CorrelationSummary> = rows
                .iter()
                .filter(|row| row.correlation_id.is_some())
                .collect();
            let matched: Vec<&&deja_orchestrator::s3::CorrelationSummary> = cases
                .iter()
                .filter(|row| match (&needle, row.correlation_id.as_deref()) {
                    (Some(needle), Some(id)) => id.to_lowercase().contains(needle),
                    (Some(_), None) => false,
                    (None, _) => true,
                })
                .collect();
            let page: Vec<&deja_orchestrator::s3::CorrelationSummary> = matched
                .iter()
                .skip(offset)
                .take(limit)
                .map(|row| **row)
                .collect();
            json_ok(serde_json::json!({
                "recording_id": id,
                "status": "sealed",
                // Everything the recording holds, independent of q/limit/offset:
                // "showing 100 of 455" needs the 455 to stay the recording's.
                "total": cases.len(),
                "matched": matched.len(),
                "max_per_run": deja_orchestrator::scope::max_correlations_per_run(),
                "offset": offset,
                "limit": limit,
                "correlations": page,
            }))
        }
        RecordingCorrelations::Landing { prefix } => {
            // The list needs the sealed index, but the COUNT may already be
            // known: a recording ingested before it could be sealed leaves its
            // correlation count in the catalog. Report it when it is there —
            // "cannot be listed yet" is a much weaker thing to tell someone
            // without the number that says the recording is worth waiting for.
            let total = match require_store(&st) {
                Ok(store) => store
                    .recording_correlation_count(&id)
                    .await
                    .unwrap_or(None)
                    .map(serde_json::Value::from)
                    .unwrap_or(serde_json::Value::Null),
                // No catalog configured is not an answer about the recording.
                Err(_) => serde_json::Value::Null,
            };
            json_ok(serde_json::json!({
                "recording_id": id,
                "status": "landing",
                // Null, never zero: nothing has read this recording yet, so how
                // many correlations it holds is unknown rather than none.
                "total": total,
                "matched": serde_json::Value::Null,
                "max_per_run": deja_orchestrator::scope::max_correlations_per_run(),
                "offset": offset,
                "limit": limit,
                "correlations": serde_json::Value::Null,
                "prefix": spelled.bucket_key(&prefix),
                "detail": "recording has landed but is not sealed yet — its correlations are not \
                           knowable without ingesting it, which the first replay run of it does",
            }))
        }
        // 200, not an error: the recording exists and its size is known. A
        // caller gets the count it would have summed from the rows, and an
        // explicit note that the rows themselves are not available — rather
        // than a 502 about a healthy recording.
        RecordingCorrelations::SealedWithoutIndex { correlations } => json_ok(serde_json::json!({
            "recording_id": id,
            "status": "sealed_without_index",
            // The manifest's own count. Answerable even though the rows are
            // not — and NOT zero, which would report a recording we can prove
            // was sealed as one holding nothing.
            "total": correlations,
            "matched": serde_json::Value::Null,
            "max_per_run": deja_orchestrator::scope::max_correlations_per_run(),
            "cases": Vec::<serde_json::Value>::new(),
            "note": "sealed before the correlation index existed: the manifest knows how many \
                     correlations the seal covered but not which",
        })),
        RecordingCorrelations::Unknown => {
            error_resp(404, &format!("recording {id} is not in {searched}"))
        }
    }
}

/// Compatibility list for existing clients. The dashboard uses the filtered,
/// cursor-paginated `/runs/page` contract instead of interpreting this window
/// as complete history.
const RUN_LIST_LIMIT: i64 = 200;

/// `GET /api/v1/runs` — run list (Postgres-backed; newest first).
///
/// Rows are [`RunSummaryRow`], which carries no `scorecard`. A caller that
/// needs one asks for a single run.
async fn v1_list_runs(State(st): State<AppState>) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.list_run_summaries(RUN_LIST_LIMIT).await {
        Ok(rows) => json_ok_ser(&rows),
        Err(e) => error_resp(500, &format!("list runs: {e}")),
    }
}

#[derive(serde::Deserialize, Default)]
struct RunPageQuery {
    system: Option<String>,
    q: Option<String>,
    /// Only the list's rows with this result; see [`deja_store::RunListResult`].
    result: Option<String>,
    /// With `result`: also main's own runs with it, not only those beside a match.
    #[serde(default)]
    main: bool,
    cursor: Option<String>,
    limit: Option<u16>,
}

fn run_page_cursor(value: Option<&str>) -> Result<Option<deja_store::RunListCursor>, &'static str> {
    let Some(value) = value else { return Ok(None) };
    if value.len() > 1024 {
        return Err("invalid run history cursor");
    }
    let cursor: deja_store::RunListCursor =
        serde_json::from_str(value).map_err(|_| "invalid run history cursor")?;
    if cursor.run_id.is_empty() || cursor.run_id.len() > 256 {
        return Err("invalid run history cursor");
    }
    Ok(Some(cursor))
}

/// Full-history filtering, then a bounded keyset page. The legacy array route
/// stays unchanged for clients that do not know this envelope.
async fn v1_run_page(
    State(st): State<AppState>,
    axum::extract::Query(q): axum::extract::Query<RunPageQuery>,
) -> Response {
    let cursor = match run_page_cursor(q.cursor.as_deref()) {
        Ok(c) => c,
        Err(e) => return error_resp(400, e),
    };
    let system = q.system.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let search = q.q.as_deref().map(str::trim).filter(|s| !s.is_empty());
    if system.is_some_and(|s| s.len() > 256) || search.is_some_and(|s| s.len() > 512) {
        return error_resp(400, "run history filter is too long");
    }
    let filter = match q.result.as_deref().map(deja_store::RunListResult::parse) {
        None => None,
        Some(Some(result)) => Some(deja_store::RunListFilter {
            result,
            with_main: q.main,
        }),
        Some(None) => return error_resp(400, "unknown run result; use review, none or running"),
    };
    let limit = i64::from(q.limit.unwrap_or(50).clamp(1, 100));
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store
        .page_run_summaries(
            deja_orchestrator::default_system(),
            system,
            search,
            filter,
            cursor.as_ref(),
            limit + 1,
        )
        .await
    {
        Ok(mut rows) => {
            let has_more = rows.len() > limit as usize;
            rows.truncate(limit as usize);
            let next_cursor = if has_more {
                rows.last().and_then(|r| {
                    serde_json::to_string(&deja_store::RunListCursor {
                        created_at: r.created_at,
                        run_id: r.run_id.clone(),
                    })
                    .ok()
                })
            } else {
                None
            };
            // A run still moving carries its worker's live stage, as on
            // `GET /runs/{id}`, so the list can say where it is ("queued",
            // "[4/6] seeding sidecar stores") instead of a bare "running".
            // Only unfinished rows read the live file: a finished row's live
            // state adds nothing the row does not already say.
            let rows: Vec<serde_json::Value> = rows
                .iter()
                .map(|row| {
                    let mut body = serde_json::to_value(row).unwrap_or_default();
                    attach_live(&st.root, &row.run_id, &row.state, &mut body);
                    body
                })
                .collect();
            json_ok_ser(&serde_json::json!({ "rows": rows, "next_cursor": next_cursor }))
        }
        Err(e) => error_resp(500, &format!("page runs: {e}")),
    }
}

/// The worker's live file-store snapshot as the `live` sub-object.
/// Add an unfinished run's live stage to its page row as `live`.
fn attach_live(root: &HarnessRoot, run_id: &str, state: &str, body: &mut serde_json::Value) {
    if !matches!(state, "completed" | "failed") {
        if let Ok(live) = runs::get(root, run_id) {
            body["live"] = live_json(&live);
        }
    }
}

fn live_json(live: &Run) -> serde_json::Value {
    serde_json::json!({
        "status": live.status,
        "stage": live.stage,
        "step": live.step,
        "steps_total": live.steps_total,
        "stage_updated_ms": live.stage_updated_ms,
        "failure_reason": live.failure_reason,
        "candidate_image": live.candidate_image,
    })
}

/// `PUT /api/v1/runs/{run_id}/baseline` — re-point a run at another baseline.
///
/// A run names the baseline it is measured against when it is created
/// (`delta_against`). The pipeline that created it may replay the baseline
/// again afterwards — the tape was resealed between the two runs and the
/// delta refused the pair — and nothing could tell deja. The run kept naming
/// the first baseline, so its row stayed refused and the report opened the
/// refused comparison, while the pipeline had already measured it against the
/// second. The re-point says so. The delta is settled again against the new
/// baseline, off this request, exactly as it would be on either run's finish.
///
/// Only a finished run can be re-pointed. The lifecycle holds the record in
/// memory while the run drives and writes it back at every transition, so a
/// re-point mid-run would be written over by the next one and the file and
/// the row would name different baselines. The pipeline re-points after the
/// candidate's finish, which is the one time it is safe.
async fn v1_repoint_baseline(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    run_id: RunId,
    body: axum::body::Bytes,
) -> Response {
    #[derive(serde::Deserialize)]
    struct Repoint {
        delta_against: String,
    }
    let Repoint { delta_against } = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return error_resp(400, &format!("parse body: {e}")),
    };
    let against = match delta_against.parse::<RunId>() {
        Ok(id) => id,
        Err(e) => return error_resp(400, &format!("delta_against: {e}")),
    };
    if against == run_id {
        return error_resp(400, "delta_against: a run is not its own baseline");
    }
    // Everything from the read to the write, or the restore, under one lock:
    // two re-points of one run must not interleave.
    let _serialised = st.repoints.lock().await;

    // The live record, as the ingest path writes it: a run the store has not
    // seen (or no store at all) is still re-pointed where its delta is read.
    let live = match confined(st.root.run_path(&run_id), &st.root.root.join("runs")) {
        Some(path) => match deja_orchestrator::read_json::<Run>(&path) {
            Ok(run) => Some((path, run)),
            Err(e) => return error_resp(500, &format!("read run: {e}")),
        },
        None => None,
    };
    let row = match &st.store {
        Some(store) => match store.get_run(&run_id).await {
            Ok(row) => row,
            Err(e) => return error_resp(500, &format!("get run: {e}")),
        },
        None => None,
    };
    // The record is authoritative for the state, as it is for the baseline.
    let state = match (&live, &row) {
        (Some((_, run)), _) => format!("{:?}", run.status).to_lowercase(),
        (None, Some(row)) => row.state.clone(),
        (None, None) => return error_resp(404, "run not found"),
    };
    if !matches!(state.as_str(), "completed" | "failed") {
        return error_resp(
            409,
            &format!("run is {state}; a baseline can be re-pointed once the run has finished"),
        );
    }
    let baseline_known = confined(st.root.run_path(&against), &st.root.root.join("runs")).is_some()
        || match &st.store {
            Some(store) => match store.get_run(&against).await {
                Ok(row) => row.is_some(),
                Err(e) => return error_resp(500, &format!("get baseline run: {e}")),
            },
            None => false,
        };
    if !baseline_known {
        return error_resp(404, "baseline run not found");
    }

    let previous = live
        .as_ref()
        .and_then(|(_, run)| run.spec.delta_against.clone())
        .or_else(|| {
            row.as_ref()
                .and_then(|row| row.params.get("delta_against"))
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        });
    // The file first, then the row; a row that will not take the change puts
    // the file back, so a refused re-point changes nothing.
    if let Some((path, run)) = &live {
        let mut repointed = run.clone();
        repointed.spec.delta_against = Some(against.to_string());
        if let Err(e) = deja_orchestrator::write_json(path, &repointed) {
            return error_resp(500, &format!("persist run: {e}"));
        }
    }
    if let Some(store) = &st.store {
        if let Err(e) = store.set_run_delta_against(&run_id, &against).await {
            if let Some((path, run)) = &live {
                if let Err(restore) = deja_orchestrator::write_json(path, run) {
                    return error_resp(
                        500,
                        &format!(
                            "re-point run: {e}; and the record could not be put back: {restore}"
                        ),
                    );
                }
            }
            return error_resp(500, &format!("re-point run: {e}"));
        }
        audit_or_say(
            store,
            &actor.0,
            "run.repoint_baseline",
            "run",
            &run_id,
            &serde_json::json!({ "from": previous, "to": against.as_str() }),
        )
        .await;
    }
    // Settled against the new baseline, or left pending until it finishes.
    tokio::spawn(settle_deltas_for(st.clone(), run_id.to_string()));
    json_ok(serde_json::json!({
        "run_id": run_id.as_str(),
        "delta_against": against.as_str(),
        "previous": previous,
    }))
}

/// How many re-runs of one run are looked at: enough to find a live one.
const RERUN_LOOKUP: i64 = 5;

/// What a re-run of a failed run would repeat, or why it would not, and the
/// re-runs it already has. One reading for the report (`GET /runs/{id}`) and
/// the action (`POST /runs/{id}/rerun`), so the button and the endpoint agree.
struct RerunView {
    plan: Result<runs::RerunPlan, String>,
    reruns: Vec<deja_store::RunOutcome>,
}

impl RerunView {
    /// The plan, unless a re-run is already under way or has completed: a
    /// second press starts nothing, it points at the first.
    fn plan(&self) -> Result<&runs::RerunPlan, String> {
        if let Some(live) = self.reruns.iter().find(|r| r.state != "failed") {
            return Err(format!("already re-run as {}", live.run_id));
        }
        self.plan.as_ref().map_err(String::clone)
    }

    fn to_json(&self) -> serde_json::Value {
        let plan = self.plan();
        serde_json::json!({
            "eligible": plan.is_ok(),
            "why": match &plan { Ok(p) => p.cause.to_owned(), Err(why) => why.clone() },
            "baseline": plan.as_ref().ok().and_then(|p| p.baseline.clone()),
            "candidate": plan.as_ref().ok().and_then(|p| p.candidate.clone()),
            "reruns": self.reruns.iter()
                .map(|r| serde_json::json!({ "run_id": r.run_id, "state": r.state }))
                .collect::<Vec<_>>(),
        })
    }
}

fn rerun_side(run: &deja_store::RunOutcome) -> runs::RerunSide {
    runs::RerunSide {
        run_id: run.run_id.clone(),
        failed: run.state == "failed",
        live: !matches!(run.state.as_str(), "completed" | "failed"),
        class: runs::failure_class(run.failure_message()),
    }
}

async fn rerun_view(
    store: &Store,
    row: &deja_store::RunRow,
    params: &deja_orchestrator::RunParams,
) -> Result<RerunView, String> {
    let err = |e: &dyn std::fmt::Display| e.to_string();
    let reruns = store
        .runs_naming("rerun_of", &row.run_id, RERUN_LOOKUP)
        .await
        .map_err(|e| err(&e))?;
    let this = deja_store::RunOutcome {
        run_id: row.run_id.clone(),
        state: row.state.clone(),
        failure: row.failure.clone(),
    };
    // The other run of a pull request's pair: a candidate names its baseline;
    // a baseline is named by its candidate.
    let is_baseline = params.purpose.as_deref() == Some("baseline");
    let partner = if is_baseline {
        let mut candidates = store
            .runs_naming("delta_against", &row.run_id, 2)
            .await
            .map_err(|e| err(&e))?;
        if candidates.len() > 1 {
            let plan = Err(
                "more than one run is measured against this baseline; re-run from \
                            one of their reports"
                    .to_owned(),
            );
            return Ok(RerunView { plan, reruns });
        }
        candidates.pop()
    } else {
        let baseline = match &params.delta_against {
            Some(baseline) => store.run_outcome(baseline).await.map_err(|e| err(&e))?,
            None => None,
        };
        // A failed baseline already re-run (with another of its candidates, or
        // this run's earlier re-run): measure against that, never re-run it twice.
        match baseline {
            Some(b) if b.state == "failed" => store
                .runs_naming("rerun_of", &b.run_id, RERUN_LOOKUP)
                .await
                .map_err(|e| err(&e))?
                .into_iter()
                .find(|r| r.state != "failed")
                .or(Some(b)),
            other => other,
        }
    };
    let plan = runs::rerun_plan(
        &rerun_side(&this),
        is_baseline,
        partner.as_ref().map(rerun_side).as_ref(),
    );
    Ok(RerunView { plan, reruns })
}

/// A run's stored row and request, or the response saying why there is none.
async fn stored_request(
    store: &Store,
    id: &str,
) -> Result<(deja_store::RunRow, deja_orchestrator::RunParams), Response> {
    let row = match store.get_run(id).await {
        Ok(Some(row)) => row,
        Ok(None) => return Err(error_resp(404, &format!("run {id} not found"))),
        Err(e) => return Err(error_resp(500, &format!("get run {id}: {e}"))),
    };
    match deja_orchestrator::RunParams::from_stored(&row.params) {
        Some(mut params) => {
            // The expectation has its own column too; a request without it in
            // `params` still asked for it.
            if params.expectation.is_none() {
                params.expectation = row.expectation.clone();
            }
            Ok((row, params))
        }
        None => Err(error_resp(
            409,
            &format!("run {id} predates recorded requests; there is nothing to repeat"),
        )),
    }
}

/// `POST /api/v1/runs/{run_id}/rerun` — repeat a run that infrastructure
/// failed, with its own parameters: the same candidate, recording, scope,
/// system and pinned boundary policy. Not `/replay`, which replays a pull
/// request's current head on the newest recording.
///
/// Only failures the platform caused are repeated (`runs::failure_class`).
/// A pull request's pair is repeated together when its baseline failed too —
/// which is how infrastructure fails them — and the new candidate is measured
/// against the new baseline. The pull request's GitHub check is the
/// pipeline's: `/acknowledged` on the pull request re-states it from the
/// newest run of its head, which a re-run of that head is.
async fn v1_rerun_run(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    run_id: RunId,
) -> Response {
    let store = match require_store(&st) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    // One re-run decision at a time, in this process: the guard assumes a
    // single orchestrator replica (two overlapping in a rollout could both admit).
    let _one_at_a_time = st.reruns.lock().await;
    let (row, params) = match stored_request(&store, &run_id).await {
        Ok(found) => found,
        Err(resp) => return resp,
    };
    let view = match rerun_view(&store, &row, &params).await {
        Ok(view) => view,
        Err(e) => return error_resp(500, &format!("read the run's pair: {e}")),
    };
    let plan = match view.plan() {
        Ok(plan) => plan.clone(),
        Err(why) => return error_resp(409, &why),
    };
    let request = |id: &str| {
        let (store, params, own) = (store.clone(), params.clone(), id == run_id.as_str());
        let id = id.to_owned();
        async move {
            if own {
                Ok(params)
            } else {
                stored_request(&store, &id).await.map(|(_, params)| params)
            }
        }
    };
    // Every request is read and checked as `POST /runs` checks it before any
    // run starts, so no request that would be refused leaves a pair half re-run.
    // (A store or executor failure after the baseline started still can; logged.)
    let mut requests = Vec::new();
    for old in plan.baseline.iter().chain(plan.candidate.iter()) {
        let params = match request(old).await {
            Ok(params) => params,
            Err(resp) => return resp,
        };
        let mut spec = params.rerun_spec(old);
        if let Err(e) = deja_orchestrator::scope::check_requested_correlations(
            spec.correlation_filter.as_deref(),
        ) {
            return error_resp(409, &format!("run {old}: {e}"));
        }
        if let Some(Err(e)) = spec.delta_against.as_deref().map(str::parse::<RunId>) {
            return error_resp(409, &format!("run {old}: delta_against: {e}"));
        }
        // The pinned rules are repeated only while they are still the active
        // ones: a re-run never brings back an allowance a maintainer withdrew.
        let active = match active_boundary_policy(&st, &spec).await {
            Ok(active) => active,
            Err(resp) => return resp,
        };
        if active.as_ref().map(|p| &p.digest) != spec.boundary_policy.as_ref().map(|p| &p.digest) {
            return error_resp(
                409,
                &format!(
                    "run {old} was admitted under noise rules that are no longer active; \
                     replay the pull request instead"
                ),
            );
        }
        if let Some(against) = &plan.against {
            spec.delta_against = Some(against.clone());
        }
        if let Err(e) = admit_github(&mut spec.clone()) {
            return error_resp(
                409,
                &format!("run {old} names a pull request that would be refused: {e}"),
            );
        }
        requests.push((old.clone(), spec, params.expectation));
    }
    let mut created: Vec<(String, String)> = Vec::new();
    for (old, mut spec, expectation) in requests {
        // The candidate is measured against the baseline re-run with it.
        if plan.baseline.is_some() && plan.candidate.as_ref() == Some(&old) {
            spec.delta_against = created.first().map(|(new, _)| new.clone());
        }
        match admit_run(&st, spec, expectation, &actor.0).await {
            Ok(run) => created.push((run.run_id, old)),
            Err(resp) => {
                if !created.is_empty() {
                    eprintln!(
                        "deja-orchestrator: re-run of {}: {:?} started, but {old} could not be",
                        run_id.as_str(),
                        created
                    );
                }
                return resp;
            }
        }
    }
    let own = created
        .iter()
        .find(|(_, of)| of.as_str() == run_id.as_str())
        .map(|(new, _)| new.clone());
    json_ok(serde_json::json!({
        "run_id": own,
        "runs": created.iter()
            .map(|(new, of)| serde_json::json!({ "run_id": new, "rerun_of": of }))
            .collect::<Vec<_>>(),
    }))
}

/// `GET /api/v1/runs/{id}` — store row + live file-store snapshot merged: the
/// row carries dashboard fields (verdict, expectation, candidate sha, actor),
/// the snapshot carries the worker's live stage/step (file store is the
/// worker's source of truth mid-run). Degrades to the snapshot alone when the
/// store is down, so script polling works file-only too.
async fn v1_get_run(State(st): State<AppState>, id: RunId) -> Response {
    let row = match &st.store {
        Some(store) => match store.get_run(&id).await {
            Ok(row) => row,
            Err(e) => {
                eprintln!(
                    "deja-orchestrator: get run {} from store failed: {}; reading file",
                    id.as_str().escape_debug(),
                    e.to_string().escape_debug()
                );
                None
            }
        },
        None => None,
    };
    let live = runs::get(&st.root, &id).ok();
    // A failed run says whether it can be re-run, and links the re-runs it has.
    let rerun = match (&st.store, &row) {
        (Some(store), Some(row)) if row.state == "failed" => {
            match deja_orchestrator::RunParams::from_stored(&row.params) {
                Some(params) => match rerun_view(store, row, &params).await {
                    Ok(view) => Some(view.to_json()),
                    Err(e) => {
                        eprintln!("deja-orchestrator: re-run of {}: {e}", id.as_str());
                        None
                    }
                },
                None => None,
            }
        }
        _ => None,
    };
    let mut body = match (row, &live) {
        (Some(row), _) => serde_json::to_value(&row).unwrap_or_default(),
        (None, Some(live)) => serde_json::json!({
            "run_id": live.run_id,
            "state": format!("{:?}", live.status).to_lowercase(),
            "recording_id": live.recording_id,
        }),
        (None, None) => return error_resp(404, "run not found"),
    };
    if let Some(live) = &live {
        body["live"] = live_json(live);
    }
    if let Some(rerun) = rerun {
        body["rerun"] = rerun;
    }
    json_ok(body)
}

/// The orchestrator-local path a hydrated artifact of `kind` belongs at (the
/// path the detail endpoints read). None for kinds not served from a file.
fn local_path_for_artifact_kind(
    root: &HarnessRoot,
    run_id: &str,
    kind: &str,
) -> Option<std::path::PathBuf> {
    artifact_kinds::served()
        .find(|served| served.name == kind)
        .map(|served| served.path(root, run_id))
}

/// Default ceiling on the hydrated-artifact cache. `DEJA_ARTIFACT_CACHE_MAX_BYTES`
/// overrides it; `0` disables the sweep entirely.
///
/// Sized well under the state volume so tapes under `recordings/`, run records
/// and the seed work still have room: the cache is the part that grows without
/// anyone deciding to grow it.
const DEFAULT_ARTIFACT_CACHE_MAX_BYTES: u64 = 8 * 1024 * 1024 * 1024;

fn artifact_cache_max_bytes() -> u64 {
    std::env::var("DEJA_ARTIFACT_CACHE_MAX_BYTES")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_ARTIFACT_CACHE_MAX_BYTES)
}

/// Caches the orchestrator derives from hydrated files and rebuilds on a miss.
const DERIVED_CACHES: [&str; 3] = ["behaviour_tree", "delta", "change_coverage"];

/// Where the cache sweep may find a file of `kind` for `run_id`: a hydrated
/// copy, or a cache derived from one. Nothing else is cache.
fn cache_path_for_kind(root: &HarnessRoot, run_id: &str, kind: &str) -> Option<std::path::PathBuf> {
    match kind {
        "behaviour_tree" => Some(root.behaviour_tree_path(run_id)),
        "delta" => Some(root.delta_cache_path(run_id)),
        "change_coverage" => Some(root.change_coverage_path(run_id)),
        "lookup_table" => Some(root.lookup_table_path(run_id)),
        _ => local_path_for_artifact_kind(root, run_id, kind),
    }
}

/// What counts as cache here. Derived caches always do: they are rebuilt on a
/// miss. Hydrated kinds do only where they are copies of stored objects.
fn cache_kinds(local: LocalArtifacts) -> impl Iterator<Item = &'static str> {
    artifact_kinds::served()
        .map(|kind| kind.name)
        .chain(NO_LONGER_HYDRATED)
        .filter(move |_| local == LocalArtifacts::CopiesOfStore)
        .chain(DERIVED_CACHES)
}

/// Kinds that were hydrated once and no longer are. Copies pulled before the
/// change are still on the volume, and nothing will pull them again, so the
/// sweep keeps evicting them.
const NO_LONGER_HYDRATED: [&str; 1] = ["lookup_table"];

/// The directories the cache sweep looks in, asked of `cache_path_for_kind`
/// rather than named here.
fn artifact_cache_dirs(root: &HarnessRoot, local: LocalArtifacts) -> Vec<std::path::PathBuf> {
    let mut dirs: Vec<std::path::PathBuf> = cache_kinds(local)
        .filter_map(|kind| cache_path_for_kind(root, "_probe", kind))
        .filter_map(|path| path.parent().map(std::path::Path::to_path_buf))
        .collect();
    dirs.sort();
    dirs.dedup();
    dirs
}

/// The run whose cache file `path` is, or `None` when it is not one.
///
/// A path is cache only if `cache_path_for_kind` would produce exactly it for
/// some run and kind. Those directories also hold run records, seed
/// certificates, notes and manifests, which are not copies of anything; a
/// directory is not a category.
fn cached_file_run(
    root: &HarnessRoot,
    path: &std::path::Path,
    local: LocalArtifacts,
) -> Option<String> {
    const MARK: &str = "\u{1}";
    let name = path.file_name()?.to_str()?;
    cache_kinds(local).find_map(|kind| {
        let template = cache_path_for_kind(root, MARK, kind)?;
        let (prefix, suffix) = template.file_name()?.to_str()?.split_once(MARK)?;
        let run_id = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
        (cache_path_for_kind(root, run_id, kind).as_deref() == Some(path))
            .then(|| run_id.to_owned())
    })
}

/// What the files in this deployment's artifact directories are. The paths
/// are the same either way; which one applies is decided by the executor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalArtifacts {
    /// k8s: runs publish from the pod to S3, and the orchestrator hydrates
    /// copies of those objects. Evicting one costs a re-download.
    CopiesOfStore,
    /// compose: the lifecycle runs in-process and registers local paths, and
    /// nothing is hydrated. Evicting a hydrated-kind file deletes the artifact.
    OnlyCopies,
}

impl LocalArtifacts {
    fn of(executor: &ExecutorSelection) -> Self {
        match executor {
            ExecutorSelection::K8s(_) => Self::CopiesOfStore,
            ExecutorSelection::Compose => Self::OnlyCopies,
        }
    }
}

/// Delete least-recently-modified hydrated artifacts until the cache is under
/// budget.
///
/// Only files `cached_file_run` recognises for this deployment are counted or
/// deleted. Each is a copy of an `s3://` object that the run's artifact row
/// still points at, or a cache derived from one, so eviction costs a
/// re-download or a rebuild on the next view and loses nothing. Without it the
/// cache only ever grows: `hydrate_run_artifacts` skips a path that already
/// exists and has no counterpart that removes one, so the volume fills in
/// proportion to runs LOOKED AT rather than runs executed.
///
/// `keep` is the run being served right now — evicting its files between the
/// write and the read would turn a view into an empty one.
///
/// Modification time is the ordering key, not access time: `relatime` makes
/// atime unreliable and a hydrated file is written once and then only read.
/// So this is least-recently-HYDRATED, which for a write-once cache is the same
/// order.
fn evict_cached_artifacts(root: &HarnessRoot, keep: &str, local: LocalArtifacts) {
    let budget = artifact_cache_max_bytes();
    if budget == 0 {
        return;
    }
    let mut entries: Vec<(std::time::SystemTime, u64, std::path::PathBuf)> = Vec::new();
    let mut total: u64 = 0;
    for dir in artifact_cache_dirs(root, local) {
        let Ok(listing) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in listing.flatten() {
            let path = entry.path();
            let Some(run_id) = cached_file_run(root, &path, local) else {
                continue;
            };
            // `keep` empty means keep nothing: the boot sweep protects no run.
            if !keep.is_empty() && run_id == keep {
                continue;
            }
            let Ok(meta) = entry.metadata() else { continue };
            if !meta.is_file() {
                continue;
            }
            let Ok(modified) = meta.modified() else {
                continue;
            };
            total = total.saturating_add(meta.len());
            entries.push((modified, meta.len(), path));
        }
    }
    if total <= budget {
        return;
    }
    entries.sort_by_key(|(modified, _, _)| *modified);
    let mut freed: u64 = 0;
    let mut removed = 0_usize;
    for (_, size, path) in entries {
        if total.saturating_sub(freed) <= budget {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            freed = freed.saturating_add(size);
            removed += 1;
        }
    }
    if removed > 0 {
        eprintln!(
            "artifact cache: evicted {removed} file(s), {freed} byte(s); \
             {} of {budget} byte(s) remain",
            total.saturating_sub(freed)
        );
    }
}

/// Pull a run's `s3://` artifacts down to the local paths the detail endpoints
/// read (idempotent — a path already present is left alone). k8s runs publish
/// artifacts to S3 (the pod is ephemeral); this makes them readable on the
/// orchestrator. A failed pull leaves the path absent; the scorecard, calls and
/// http-diffs endpoints then answer through `absent_artifact`, which says the
/// artifact is registered but is not on this host, while `/graph` still reads
/// an absent side as empty. No-op for compose runs — their artifacts are already
/// local and their URIs are filesystem paths, not `s3://`.
///
/// Returns what the run registered, so a reader can tell an artifact that was
/// never published from one that has not arrived, and which of those can be
/// pulled again; `None` without a store.
async fn hydrate_run_artifacts(st: &AppState, run_id: &str) -> Option<Hydrated> {
    let store = st.store.clone()?;
    let arts = store.list_artifacts(run_id).await.ok()?;
    let registered: std::collections::BTreeSet<String> =
        arts.iter().map(|art| art.kind.clone()).collect();
    // Only an artifact that lives in S3 can be fetched a second time. A
    // compose run's artifacts are registered under their local paths: the
    // file on disk IS the artifact, and removing it would remove the only copy.
    let pullable: std::collections::BTreeSet<String> = arts
        .iter()
        .filter(|art| deja_orchestrator::codebundle::parse_s3_uri(&art.uri).is_ok())
        .map(|art| art.kind.clone())
        .collect();
    let root = st.root.clone();
    let run_id = run_id.to_owned();
    let local_files = LocalArtifacts::of(&st.executor);
    // object_store's sync API blocks on its own runtime — run it off the async
    // worker so we never nest block_on inside tokio.
    let _ = tokio::task::spawn_blocking(move || {
        for art in arts {
            let Some(local) = local_path_for_artifact_kind(&root, &run_id, &art.kind) else {
                continue;
            };
            if local.exists() {
                continue; // cached from an earlier view
            }
            let Ok((bucket, key)) = deja_orchestrator::codebundle::parse_s3_uri(&art.uri) else {
                continue; // not an s3:// uri (compose local path) — nothing to pull
            };
            let mut cfg = deja_orchestrator::s3::S3Config::from_env();
            cfg.bucket = bucket;
            match deja_compactor::get_object_decoded(&cfg, &key) {
                Ok(bytes) => {
                    if let Some(parent) = local.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                    // renamed into place: a concurrent view that finds the
                    // path takes it as whole, so it must never see a prefix
                    if let Err(e) = divergence::behaviour_tree::write_atomic(&local, &bytes) {
                        eprintln!("hydrate: write {}: {e}", local.display());
                    }
                }
                Err(e) => eprintln!("hydrate: {} <- {}: {e}", local.display(), art.uri),
            }
        }
        // Sweep AFTER writing, and never the run just written: a view that
        // hydrated its own files and then evicted them would render empty.
        evict_cached_artifacts(&root, &run_id, local_files);
    })
    .await;
    Some(Hydrated {
        registered,
        pullable,
    })
}

/// What a run's artifact registration says: every kind it published, and the
/// subset held in S3 that the orchestrator can pull again.
struct Hydrated {
    registered: std::collections::BTreeSet<String>,
    pullable: std::collections::BTreeSet<String>,
}

/// `GET /api/v1/runs/{id}/scorecard` — serve the scorecard the run published.
///
/// The API does not score. A run whose scorecard is not here gets a refusal
/// naming why; a card built on this host from whatever inputs happened to be
/// lying around would look like a judgement the run never made.
async fn v1_scorecard(State(st): State<AppState>, id: RunId) -> Response {
    hydrate_run_artifacts(&st, &id).await;
    let content = match std::fs::read_to_string(artifact_kinds::SCORECARD.path(&st.root, &id)) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return absent_artifact(&st, &id, artifact_kinds::SCORECARD.name).await;
        }
        Err(e) => return error_resp(500, &format!("scorecard: {e}")),
    };
    let mut card = match serde_json::from_str::<serde_json::Value>(&content) {
        Ok(card) => card,
        Err(e) => {
            return error_resp(
                500,
                &format!("scorecard: the published artifact does not parse: {e}"),
            )
        }
    };
    // A scorer that ingested nothing can only say so; which of the run's
    // dispositions explains it is known here and not there.
    if let Some(reason) = card.pointer_mut("/verdict/reason") {
        if reason.as_str() == Some(divergence::NO_ARTIFACTS_REASON) {
            let (state, failure) = run_disposition(&st, &id).await;
            *reason = serde_json::Value::String(empty_scorecard_reason(
                state.as_deref(),
                failure.as_deref(),
            ));
        }
    }
    json_ok(card)
}

/// The run's state and failure message, preferring the STORE row.
///
/// Order matters and is not arbitrary. The file store is the worker's LIVE
/// snapshot, and on the k8s path it is not where a terminal state lands:
/// `StoreCtx` reports through Postgres or the ingest endpoint and never writes
/// back to `run.json`. The run this was found on still said `resolving` on disk
/// an hour after the row said `failed`, so reading the file first would state
/// the opposite of the truth with full confidence. The file remains the
/// fallback because a compose deployment has no store, and there it is the only
/// record there is.
async fn run_disposition(st: &AppState, id: &str) -> (Option<String>, Option<String>) {
    if let Some(store) = &st.store {
        if let Ok(Some(row)) = store.get_run(id).await {
            let failure = row
                .failure
                .as_ref()
                .and_then(|f| f.get("message"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            return (Some(row.state), failure);
        }
    }
    // The live record, read through the same containment check as every
    // other file the delta handlers open.
    let live: Option<Run> = confined(st.root.run_path(id), &st.root.root.join("runs"))
        .and_then(|path| deja_orchestrator::read_json::<Run>(&path).ok());
    match live {
        Some(run) => (
            serde_json::to_value(run.status)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned)),
            run.failure_reason,
        ),
        None => (None, None),
    }
}

/// Where a run stands, as the one thing both "empty" and "absent" answers name.
enum Disposition<'a> {
    Failed(Option<&'a str>),
    Completed,
    InProgress(&'a str),
    Unknown,
}

impl<'a> Disposition<'a> {
    fn of(state: Option<&'a str>, failure: Option<&'a str>) -> Self {
        match state {
            Some("failed") => Self::Failed(failure),
            Some("completed") => Self::Completed,
            Some(other) => Self::InProgress(other),
            None => Self::Unknown,
        }
    }

    fn named(&self) -> String {
        match self {
            Self::Failed(failure) => format!(
                "the run FAILED — {}",
                failure.unwrap_or("no failure message was recorded against the run")
            ),
            Self::Completed => "the run reports COMPLETED".to_owned(),
            Self::InProgress(state) => format!("the run is still {state}"),
            Self::Unknown => "the run itself could not be read".to_owned(),
        }
    }
}

/// Why a scorecard that judged nothing is empty, said in the run's own terms.
///
/// The scorer is handed the artifacts and nothing else, so the most it can say
/// is that none arrived. Why none arrived is a property of the run: still
/// going, so they may appear; FAILED, so they never will; or COMPLETED having
/// ingested nothing, the loudest, because a run that succeeded without
/// comparing anything is a hole in the pipeline rather than a result.
fn empty_scorecard_reason(state: Option<&str>, failure: Option<&str>) -> String {
    let base = divergence::NO_ARTIFACTS_REASON;
    let disposition = Disposition::of(state, failure);
    let consequence = match disposition {
        Disposition::Failed(_) => {
            "Nothing was compared, so nothing here is evidence about the candidate"
        }
        Disposition::Completed => {
            "A run that finished without ingesting anything has not scored the candidate, \
             and this scorecard must not be read as though it had"
        }
        Disposition::InProgress(_) => {
            "This is a snapshot of a run in progress rather than a verdict on it"
        }
        Disposition::Unknown => "Whether more are coming is therefore unknown, not \"not yet\"",
    };
    format!("{base}: {}. {consequence}", disposition.named())
}

/// How the artifact index accounts for a `kind` this host does not have.
async fn artifact_registration(st: &AppState, id: &str, kind: &str) -> String {
    let listing = match &st.store {
        None => None,
        Some(store) => Some(
            store
                .list_artifacts(id)
                .await
                .map(|arts| arts.into_iter().map(|a| (a.kind, a.uri)).collect())
                .map_err(|e| e.to_string()),
        ),
    };
    describe_registration(listing, kind)
}

/// The index's account of `kind`, from its listing of the run as
/// `(kind, uri)` rows; `None` when the deployment has no store.
fn describe_registration(
    listing: Option<Result<Vec<(String, String)>, String>>,
    kind: &str,
) -> String {
    match listing {
        None => "this deployment has no artifact store, so the run's own files are the only \
                 copy and this one was never written"
            .to_owned(),
        Some(Ok(rows)) => match rows.into_iter().find(|(k, _)| k == kind) {
            Some((_, uri)) => format!(
                "it is registered at {uri} but is not on this host — the pull failed or the \
                 cached copy was evicted; a fault in serving it, not a fact about the run"
            ),
            // The index records uploads, not attempts: a run that never produced
            // this artifact and one whose upload failed look the same from here.
            None => "the run never registered one — whether it was not produced or its \
                     upload failed is not recorded here"
                .to_owned(),
        },
        Some(Err(e)) => format!("the artifact index could not be read ({e})"),
    }
}

/// The one answer every detail endpoint gives for an artifact that is not
/// here: which artifact, what the index says about it, and where the run
/// stands. 404 because the thing asked for does not exist on this host; the
/// body says whether it ever will.
async fn absent_artifact(st: &AppState, id: &str, kind: &str) -> Response {
    let registration = artifact_registration(st, id, kind).await;
    let (state, failure) = run_disposition(st, id).await;
    let disposition = Disposition::of(state.as_deref(), failure.as_deref());
    let consequence = match disposition {
        Disposition::Failed(_) => "It will not arrive; the failure is the answer",
        Disposition::Completed => {
            "A completed run is expected to have published it, so this is a hole in the \
             pipeline, not an empty result"
        }
        Disposition::InProgress(_) => "It may still arrive",
        Disposition::Unknown => "Whether it will arrive is unknown",
    };
    error_resp(
        404,
        &format!(
            "no {kind} artifact for {id}: {registration}; {}. {consequence}",
            disposition.named()
        ),
    )
}

/// A JSON-lines artifact, read so every non-blank line becomes a row or a
/// counted drop. `Ok(None)` is absence; a line that will not parse refuses the
/// whole artifact, because a truncated stream served as a whole one is
/// indistinguishable from a complete answer. Only the rows `keep` accepts are
/// held; every line is still checked.
fn read_jsonl_artifact(
    path: &std::path::Path,
    kind: &str,
    keep: impl Fn(&serde_json::Value) -> bool,
) -> Result<Option<Vec<serde_json::Value>>, String> {
    use std::io::BufRead as _;
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{kind}: {e}")),
    };
    let mut rows = Vec::new();
    let mut read = 0usize;
    let mut unparseable = 0usize;
    for line in std::io::BufReader::new(file).lines() {
        let line = line.map_err(|e| format!("{kind}: {e}"))?;
        if line.trim().is_empty() {
            continue;
        }
        read += 1;
        match serde_json::from_str(&line) {
            Ok(row) if keep(&row) => rows.push(row),
            Ok(_) => {}
            Err(_) => unparseable += 1,
        }
    }
    if unparseable > 0 {
        return Err(format!(
            "{kind}: {unparseable} of {read} lines could not be parsed; refusing to serve a \
             partial artifact as a whole one"
        ));
    }
    Ok(Some(rows))
}

/// Serve a JSON-lines artifact the run published, or name why it is not here.
async fn serve_jsonl_artifact(
    st: &AppState,
    id: &str,
    kind: &artifact_kinds::RunArtifactKind,
    keep: impl Fn(&serde_json::Value) -> bool,
) -> Response {
    hydrate_run_artifacts(st, id).await;
    match read_jsonl_artifact(&kind.path(&st.root, id), kind.name, keep) {
        Ok(Some(rows)) => json_ok(serde_json::Value::Array(rows)),
        Ok(None) => absent_artifact(st, id, kind.name).await,
        Err(e) => error_resp(500, &e),
    }
}

/// `GET /api/v1/runs/{id}/calls` — the per-call divergence ledger (recorded vs
/// observed, classified + located) that backs the interactive diff view, as the
/// run published it. A published empty ledger is a run that made no calls.
async fn v1_calls(State(st): State<AppState>, id: RunId) -> Response {
    serve_jsonl_artifact(&st, &id, &artifact_kinds::CALL_LEDGER, |_| true).await
}

/// `GET /api/v1/runs/{id}/http-diffs` — the kernel's per-request HTTP diffs
/// with field addresses resolved for display. Stored rows/operands and the raw
/// artifact remain untouched; old ambiguous evidence stays inspectable with a
/// reason when its field addresses cannot be recovered.
async fn v1_http_diffs(State(st): State<AppState>, id: RunId) -> Response {
    hydrate_run_artifacts(&st, &id).await;
    match read_jsonl_artifact(
        &artifact_kinds::HTTP_DIFFS.path(&st.root, &id),
        artifact_kinds::HTTP_DIFFS.name,
        |_| true,
    ) {
        Ok(Some(rows)) => match rows
            .into_iter()
            .map(http_diff_display_view)
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(rows) => json_ok(serde_json::Value::Array(rows)),
            Err(why) => error_resp(500, &why),
        },
        Ok(None) => absent_artifact(&st, &id, artifact_kinds::HTTP_DIFFS.name).await,
        Err(why) => error_resp(500, &why),
    }
}

fn http_diff_display_view(mut row: serde_json::Value) -> Result<serde_json::Value, String> {
    let diff: deja_kernel::HttpDiff = serde_json::from_value(row.clone())
        .map_err(|_| "published HTTP diff has an invalid shape".to_owned())?;
    match deja_kernel::addressed_body_diff(&diff) {
        Ok(addressed) => {
            row["body_diff"] = serde_json::to_value(addressed.as_ref())
                .map_err(|_| "response field evidence could not be serialized".to_owned())?;
            row["body_diff_address_version"] = serde_json::json!(1);
        }
        Err(why) => row["body_diff_address_error"] = serde_json::Value::String(why),
    }
    Ok(row)
}

/// `GET /api/v1/runs/{id}/graph` — the record-side and replay-side execution
/// graphs (raw nodes) for the cascade/tree view. The UI builds the tree from
/// node_id/parent_id and hangs boundary events off nodes via graph_node_id
/// (recorded events + the call ledger's observed side). Graph nodes ride the
/// shared `DejaRecord` stream: record-side in the recording tape, replay-side
/// in the run's observed stream.
async fn v1_graph(State(st): State<AppState>, id: RunId) -> Response {
    // k8s: the replay-side observed stream AND the record-side graph nodes both
    // ride S3 artifacts — hydrate pulls them to their local paths. The record
    // side comes from the `record_graph` artifact (span STRUCTURE only, extracted
    // in-pod by the runner) so the sensitive recording tape never reaches the
    // orchestrator; compose runs also produce it, but fall back to the local
    // recording tape for legacy runs that predate the artifact.
    hydrate_run_artifacts(&st, &id).await;
    let read_nodes = |path: std::path::PathBuf| -> Vec<serde_json::Value> {
        let Ok(file) = std::fs::File::open(&path) else {
            return Vec::new();
        };
        std::io::BufRead::lines(std::io::BufReader::new(file))
            .map_while(Result::ok)
            .filter(|line| !line.trim().is_empty())
            .filter_map(
                |line| match serde_json::from_str::<deja::DejaRecord>(&line) {
                    Ok(deja::DejaRecord::GraphNode(node)) => serde_json::to_value(node).ok(),
                    Ok(deja::DejaRecord::BoundaryEvent(_) | deja::DejaRecord::Observed(_)) => None,
                    Err(_) => None,
                },
            )
            .collect()
    };
    // Prefer the `record_graph` artifact (present for k8s post-hydrate and for
    // compose runs); fall back to the local recording tape (older runs / compose
    // before this artifact existed). recording_id comes from the run record.
    //
    // The fallback reads the tape THROUGH the run's scope. It used to take the
    // raw path and return every node in the session, so a run driving three
    // correlations answered this unauthenticated endpoint with the span
    // structure and field values of all 42,310. A scoping refusal is returned as
    // a 500, not swallowed into an empty record side: an empty graph reads as
    // "this run had no cascade", which is a false finding rather than a missing
    // one.
    let mut record = read_nodes(st.root.record_graph_path(&id));
    // The run may have completed WITHOUT a record graph, with the reason left
    // in a note. That is an answer, not an error: return the empty record side
    // with the reason stated, so the view can say "unavailable because …"
    // instead of the caller receiving a 500 from a successful run.
    let mut record_note = std::fs::read_to_string(st.root.record_graph_note_path(&id))
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    if record.is_empty() && record_note.is_none() {
        if let Ok(run) = runs::get(&st.root, &id) {
            let scope = deja_orchestrator::scope::RunScope::of(&run);
            if let Some(rec) = run.recording_id.clone().or(run.spec.recording_id.clone()) {
                match deja_orchestrator::scope::ScopedRecording::open(&st.root, &rec, scope) {
                    Ok(recording) => match recording.graph_nodes() {
                        Ok(nodes) => {
                            record = nodes
                                .into_iter()
                                .filter_map(|n| serde_json::to_value(n).ok())
                                .collect();
                        }
                        // The tape's scoping refusal: same contract as the
                        // extract — an empty record side with its reason
                        // stated, never an empty side pretending to be a
                        // cascade-free run, and never a 500.
                        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                            record_note = Some(format!("record graph unavailable: {e}"));
                        }
                        Err(e) => {
                            return error_resp(500, &format!("scoped record graph: {e}"));
                        }
                    },
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return error_resp(500, &format!("open recording {rec}: {e}")),
                }
            }
        }
    }
    let replay = read_nodes(st.root.observed_path(&id));
    json_ok(serde_json::json!({
        "record": record,
        "replay": replay,
        "record_note": record_note,
    }))
}

/// `GET /api/v1/runs/{id}/change-coverage` — did the replay reach what the
/// candidate changed? Computed on first request from the git host's compare of
/// the candidate against its base branch and the run's own replay graph and
/// call ledger, then cached beside the run. Never an error for a run that
/// cannot be assessed: the body says why, so the report can say "not assessed"
/// instead of a reader receiving a 500 from a successful run.
async fn v1_change_coverage(State(st): State<AppState>, id: RunId) -> Response {
    use deja_orchestrator::change_coverage::{self, Assessment};

    let unavailable = |why: String| json_ok_ser(&Assessment::Unavailable { unavailable: why });

    // The run's own parameters — the live record on compose, the stored row's
    // params on k8s — name the system and the candidate. The live record is
    // read through the same containment check as every other file this
    // handler opens: resolved, and confirmed to lie under the runs directory.
    let live: Option<Run> = confined(st.root.run_path(&id), &st.root.root.join("runs"))
        .and_then(|path| deja_orchestrator::read_json::<Run>(&path).ok());
    let params: Option<deja_orchestrator::RunParams> = match live {
        Some(run) => Some(deja_orchestrator::RunParams::resolved(&run.spec, None)),
        None => match &st.store {
            Some(store) => match store.get_run(&id).await {
                Ok(Some(row)) => serde_json::from_value(row.params).ok(),
                _ => None,
            },
            None => None,
        },
    };
    let Some(params) = params else {
        return error_resp(404, "run not found");
    };

    // The evidence files, and the cache beside them. Each path is resolved and
    // then checked to lie under its own directory before it is opened — the
    // same containment check whatever the id looked like — and the cache is
    // named off the resolved replay-graph path rather than off the id, so no
    // file is ever written to a path the id alone chose.
    hydrate_run_artifacts(&st, &id).await;
    let observed_dir = st.root.root.join("observed");
    let runs_dir = st.root.root.join("runs");
    let Some(observed_path) = confined(st.root.observed_path(&id), &observed_dir) else {
        return unavailable(
            "the run published no replay execution graph, so there is no evidence of what ran"
                .to_owned(),
        );
    };
    let ledger_path = confined(st.root.call_ledger_path(&id), &runs_dir);
    let cache = deja_orchestrator::change_coverage_cache_of(&observed_path);
    if let Ok(cached) = std::fs::read_to_string(&cache) {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(&cached) {
            return json_ok(value);
        }
    }

    let system = params
        .system_under_test
        .clone()
        .unwrap_or_else(|| deja_orchestrator::default_system().to_owned());
    let config = deja_orchestrator::system::system_config(&system);
    let nonempty = |s: String| (!s.trim().is_empty()).then(|| s.trim().to_owned());
    let deployment_default = std::env::var("DEJA_CANDIDATE_REPO").ok();
    let Some(repo) = change_coverage::source_repo_for(
        params.candidate_repo.as_deref(),
        config.source_repo.as_deref(),
        config.is_default,
        deployment_default.as_deref(),
    ) else {
        return unavailable(format!(
            "no source repository is declared for system '{system}': set systems.{system}.source_repo (owner/name) in the deja configuration, or send candidate_repo on the run"
        ));
    };
    let Some(template) = std::env::var("DEJA_CANDIDATE_TARBALL_URL")
        .ok()
        .and_then(nonempty)
    else {
        return unavailable(
            "DEJA_CANDIDATE_TARBALL_URL is not set, so the candidate's source cannot be fetched"
                .to_owned(),
        );
    };
    let sha = match deja_orchestrator::executor::resolve_candidate_image_for(
        &params.candidate_spec,
        &system,
    ) {
        Ok((_, sha)) => sha,
        Err(e) => return unavailable(format!("the candidate does not name a build sha: {e}")),
    };
    let base_ref = config.change_base_ref.clone();

    let computed = tokio::task::spawn_blocking(
        move || -> Result<change_coverage::ChangeCoverage, String> {
            let replay: Vec<deja_core::ExecutionGraphNode> = std::fs::File::open(&observed_path)
                .map(|file| {
                    std::io::BufRead::lines(std::io::BufReader::new(file))
                        .map_while(Result::ok)
                        .filter_map(
                            |line| match serde_json::from_str::<deja::DejaRecord>(&line) {
                                Ok(deja::DejaRecord::GraphNode(node)) => Some(*node),
                                _ => None,
                            },
                        )
                        .collect()
                })
                .map_err(|e| format!("the run's replay graph could not be read: {e}"))?;
            if replay.is_empty() {
                return Err("the run published no replay execution graph, so there is no evidence of what ran".to_owned());
            }
            let calls: Vec<serde_json::Value> = ledger_path
                .and_then(|path| std::fs::read_to_string(path).ok())
                .map(|content| {
                    content
                        .lines()
                        .filter(|l| !l.trim().is_empty())
                        .filter_map(|l| serde_json::from_str(l).ok())
                        .collect()
                })
                .unwrap_or_default();
            let evidence = change_coverage::Evidence::from_graph_and_calls(&replay, &calls);
            let change = change_coverage::fetch_change_set(&repo, &base_ref, &sha, &template)?;
            Ok(change_coverage::assess(&system, &repo, &base_ref, change, &evidence))
        },
    )
    .await;
    let assessment = match computed {
        Ok(Ok(coverage)) => Assessment::Assessed(coverage),
        Ok(Err(why)) => Assessment::Unavailable { unavailable: why },
        Err(e) => Assessment::Unavailable {
            unavailable: format!("assessment task failed: {e}"),
        },
    };
    // Cache only an assessment: a transient failure must not be remembered as
    // the answer.
    if let Assessment::Assessed(_) = &assessment {
        if let Ok(text) = serde_json::to_string(&assessment) {
            let _ = std::fs::write(&cache, text);
        }
    }
    json_ok_ser(&assessment)
}

/// Why a run has no behaviour tree, or a pair of runs no delta. The two kinds
/// are different news: a pending answer clears on its own, so a reader may ask
/// again; a refusal never will, and asking again only hides it.
#[derive(Debug)]
enum Unavailable {
    Pending(String),
    Refused(String),
    /// The two runs read different tapes. A refusal like any other for the
    /// run row, but a data-integrity warning to a reader, so it has its own
    /// kind rather than looking like "not applicable".
    TapeMismatch(String),
}

impl Unavailable {
    fn kind(&self) -> &'static str {
        match self {
            Unavailable::Pending(_) => "pending",
            Unavailable::Refused(_) => "refused",
            Unavailable::TapeMismatch(_) => "tape_mismatch",
        }
    }

    fn reason(&self) -> &str {
        let (Unavailable::Pending(why)
        | Unavailable::Refused(why)
        | Unavailable::TapeMismatch(why)) = self;
        why
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({ "unavailable": self.reason(), "unavailable_kind": self.kind() })
    }
}

/// A file a tree is built from that could not be read whole.
enum ReadFailure {
    Missing(std::path::PathBuf),
    InvalidComparison(String),
    Unparsable {
        path: std::path::PathBuf,
        line: usize,
    },
}

/// Every line of `path` as a `T`, or the first line that is not one. A
/// dropped line would build a short tree that reads as a whole one.
fn read_jsonl_strict<T: serde::de::DeserializeOwned>(
    path: &std::path::Path,
) -> Result<Vec<T>, ReadFailure> {
    let text =
        std::fs::read_to_string(path).map_err(|_| ReadFailure::Missing(path.to_path_buf()))?;
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(i, line)| {
            serde_json::from_str(line).map_err(|_| ReadFailure::Unparsable {
                path: path.to_path_buf(),
                line: i + 1,
            })
        })
        .collect()
}

/// The files a run's tree is read from, each resolved under its own directory.
struct TreeSources {
    ledger: std::path::PathBuf,
    diffs: Option<std::path::PathBuf>,
    scorecard: Option<std::path::PathBuf>,
    observed: Option<std::path::PathBuf>,
    cache: std::path::PathBuf,
}

/// Resolve a run's tree sources, or say why they are not all there. A source
/// the run registered but that is not on disk has not arrived yet; one it
/// never registered after it finished will never exist.
fn tree_sources(
    st: &AppState,
    id: &str,
    registered: Option<&std::collections::BTreeSet<String>>,
    state: Option<&str>,
) -> Result<TreeSources, Unavailable> {
    let absent = |kind: &str, what: &str| {
        match state {
        _ if registered.is_some_and(|r| r.contains(kind)) => Unavailable::Pending(format!(
            "run {id}'s {what} is published but has not reached the orchestrator yet"
        )),
        Some("completed" | "failed") => Unavailable::Refused(format!(
            "run {id} finished without publishing its {what}, so it was never scored and has no behaviour to compare"
        )),
        Some(state) => Unavailable::Pending(format!(
            "run {id} is still {state}; its {what} is published when it finishes"
        )),
        None => Unavailable::Refused(format!("run {id} could not be read")),
    }
    };
    let root = &st.root;
    let ledger = confined(root.call_ledger_path(id), &root.root.join("runs"))
        .ok_or_else(|| absent(artifact_kinds::CALL_LEDGER.name, "call ledger"))?;
    let diffs = confined(root.http_diff_path(id), &root.root.join("http-diffs"));
    if diffs.is_none() && registered.is_some_and(|r| r.contains(artifact_kinds::HTTP_DIFFS.name)) {
        return Err(absent(artifact_kinds::HTTP_DIFFS.name, "http diffs"));
    }
    let scorecard = confined(root.scorecard_path(id), &root.root.join("runs"));
    if scorecard.is_none() && registered.is_some_and(|r| r.contains(artifact_kinds::SCORECARD.name))
    {
        return Err(absent(artifact_kinds::SCORECARD.name, "scorecard"));
    }
    let observed = confined(root.observed_path(id), &root.root.join("observed"));
    if observed.is_none() && registered.is_some_and(|r| r.contains(artifact_kinds::OBSERVED.name)) {
        return Err(absent(artifact_kinds::OBSERVED.name, "observed stream"));
    }
    // beside the ledger it is built from, named off the confined ledger path:
    // `<run>.call-ledger.jsonl` → `<run>.call-ledger.behaviour-tree.jsonl`
    let cache = deja_orchestrator::behaviour_tree_cache_of(&ledger);
    Ok(TreeSources {
        ledger,
        diffs,
        scorecard,
        observed,
        cache,
    })
}

/// The cached tree when it is current, else one built strictly from its
/// sources and cached. Nothing short is ever built, so nothing short is
/// ever cached.
fn read_or_build_tree(
    id: &str,
    sources: &TreeSources,
    policy_digest: Option<&str>,
    requested_mode: Option<divergence::behaviour_tree::HttpComparisonMode>,
) -> Result<divergence::behaviour_tree::BehaviourTree, ReadFailure> {
    use divergence::behaviour_tree::{self, BehaviourTree};

    let diffs: Vec<deja_kernel::HttpDiff> = match &sources.diffs {
        Some(path) => read_jsonl_strict(path)?,
        None => Vec::new(),
    };
    let scorecard: Option<divergence::Scorecard> = sources
        .scorecard
        .as_ref()
        .map(|path| {
            let text =
                std::fs::read_to_string(path).map_err(|_| ReadFailure::Missing(path.clone()))?;
            serde_json::from_str(&text).map_err(|_| ReadFailure::Unparsable {
                path: path.clone(),
                line: 1,
            })
        })
        .transpose()?;
    let mode = behaviour_tree::http_comparison_mode(id, &diffs, scorecard.as_ref())
        .map_err(ReadFailure::InvalidComparison)?;
    let project = |mut tree: BehaviourTree| {
        if let Some(requested) =
            requested_mode.filter(|requested| *requested != tree.http_comparison_mode)
        {
            behaviour_tree::project_http(&mut tree, &diffs, scorecard.as_ref(), requested)
                .map_err(ReadFailure::InvalidComparison)?;
        }
        Ok(tree)
    };
    if let Some(tree) = std::fs::read_to_string(&sources.cache)
        .ok()
        .and_then(|t| BehaviourTree::from_jsonl(&t))
        .filter(|t| {
            t.canon_version == behaviour_tree::CANON_VERSION
                && t.policy_digest.as_deref() == policy_digest
                && t.http_comparison_mode == mode
                && t.run_id == id
        })
    {
        return project(tree);
    }
    let rows: Vec<divergence::ledger::CallRecord> = read_jsonl_strict(&sources.ledger)?;
    let event_schema_versions = match &sources.observed {
        Some(path) => behaviour_tree::event_schema_versions(
            &std::fs::read_to_string(path).map_err(|_| ReadFailure::Missing(path.clone()))?,
        ),
        None => Default::default(),
    };
    let mut tree = behaviour_tree::build_with_scorecard(id, &rows, &diffs, scorecard.as_ref())
        .map_err(ReadFailure::InvalidComparison)?;
    tree.policy_digest = policy_digest.map(str::to_owned);
    tree.event_schema_versions = event_schema_versions;
    // renamed into place, so a concurrent reader never sees a prefix
    let _ = tree.write_atomic(&sources.cache);
    project(tree)
}

/// A run's behaviour tree: read from the cache beside its ledger when one is
/// there, else built from the ledger, the http diffs and the observed stream,
/// and cached. `Err` says whether one can still appear.
///
/// Every file is opened through a path that was resolved and confirmed to lie
/// under its own directory, and the cache is named off the resolved ledger
/// path rather than off the id, so no file is read or written at a path the
/// id alone chose.
///
/// A hydrated file that cannot be read whole (evicted by the cache sweep
/// between hydration and read, or left torn by an older writer) is removed
/// and fetched once more before the answer is given — only when the run
/// holds that artifact in S3. A file that is the artifact's only copy is
/// never removed.
async fn behaviour_tree_for(
    st: &AppState,
    id: &str,
) -> Result<divergence::behaviour_tree::BehaviourTree, Unavailable> {
    behaviour_tree_for_mode(st, id, None).await
}

async fn behaviour_tree_for_mode(
    st: &AppState,
    id: &str,
    requested_mode: Option<divergence::behaviour_tree::HttpComparisonMode>,
) -> Result<divergence::behaviour_tree::BehaviourTree, Unavailable> {
    let (state, _) = run_disposition(st, id).await;
    let params = run_params_read(st, id)
        .await
        .map_err(Unavailable::Refused)?
        .ok_or_else(|| Unavailable::Refused(format!("run {id} has no stored policy provenance")))?;
    if let Some(snapshot) = &params.boundary_policy {
        snapshot
            .validate()
            .map_err(|why| Unavailable::Refused(format!("run {id} has invalid policy: {why}")))?;
    }
    let policy_digest = params.boundary_policy.map(|snapshot| snapshot.digest);
    let mut refetched = false;
    loop {
        let hydrated = hydrate_run_artifacts(st, id).await;
        let sources = tree_sources(
            st,
            id,
            hydrated.as_ref().map(|h| &h.registered),
            state.as_deref(),
        )?;
        let kind_of = {
            let (ledger, diffs, observed, scorecard) = (
                sources.ledger.clone(),
                sources.diffs.clone(),
                sources.observed.clone(),
                sources.scorecard.clone(),
            );
            move |path: &std::path::Path| -> &'static str {
                if path == ledger {
                    artifact_kinds::CALL_LEDGER.name
                } else if diffs.as_deref() == Some(path) {
                    artifact_kinds::HTTP_DIFFS.name
                } else if observed.as_deref() == Some(path) {
                    artifact_kinds::OBSERVED.name
                } else if scorecard.as_deref() == Some(path) {
                    artifact_kinds::SCORECARD.name
                } else {
                    ""
                }
            }
        };
        let run = id.to_owned();
        let policy = policy_digest.clone();
        let read = tokio::task::spawn_blocking(move || {
            read_or_build_tree(&run, &sources, policy.as_deref(), requested_mode)
        })
        .await
        .map_err(|e| Unavailable::Pending(format!("build behaviour tree of run {id}: {e}")))?;
        let failure = match read {
            Ok(tree) => return Ok(tree),
            Err(failure) => failure,
        };
        let path = match &failure {
            ReadFailure::Missing(path) | ReadFailure::Unparsable { path, .. } => path.clone(),
            ReadFailure::InvalidComparison(why) => {
                return Err(Unavailable::Refused(format!("run {id}: {why}")))
            }
        };
        let pullable = hydrated
            .as_ref()
            .is_some_and(|h| h.pullable.contains(kind_of(&path)));
        if pullable && !refetched {
            let _ = std::fs::remove_file(&path);
            refetched = true;
            continue;
        }
        return Err(match failure {
            ReadFailure::Missing(path) if pullable => Unavailable::Pending(format!(
                "{} went missing while run {id}'s tree was read; it is fetched again on the next request",
                path.display()
            )),
            ReadFailure::Missing(path) => Unavailable::Refused(format!(
                "{} is not on this orchestrator and the run holds no copy to fetch, so run {id} has no behaviour to compare",
                path.display()
            )),
            ReadFailure::Unparsable { path, line } => Unavailable::Refused(format!(
                "line {line} of {} does not parse, so run {id}'s published artifact is not whole",
                path.display()
            )),
            ReadFailure::InvalidComparison(why) => Unavailable::Refused(why),
        });
    }
}

/// `GET /api/v1/runs/{id}/tree` — the run as a behaviour tree: every address
/// the tape holds, with whether the run reproduced it and, when not, a hash of
/// what it produced. `{unavailable, unavailable_kind}` when there is none.
async fn v1_tree(State(st): State<AppState>, id: RunId) -> Response {
    match behaviour_tree_for(&st, &id).await {
        Ok(tree) => json_ok_ser(&tree),
        Err(why) => json_ok(why.to_json()),
    }
}

#[derive(serde::Deserialize)]
struct DeltaQuery {
    /// The run to measure against: the baseline `M`. The path's run is `Y`.
    against: Option<String>,
}

/// `GET /api/v1/runs/{id}/delta?against={run}` — what this run changed
/// relative to another run of the same tape, three-way against the tape.
/// Both runs' tape-relative verdicts ride along so a reader sees the two
/// verdicts side by side. `{unavailable, unavailable_kind}` names why no
/// delta can be computed, and whether one still can be: `pending` while a
/// side is still being scored, `refused` for a pairing that never will.
async fn v1_delta(
    State(st): State<AppState>,
    id: RunId,
    axum::extract::Query(q): axum::extract::Query<DeltaQuery>,
) -> Response {
    match requested_delta(&st, &id, q.against.as_deref()).await {
        Ok((_, body)) => json_ok(body),
        Err(why) => json_ok(why.to_json()),
    }
}

/// The delta a request for run `id` asks for, and the baseline it is against.
async fn requested_delta(
    st: &AppState,
    id: &RunId,
    against: Option<&str>,
) -> Result<(RunId, serde_json::Value), Unavailable> {
    let refused = |why: String| Err(Unavailable::Refused(why));
    let y_params = run_params_for(st, id).await;
    let declared = y_params.as_ref().and_then(|p| p.delta_against.clone());
    // The query names the baseline; without one, the run's own record does,
    // when the pipeline that created it said what to measure it against.
    let named = against
        .map(str::trim)
        .filter(|a| !a.is_empty())
        .map(str::to_owned)
        .or_else(|| declared.clone());
    let against = match named {
        None => {
            return refused(
                "no baseline run named: pass ?against=<run id> of a run on the same tape, or create the run with delta_against"
                    .to_owned(),
            )
        }
        Some(raw) => match raw.parse::<RunId>() {
            Ok(id) => id,
            Err(e) => return refused(format!("against is not a run id: {e}")),
        },
    };
    if *against == **id {
        return refused("a run measured against itself has no delta".to_owned());
    }
    // The run's OWN delta — against the baseline it was created with — is
    // cached beside its ledger and its verdict is written to the run row.
    // Any other pairing is computed on the spot and kept nowhere.
    let body = if declared.as_deref() == Some(&*against) {
        delta_for_run(st, id, &against).await?
    } else {
        // The run's own delta is overlaid in delta_for_run; a pairing named
        // by the query is overlaid here, as it is kept nowhere.
        let mut body = delta_between(st, id, &against).await?;
        overlay_acknowledgements(st, id, &mut body).await;
        body
    };
    Ok((against, body))
}

#[derive(serde::Deserialize)]
struct DeltaCallsQuery {
    against: Option<String>,
    /// Whose calls: the run's own unless `m`, the baseline's.
    #[serde(default)]
    side: DeltaSide,
}

#[derive(Clone, Copy, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum DeltaSide {
    M,
    #[default]
    Y,
}

/// `GET /api/v1/runs/{id}/delta/calls?against={run}&side={y|m}` — the rows of
/// one side's `/calls` ledger at the addresses the delta charges to this run,
/// so a reader of the change need not download every call the run made. A row
/// is kept for any charged address it COULD be at (span paths are not
/// compared), so an address that is ambiguous in the whole ledger stays
/// ambiguous here. Without a delta there is no such list, and 404 says why.
async fn v1_delta_calls(
    State(st): State<AppState>,
    id: RunId,
    axum::extract::Query(q): axum::extract::Query<DeltaCallsQuery>,
) -> Response {
    use divergence::{behaviour_tree::Address, delta::Row};

    let (against, mut body) = match requested_delta(&st, &id, q.against.as_deref()).await {
        Ok(delta) => delta,
        Err(why) => return error_resp(404, why.reason()),
    };
    let rows: Vec<Row> = match serde_json::from_value(body["rows"].take()) {
        Ok(rows) => rows,
        Err(e) => return error_resp(500, &format!("the delta's rows would not decode: {e}")),
    };
    let charged: std::collections::HashSet<(&str, &str, &str, Option<u64>)> = rows
        .iter()
        .filter(|row| row.bucket.charges_y())
        .filter_map(|row| match &row.address {
            Address::Call {
                correlation,
                boundary,
                operation,
                recorded_event,
                ..
            } => Some((
                correlation.as_str(),
                boundary.as_str(),
                operation.as_str(),
                *recorded_event,
            )),
            Address::Status { .. } | Address::Body { .. } => None,
        })
        .collect();
    let run = match q.side {
        DeltaSide::M => &against,
        DeltaSide::Y => &id,
    };
    serve_jsonl_artifact(&st, run, &artifact_kinds::CALL_LEDGER, |call| {
        let text = |key: &str| call[key].as_str().unwrap_or_default();
        charged.contains(&(
            text("correlation_id"),
            text("boundary"),
            text("method_name"),
            call["source_event_global_sequence"].as_u64(),
        ))
    })
    .await
}

/// The delta of `y` against `m`: both trees, the three-way, and both sides'
/// tape verdicts. `Err` says why there is none, and whether there can be.
async fn delta_between(
    st: &AppState,
    y_id: &str,
    m_id: &str,
) -> Result<serde_json::Value, Unavailable> {
    let y_params = run_params_for(st, y_id).await;
    let m_params = run_params_for(st, m_id).await;
    let tape = |p: &Option<deja_orchestrator::RunParams>| {
        p.as_ref()
            .and_then(|p| p.recording_group.clone().or_else(|| p.recording_id.clone()))
    };
    if let (Some(y_tape), Some(m_tape)) = (tape(&y_params), tape(&m_params)) {
        if y_tape != m_tape {
            return Err(Unavailable::TapeMismatch(format!(
                "the runs drove different tapes ({y_tape} and {m_tape}); a delta only holds between runs of one tape"
            )));
        }
    }
    // One name is not one tape: a recording re-seals as it grows, so two runs
    // of one group can have read different content. What each run actually
    // read decides, and a run whose tape cannot be read refuses rather than
    // passing unchecked.
    if st.store.is_none() {
        return Err(Unavailable::Refused(
            "a delta needs the run store to read what each run's ingest report says it scored"
                .to_owned(),
        ));
    }
    let y_report = tape_report(st, y_id).await?;
    let m_report = tape_report(st, m_id).await?;
    let refuse = |why: String| {
        Unavailable::TapeMismatch(format!(
            "{why}; a delta only holds between runs of one tape"
        ))
    };
    divergence::tape::same_tape(y_id, Some(&y_report), m_id, Some(&m_report)).map_err(refuse)?;
    let mut y = behaviour_tree_for(st, y_id).await?;
    let mut m = behaviour_tree_for(st, m_id).await?;
    if m.http_comparison_mode != y.http_comparison_mode {
        use divergence::behaviour_tree::HttpComparisonMode;
        if m.http_comparison_mode != HttpComparisonMode::Legacy {
            m = behaviour_tree_for_mode(st, m_id, Some(HttpComparisonMode::Legacy)).await?;
        }
        if y.http_comparison_mode != HttpComparisonMode::Legacy {
            y = behaviour_tree_for_mode(st, y_id, Some(HttpComparisonMode::Legacy)).await?;
        }
    }
    let delta = divergence::delta::three_way(&m, &y).map_err(Unavailable::Refused)?;
    let verdict_of = |run: &str| -> serde_json::Value {
        confined(st.root.scorecard_path(run), &st.root.root.join("runs"))
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|c| serde_json::from_str::<serde_json::Value>(&c).ok())
            .and_then(|v| v.get("verdict").cloned())
            .unwrap_or(serde_json::Value::Null)
    };
    let candidate_of = |p: &Option<deja_orchestrator::RunParams>| {
        p.as_ref()
            .map(|p| serde_json::to_value(&p.candidate_spec).unwrap_or_default())
    };
    let mut body = serde_json::to_value(&delta).unwrap_or_default();
    // Cache-only marker distinguishes this final v6 computation from v6
    // documents produced by a superseded draft; no Delta API field is needed.
    body["semantic_revision"] = serde_json::json!(1);
    // Recorded in the body so a cached copy shows it passed the check.
    divergence::tape::record_tape_check(&mut body, y_id, Some(&y_report), m_id, Some(&m_report))
        .map_err(refuse)?;
    body["tape"] = serde_json::json!(tape(&y_params).or_else(|| tape(&m_params)));
    body["sides"] = serde_json::json!({
        "m": { "run": m_id, "tape_verdict": verdict_of(m_id), "candidate": candidate_of(&m_params) },
        "y": { "run": y_id, "tape_verdict": verdict_of(y_id), "candidate": candidate_of(&y_params) },
    });
    Ok(body)
}

/// The run row's word for a delta result: `pass` or `fail` once computed,
/// else the kind of unavailability, so a reader of the row can tell a delta
/// still coming from one that never will.
fn delta_verdict_word(result: Result<&serde_json::Value, &Unavailable>) -> &'static str {
    match result {
        // The effective verdict, once acknowledgements are counted, is what
        // the row says; a body the overlay has not seen falls back to the
        // pure three-way.
        Ok(body) => match body.pointer("/verdict/effective").and_then(|v| v.as_str()) {
            Some("pass") => "pass",
            Some("acknowledged") => "acknowledged",
            Some("fail") => "fail",
            // The acknowledgements could not be laid over the delta: the
            // row must not say pass or fail on a bare comparison that was
            // never a decision, so it says it does not know.
            _ if body
                .pointer("/verdict/overlay_failure")
                .is_some_and(|v| v.is_string()) =>
            {
                "unknown"
            }
            _ => match body.pointer("/verdict/pass").and_then(|v| v.as_bool()) {
                Some(true) => "pass",
                Some(false) => "fail",
                None => "refused",
            },
        },
        // The run row keeps its four words; a tape mismatch is a refusal there.
        Err(Unavailable::TapeMismatch(_)) => "refused",
        Err(why) => why.kind(),
    }
}

/// The run's own delta, against the baseline named in its params: served
/// from the cache beside its ledger when that holds the current answer,
/// else computed, cached, and its verdict written to the run row. The cache
/// is named off the confined ledger path, and read and written off the async
/// worker, as the tree cache is. Only a computed delta is cached.
async fn delta_for_run(
    st: &AppState,
    y_id: &str,
    m_id: &str,
) -> Result<serde_json::Value, Unavailable> {
    use divergence::behaviour_tree::CANON_VERSION;

    let runs_dir = st.root.root.join("runs");
    let cache = confined(st.root.call_ledger_path(y_id), &runs_dir)
        .map(|ledger| deja_orchestrator::delta_cache_of(&ledger));
    if let Some(cache) = cache.clone() {
        let (y, m) = (y_id.to_owned(), m_id.to_owned());
        let cached = tokio::task::spawn_blocking(move || -> Option<serde_json::Value> {
            let doc: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&cache).ok()?).ok()?;
            divergence::delta::cached_is_current(&doc, &y, &m, CANON_VERSION).then_some(doc)
        })
        .await
        .ok()
        .flatten();
        if let Some(mut doc) = cached {
            // The cache holds the pure three-way; the acknowledgements are laid
            // over it on every read, so a confirmation shows at once.
            overlay_acknowledgements(st, y_id, &mut doc).await;
            // The row is settled from the cache too: a column that was reset,
            // or never written because the store was away, catches up on the
            // next view rather than waiting for a recomputation.
            record_delta_verdict(st, y_id, m_id, Ok(&doc)).await;
            return Ok(doc);
        }
    }
    let computed = delta_between(st, y_id, m_id).await;
    // Cached before the overlay: the cache is a function of the two trees
    // alone, and never of who has acknowledged what since.
    if let (Ok(body), Some(cache)) = (&computed, cache) {
        let text = body.to_string();
        let _ = tokio::task::spawn_blocking(move || {
            divergence::behaviour_tree::write_atomic(&cache, text.as_bytes())
        })
        .await;
    }
    let computed = match computed {
        Ok(mut body) => {
            overlay_acknowledgements(st, y_id, &mut body).await;
            Ok(body)
        }
        Err(why) => Err(why),
    };
    record_delta_verdict(st, y_id, m_id, computed.as_ref()).await;
    computed
}

/// The run row's delta verdict, from a computed delta or the reason there is
/// none. Idempotent; the newest answer wins — for the baseline it was computed
/// against. A verdict against another run than the row names (a comparison
/// the report asked for by hand, or a settlement the run was re-pointed out
/// from under) is not the row's verdict, and lands nowhere.
async fn record_delta_verdict(
    st: &AppState,
    y_id: &str,
    m_id: &str,
    computed: Result<&serde_json::Value, &Unavailable>,
) {
    if let Some(store) = &st.store {
        match store
            .set_delta_verdict(y_id, m_id, delta_verdict_word(computed))
            .await
        {
            Ok(true) => {}
            Ok(false) => eprintln!(
                "deja-orchestrator: delta verdict for {y_id} against {m_id} not recorded: the run names another baseline"
            ),
            Err(e) => {
                eprintln!("deja-orchestrator: delta verdict store write failed for {y_id}: {e}")
            }
        }
    }
}

/// Whether ingesting `ev` settles deltas. A run's finish, not its result: the
/// runner reports the result BEFORE it publishes the ledger and diffs a tree
/// is read from, and finishes after.
fn settles_deltas(ev: &deja_orchestrator::lifecycle::store_ctx::RunEvent) -> bool {
    use deja_orchestrator::lifecycle::store_ctx::RunEvent;
    matches!(ev, RunEvent::Finish { .. })
}

/// Settle deltas when a run finishes, which is after it has published
/// everything a tree is read from: the run's own delta, if it names a
/// baseline, and the delta of every run that names THIS run as its
/// baseline. Best-effort and off the ingest path; a delta whose other side
/// is still running is left pending and settled when that side finishes.
async fn settle_deltas_for(st: AppState, run_id: String) {
    if let Some(against) = run_params_for(&st, &run_id)
        .await
        .and_then(|p| p.delta_against)
    {
        let _ = delta_for_run(&st, &run_id, &against).await;
    }
    let Some(store) = st.store.clone() else {
        return;
    };
    let Ok(dependents) = store.runs_measured_against(&run_id).await else {
        return;
    };
    for dependent in dependents {
        let _ = delta_for_run(&st, &dependent, &run_id).await;
    }
}

// ---------------------------------------------------------------------------
// Acknowledgements: a divergence a pull request introduces, accepted as
// intended. The model and the overlay live in divergence::acknowledgement;
// this is their store and their HTTP.
// ---------------------------------------------------------------------------

fn acknowledgement_from_row(
    r: &deja_store::AcknowledgementRow,
) -> Option<divergence::acknowledgement::Acknowledgement> {
    use divergence::acknowledgement::{Acknowledgement, Key};
    let lane = match &r.lane {
        Some(v) if !v.is_null() => Some(serde_json::from_value(v.clone()).ok()?),
        _ => None,
    };
    let pattern = serde_json::from_value(r.pattern.clone()).ok()?;
    Some(Acknowledgement {
        id: r.id,
        key: Key { lane, pattern },
        change_id: r.change_id.clone(),
        value_hash: r.value_hash.clone(),
        note: r.note.clone(),
        proposed_by: r.proposed_by.clone(),
        acknowledged_by: r.acknowledged_by.clone(),
        withdrawn: r.withdrawn_at.is_some(),
        proposed_by_sub: r.proposed_by_sub.clone(),
        acknowledged_by_sub: r.acknowledged_by_sub.clone(),
    })
}

/// The pull request a run was created for, as its params say: `Ok(None)`
/// when it names none, `Err` when that could not be told.
async fn github_of(
    st: &AppState,
    id: &str,
) -> Result<Option<deja_orchestrator::GithubRef>, String> {
    run_params_read(st, id)
        .await
        .map(|p| p.and_then(|p| p.github))
}

/// The pull request's acknowledgements as the overlay reads them, and how
/// many rows would not decode: a row written under an older shape of the
/// pattern or the lane. Those are not applied; the count is shown, so a
/// history that says "confirmed" beside a delta that says "uncovered" has
/// a number explaining the gap.
fn decode_acknowledgements(
    rows: &[deja_store::AcknowledgementRow],
) -> (Vec<divergence::acknowledgement::Acknowledgement>, usize) {
    let acks: Vec<_> = rows.iter().filter_map(acknowledgement_from_row).collect();
    let unread = rows.len() - acks.len();
    (acks, unread)
}

fn pr_number_i64(gh: &deja_orchestrator::GithubRef) -> Option<i64> {
    i64::try_from(gh.pr_number).ok()
}

/// Lay the pull request's acknowledgements over `body`, a delta of `y_id`,
/// and settle its effective verdict. A run that names no pull request leaves
/// the body as the pure three-way, whose verdict then has no `effective` and
/// reads as pass or fail: the normal case, which the acknowledge page
/// explains. When the run does name one and the overlay still cannot
/// happen — the store is away, its rows would not read, the delta would not
/// decode — the verdict says so in `overlay_failure`, so the bare comparison
/// is never mistaken for a decision.
async fn overlay_acknowledgements(st: &AppState, y_id: &str, body: &mut serde_json::Value) {
    use serde::Deserialize as _;

    let failed = |body: &mut serde_json::Value, why: String| {
        eprintln!("deja-orchestrator: acknowledgements not applied to {y_id}: {why}");
        body["verdict"]["overlay_failure"] = serde_json::Value::String(why);
    };
    // "Names no pull request" and "could not tell" are two answers: the
    // first is the normal case, the second a failure the verdict carries.
    let gh = match github_of(st, y_id).await {
        Ok(Some(gh)) => gh,
        Ok(None) => return,
        Err(e) => return failed(body, e),
    };
    let Some(pr) = pr_number_i64(&gh) else {
        return failed(body, "pr_number is out of range".to_owned());
    };
    let Some(store) = &st.store else {
        return failed(body, "the store is away".to_owned());
    };
    let rows = match store.acknowledgements_for_pull_request(&gh.repo, pr).await {
        Ok(rows) => rows,
        Err(e) => return failed(body, format!("the acknowledgements could not be read: {e}")),
    };
    let (acks, unread) = decode_acknowledgements(&rows);
    if unread > 0 {
        eprintln!(
            "deja-orchestrator: {unread} of {} acknowledgements of {}#{} could not be decoded and were not applied to {y_id}",
            rows.len(),
            gh.repo,
            gh.pr_number
        );
    }
    // Decoded from a borrow: the body is several megabytes on a large delta,
    // and a copy per read is what this process has been killed for before.
    let mut delta = match divergence::delta::Delta::deserialize(&*body) {
        Ok(d) => d,
        Err(e) => return failed(body, format!("the cached delta would not decode: {e}")),
    };
    // With sign-in on, only a signed-in confirmation counts: a decision from
    // before it would otherwise pass the gate for as long as the change id
    // held, however it had been given.
    divergence::acknowledgement::apply(
        &mut delta,
        &acks,
        gh.change_id.as_deref(),
        st.auth.enabled(),
    );
    delta.verdict.unread_acknowledgements = unread;
    body["rows"] = serde_json::to_value(&delta.rows).unwrap_or_default();
    body["verdict"] = serde_json::to_value(&delta.verdict).unwrap_or_default();
}

/// Whether `actor` may confirm a proposal by `proposer`: a second person,
/// and only that until sign-in gives deja a maintainers list to check
/// against. Names are compared trimmed and case-insensitively, since they
/// are typed.
fn may_confirm(proposer: &str, actor: &str) -> bool {
    !proposer.trim().eq_ignore_ascii_case(actor.trim())
}

/// Why a confirmation is refused, in the words the person sees.
fn confirm_refusal(
    cfg: &deja_orchestrator::auth::AuthConfig,
    proposer: &str,
    proposer_sub: Option<&str>,
    actor: &str,
    actor_sub: Option<&str>,
) -> Option<&'static str> {
    if !cfg.enabled {
        return (!may_confirm(proposer, actor))
            .then_some("a proposal is confirmed by someone other than its proposer");
    }
    // The epoch: a proposal carries the subject of the person who made it,
    // or none when it was made before sign-in or by the pipeline's token. A
    // typed name cannot be told from the signed-in person who typed it, so
    // it has to be proposed again by someone who is signed in.
    let Some(proposer_sub) = proposer_sub.filter(|s| !s.is_empty()) else {
        return Some(if proposer == SERVICE_ACTOR {
            "this was proposed by the pipeline's token; propose it signed in"
        } else {
            "this was proposed before sign-in; propose it again, signed in"
        });
    };
    // Confirming is a person's act: the token never confirms, and a cookie
    // from before subjects were carried signs in again first.
    let Some(actor_sub) = actor_sub.filter(|s| !s.is_empty()) else {
        return Some("acknowledging needs a signed-in person");
    };
    if !cfg.has_role(actor, deja_orchestrator::auth::ROLE_MAINTAINER) {
        return Some("only a maintainer may acknowledge");
    }
    // Same person under two emails is still one person.
    (actor_sub == proposer_sub)
        .then_some("a proposal is confirmed by someone other than its proposer")
}

/// The name the pipeline's bearer token acts under.
const SERVICE_ACTOR: &str = "svc:pipeline";

/// The rule once sign-in is on: a maintainer, not the proposer, and a
/// proposal made while signed in. Off, the second-person rule alone. The
/// handler asks `confirm_refusal` for the reason; this is the yes/no form
/// the tests read.
#[cfg(test)]
fn may_confirm_under(
    cfg: &deja_orchestrator::auth::AuthConfig,
    proposer: &str,
    proposer_sub: Option<&str>,
    actor: &str,
    actor_sub: Option<&str>,
) -> bool {
    confirm_refusal(cfg, proposer, proposer_sub, actor, actor_sub).is_none()
}

/// Withdrawing: a maintainer or the proposer once sign-in is on; anyone
/// before, as before.
fn may_withdraw_under(
    cfg: &deja_orchestrator::auth::AuthConfig,
    proposer_sub: Option<&str>,
    actor: &str,
    actor_sub: Option<&str>,
) -> bool {
    if !cfg.enabled {
        return true;
    }
    if cfg.has_role(actor, deja_orchestrator::auth::ROLE_MAINTAINER) {
        return true;
    }
    // The proposer, by subject: a typed name from before sign-in is nobody
    // in particular, so such a row is a maintainer's to withdraw.
    match (
        proposer_sub.filter(|s| !s.is_empty()),
        actor_sub.filter(|s| !s.is_empty()),
    ) {
        (Some(p), Some(a)) => p == a,
        _ => false,
    }
}

/// How many of a pull request's runs have their verdict re-stated after a
/// decision. The newest ones are the ones a check reads; older runs catch up
/// on their next view, since the overlay runs on every read anyway.
const RESTATE_RUNS: i64 = 20;

/// The restates in flight, one per pull request. "Acknowledge N shapes" is
/// N confirmations at once; without this each would walk the runs on its
/// own, computing the same deltas side by side and racing to write the
/// row, so a pass that read the acknowledgements early could land last.
/// A decision that arrives while a pass is running asks for one more pass
/// after it, which reads the acknowledgements fresh.
#[derive(Default)]
struct Restates(std::sync::Mutex<std::collections::HashMap<(String, i64), bool>>);

impl Restates {
    /// Whether the caller runs the pass. False means one is running and has
    /// been asked to go once more when it is done.
    fn begin(&self, key: &(String, i64)) -> bool {
        let mut m = self.0.lock().unwrap_or_else(|p| p.into_inner());
        match m.get_mut(key) {
            Some(again) => {
                *again = true;
                false
            }
            None => {
                m.insert(key.clone(), false);
                true
            }
        }
    }

    /// After a pass: whether another is owed. When not, the key is released.
    fn finish(&self, key: &(String, i64)) -> bool {
        let mut m = self.0.lock().unwrap_or_else(|p| p.into_inner());
        match m.get_mut(key) {
            Some(again) if *again => {
                *again = false;
                true
            }
            _ => {
                m.remove(key);
                false
            }
        }
    }
}

/// After a confirmation or a withdrawal, the newest runs of the pull request
/// have their delta verdict re-stated, so the row's word and the delta
/// agree. Spawned off the request: the decision is already written, and a
/// delta per run is work the person who pressed the button must not wait
/// behind. One pass per pull request at a time (see [`Restates`]).
fn restate_pull_request_verdicts(st: AppState, repo: String, pr: i64) {
    let key = (repo, pr);
    if !st.restates.begin(&key) {
        return;
    }
    tokio::spawn(async move {
        loop {
            restate_once(&st, &key.0, key.1).await;
            if !st.restates.finish(&key) {
                break;
            }
        }
    });
}

async fn restate_once(st: &AppState, repo: &str, pr: i64) {
    let Some(store) = &st.store else {
        return;
    };
    let runs = match store.runs_for_pull_request(repo, pr, RESTATE_RUNS).await {
        Ok(runs) => runs,
        Err(e) => {
            eprintln!("deja-orchestrator: runs of {repo}#{pr} could not be listed to re-state their verdicts: {e}");
            return;
        }
    };
    if runs.len() as i64 == RESTATE_RUNS {
        eprintln!(
            "deja-orchestrator: {repo}#{pr} has more than {RESTATE_RUNS} runs; only the newest {RESTATE_RUNS} are re-stated now, the rest on their next view"
        );
    }
    for run in runs {
        if let Some(against) = run_params_for(st, &run).await.and_then(|p| p.delta_against) {
            let _ = delta_for_run(st, &run, &against).await;
        }
    }
}

/// Write an audit line, and say so when it could not be written: the
/// decision it records has already been taken, and a trail with a hole in
/// it should at least be a known hole.
async fn audit_or_say(
    store: &deja_store::Store,
    actor: &str,
    action: &str,
    object_type: &str,
    target: &str,
    details: &serde_json::Value,
) {
    if let Err(e) = store
        .audit(actor, action, object_type, target, details)
        .await
    {
        eprintln!(
            "deja-orchestrator: audit of {action} on {target} by {actor} was not written: {e}"
        );
    }
}

/// `GET /api/v1/runs/{id}/acknowledgements`: the pull request's
/// acknowledgements, withdrawn ones included, with the pull request they
/// belong to.
async fn v1_list_acknowledgements(State(st): State<AppState>, id: RunId) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let gh = match github_of(&st, &id).await {
        Ok(Some(gh)) => gh,
        Ok(None) => {
            return error_resp(
                404,
                "this run names no pull request; acknowledgements belong to one",
            )
        }
        Err(e) => return error_resp(500, &e),
    };
    let Some(pr) = pr_number_i64(&gh) else {
        return error_resp(400, "pr_number is out of range");
    };
    match store.acknowledgements_for_pull_request(&gh.repo, pr).await {
        Ok(rows) => json_ok(serde_json::json!({ "github": gh, "acknowledgements": rows })),
        Err(e) => error_resp(500, &format!("acknowledgements: {e}")),
    }
}

#[derive(serde::Deserialize)]
struct ProposeAcknowledgements {
    /// Addresses of rows in this run's delta, as the delta lists them.
    rows: Vec<divergence::behaviour_tree::Address>,
    note: String,
}

/// `POST /api/v1/runs/{id}/acknowledgements`: propose rows of this run's
/// delta as intended. Only rows the delta charges to this run can be
/// proposed; the key stored is the row's pattern, not its address, so the
/// proposal outlives this run and its recording.
async fn v1_propose_acknowledgements(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    id: RunId,
    body: axum::body::Bytes,
) -> Response {
    use divergence::acknowledgement::{Key, Pattern};
    use divergence::delta::Side;

    let req: ProposeAcknowledgements = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    let note = req.note.trim();
    if note.is_empty() {
        return error_resp(400, "note is required: say why the divergence is intended");
    }
    if req.rows.is_empty() {
        return error_resp(400, "rows is empty: name at least one divergence");
    }
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let gh = match github_of(&st, &id).await {
        Ok(Some(gh)) => gh,
        Ok(None) => {
            return error_resp(
                404,
                "this run names no pull request; acknowledgements belong to one",
            )
        }
        Err(e) => return error_resp(500, &e),
    };
    let Some(pr) = pr_number_i64(&gh) else {
        return error_resp(400, "pr_number is out of range");
    };
    let Some(against) = run_params_for(&st, &id).await.and_then(|p| p.delta_against) else {
        return error_resp(
            400,
            "this run names no baseline, so it has no delta to acknowledge",
        );
    };
    let delta = match delta_for_run(&st, &id, &against).await {
        Ok(body) => match serde_json::from_value::<divergence::delta::Delta>(body) {
            Ok(d) => d,
            Err(e) => return error_resp(500, &format!("delta: {e}")),
        },
        Err(why) => return error_resp(409, &format!("no delta to acknowledge: {}", why.to_json())),
    };
    let mut items: Vec<deja_store::NewAcknowledgement> = Vec::new();
    let mut keys: Vec<Key> = Vec::new();
    for address in &req.rows {
        let Some(row) = delta
            .rows
            .iter()
            .find(|r| r.address == *address && r.bucket.charges_y())
        else {
            return error_resp(
                400,
                &format!(
                    "not a divergence this run is charged with: {}",
                    serde_json::json!(address)
                ),
            );
        };
        let key = Key::of_row(row);
        if keys.contains(&key) {
            continue;
        }
        items.push(deja_store::NewAcknowledgement {
            lane: row
                .lane
                .as_ref()
                .map(|l| serde_json::to_value(l).unwrap_or_default()),
            pattern: serde_json::to_value(Pattern::of(&row.address)).unwrap_or_default(),
            value_hash: match &row.y {
                Side::Hash(h) => Some(h.clone()),
                _ => None,
            },
        });
        keys.push(key);
    }
    // A proposal is bound to the version of the change it was made on. A run
    // from before change ids were required cannot carry one, so it cannot
    // propose: the acknowledgement would never go stale.
    let Some(change_id) = gh.change_id.as_deref().filter(|c| !c.trim().is_empty()) else {
        return error_resp(
            409,
            "this run names no change_id for its pull request, so an acknowledgement given on it could not be bound to a version of the change; run the replay again",
        );
    };
    let ids = match store
        .acknowledgements_propose(
            &gh.repo,
            pr,
            change_id,
            &id,
            &actor.0,
            subject.0.as_deref(),
            note,
            &items,
        )
        .await
    {
        Ok(ids) => ids,
        Err(e) => return error_resp(500, &format!("propose: {e}")),
    };
    audit_or_say(
        &store,
        &actor.0,
        "acknowledgement.propose",
        "pull_request",
        &format!("{}#{}", gh.repo, gh.pr_number),
        &serde_json::json!({ "run": &*id, "ids": ids, "note": note }),
    )
    .await;
    json_ok(serde_json::json!({ "ids": ids }))
}

/// `POST /api/v1/acknowledgements/{id}/confirm`: a second person accepts a
/// proposal. The proposer cannot confirm their own.
async fn v1_confirm_acknowledgement(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    Path(ack_id): Path<i64>,
) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let row = match store.acknowledgement_get(ack_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return error_resp(404, "no such acknowledgement"),
        Err(e) => return error_resp(500, &format!("acknowledgement: {e}")),
    };
    let cfg = st.auth.config();
    if let Some(why) = confirm_refusal(
        &cfg,
        &row.proposed_by,
        row.proposed_by_sub.as_deref(),
        &actor.0,
        subject.0.as_deref(),
    ) {
        return error_resp(403, why);
    }
    if row.withdrawn_at.is_some() {
        return error_resp(409, "this acknowledgement was withdrawn");
    }
    match store
        .acknowledgement_confirm(ack_id, &actor.0, subject.0.as_deref())
        .await
    {
        Ok(true) => {}
        Ok(false) => return error_resp(409, "already confirmed"),
        Err(e) => return error_resp(500, &format!("confirm: {e}")),
    }
    audit_or_say(
        &store,
        &actor.0,
        "acknowledgement.confirm",
        "pull_request",
        &format!("{}#{}", row.repo, row.pr_number),
        &serde_json::json!({ "id": ack_id, "proposed_by": row.proposed_by }),
    )
    .await;
    restate_pull_request_verdicts(st.clone(), row.repo.clone(), row.pr_number);
    json_ok(serde_json::json!({ "ok": true }))
}

/// `DELETE /api/v1/acknowledgements/{id}`: withdraw a proposal or a
/// confirmed acknowledgement. The row stays, marked, so the trail does.
async fn v1_withdraw_acknowledgement(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    Path(ack_id): Path<i64>,
) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let row = match store.acknowledgement_get(ack_id).await {
        Ok(Some(r)) => r,
        Ok(None) => return error_resp(404, "no such acknowledgement"),
        Err(e) => return error_resp(500, &format!("acknowledgement: {e}")),
    };
    let cfg = st.auth.config();
    if !may_withdraw_under(
        &cfg,
        row.proposed_by_sub.as_deref(),
        &actor.0,
        subject.0.as_deref(),
    ) {
        return error_resp(
            403,
            if row.proposed_by_sub.is_none() {
                "this was proposed before sign-in; only a maintainer may withdraw it"
            } else {
                "only a maintainer or the signed-in proposer may withdraw"
            },
        );
    }
    match store
        .acknowledgement_withdraw(ack_id, &actor.0, subject.0.as_deref())
        .await
    {
        Ok(true) => {}
        Ok(false) => return error_resp(409, "already withdrawn"),
        Err(e) => return error_resp(500, &format!("withdraw: {e}")),
    }
    audit_or_say(
        &store,
        &actor.0,
        "acknowledgement.withdraw",
        "pull_request",
        &format!("{}#{}", row.repo, row.pr_number),
        &serde_json::json!({ "id": ack_id }),
    )
    .await;
    restate_pull_request_verdicts(st.clone(), row.repo.clone(), row.pr_number);
    json_ok(serde_json::json!({ "ok": true }))
}

/// A pull request on a new run is checked and kept in one spelling before
/// anything is persisted: the store's lookups by repository name depend on
/// it, and a change id is what every later acknowledgement is bound to.
fn admit_github(spec: &mut deja_orchestrator::RunSpec) -> Result<(), String> {
    if let Some(gh) = spec.github.as_mut() {
        gh.validate()?;
        gh.normalize();
    }
    Ok(())
}

/// The run's parameters: the live record on compose, the stored row on k8s.
async fn run_params_for(st: &AppState, id: &str) -> Option<deja_orchestrator::RunParams> {
    run_params_read(st, id).await.ok().flatten()
}

/// The run's parameters, telling "there is no such run" (`Ok(None)`) apart
/// from "there is one and it could not be read" (`Err`): a live record that
/// will not decode, a store that is away, a row whose params will not
/// decode. The overlay needs the difference, since the first is the normal
/// case for a run that names no pull request and the second is a failure
/// it must say out loud.
async fn run_params_read(
    st: &AppState,
    id: &str,
) -> Result<Option<deja_orchestrator::RunParams>, String> {
    if let Some(path) = confined(st.root.run_path(id), &st.root.root.join("runs")) {
        return match deja_orchestrator::read_json::<Run>(&path) {
            Ok(run) => Ok(Some(deja_orchestrator::RunParams::resolved(
                &run.spec, None,
            ))),
            Err(e) => Err(format!("the run's record would not read: {e}")),
        };
    }
    let Some(store) = &st.store else {
        return Ok(None);
    };
    match store.get_run(id).await {
        Ok(Some(row)) => serde_json::from_value(row.params)
            .map(Some)
            .map_err(|e| format!("the run's parameters would not decode: {e}")),
        Ok(None) => Ok(None),
        Err(e) => Err(format!("the run's row could not be read: {e}")),
    }
}

/// `candidate` resolved, if it exists and lies under `base`; `None` otherwise.
/// The resolution follows symlinks and folds `..`, so what is checked is the
/// file that would actually be opened.
fn confined(candidate: std::path::PathBuf, base: &std::path::Path) -> Option<std::path::PathBuf> {
    let base = base.canonicalize().ok()?;
    let candidate = candidate.canonicalize().ok()?;
    if !candidate.starts_with(&base) {
        return None;
    }
    Some(candidate)
}

/// Remove only the admitted run record, never a path outside the run store.
fn remove_unadmitted_run(root: &HarnessRoot, id: &str) -> std::io::Result<()> {
    let id: RunId = id
        .parse()
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let base = root.root.join("runs").canonicalize()?;
    let expected = base.join(format!("{id}.json"));
    let path = expected.canonicalize()?;
    // Keep the guard beside the deletion: the resolved path must be both
    // confined and the exact run leaf, never a symlink's sibling target.
    if !path.starts_with(&base) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unadmitted run record is outside the run store",
        ));
    }
    if path != expected {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unadmitted run record resolves to another file",
        ));
    }
    std::fs::remove_file(path)
}

/// `GET /api/v1/runs/{id}/stages` — append-only stage history.
async fn v1_run_stages(State(st): State<AppState>, id: RunId) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.list_stages(&id).await {
        Ok(rows) => json_ok(serde_json::to_value(&rows).unwrap_or_default()),
        Err(e) => error_resp(500, &format!("list stages: {e}")),
    }
}

#[derive(serde::Deserialize)]
struct LogsQuery {
    stage: Option<String>,
    #[serde(default)]
    after_seq: i64,
}

/// `GET /api/v1/runs/{id}/logs?stage=&after_seq=` — persisted worker logs.
async fn v1_run_logs(
    State(st): State<AppState>,
    id: RunId,
    axum::extract::Query(q): axum::extract::Query<LogsQuery>,
) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.list_logs(&id, q.stage.as_deref(), q.after_seq).await {
        Ok(rows) => {
            let body: Vec<serde_json::Value> = rows
                .into_iter()
                .map(|(stage, seq, lines)| {
                    serde_json::json!({ "stage": stage, "seq": seq, "lines": lines })
                })
                .collect();
            json_ok(serde_json::Value::Array(body))
        }
        Err(e) => error_resp(500, &format!("list logs: {e}")),
    }
}

/// `GET /api/v1/runs/{id}/artifacts` — registered artifacts for a run.
async fn v1_run_artifacts(State(st): State<AppState>, id: RunId) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.list_artifacts(&id).await {
        Ok(rows) => json_ok(serde_json::to_value(&rows).unwrap_or_default()),
        Err(e) => error_resp(500, &format!("list artifacts: {e}")),
    }
}

/// A registered artifact's bytes: an `s3://` uri (k8s run) is fetched from S3,
/// anything else (compose run) is read as a local path. The error carries the
/// HTTP status the raw endpoint answers with.
async fn artifact_bytes(uri: &str) -> Result<Vec<u8>, (u16, String)> {
    if let Ok((bucket, key)) = deja_orchestrator::codebundle::parse_s3_uri(uri) {
        let fetch = tokio::task::spawn_blocking(move || {
            let mut cfg = deja_orchestrator::s3::S3Config::from_env();
            cfg.bucket = bucket;
            deja_compactor::get_object_decoded(&cfg, &key)
        })
        .await;
        match fetch {
            Ok(Ok(b)) => Ok(b),
            Ok(Err(e)) => Err((502, format!("artifact fetch from s3: {e}"))),
            Err(e) => Err((500, format!("artifact fetch task: {e}"))),
        }
    } else {
        std::fs::read(uri).map_err(|e| (404, format!("artifact file unreadable: {e}")))
    }
}

/// A run's ingest report, or what its absence means for a delta.
async fn tape_report(st: &AppState, run_id: &str) -> Result<serde_json::Value, Unavailable> {
    match ingest_report_for(st, run_id).await {
        Ok(report) => Ok(report),
        Err(gap) => {
            let (state, _) = run_disposition(st, run_id).await;
            Err(report_gap(run_id, state.as_deref(), gap))
        }
    }
}

/// Why a run's ingest report could not be read.
#[derive(Debug)]
enum ReportGap {
    /// The run registered no report.
    NotRegistered,
    /// A report was registered but its object is no longer there: the
    /// artifact bucket expires objects, and a compose run's file can be removed.
    Gone,
    /// The object is there but is not a report.
    Corrupt(String),
    /// It could not be read this time, which may pass.
    Unreadable(String),
}

/// What a missing report means for a delta: refused when it cannot appear,
/// pending when it still can. A run that has not ingested yet has no report,
/// which is a wait, not a mismatch.
fn report_gap(run_id: &str, state: Option<&str>, gap: ReportGap) -> Unavailable {
    match gap {
        ReportGap::NotRegistered => match state {
            Some("completed" | "failed") | None => Unavailable::Refused(format!(
                "run {run_id} has no ingest report, so the tape it scored is unknown"
            )),
            Some(state) => Unavailable::Pending(format!(
                "run {run_id} is still {state}; its ingest report is published when it ingests"
            )),
        },
        ReportGap::Gone => Unavailable::Refused(format!(
            "run {run_id}'s ingest report is registered but no longer stored \
             (the artifact bucket expires objects), so the tape it scored is unknown"
        )),
        ReportGap::Corrupt(e) => {
            Unavailable::Refused(format!("run {run_id}'s ingest report is not JSON: {e}"))
        }
        ReportGap::Unreadable(e) => Unavailable::Pending(format!(
            "run {run_id}'s ingest report could not be read: {e}"
        )),
    }
}

/// The `ingest_report` a run published, parsed.
async fn ingest_report_for(st: &AppState, run_id: &str) -> Result<serde_json::Value, ReportGap> {
    let Some(store) = &st.store else {
        return Err(ReportGap::NotRegistered);
    };
    let artifacts = store
        .list_artifacts(run_id)
        .await
        .map_err(|e| ReportGap::Unreadable(format!("list artifacts: {e}")))?;
    // `list_artifacts` also matches on recording id, so the run is checked here.
    let Some(report) = artifacts
        .into_iter()
        .filter(|a| a.kind == "ingest_report" && a.run_id.as_deref() == Some(run_id))
        .max_by_key(|a| a.id)
    else {
        return Err(ReportGap::NotRegistered);
    };
    let bytes = match artifact_bytes(&report.uri).await {
        Ok(bytes) => bytes,
        Err(_) if artifact_is_gone(&report.uri).await => return Err(ReportGap::Gone),
        Err((_, e)) => return Err(ReportGap::Unreadable(e)),
    };
    serde_json::from_slice(&bytes).map_err(|e| ReportGap::Corrupt(e.to_string()))
}

/// Whether a registered artifact's object is definitely absent — a not-found
/// from the store, or a missing local file — as opposed to unreachable.
async fn artifact_is_gone(uri: &str) -> bool {
    match deja_orchestrator::codebundle::parse_s3_uri(uri) {
        Ok((bucket, key)) => tokio::task::spawn_blocking(move || {
            let mut cfg = deja_orchestrator::s3::S3Config::from_env();
            cfg.bucket = bucket;
            deja_compactor::object_exists(&cfg, &key)
        })
        .await
        .is_ok_and(|exists| matches!(exists, Ok(false))),
        Err(_) => !std::path::Path::new(uri).exists(),
    }
}

/// `GET /api/v1/artifacts/{id}/raw` — stream a registered artifact file.
/// HTML renders inline (the embedded visualization); JSONL downloads as ndjson.
async fn v1_artifact_raw(State(st): State<AppState>, Path(id): Path<i64>) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let art = match store.get_artifact(id).await {
        Ok(Some(a)) => a,
        Ok(None) => return error_resp(404, "artifact not found"),
        Err(e) => return error_resp(500, &format!("get artifact: {e}")),
    };
    let content_type = artifact_kinds::served_content_type(&art.kind, &art.uri);
    let bytes = match artifact_bytes(&art.uri).await {
        Ok(b) => b,
        Err((status, msg)) => return error_resp(status, &msg),
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, content_type)],
        bytes,
    )
        .into_response()
}

/// `GET /api/v1/audit` — the append-only audit log (newest first).
async fn v1_audit(State(st): State<AppState>) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    match store.audit_list(500).await {
        Ok(rows) => json_ok_ser(&rows),
        Err(e) => error_resp(500, &format!("audit list: {e}")),
    }
}

fn boundary_policy_system_refusal(system: &str) -> Option<Response> {
    let Some(profile) = deja_orchestrator::system::registry()
        .into_iter()
        .find(|profile| profile.name == system)
    else {
        return Some(error_resp(404, "unknown Deja system"));
    };
    profile
        .error
        .as_deref()
        .map(|why| error_resp(503, &format!("system configuration is unusable: {why}")))
}

fn policy_revision_view(row: deja_store::BoundaryPolicyRow) -> Result<serde_json::Value, String> {
    let document: deja_orchestrator::policy::BoundaryPolicyDocument =
        serde_json::from_value(row.document).map_err(|e| e.to_string())?;
    let snapshot = deja_orchestrator::policy::BoundaryPolicySnapshot {
        revision_id: Some(row.id),
        digest: row.digest,
        rules: document.rules,
    };
    snapshot.validate()?;
    Ok(serde_json::json!({
        "id": row.id,
        "base_revision_id": row.base_revision_id,
        "system": row.system,
        "snapshot": snapshot,
        "reason": row.reason,
        "proposed_by": row.proposed_by,
        "created_at": row.created_at,
        "confirmed_by": row.confirmed_by,
        "activated_at": row.activated_at
    }))
}

/// Maintainer-only view of the active, immutable policy and its full history.
async fn v1_boundary_policy(State(st): State<AppState>, Path(system): Path<String>) -> Response {
    if let Some(refusal) = boundary_policy_system_refusal(&system) {
        return refusal;
    }
    let store = match require_store(&st) {
        Ok(store) => store,
        Err(response) => return response,
    };
    let active = match store.boundary_policy_active(&system).await {
        Ok(active) => active,
        Err(e) => return error_resp(500, &format!("read active boundary policy: {e}")),
    };
    let revisions = match store.boundary_policy_revisions(&system).await {
        Ok(revisions) => revisions,
        Err(e) => return error_resp(500, &format!("list boundary policies: {e}")),
    };
    let active = match active.map(policy_revision_view).transpose() {
        Ok(active) => active,
        Err(why) => return error_resp(500, &format!("invalid stored boundary policy: {why}")),
    };
    let revisions: Vec<_> = match revisions
        .into_iter()
        .map(policy_revision_view)
        .collect::<Result<_, _>>()
    {
        Ok(revisions) => revisions,
        Err(why) => return error_resp(500, &format!("invalid stored boundary policy: {why}")),
    };
    json_ok(serde_json::json!({ "active": active, "revisions": revisions }))
}

fn boundary_policy_write_error(error: deja_store::BoundaryPolicyWriteError) -> Response {
    match error {
        deja_store::BoundaryPolicyWriteError::Conflict => {
            error_resp(409, "active policy changed: refresh before retry")
        }
        deja_store::BoundaryPolicyWriteError::NotFound => {
            error_resp(404, "policy revision not found for this system")
        }
        deja_store::BoundaryPolicyWriteError::SameActor => error_resp(
            403,
            "a different signed-in maintainer must activate this proposal",
        ),
        deja_store::BoundaryPolicyWriteError::Db(e) => {
            error_resp(500, &format!("boundary policy store: {e}"))
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum RuleChange {
    Append,
    Revoke,
}

#[derive(serde::Deserialize)]
struct BoundaryPolicyProposal {
    action: RuleChange,
    rule: deja_orchestrator::policy::BoundaryRule,
    reason: String,
    expected_active_revision: Option<i64>,
}

async fn v1_boundary_policy_propose(
    State(st): State<AppState>,
    Path(system): Path<String>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    body: axum::body::Bytes,
) -> Response {
    if let Some(refusal) = boundary_policy_system_refusal(&system) {
        return refusal;
    }
    let store = match require_store(&st) {
        Ok(store) => store,
        Err(response) => return response,
    };
    let proposal: BoundaryPolicyProposal = match serde_json::from_slice(&body) {
        Ok(proposal) => proposal,
        Err(e) => return error_resp(400, &format!("parse policy proposal: {e}")),
    };
    let reason = proposal.reason.trim();
    if reason.is_empty() || reason.len() > 1024 {
        return error_resp(400, "policy reason must be 1–1024 characters");
    }
    let rule_json = match serde_json::to_value(&proposal.rule) {
        Ok(rule) => rule,
        Err(e) => return error_resp(500, &format!("serialize proposed rule: {e}")),
    };
    let active = match store.boundary_policy_active(&system).await {
        Ok(active) => active,
        Err(e) => return error_resp(500, &format!("read active rules: {e}")),
    };
    let base_revision_id = active.as_ref().map(|row| row.id);
    if base_revision_id != proposal.expected_active_revision {
        return error_resp(409, "active rules changed: refresh before proposing");
    }
    let mut rules = match active {
        Some(row) => {
            match serde_json::from_value::<deja_orchestrator::policy::BoundaryPolicyDocument>(
                row.document,
            ) {
                Ok(document) => document.rules,
                Err(e) => return error_resp(500, &format!("invalid stored rules: {e}")),
            }
        }
        None => Vec::new(),
    };
    let operation = match proposal.action {
        RuleChange::Append => {
            if rules.contains(&proposal.rule) {
                return error_resp(409, "this exact rule is already active");
            }
            rules.push(proposal.rule);
            "append"
        }
        RuleChange::Revoke => {
            let Some(index) = rules.iter().position(|rule| rule == &proposal.rule) else {
                return error_resp(404, "this exact rule is not active");
            };
            rules.remove(index);
            "revoke"
        }
    };
    let document = deja_orchestrator::policy::BoundaryPolicyDocument { rules };
    let digest = match document.canonical_digest() {
        Ok(digest) => digest,
        Err(why) => return error_resp(400, &why),
    };
    let document_json = match serde_json::to_value(&document) {
        Ok(document) => document,
        Err(e) => return error_resp(500, &format!("serialize policy: {e}")),
    };
    let Some(subject) = subject.0.as_deref() else {
        return error_resp(401, "signed-in subject required");
    };
    match store
        .boundary_policy_propose(
            &system,
            &digest,
            &document_json,
            reason,
            &actor.0,
            subject,
            &rule_json,
            operation,
            proposal.expected_active_revision,
        )
        .await
    {
        Ok(row) => match policy_revision_view(row) {
            Ok(view) => json_ok(view),
            Err(why) => error_resp(500, &format!("invalid stored proposal: {why}")),
        },
        Err(e) => boundary_policy_write_error(e),
    }
}

#[derive(serde::Deserialize)]
struct ActivateBoundaryPolicy {
    expected_active_revision: Option<i64>,
}

async fn v1_boundary_policy_activate(
    State(st): State<AppState>,
    Path((system, id)): Path<(String, i64)>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    body: axum::body::Bytes,
) -> Response {
    if let Some(refusal) = boundary_policy_system_refusal(&system) {
        return refusal;
    }
    let store = match require_store(&st) {
        Ok(store) => store,
        Err(response) => return response,
    };
    let command: ActivateBoundaryPolicy = match serde_json::from_slice(&body) {
        Ok(command) => command,
        Err(e) => return error_resp(400, &format!("parse policy activation: {e}")),
    };
    let Some(subject) = subject.0.as_deref() else {
        return error_resp(401, "signed-in subject required");
    };
    match store
        .boundary_policy_activate(
            &system,
            id,
            command.expected_active_revision,
            &actor.0,
            subject,
        )
        .await
    {
        Ok(row) => match policy_revision_view(row) {
            Ok(view) => json_ok(view),
            Err(why) => error_resp(500, &format!("invalid stored activation: {why}")),
        },
        Err(e) => boundary_policy_write_error(e),
    }
}

#[derive(serde::Deserialize)]
struct BoundaryPolicyPreviewRequest {
    run_id: String,
    rules: Vec<deja_orchestrator::policy::BoundaryRule>,
}

fn preview_boundary_policy_file(
    path: &std::path::Path,
    run_id: &str,
    snapshot: &deja_orchestrator::policy::BoundaryPolicySnapshot,
) -> Result<serde_json::Value, String> {
    use std::io::BufRead as _;
    let file = std::fs::File::open(path).map_err(|e| format!("call ledger unavailable: {e}"))?;
    let reader = std::io::BufReader::new(file);
    let (mut total, mut absorbed, mut blocking) = (0u64, 0u64, 0u64);
    let mut examples = Vec::new();
    for (line_number, line) in reader.lines().enumerate() {
        let line = line.map_err(|e| format!("read call ledger: {e}"))?;
        if line.trim().is_empty() {
            continue;
        }
        let row: divergence::CallRecord = serde_json::from_str(&line)
            .map_err(|e| format!("call ledger line {}: {e}", line_number + 1))?;
        if !snapshot.rules.is_empty()
            && !snapshot.rules.iter().any(|rule| {
                rule.selector.boundary == row.boundary
                    && rule.selector.trait_name == row.trait_name
                    && rule.selector.method_name == row.method_name
            })
        {
            continue;
        }
        let (Some(recorded), Some(observed)) = (
            row.recorded.as_ref().and_then(|side| side.args.as_ref()),
            row.observed.as_ref().and_then(|side| side.args.as_ref()),
        ) else {
            continue; // No paired arguments means no evidence for this rule.
        };
        if recorded == observed {
            continue; // Exact match is neither an allowance nor a blocker.
        }
        total += 1;
        // `semantic_pair` rules out an independent order mismatch. A paired
        // Execute call has no served sequence; an args-free serve must have
        // served its paired source event.
        let class = if row.semantic_pair
            && row.source_event_global_sequence.is_some()
            && row
                .served_event_global_sequence
                .is_none_or(|served| Some(served) == row.source_event_global_sequence)
            && !row.stopped
        {
            divergence::classify_boundary_args_with_policy(
                &row.boundary,
                &row.trait_name,
                &row.method_name,
                recorded,
                observed,
                Some(snapshot),
            )
        } else {
            "untrusted_pair"
        };
        if matches!(class, "semantic_equivalent" | "approved_noise") {
            absorbed += 1;
        } else {
            blocking += 1;
        }
        if examples.len() < 12 {
            examples.push(serde_json::json!({
                "correlation_id": row.correlation_id,
                "boundary": row.boundary,
                "trait_name": row.trait_name,
                "method_name": row.method_name,
                "classification": class
            }));
        }
    }
    Ok(serde_json::json!({
        "run_id": run_id,
        "total_rows": total,
        "would_absorb": absorbed,
        "would_remain_blocking": blocking,
        "examples": examples
    }))
}

async fn v1_boundary_policy_preview(
    State(st): State<AppState>,
    Path(system): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    if let Some(refusal) = boundary_policy_system_refusal(&system) {
        return refusal;
    }
    let request: BoundaryPolicyPreviewRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(e) => return error_resp(400, &format!("parse policy preview: {e}")),
    };
    let document = deja_orchestrator::policy::BoundaryPolicyDocument {
        rules: request.rules,
    };
    let digest = match document.canonical_digest() {
        Ok(digest) => digest,
        Err(why) => return error_resp(400, &why),
    };
    let id: RunId = match request.run_id.parse() {
        Ok(id) => id,
        Err(e) => return error_resp(400, &format!("run_id: {e}")),
    };
    let params = match run_params_read(&st, &id).await {
        Ok(Some(params)) => params,
        Ok(None) => return error_resp(404, "run not found for preview"),
        Err(why) => return error_resp(503, &format!("preview run could not be read: {why}")),
    };
    let run_system = params
        .system_under_test
        .as_deref()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| deja_orchestrator::default_system());
    if run_system != system {
        return error_resp(400, "preview run belongs to a different system");
    }
    let snapshot = deja_orchestrator::policy::BoundaryPolicySnapshot {
        revision_id: None,
        digest,
        rules: document.rules,
    };
    let _ = hydrate_run_artifacts(&st, &id).await;
    let path = st.root.call_ledger_path(&id);
    let run_id = id.to_string();
    match tokio::task::spawn_blocking(move || {
        preview_boundary_policy_file(&path, &run_id, &snapshot)
    })
    .await
    {
        Ok(Ok(preview)) => json_ok(preview),
        Ok(Err(why)) => error_resp(409, &why),
        Err(e) => error_resp(500, &format!("preview worker: {e}")),
    }
}

/// `GET /api/v1/runs/{id}/stream` — SSE run progress.
///
/// Emits a `run` event with the full run snapshot whenever it changes, then a
/// terminal `done` event once the run reaches a terminal status. Implemented
/// as a store poll (500ms) so it is backend-agnostic: identical behavior over
/// the file store today and the Postgres store later (which can tighten it to
/// LISTEN/NOTIFY wake-ups without changing the wire contract).
async fn run_stream(
    State(st): State<AppState>,
    run_id: RunId,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let stream = async_stream::stream! {
        let mut last: Option<String> = None;
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        loop {
            interval.tick().await;
            let run: Run = match runs::get(&st.root, &run_id) {
                Ok(r) => r,
                Err(_) => {
                    yield Ok(Event::default().event("error").data(
                        serde_json::json!({ "error": "run not found" }).to_string(),
                    ));
                    break;
                }
            };
            let snapshot = serde_json::to_string(&run).unwrap_or_default();
            if last.as_deref() != Some(snapshot.as_str()) {
                last = Some(snapshot.clone());
                yield Ok(Event::default().event("run").data(snapshot));
            }
            if matches!(run.status, RunStatus::Completed | RunStatus::Failed) {
                yield Ok(Event::default().event("done").data(
                    serde_json::json!({ "status": run.status }).to_string(),
                ));
                break;
            }
        }
    };
    Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("ka"),
    )
}

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

/// 200 with a JSON body serialised STRAIGHT from the value, with no
/// `serde_json::Value` in between.
///
/// [`json_ok`] takes an already-built `Value`, so a caller holding typed rows
/// has to clone them into a second tree first. For small bodies that is
/// invisible; for a list it is a full deep copy of everything being sent, and
/// on 2026-09-17 that copy was one of the three materialisations that OOMKilled
/// the orchestrator ten times. Handlers that hold typed rows should use this
/// one; handlers that genuinely assemble a `Value` keep [`json_ok`].
fn json_ok_ser<T: serde::Serialize>(value: &T) -> Response {
    match serde_json::to_vec(value) {
        Ok(bytes) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            bytes,
        )
            .into_response(),
        // Serialising our own row types cannot fail on shape; this is here so
        // the failure is NAMED rather than served as an empty body that reads
        // to a client as "no runs".
        Err(e) => error_resp(500, &format!("serialize response: {e}")),
    }
}

fn json_ok(value: serde_json::Value) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_vec(&value).unwrap_or_default(),
    )
        .into_response()
}

fn error_resp(status: u16, msg: &str) -> Response {
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::json!({ "error": msg }).to_string(),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Continuous deployment: what runs where. The decision is
// deja_orchestrator::cd; this is its HTTP and its store calls.
// ---------------------------------------------------------------------------

/// The `[cd]` block, or a 404 saying deployment tracking is off.
#[allow(clippy::result_large_err)] // the Err is an axum Response; cold path
fn require_cd(st: &AppState) -> Result<Arc<deja_orchestrator::cd::CdConfig>, Response> {
    st.cd.clone().ok_or_else(|| {
        error_resp(
            404,
            "deployment tracking is off: no [cd] block in the configuration",
        )
    })
}

/// `?system=` or the first tracked system; a name the block does not list
/// is refused, so a typo in a job cannot open a system of its own.
#[allow(clippy::result_large_err)]
fn cd_system(
    cd: &deja_orchestrator::cd::CdConfig,
    q: &std::collections::HashMap<String, String>,
) -> Result<String, Response> {
    match q
        .get("system")
        .map(String::as_str)
        .filter(|s| !s.is_empty())
    {
        Some(s) if cd.knows_system(s) => Ok(s.to_owned()),
        Some(s) => Err(error_resp(
            400,
            &format!(
                "unknown system {s:?}; [cd] tracks {}",
                cd.systems.join(", ")
            ),
        )),
        None => Ok(cd.systems[0].clone()),
    }
}

fn cd_limit(q: &std::collections::HashMap<String, String>, default: i64) -> i64 {
    q.get("limit")
        .and_then(|l| l.parse::<i64>().ok())
        .filter(|l| *l > 0)
        .unwrap_or(default)
        .min(1000)
}

const CD_DEPLOYMENT_STATES: [&str; 6] = [
    "requested",
    "committed",
    "syncing",
    "live",
    "failed",
    "rolled_back",
];

async fn cd_audit(
    store: &deja_store::Store,
    actor: &str,
    action: &str,
    object_type: &str,
    object_id: &str,
    details: &serde_json::Value,
) {
    if let Err(e) = store
        .audit(actor, action, object_type, object_id, details)
        .await
    {
        eprintln!(
            "deja-orchestrator: audit of {action} on {object_id} by {actor} was not written: {e}"
        );
    }
}

/// `GET /api/v1/cd/config`: whether tracking is on and what it tracks.
/// Never 404: the viewer decides whether to show the tab.
async fn v1_cd_config(State(st): State<AppState>) -> Response {
    let Some(cd) = &st.cd else {
        return json_ok(serde_json::json!({ "enabled": false }));
    };
    // Each system's pause switch, so the pages can say so without a second
    // call. A system with no row is running.
    let mut paused = serde_json::Map::new();
    if let Some(store) = &st.store {
        for system in &cd.systems {
            match store.cd_control_get(system).await {
                Ok(Some(row)) if row.paused => {
                    paused.insert(
                        system.clone(),
                        serde_json::to_value(&row).unwrap_or_default(),
                    );
                }
                Ok(_) => {}
                Err(e) => return error_resp(500, &format!("pause switch: {e}")),
            }
        }
    }
    json_ok(serde_json::json!({
        "enabled": true,
        "beta": true,
        "systems": cd.systems,
        "environments": cd.environments,
        "promotable": cd.promotable,
        "paused": paused,
    }))
}

/// `GET /api/v1/cd/pause?system=`: the pause switch as it stands. What the
/// jobs read before they act; any answer but this one reads as paused there.
async fn v1_cd_pause(State(st): State<AppState>, axum::extract::Query(q): Query) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    match store.cd_control_get(&system).await {
        Ok(Some(row)) => json_ok_ser(&row),
        Ok(None) => json_ok(serde_json::json!({ "system": system, "paused": false })),
        Err(e) => error_resp(500, &format!("pause switch: {e}")),
    }
}

/// Who may promote to an environment: a signed-in person holding
/// `<environment>_upgrader`, or, while Deployments is in beta, `maintainer`.
/// Never the pipeline's token.
fn promote_refusal(
    cfg: &deja_orchestrator::auth::AuthConfig,
    target: &str,
    actor: &str,
    actor_sub: Option<&str>,
) -> Option<String> {
    if !cfg.enabled {
        return Some("promoting needs sign-in, which is not configured on this deployment".into());
    }
    if actor == SERVICE_ACTOR || actor_sub.filter(|s| !s.is_empty()).is_none() {
        return Some("promoting needs a signed-in person".into());
    }
    let role = format!("{target}_upgrader");
    if cfg.has_role(actor, &role) || cfg.has_role(actor, deja_orchestrator::auth::ROLE_MAINTAINER) {
        return None;
    }
    Some(format!(
        "only a {role} (or, in beta, a maintainer) may promote to {target}"
    ))
}

/// Everything the promotion checks read, for one version and target.
#[allow(clippy::too_many_arguments)]
async fn promotion_facts(
    st: &AppState,
    store: &deja_store::Store,
    cd: &deja_orchestrator::cd::CdConfig,
    system: &str,
    target: &str,
    version: &str,
    actor: &str,
    actor_sub: Option<&str>,
) -> Result<deja_orchestrator::cd::PromotionFacts, String> {
    let source = cd.source_of(target).unwrap_or_default().to_owned();
    let v = store
        .cd_version_get(system, version)
        .await
        .map_err(|e| e.to_string())?;
    let live = store
        .cd_latest_live_per_environment(system)
        .await
        .map_err(|e| e.to_string())?;
    let target_live = live
        .iter()
        .find(|r| r.environment == target)
        .map(|r| r.version.clone());
    let target_merged_at = match &target_live {
        Some(t) => store
            .cd_version_get(system, t)
            .await
            .map_err(|e| e.to_string())?
            .and_then(|v| v.merged_at),
        None => None,
    };
    let promotion_replay = store
        .cd_promotion_replays_of_version(system, version, 1)
        .await
        .map_err(|e| e.to_string())?
        .into_iter()
        .next()
        .map(|h| (h.state, h.against_version));
    Ok(deja_orchestrator::cd::PromotionFacts {
        refused: promote_refusal(&st.auth.config(), target, actor, actor_sub),
        live_on_source_since: if source.is_empty() {
            None
        } else {
            store
                .cd_first_live(system, &source, version)
                .await
                .map_err(|e| e.to_string())?
        },
        source,
        target: target.to_owned(),
        version_kind: v.as_ref().map(|v| v.kind.clone()),
        version_merged_at: v.and_then(|v| v.merged_at),
        target_live,
        target_merged_at,
        promotion_replay,
        in_flight: store
            .cd_promotion_in_flight(system, target)
            .await
            .map_err(|e| e.to_string())?
            .map(|r| r.id),
        paused: store
            .cd_control_get(system)
            .await
            .map_err(|e| e.to_string())?
            .filter(|c| c.paused)
            .map(|c| c.reason.unwrap_or_default()),
        now: chrono::Utc::now(),
    })
}

/// `GET /api/v1/cd/environments/{env}/promotion-check?system=&version=`:
/// the checks a promotion of `version` to `env` would be accepted under,
/// for the person asking, each with its reason.
async fn v1_cd_promotion_check(
    State(st): State<AppState>,
    Path(env): Path<String>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    axum::extract::Query(q): Query,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if cd.source_of(&env).is_none() {
        return error_resp(400, &format!("{env:?} is not promotable"));
    }
    let Some(version) = q.get("version").map(|v| v.trim()).filter(|v| !v.is_empty()) else {
        return error_resp(400, "version is required");
    };
    let facts = match promotion_facts(
        &st,
        &store,
        &cd,
        &system,
        &env,
        version,
        &actor.0,
        subject.0.as_deref(),
    )
    .await
    {
        Ok(f) => f,
        Err(e) => return error_resp(500, &format!("promotion check: {e}")),
    };
    let checks = deja_orchestrator::cd::promotion_checks(&cd, &facts);
    json_ok(serde_json::json!({
        "system": system,
        "environment": env,
        "from": facts.source,
        "version": version,
        "target_live": facts.target_live,
        "ok": checks.iter().all(|c| c.ok),
        "checks": checks,
    }))
}

#[derive(serde::Deserialize)]
struct Promote {
    system: String,
    version: String,
    #[serde(default)]
    note: Option<String>,
}

/// `POST /api/v1/cd/environments/{env}/promotions` `{system, version, note}`:
/// a signed-in upgrader asks for `version` on `env`. Every check runs again
/// here; the request is written only when all pass. The promote job picks
/// it up by polling: deja never calls Jenkins.
async fn v1_cd_promote(
    State(st): State<AppState>,
    Path(env): Path<String>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    body: axum::body::Bytes,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let b: Promote = match serde_json::from_slice(&body) {
        Ok(b) => b,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    if !cd.knows_system(&b.system) {
        return error_resp(400, &format!("unknown system {:?}", b.system));
    }
    if cd.source_of(&env).is_none() {
        return error_resp(400, &format!("{env:?} is not promotable"));
    }
    let facts = match promotion_facts(
        &st,
        &store,
        &cd,
        &b.system,
        &env,
        &b.version,
        &actor.0,
        subject.0.as_deref(),
    )
    .await
    {
        Ok(f) => f,
        Err(e) => return error_resp(500, &format!("promotion check: {e}")),
    };
    let checks = deja_orchestrator::cd::promotion_checks(&cd, &facts);
    if let Some(person) = checks.iter().find(|c| c.id == "person" && !c.ok) {
        return error_resp(403, &person.why);
    }
    if !checks.iter().all(|c| c.ok) {
        return (
            StatusCode::CONFLICT,
            axum::Json(serde_json::json!({ "error": "not every check passes", "checks": checks })),
        )
            .into_response();
    }
    let note = b.note.as_deref().map(str::trim).filter(|n| !n.is_empty());
    let evidence = serde_json::json!({
        "checks": checks,
        "from": facts.source,
        "target_live": facts.target_live,
        "promotion_replay": facts.promotion_replay.map(|(state, against)| serde_json::json!({ "state": state, "against": against })),
    });
    let row = match store
        .cd_promotion_create(
            &b.system,
            &env,
            &b.version,
            &actor.0,
            subject.0.as_deref(),
            note,
            &evidence,
        )
        .await
    {
        Ok(r) => r,
        Err(e) if deja_store::is_unique_violation(&e) => {
            return error_resp(409, &format!("another promotion to {env} is in flight"))
        }
        Err(e) => return error_resp(500, &format!("promotion: {e}")),
    };
    cd_audit(
        &store,
        &actor.0,
        "cd.promote",
        "environment",
        &format!("{}/{}", b.system, env),
        &serde_json::json!({ "request": row.id, "version": b.version, "note": note }),
    )
    .await;
    json_ok_ser(&row)
}

/// `GET /api/v1/cd/promotion-requests?system=&state=&environment=&limit=`:
/// with `state`, that queue oldest first (what the promote job polls);
/// without, the newest requests.
async fn v1_cd_promotions_list(
    State(st): State<AppState>,
    axum::extract::Query(q): Query,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let state = q.get("state").map(String::as_str).filter(|s| !s.is_empty());
    let environment = q
        .get("environment")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    match store
        .cd_promotions_list(&system, state, environment, cd_limit(&q, 50))
        .await
    {
        Ok(rows) => json_ok_ser(&rows),
        Err(e) => error_resp(500, &format!("promotions: {e}")),
    }
}

#[derive(serde::Deserialize, Default)]
struct PromotionStep {
    #[serde(default)]
    release: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    jenkins_build: Option<String>,
    #[serde(default)]
    detail: serde_json::Value,
}

fn step_refusal(e: deja_store::CdStepRefusal, step: &str) -> Response {
    match e {
        deja_store::CdStepRefusal::NoSuchRequest => error_resp(404, "no such promotion request"),
        deja_store::CdStepRefusal::WrongState(s) => {
            error_resp(409, &format!("the request is {s}; it cannot go to {step}"))
        }
        deja_store::CdStepRefusal::Db(e) => error_resp(500, &format!("promotion: {e}")),
    }
}

/// `POST /api/v1/cd/promotion-requests/{id}/{step}`: the promote job reports
/// a step (`picked`, `tagged` with the release, `built`, `committed`,
/// `live`, `failed` with a reason). Each is accepted only after the step
/// before it; `picked` therefore succeeds once, and a second job that loses
/// the race gets 409.
async fn v1_cd_promotion_step(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Path((id, step)): Path<(i64, String)>,
    body: axum::body::Bytes,
) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if !["picked", "tagged", "built", "committed", "live", "failed"].contains(&step.as_str()) {
        return error_resp(400, &format!("no step {step:?}"));
    }
    let b: PromotionStep = if body.is_empty() {
        PromotionStep::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(b) => b,
            Err(e) => return error_resp(400, &format!("invalid body: {e}")),
        }
    };
    if step == "tagged" && b.release.as_deref().map(str::trim).unwrap_or("").is_empty() {
        return error_resp(400, "tagged needs the release");
    }
    if step == "failed" && b.reason.as_deref().map(str::trim).unwrap_or("").is_empty() {
        return error_resp(400, "failed needs a reason");
    }
    let detail = serde_json::json!({
        "reason": b.reason,
        "jenkins_build": b.jenkins_build,
        "by": actor.0,
        "at": chrono::Utc::now(),
        "detail": if b.detail.is_null() { serde_json::json!({}) } else { b.detail },
    });
    let picked_by = (step == "picked")
        .then_some(b.jenkins_build.as_deref())
        .flatten();
    match store
        .cd_promotion_step(id, &step, b.release.as_deref(), picked_by, &detail)
        .await
    {
        Ok(row) => {
            if step == "tagged" {
                fill_promoted_release_prs(&store, &row).await;
            }
            cd_audit(
                &store,
                &actor.0,
                &format!("cd.promotion.{step}"),
                "promotion",
                &id.to_string(),
                &serde_json::json!({ "release": row.release, "reason": b.reason }),
            )
            .await;
            json_ok_ser(&row)
        }
        Err(e) => step_refusal(e, &step),
    }
}

/// Write `prs` on a release, unless it already lists as many: a list is
/// never shrunk, so a later post (a retried promotion, reconcile) cannot
/// undo it.
async fn write_release_prs(
    store: &deja_store::Store,
    system: &str,
    release: &str,
    prs: Vec<deja_store::CdVersionPr>,
) {
    let Ok(Some(row)) = store.cd_version_get(system, release).await else {
        return;
    };
    if prs.len() <= row.prs.len() {
        return;
    }
    let v = deja_store::NewCdVersion {
        system: system.to_owned(),
        version: release.to_owned(),
        kind: row.kind.clone(),
        commit_sha: None,
        image_tag: None,
        chart: None,
        released_from: None,
        merged_at: None,
        prs,
    };
    if let Err(e) = store.cd_version_upsert(&v).await {
        eprintln!("deja-orchestrator: pull requests of {release} not written: {e}");
    }
}

/// A promoted release carries every merge the promotion carried: the ones
/// since what the target ran when Promote was pressed (`evidence.target_live`),
/// up to the promoted merge. Known only when that release can be dated.
async fn fill_promoted_release_prs(store: &deja_store::Store, req: &deja_store::CdPromotionRow) {
    let Some(release) = req.release.as_deref() else {
        return;
    };
    let Ok(versions) = store.cd_versions_list(&req.system, 200).await else {
        return;
    };
    let target_live = req
        .evidence
        .get("target_live")
        .and_then(|t| t.as_str())
        .and_then(|t| versions.iter().find(|v| v.version == t));
    let Some(merges) = deja_orchestrator::cd::carried_by(&versions, &req.from_version, target_live)
    else {
        return;
    };
    let prs = deja_orchestrator::cd::prs_of(&merges);
    write_release_prs(store, &req.system, release, prs).await;
}

/// A release placed on main carries the merges since the dated release
/// before it; left as it is when there is none.
async fn fill_placed_release_prs(store: &deja_store::Store, system: &str, release: &str) {
    let Ok(versions) = store.cd_versions_list(system, 200).await else {
        return;
    };
    let Some(row) = versions.iter().find(|v| v.version == release) else {
        return;
    };
    let Some(merges) = deja_orchestrator::cd::merges_since_previous_release(&versions, row) else {
        return;
    };
    let prs = deja_orchestrator::cd::prs_of(&merges);
    write_release_prs(store, system, release, prs).await;
}

/// `GET /api/v1/cd/promotion-requests/{id}`: one request with every step it
/// has reached, for the promotion page.
async fn v1_cd_promotion_get(State(st): State<AppState>, Path(id): Path<i64>) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    match store.cd_promotion_get(id).await {
        Ok(Some(row)) => json_ok_ser(&row),
        Ok(None) => error_resp(404, "no such promotion request"),
        Err(e) => error_resp(500, &format!("promotion: {e}")),
    }
}

/// `DELETE /api/v1/cd/promotion-requests/{id}`: its requester, or a
/// maintainer, takes back a request the job has not picked yet.
async fn v1_cd_promotion_cancel(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    Path(id): Path<i64>,
) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let row = match store.cd_promotion_get(id).await {
        Ok(Some(r)) => r,
        Ok(None) => return error_resp(404, "no such promotion request"),
        Err(e) => return error_resp(500, &format!("promotion: {e}")),
    };
    let cfg = st.auth.config();
    let mine = matches!((row.requested_by_sub.as_deref(), subject.0.as_deref()), (Some(a), Some(b)) if !a.is_empty() && a == b);
    let maintainer =
        subject.0.is_some() && cfg.has_role(&actor.0, deja_orchestrator::auth::ROLE_MAINTAINER);
    if !cfg.enabled || !(mine || maintainer) {
        return error_resp(
            403,
            "only its requester or a maintainer may cancel a promotion",
        );
    }
    let detail = serde_json::json!({ "by": actor.0, "at": chrono::Utc::now() });
    match store
        .cd_promotion_step(id, "cancelled", None, None, &detail)
        .await
    {
        Ok(row) => {
            cd_audit(
                &store,
                &actor.0,
                "cd.promotion.cancelled",
                "promotion",
                &id.to_string(),
                &serde_json::json!({}),
            )
            .await;
            json_ok_ser(&row)
        }
        Err(e) => step_refusal(e, "cancelled"),
    }
}

#[derive(serde::Deserialize)]
struct MarkFailed {
    reason: String,
}

/// `POST /api/v1/cd/promotion-requests/{id}/fail` `{reason}`: a maintainer
/// ends a request the job has started but will not finish (its build died),
/// so it no longer holds the environment. A request still `pending` has no
/// job behind it: that one is cancelled (`DELETE`), not marked failed, so
/// the two outcomes keep their meaning in the history.
async fn v1_cd_promotion_mark_failed(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    Path(id): Path<i64>,
    body: axum::body::Bytes,
) -> Response {
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if let Some(why) = pause_refusal(&st.auth.config(), &actor.0, subject.0.as_deref()) {
        return error_resp(
            403,
            &why.replace("pause or resume the pipeline", "mark a promotion failed")
                .replace("pausing", "marking a promotion failed"),
        );
    }
    let b: MarkFailed = match serde_json::from_slice(&body) {
        Ok(b) => b,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    if b.reason.trim().is_empty() {
        return error_resp(400, "say why");
    }
    match store.cd_promotion_get(id).await {
        Ok(Some(row)) if row.state == "pending" => {
            return error_resp(
                409,
                "this request is still pending, no job has picked it up: cancel it instead",
            )
        }
        Ok(Some(_)) => {}
        Ok(None) => return error_resp(404, "no such promotion request"),
        Err(e) => return error_resp(500, &format!("promotion request: {e}")),
    }
    let detail = serde_json::json!({ "reason": b.reason.trim(), "by": actor.0, "at": chrono::Utc::now(), "marked_by_person": true });
    match store
        .cd_promotion_step(id, "failed", None, None, &detail)
        .await
    {
        Ok(row) => {
            cd_audit(
                &store,
                &actor.0,
                "cd.promotion.marked_failed",
                "promotion",
                &id.to_string(),
                &serde_json::json!({ "reason": b.reason.trim() }),
            )
            .await;
            json_ok_ser(&row)
        }
        Err(e) => step_refusal(e, "failed"),
    }
}

#[derive(serde::Deserialize)]
struct SetPause {
    system: String,
    paused: bool,
    #[serde(default)]
    reason: Option<String>,
}

/// `POST /api/v1/cd/pause` `{system, paused, reason}`: a signed-in
/// maintainer pauses or resumes the pipeline. Pausing needs a reason.
async fn v1_cd_set_pause(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Extension(subject): Extension<ActorSubject>,
    body: axum::body::Bytes,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if let Some(why) = pause_refusal(&st.auth.config(), &actor.0, subject.0.as_deref()) {
        return error_resp(403, why);
    }
    let b: SetPause = match serde_json::from_slice(&body) {
        Ok(b) => b,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    if !cd.knows_system(&b.system) {
        return error_resp(400, &format!("unknown system {:?}", b.system));
    }
    let reason = b.reason.as_deref().map(str::trim).filter(|r| !r.is_empty());
    if b.paused && reason.is_none() {
        return error_resp(400, "say why: pausing needs a reason");
    }
    let row = match store
        .cd_control_set(&b.system, b.paused, reason, &actor.0, subject.0.as_deref())
        .await
    {
        Ok(r) => r,
        Err(e) => return error_resp(500, &format!("pause switch: {e}")),
    };
    cd_audit(
        &store,
        &actor.0,
        if b.paused { "cd.pause" } else { "cd.resume" },
        "system",
        &b.system,
        &serde_json::json!({ "reason": reason }),
    )
    .await;
    json_ok_ser(&row)
}

/// `POST /api/v1/cd/versions`: the pipeline posts a version it built, with
/// the pull requests it carries. Idempotent.
async fn v1_cd_post_version(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    body: axum::body::Bytes,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let mut v: deja_store::NewCdVersion = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    if !cd.knows_system(&v.system) {
        return error_resp(400, &format!("unknown system {:?}", v.system));
    }
    if v.version.trim().is_empty() {
        return error_resp(400, "version is required");
    }
    if v.kind != "merge" && v.kind != "release" {
        return error_resp(400, "kind must be merge or release");
    }
    v.prs.retain(|p| !p.repo.trim().is_empty());
    if let Err(e) = store.cd_version_upsert(&v).await {
        return error_resp(500, &format!("version: {e}"));
    }
    // A release placed on main with no pull requests of its own (reconcile
    // placing one cut outside the pipeline) carries those of the merges
    // since the release before it, when that can be dated.
    if v.kind == "release" && v.released_from.is_some() && v.prs.is_empty() {
        fill_placed_release_prs(&store, &v.system, &v.version).await;
    }
    cd_audit(
        &store,
        &actor.0,
        "cd.version",
        "version",
        &format!("{}/{}", v.system, v.version),
        &serde_json::json!({ "kind": v.kind, "commit_sha": v.commit_sha, "prs": v.prs.len() }),
    )
    .await;
    json_ok(serde_json::json!({ "ok": true }))
}

/// `POST /api/v1/cd/deployments`: a job records what it asked an
/// environment to run and how that went. The version must be known.
async fn v1_cd_post_deployment(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    body: axum::body::Bytes,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let mut d: deja_store::NewCdDeployment = match serde_json::from_slice(&body) {
        Ok(d) => d,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    if !cd.knows_system(&d.system) {
        return error_resp(400, &format!("unknown system {:?}", d.system));
    }
    if !cd.knows_environment(&d.environment) {
        return error_resp(
            400,
            &format!(
                "unknown environment {:?}; [cd] has {}",
                d.environment,
                cd.environments.join(", ")
            ),
        );
    }
    if !CD_DEPLOYMENT_STATES.contains(&d.state.as_str()) {
        return error_resp(
            400,
            &format!("state must be one of {}", CD_DEPLOYMENT_STATES.join(", ")),
        );
    }
    if d.requested_by.trim().is_empty() {
        d.requested_by = actor.0.clone();
    }
    if d.detail.is_null() {
        d.detail = serde_json::json!({});
    }
    match store.cd_version_get(&d.system, &d.version).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return error_resp(
                409,
                &format!(
                    "unknown version {:?}: post it to /cd/versions first",
                    d.version
                ),
            )
        }
        Err(e) => return error_resp(500, &format!("version: {e}")),
    }
    let row = match store.cd_deployment_append(&d).await {
        Ok(r) => r,
        Err(e) => return error_resp(500, &format!("deployment: {e}")),
    };
    cd_audit(&store, &actor.0, "cd.deployment", "environment", &format!("{}/{}", d.system, d.environment),
        &serde_json::json!({ "version": d.version, "state": d.state, "requested_by": d.requested_by, "jenkins_build": d.jenkins_build })).await;
    json_ok_ser(&row)
}

/// `POST /api/v1/cd/environments/{env}/observed`: what Argo reports. A row
/// is appended only when it says something the newest row does not.
async fn v1_cd_post_observed(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Path(env): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    use deja_orchestrator::cd::{kind_of_version_name, transition, Latest, Observation};
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let obs: Observation = match serde_json::from_slice(&body) {
        Ok(o) => o,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    if !cd.knows_system(&obs.system) {
        return error_resp(400, &format!("unknown system {:?}", obs.system));
    }
    if !cd.knows_environment(&env) {
        return error_resp(400, &format!("unknown environment {env:?}"));
    }
    if obs.desired_version.trim().is_empty() {
        return error_resp(400, "desired_version is required");
    }
    let latest = match store.cd_latest_per_environment(&obs.system).await {
        Ok(rows) => rows
            .into_iter()
            .find(|r| r.environment == env)
            .map(|r| Latest {
                version: r.version,
                state: r.state,
            }),
        Err(e) => return error_resp(500, &format!("deployments: {e}")),
    };
    // The decision needs to know whether the synced version was live here
    // before; one query, asked ahead so the decision stays a pure function.
    let synced = obs.synced_version.clone().unwrap_or_default();
    let was_live = if synced.is_empty() {
        false
    } else {
        match store.cd_was_live(&obs.system, &env, &synced).await {
            Ok(b) => b,
            Err(e) => return error_resp(500, &format!("deployments: {e}")),
        }
    };
    let last_confirmed_version = match store
        .cd_latest_live_for_environment(&obs.system, &env)
        .await
    {
        Ok(row) => row.map(|r| r.version),
        Err(e) => return error_resp(500, &format!("deployments: {e}")),
    };
    let requester = match store
        .cd_requested_by(&obs.system, &env, &obs.desired_version)
        .await
    {
        Ok(r) => r,
        Err(e) => return error_resp(500, &format!("deployments: {e}")),
    };
    let asked = requester.is_some();
    let Some(t) = transition(
        latest.as_ref(),
        &obs,
        |v| v == obs.desired_version && asked,
        |v| v == synced && was_live,
        last_confirmed_version.as_deref(),
    ) else {
        return json_ok(serde_json::json!({ "appended": null }));
    };
    if let Err(e) = store
        .cd_version_ensure(&obs.system, &t.version, kind_of_version_name(&t.version))
        .await
    {
        return error_resp(500, &format!("version: {e}"));
    }
    let row = match store
        .cd_deployment_append(&deja_store::NewCdDeployment {
            system: obs.system.clone(),
            environment: env.clone(),
            version: t.version.clone(),
            state: t.state.clone(),
            // The row is the observation's, so `requested_by` says so; who
            // asked for the version, when someone did, rides on it.
            requested_by: "observed".to_owned(),
            requested_by_sub: requester.as_ref().and_then(|r| r.requested_by_sub.clone()),
            request_id: None,
            jenkins_build: requester.as_ref().and_then(|r| r.jenkins_build.clone()),
            detail: serde_json::json!({
                "out_of_band": t.out_of_band,
                "asked_by": requester.as_ref().map(|r| r.requested_by.clone()),
                "sync": obs.sync, "health": obs.health,
                "desired_version": obs.desired_version, "synced_version": obs.synced_version,
                "chart": obs.chart, "image_tag": obs.image_tag, "observed_at": obs.observed_at,
            }),
        })
        .await
    {
        Ok(r) => r,
        Err(e) => return error_resp(500, &format!("deployment: {e}")),
    };
    cd_audit(&store, &actor.0, "cd.observed", "environment", &format!("{}/{env}", obs.system),
        &serde_json::json!({ "version": t.version, "state": t.state, "out_of_band": t.out_of_band })).await;
    json_ok(serde_json::json!({ "appended": row }))
}

/// `GET /api/v1/cd/environments?system=`: every tracked environment with its
/// newest row and what it last ran for certain, in pipeline order.
async fn v1_cd_environments(
    State(st): State<AppState>,
    axum::extract::Query(q): Query,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let (latest, live) = match (
        store.cd_latest_per_environment(&system).await,
        store.cd_latest_live_per_environment(&system).await,
    ) {
        (Ok(a), Ok(b)) => (a, b),
        (Err(e), _) | (_, Err(e)) => return error_resp(500, &format!("deployments: {e}")),
    };
    let mut versions = std::collections::BTreeMap::new();
    for row in latest.iter().chain(live.iter()) {
        if !versions.contains_key(&row.version) {
            match store.cd_version_get(&system, &row.version).await {
                Ok(v) => {
                    versions.insert(row.version.clone(), v);
                }
                Err(e) => return error_resp(500, &format!("version: {e}")),
            }
        }
    }
    // Each environment's card carries the promotion replay of its live version
    // against what the NEXT environment runs now: the pair the card is about.
    // A replay against an older release of that environment is history, shown
    // on the version page, not current evidence; the last environment has
    // nothing to be promoted to, so no replay.
    let mut environments: Vec<serde_json::Value> = Vec::with_capacity(cd.environments.len());
    for (i, env) in cd.environments.iter().enumerate() {
        let l = latest.iter().find(|r| &r.environment == env);
        let v = live.iter().find(|r| &r.environment == env);
        let next_live = cd
            .environments
            .get(i + 1)
            .and_then(|n| live.iter().find(|r| &r.environment == n));
        let live_promotion_replay = match (v, next_live) {
            (Some(v), Some(n)) => match store
                .cd_promotion_replay_of_pair(&system, &v.version, &n.version)
                .await
            {
                Ok(h) => h,
                Err(e) => return error_resp(500, &format!("promotion replays: {e}")),
            },
            _ => None,
        };
        environments.push(serde_json::json!({
            "environment": env,
            "next_environment": cd.environments.get(i + 1),
            "latest": l,
            "live": v,
            "latest_version": l.and_then(|r| versions.get(&r.version)).cloned().flatten(),
            "live_version": v.and_then(|r| versions.get(&r.version)).cloned().flatten(),
            "live_promotion_replay": live_promotion_replay,
        }));
    }
    json_ok(serde_json::json!({ "system": system, "environments": environments }))
}

/// `GET /api/v1/cd/environments/{env}/deployments?system=&limit=`: history.
async fn v1_cd_environment_deployments(
    State(st): State<AppState>,
    Path(env): Path<String>,
    axum::extract::Query(q): Query,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    if !cd.knows_environment(&env) {
        return error_resp(404, &format!("unknown environment {env:?}"));
    }
    match store
        .cd_deployments_for_environment(&system, &env, cd_limit(&q, 200))
        .await
    {
        Ok(rows) => json_ok_ser(&rows),
        Err(e) => error_resp(500, &format!("deployments: {e}")),
    }
}

/// `GET /api/v1/cd/versions?system=&limit=`: versions newest first, each with
/// where it is on every environment it has touched.
async fn v1_cd_versions(State(st): State<AppState>, axum::extract::Query(q): Query) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let versions = match store.cd_versions_list(&system, cd_limit(&q, 100)).await {
        Ok(v) => v,
        Err(e) => return error_resp(500, &format!("versions: {e}")),
    };
    let places = match store.cd_latest_per_environment_version(&system).await {
        Ok(p) => p,
        Err(e) => return error_resp(500, &format!("deployments: {e}")),
    };
    let promotion_replays = match store.cd_latest_promotion_replay_per_version(&system).await {
        Ok(h) => h,
        Err(e) => return error_resp(500, &format!("promotion replays: {e}")),
    };
    let out: Vec<serde_json::Value> = versions
        .into_iter()
        .map(|v| {
            let where_: Vec<&deja_store::CdDeploymentRow> =
                places.iter().filter(|p| p.version == v.version).collect();
            let promotion_replay = promotion_replays.iter().find(|h| h.version == v.version);
            serde_json::json!({ "version": v, "where": where_, "promotion_replay": promotion_replay })
        })
        .collect();
    json_ok(serde_json::json!({ "system": system, "versions": out }))
}

/// `GET /api/v1/cd/versions/{version}?system=`: one version and its history.
async fn v1_cd_version(
    State(st): State<AppState>,
    Path(version): Path<String>,
    axum::extract::Query(q): Query,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let v = match store.cd_version_get(&system, &version).await {
        Ok(Some(v)) => v,
        Ok(None) => return error_resp(404, "no such version"),
        Err(e) => return error_resp(500, &format!("version: {e}")),
    };
    let rows = match store
        .cd_deployments_of_version(&system, &version, 200)
        .await
    {
        Ok(rows) => rows,
        Err(e) => return error_resp(500, &format!("deployments: {e}")),
    };
    match store
        .cd_promotion_replays_of_version(&system, &version, 50)
        .await
    {
        Ok(promotion_replays) => json_ok(
            serde_json::json!({ "version": v, "deployments": rows, "promotion_replays": promotion_replays }),
        ),
        Err(e) => error_resp(500, &format!("promotion replays: {e}")),
    }
}

/// `GET /api/v1/cd/versions/{version}/promotion-replays?system=`: a version's promotion replays
/// replays, newest first.
async fn v1_cd_version_promotion_replays(
    State(st): State<AppState>,
    Path(version): Path<String>,
    axum::extract::Query(q): Query,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    match store
        .cd_promotion_replays_of_version(&system, &version, cd_limit(&q, 50))
        .await
    {
        Ok(promotion_replays) => json_ok_ser(&promotion_replays),
        Err(e) => error_resp(500, &format!("promotion replays: {e}")),
    }
}

/// `POST /api/v1/cd/versions/{version}/promotion-replays`: the promotion-replay job records
/// that it is replaying a version against the next environment's release,
/// and then how that went. Append-only; the version must be known.
async fn v1_cd_post_promotion_replay(
    State(st): State<AppState>,
    Extension(actor): Extension<AuthenticatedActor>,
    Path(version): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let mut h: deja_store::NewCdPromotionReplay = match serde_json::from_slice(&body) {
        Ok(h) => h,
        Err(e) => return error_resp(400, &format!("invalid body: {e}")),
    };
    h.version = version;
    if !cd.knows_system(&h.system) {
        return error_resp(400, &format!("unknown system {:?}", h.system));
    }
    if h.against_version.trim().is_empty() {
        return error_resp(400, "against_version is required");
    }
    for (name, run) in [
        ("candidate_run", h.candidate_run.as_deref()),
        ("baseline_run", h.baseline_run.as_deref()),
    ] {
        if let Some(run) = run {
            if let Err(e) = run.parse::<RunId>() {
                return error_resp(400, &format!("{name}: {e}"));
            }
        }
    }
    if h.requested_by.trim().is_empty() {
        h.requested_by = actor.0.clone();
    }
    if h.detail.is_null() {
        h.detail = serde_json::json!({});
    }
    match store.cd_version_get(&h.system, &h.version).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return error_resp(
                409,
                &format!(
                    "unknown version {:?}: post it to /cd/versions first",
                    h.version
                ),
            )
        }
        Err(e) => return error_resp(500, &format!("version: {e}")),
    }
    let row = match store.cd_promotion_replay_append(&h).await {
        Ok(r) => r,
        Err(e) => return error_resp(500, &format!("promotion replay: {e}")),
    };
    cd_audit(&store, &actor.0, "cd.promotion_replay", "version", &format!("{}/{}", h.system, h.version),
        &serde_json::json!({ "against_version": h.against_version, "state": h.state, "verdict": h.verdict, "candidate_run": h.candidate_run, "baseline_run": h.baseline_run, "jenkins_build": h.jenkins_build })).await;
    json_ok_ser(&row)
}

/// `GET /api/v1/cd/versions/{version}/promotion-preview?system=&environment=`:
/// what promoting the version to `environment` would do, for the preview
/// page. The merges that ride along (`cd::carried_by`), each with its
/// merge-queue run's delta verdict and charged rows and its own promotion
/// replay against what the environment runs; the version's promotion
/// replay; and that replay's three-way delta regrouped by the merge that
/// first showed each divergence (`cd::attribute`). Reads only.
async fn v1_cd_promotion_preview(
    State(st): State<AppState>,
    Path(version): Path<String>,
    axum::extract::Query(q): Query,
) -> Response {
    use deja_orchestrator::cd::{attribute, carried_by};
    use deja_orchestrator::divergence::delta::Row;
    let cd = match require_cd(&st) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let system = match cd_system(&cd, &q) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let environment = match q
        .get("environment")
        .map(String::as_str)
        .filter(|e| !e.is_empty())
    {
        Some(e) if cd.environments.iter().any(|x| x == e) => e.to_owned(),
        Some(e) => return error_resp(400, &format!("unknown environment {e:?}")),
        None => return error_resp(400, "environment is required"),
    };
    let v = match store.cd_version_get(&system, &version).await {
        Ok(Some(v)) => v,
        Ok(None) => return error_resp(404, "no such version"),
        Err(e) => return error_resp(500, &format!("version: {e}")),
    };
    let versions = match store.cd_versions_list(&system, 200).await {
        Ok(v) => v,
        Err(e) => return error_resp(500, &format!("versions: {e}")),
    };
    let live = match store
        .cd_latest_live_for_environment(&system, &environment)
        .await
    {
        Ok(l) => l,
        Err(e) => return error_resp(500, &format!("environment: {e}")),
    };
    let target_live = match &live {
        Some(l) => match versions.iter().find(|x| x.version == l.version) {
            Some(x) => Some(x.clone()),
            None => store
                .cd_version_get(&system, &l.version)
                .await
                .ok()
                .flatten(),
        },
        None => None,
    };
    let carried: Option<Vec<deja_store::CdVersionRow>> =
        carried_by(&versions, &version, target_live.as_ref())
            .map(|c| c.into_iter().cloned().collect());
    // When where to stop is not known, every merge up to this one: an upper
    // bound, said so on the page, rather than this merge alone.
    let merges: Vec<deja_store::CdVersionRow> = match &carried {
        Some(c) => c.clone(),
        None => deja_orchestrator::cd::carried_at_most(&versions, &version, CARRIED_AT_MOST)
            .into_iter()
            .cloned()
            .collect(),
    };

    fn rows_of(body: &serde_json::Value) -> Vec<Row> {
        body.get("rows")
            .and_then(|r| serde_json::from_value::<Vec<Row>>(r.clone()).ok())
            .unwrap_or_default()
    }

    // Each merge that rides along: its queue run's delta and its own
    // promotion replay. Newest first here, as the page lists them.
    let mut carried_out = Vec::with_capacity(merges.len());
    let mut queues: Vec<(String, Vec<Row>)> = Vec::with_capacity(merges.len());
    for m in &merges {
        let queue = queue_run_of(&store, m).await;
        let (summary, rows) = match &queue {
            Some(qr) => match delta_for_run(&st, &qr.run_id, &qr.delta_against).await {
                Ok(body) => (
                    serde_json::json!({ "run_id": qr.run_id, "source": qr.source, "delta_against": qr.delta_against, "verdict": body["verdict"].clone() }),
                    rows_of(&body),
                ),
                Err(why) => (
                    serde_json::json!({ "run_id": qr.run_id, "source": qr.source, "delta_against": qr.delta_against, "unavailable": why.to_json() }),
                    Vec::new(),
                ),
            },
            None => (serde_json::Value::Null, Vec::new()),
        };
        let replay = match &target_live {
            Some(t) => store
                .cd_promotion_replay_of_pair(&system, &m.version, &t.version)
                .await
                .ok()
                .flatten(),
            None => None,
        };
        let charged: Vec<&Row> = rows.iter().filter(|r| r.bucket.charges_y()).collect();
        carried_out.push(serde_json::json!({
            "version": m,
            "queue": summary,
            "queue_rows": charged,
            "promotion_replay": replay,
        }));
        queues.push((m.version.clone(), rows));
    }
    queues.reverse(); // oldest first, as `attribute` wants

    // The picked version's promotion replay and the delta behind it, laid
    // on the merges.
    let replay = match &target_live {
        Some(t) => store
            .cd_promotion_replay_of_pair(&system, &version, &t.version)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let diff = match &replay {
        Some(h) => match (h.candidate_run.as_deref(), h.baseline_run.as_deref()) {
            (Some(y), Some(m)) => {
                // The run's own delta is cached beside its ledger; any other
                // pairing is computed on the spot, as v1_delta does.
                let declared = run_params_for(&st, y).await.and_then(|p| p.delta_against);
                let result = if declared.as_deref() == Some(m) {
                    delta_for_run(&st, y, m).await
                } else {
                    delta_between(&st, y, m).await
                };
                match result {
                    Ok(body) => {
                        let a = attribute(rows_of(&body), &queues);
                        serde_json::json!({
                            "verdict": body["verdict"], "buckets": body["buckets"], "lanes": body["lanes"],
                            "requests": body["requests"], "covered_correlations": body["covered_correlations"],
                            "uncovered": body["uncovered"], "clean": body["clean"], "tape": body["tape"], "sides": body["sides"],
                            "groups": a.groups, "unattributed": a.unattributed, "fixed": a.fixed,
                        })
                    }
                    Err(why) => why.to_json(),
                }
            }
            _ => {
                let running = matches!(h.state, deja_store::PromotionReplayState::Requested);
                serde_json::json!({
                    "unavailable": if running {
                        "the promotion replay is still running".to_owned()
                    } else {
                        format!("the promotion replay is {} and names no runs to compare", h.state)
                    },
                    "unavailable_kind": if running { "pending" } else { "refused" },
                })
            }
        },
        None => serde_json::json!({
            "unavailable": match &target_live {
                Some(t) => format!("no promotion replay of {version} against {}, which {environment} runs", t.version),
                None => format!("{environment} runs nothing recorded, so there is nothing to replay against"),
            },
            "unavailable_kind": "refused",
        }),
    };
    json_ok(serde_json::json!({
        "version": v,
        "environment": environment,
        "target_live": target_live,
        "carried_known": carried.is_some(),
        "carried_at_most": CARRIED_AT_MOST,
        "carried": carried_out,
        "promotion_replay": replay,
        "diff": diff,
    }))
}

/// How many merges a preview lists when it cannot tell where the target's
/// release sits: each one's runs are looked up, so the page stays quick.
const CARRIED_AT_MOST: usize = 30;

/// The run that says what a merge changed: its merge-queue replay (the
/// queue sha against main's base), else its newest pull-request run that
/// was measured against a baseline. `None` when déjà has neither.
struct QueueRun {
    run_id: String,
    source: &'static str,
    delta_against: String,
}

async fn queue_run_of(store: &deja_store::Store, m: &deja_store::CdVersionRow) -> Option<QueueRun> {
    let pr = m.prs.first()?;
    let ids = store
        .runs_for_pull_request(&pr.repo.to_lowercase(), pr.pr_number, 10)
        .await
        .ok()?;
    let mut fallback = None;
    for id in ids {
        let Ok(Some(row)) = store.get_run(&id).await else {
            continue;
        };
        if row.state != "completed" {
            continue;
        }
        let Ok(params) = serde_json::from_value::<deja_orchestrator::RunParams>(row.params) else {
            continue;
        };
        let Some(against) = params.delta_against else {
            continue;
        };
        if params
            .label
            .as_deref()
            .is_some_and(|l| l.starts_with(deja_orchestrator::cd::QUEUE_LABEL))
        {
            return Some(QueueRun {
                run_id: id,
                source: "queue",
                delta_against: against,
            });
        }
        if fallback.is_none() {
            fallback = Some(QueueRun {
                run_id: id,
                source: "pr",
                delta_against: against,
            });
        }
    }
    fallback
}

/// `GET /api/v1/cd/pull-requests/{owner}/{repo}/{number}`: the versions
/// carrying one pull request and where each is.
async fn v1_cd_pull_request(
    State(st): State<AppState>,
    Path((owner, repo, number)): Path<(String, String, i64)>,
) -> Response {
    if require_cd(&st).is_err() {
        return error_resp(
            404,
            "deployment tracking is off: no [cd] block in the configuration",
        );
    }
    let store = match require_store(&st) {
        Ok(s) => s,
        Err(r) => return r,
    };
    let full = format!("{owner}/{repo}");
    let versions = match store.cd_versions_of_pull_request(&full, number).await {
        Ok(v) => v,
        Err(e) => return error_resp(500, &format!("versions: {e}")),
    };
    let mut out = Vec::with_capacity(versions.len());
    for v in versions {
        let places = match store
            .cd_deployments_of_version(&v.system, &v.version, 50)
            .await
        {
            Ok(rows) => rows,
            Err(e) => return error_resp(500, &format!("deployments: {e}")),
        };
        // Newest row per environment: where this version is now.
        let mut seen = std::collections::BTreeSet::new();
        let where_: Vec<&deja_store::CdDeploymentRow> = places
            .iter()
            .filter(|p| seen.insert(p.environment.clone()))
            .collect();
        out.push(serde_json::json!({ "version": v, "where": where_ }));
    }
    json_ok(
        serde_json::json!({ "repo": full.to_ascii_lowercase(), "pr_number": number, "versions": out }),
    )
}

// ---------------------------------------------------------------------------
// Embedded dashboard
// ---------------------------------------------------------------------------

async fn spa_fallback(uri: axum::http::Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    let (name, asset) = match WebAssets::get(path) {
        Some(a) if !path.is_empty() => (path, a),
        _ => match WebAssets::get("index.html") {
            Some(a) => ("index.html", a),
            None => return error_resp(404, "dashboard not built"),
        },
    };
    let mime = mime_guess::from_path(name).first_or_octet_stream();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, mime.as_ref().to_owned())],
        asset.data.into_owned(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {

    #![allow(clippy::unwrap_used)]

    /// The bin's tests share one process environment too. See the lib's
    /// `test_env` for why readers hold this as well as writers.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn run_history_cursor_preserves_timestamp_ties_and_rejects_bad_positions() {
        let cursor = run_page_cursor(Some(
            r#"{"created_at":"2026-11-24T08:13:00.123456Z","run_id":"run-b"}"#,
        ))
        .unwrap()
        .unwrap();
        assert_eq!(cursor.run_id, "run-b");
        assert_eq!(cursor.created_at.timestamp_subsec_micros(), 123456);
        let encoded = serde_json::to_string(&cursor).unwrap();
        assert_eq!(
            run_page_cursor(Some(&encoded)).unwrap().unwrap().created_at,
            cursor.created_at
        );
        assert!(run_page_cursor(None).unwrap().is_none());
        assert!(run_page_cursor(Some("garbage")).is_err());
        assert!(
            run_page_cursor(Some(r#"{"created_at":"2026-11-24T08:13:00Z","run_id":""}"#)).is_err()
        );
    }

    #[test]
    fn run_history_rows_carry_the_live_stage_only_while_unfinished() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        deja_orchestrator::write_json(&state.root.run_path("run-live"), &pending_run("run-live"))
            .unwrap();
        let mut waiting = serde_json::json!({});
        attach_live(&state.root, "run-live", "pending", &mut waiting);
        assert!(
            waiting["live"].is_object(),
            "an unfinished row says where it is"
        );
        let mut done = serde_json::json!({});
        attach_live(&state.root, "run-live", "completed", &mut done);
        assert!(
            done.get("live").is_none(),
            "a finished row reads no live file"
        );
        let mut gone = serde_json::json!({});
        attach_live(&state.root, "no-such-run", "pending", &mut gone);
        assert!(
            gone.get("live").is_none(),
            "a missing live file adds nothing"
        );
    }

    #[tokio::test]
    async fn run_history_page_is_an_api_route_and_rejects_invalid_cursors() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        let (status, body) =
            get_json(state.clone(), "/api/v1/runs/page?cursor=invalid".into()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(error_of(&body).contains("cursor"));
        let (status, body) =
            get_json(state.clone(), "/api/v1/runs/page?result=unheard-of".into()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(error_of(&body).contains("result"));
        let (status, body) = get_json(
            state,
            "/api/v1/runs/page?system=example&result=review&main=true".into(),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            error_of(&body).contains("store unavailable"),
            "must not fall through to the SPA or single-run route"
        );
    }

    /// Naming the default system means what omitting it means, and both mean
    /// the bucket the default system DECLARED. There is no fallback to the
    /// orchestrator's own bucket any more: a system that has not declared where
    /// its recordings are cannot be scanned for them, the default included.
    /// The WIRING, not just the seam: proof the handler consults the system
    /// resolver at all. An undeclared system can only produce a 400 through the
    /// new resolution — before it, `?system=` was ignored entirely and the
    /// request went on to S3 under the deployment's own bucket. Needs no S3,
    /// because the refusal happens before any store is built.
    #[test]
    fn the_correlations_endpoint_refuses_an_undeclared_system() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        std::env::set_var(
            "DEJA_CONFIG_TOML",
            "default_system = \"hyperswitch\"\n[systems.hyperswitch]\ns3_bucket = \"hyperswitch-art\"\n",
        );
        let dir = tempfile::tempdir().unwrap();
        let response = rt.block_on(v1_recording_correlations(
            axum::extract::State(test_state(dir.path())),
            axum::extract::Path("rec-whatever".to_owned()),
            axum::extract::Query(CorrelationsQuery {
                limit: None,
                offset: None,
                q: None,
                system: Some("zzz".to_owned()),
            }),
        ));
        std::env::remove_var("DEJA_CONFIG_TOML");

        assert_eq!(
            response.status(),
            axum::http::StatusCode::BAD_REQUEST,
            "an undeclared system is refused, not scanned for in the default bucket"
        );
        let body = rt
            .block_on(axum::body::to_bytes(response.into_body(), 64 * 1024))
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert!(
            body.contains("systems.zzz") && body.contains("correlations"),
            "the refusal names what to declare AND which endpoint refused: {body}"
        );
    }

    /// Both recording endpoints answer questions about the same recording, so
    /// they must resolve it the same way. `/recordings/available?system=prism`
    /// reported a recording in `ucs-deja` while
    /// `/recordings/{id}/correlations?system=prism` looked in the default
    /// bucket and answered "is not in s3://hyperswitch-art/landing/v1" — a
    /// recording that existed to one endpoint and not to its sibling.
    ///
    /// Values are the deployment's own, so this fails if the document changes
    /// shape rather than passing against a plausible invention.
    #[test]
    fn both_recording_endpoints_resolve_a_system_the_same_way() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var(
            "DEJA_CONFIG_TOML",
            "default_system = \"hyperswitch\"\n\
             [systems.hyperswitch]\ns3_bucket = \"hyperswitch-art\"\n\
             [systems.prism]\ns3_bucket = \"ucs-deja\"\n",
        );
        let prism = scan_scope(Some("prism"));
        let hyperswitch = scan_scope(Some("hyperswitch"));
        let omitted = scan_scope(None);
        let undeclared = scan_scope(Some("zzz"));
        std::env::remove_var("DEJA_CONFIG_TOML");

        assert_eq!(
            prism.as_ref().map(|(b, _)| b.bucket.as_str()),
            Ok("ucs-deja"),
            "a prism recording is in prism's bucket, whichever endpoint asks"
        );
        assert_eq!(
            hyperswitch.as_ref().map(|(b, _)| b.bucket.as_str()),
            Ok("hyperswitch-art")
        );
        assert_eq!(hyperswitch, omitted, "naming the default is omitting it");
        let refusal = undeclared.expect_err("an undeclared system is refused");
        assert!(
            refusal.contains("declared") && refusal.contains("systems.zzz"),
            "and the refusal names what to declare: {refusal}"
        );
    }

    #[test]
    fn naming_the_default_system_means_what_omitting_it_means() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let default = deja_orchestrator::default_system();
        std::env::set_var(
            "DEJA_CONFIG_TOML",
            format!(
                "[systems.{default}]\ns3_bucket = \"declared-art\"\nrecording_root = \"landing/v7\"\n[systems.other]\ns3_bucket = \"other-art\"\ns3_prefix = \"other/\"\n"
            ),
        );
        let named = scan_scope(Some(default));
        let omitted = scan_scope(None);
        let other = scan_scope(Some("other"));
        let unknown = scan_scope(Some("zzz"));
        std::env::remove_var("DEJA_CONFIG_TOML");

        assert_eq!(
            named, omitted,
            "the same scope, whichever way it is asked for"
        );
        let at = |bucket: &str, prefix: &str| deja_orchestrator::system::RecordingBucket {
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
        };
        assert_eq!(
            named,
            Ok((at("declared-art", ""), "landing/v7".to_owned())),
            "the DECLARED bucket, not the orchestrator's own"
        );
        assert_eq!(
            other,
            Ok((at("other-art", "other"), "landing/v1".to_owned())),
            "a declared prefix travels with its bucket, normalised"
        );
        let err = unknown.expect_err("an undeclared system is refused by name");
        assert!(
            err.contains("zzz") && err.contains("systems.zzz.s3_bucket"),
            "{err}"
        );

        // Undeclared, the default is refused too — asking the orchestrator's
        // own bucket for recordings would be a wrong answer wearing a
        // confident label.
        let bare = scan_scope(None);
        assert!(bare.is_err(), "no declaration, no scan: {bare:?}");
    }

    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    /// The guard the type exists to enforce, on the endpoints that had skipped it.
    ///
    /// `RunId` refuses anything carrying a path separator or a parent reference,
    /// and its own doc says the check happens during extraction so "there is
    /// nothing for a new handler to remember to call and nothing for an existing
    /// one to have skipped". Five handlers had skipped it, by taking
    /// `Path<String>` instead — which is how a check documented as unskippable
    /// gets skipped: the seam is opt-in by TYPE, and the comment asserts the
    /// property rather than enforcing it.
    ///
    /// `run_stream` is the one that mattered. It carries no auth layer and its id
    /// reached `runs::get`, which resolves to a filesystem path.
    ///
    /// The body is asserted, not just the status, so a refusal is attributable
    /// to the run-id check rather than to a later failure that happens to share
    /// a status. On these four the statuses differ anyway when the guard is
    /// removed — the stream yields 200 with an SSE error event, the store-backed
    /// three yield the store's own refusal — but `v1_kill_run` answers a wrong
    /// executor with the same 400 this asserts, so status alone is not a safe
    /// thing to rely on for the family.
    #[tokio::test]
    async fn a_run_id_carrying_a_traversal_is_refused_before_the_handler() {
        let dir = tempfile::tempdir().unwrap();
        let app = Router::new()
            .route("/runs/{run_id}/stages", get(v1_run_stages))
            .route("/runs/{run_id}/logs", get(v1_run_logs))
            .route("/runs/{run_id}/artifacts", get(v1_run_artifacts))
            .route("/runs/{run_id}/stream", get(run_stream))
            .with_state(test_state(dir.path()));

        for suffix in ["stages", "logs", "artifacts", "stream"] {
            let uri = format!("/runs/..%2F..%2Fetc%2Fpasswd/{suffix}");
            let response = app
                .clone()
                .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            let text = String::from_utf8_lossy(&body);
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "/{suffix} must refuse a traversal id: {text}"
            );
            assert!(
                text.contains("run id must be plain"),
                "/{suffix} must refuse it AS a malformed run id, not as some \
                 later failure that happens to share a status: {text}"
            );
        }
    }

    async fn ok(Extension(actor): Extension<AuthenticatedActor>) -> String {
        actor.0
    }

    async fn read_ok() -> &'static str {
        "read-ok"
    }

    // Human mutation boundary (POST /runs): X-Deja-Actor only, no service token.
    fn human_router() -> Router {
        let create_run = post(ok).route_layer(middleware::from_fn(require_human_auth));
        Router::new().route("/runs", create_run.get(read_ok))
    }

    // Service callback boundary (POST /runs/{id}/events): X-Deja-Actor plus the
    // bearer token when DEJA_API_SERVICE_TOKEN is configured.
    fn service_router(auth: MutationAuth) -> Router {
        let ingest =
            post(ok).route_layer(middleware::from_fn_with_state(auth, require_service_auth));
        Router::new().route("/events", ingest)
    }

    async fn oneshot_status(
        router: Router,
        uri: &str,
        method: Method,
        token: Option<&str>,
        actor: Option<&str>,
    ) -> StatusCode {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        if let Some(actor) = actor {
            builder = builder.header("X-Deja-Actor", actor);
        }
        router
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    async fn human_status(method: Method, token: Option<&str>, actor: Option<&str>) -> StatusCode {
        oneshot_status(human_router(), "/runs", method, token, actor).await
    }

    async fn service_status(
        auth: MutationAuth,
        token: Option<&str>,
        actor: Option<&str>,
    ) -> StatusCode {
        oneshot_status(service_router(auth), "/events", Method::POST, token, actor).await
    }

    #[tokio::test]
    async fn human_create_allows_actor_only() {
        assert_eq!(
            human_status(Method::POST, None, Some("local-dev")).await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn human_create_does_not_require_service_token() {
        // The point of the split: a human scheduling a run never presents the
        // service token, even where one is configured (it's a service secret).
        assert_eq!(
            human_status(Method::POST, None, Some("hosted-user")).await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn human_create_denies_anonymous() {
        assert_eq!(
            human_status(Method::POST, None, None).await,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn human_read_routes_are_open() {
        assert_eq!(human_status(Method::GET, None, None).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn service_callback_requires_configured_token() {
        let auth = MutationAuth {
            service_token: Some(Arc::<str>::from("sandbox-secret")),
        };
        let missing = service_status(auth.clone(), None, Some("runner")).await;
        let wrong = service_status(auth.clone(), Some("wrong"), Some("runner")).await;
        let allowed = service_status(auth, Some("sandbox-secret"), Some("runner")).await;

        assert_eq!(missing, StatusCode::UNAUTHORIZED);
        assert_eq!(wrong, StatusCode::UNAUTHORIZED);
        assert_eq!(allowed, StatusCode::OK);
    }

    #[tokio::test]
    async fn service_callback_denies_anonymous() {
        let auth = MutationAuth {
            service_token: Some(Arc::<str>::from("sandbox-secret")),
        };
        assert_eq!(
            service_status(auth, Some("sandbox-secret"), None).await,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn service_callback_allows_actor_when_no_token_configured() {
        assert_eq!(
            service_status(
                MutationAuth {
                    service_token: None,
                },
                None,
                Some("runner"),
            )
            .await,
            StatusCode::OK
        );
    }

    const LEDGER_ROW: &str = r#"{"correlation_id":"c1","boundary":"redis","trait_name":"Cache","method_name":"get","kind":"matched","blocking":false}"#;

    #[test]
    fn unadmitted_run_cleanup_is_confined_to_its_run_store() {
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        let path = root.run_path("queued-run");
        std::fs::write(&path, "{}").unwrap();
        remove_unadmitted_run(&root, "queued-run").unwrap();
        assert!(!path.exists());
        assert_eq!(
            remove_unadmitted_run(&root, "missing-run")
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );

        let outside = dir.path().join("outside.json");
        std::fs::write(&outside, "keep").unwrap();
        assert!(remove_unadmitted_run(&root, "../outside").is_err());
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "keep");

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, root.run_path("linked-run")).unwrap();
            assert!(remove_unadmitted_run(&root, "linked-run").is_err());
            assert_eq!(std::fs::read_to_string(&outside).unwrap(), "keep");

            let sibling = root.run_path("admitted-run");
            std::fs::write(&sibling, "already admitted").unwrap();
            std::os::unix::fs::symlink(&sibling, root.run_path("redirected-run")).unwrap();
            assert!(remove_unadmitted_run(&root, "redirected-run").is_err());
            assert_eq!(
                std::fs::read_to_string(&sibling).unwrap(),
                "already admitted"
            );
        }
    }

    #[test]
    fn preview_reuses_semantic_identity_and_revocable_noise_rules() {
        use base64::Engine as _;
        use deja_orchestrator::policy::{
            BoundaryPolicyDocument, BoundaryPolicySnapshot, BoundaryRule, BoundarySelector,
            NoiseTarget,
        };
        let args = |raw: &str| {
            serde_json::json!({
                "method":"POST",
                "request":{"data":base64::engine::general_purpose::STANDARD.encode(raw)}
            })
        };
        let mut row = serde_json::json!({
            "correlation_id":"c1",
            "boundary":"api",
            "trait_name":"service",
            "method_name":"send",
            "kind":"value_diverged",
            "blocking":true,
            "source_event_global_sequence":7,
            "served_event_global_sequence":7,
            "semantic_pair":true,
            "recorded":{"args":args(r#"{"X-A":"a","X-B":"b"}"#)},
            "observed":{"args":args(r#"{"X-B":"b","X-A":"a"}"#)}
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("call-ledger.jsonl");
        let snapshot = |rules: Vec<BoundaryRule>| {
            let doc = BoundaryPolicyDocument { rules };
            BoundaryPolicySnapshot {
                revision_id: None,
                digest: doc.canonical_digest().expect("valid policy"),
                rules: doc.rules,
            }
        };
        std::fs::write(&path, format!("{row}\n")).unwrap();
        let strict = preview_boundary_policy_file(&path, "run-1", &snapshot(Vec::new())).unwrap();
        assert_eq!(strict["total_rows"], 1);
        assert_eq!(strict["would_absorb"], 1);
        assert_eq!(
            strict["examples"][0]["classification"],
            "semantic_equivalent"
        );

        row["observed"]["args"] = args(r#"{"X-B":"b","X-A":"changed"}"#);
        std::fs::write(&path, format!("{row}\n")).unwrap();
        let blocked = preview_boundary_policy_file(&path, "run-1", &snapshot(Vec::new())).unwrap();
        assert_eq!(blocked["would_remain_blocking"], 1);
        let rule = BoundaryRule {
            selector: BoundarySelector {
                boundary: "api".into(),
                trait_name: "service".into(),
                method_name: "send".into(),
            },
            source_path: Some("/request/data".into()),
            target: NoiseTarget::Scalar {
                json_pointer: "/X-A".into(),
            },
        };
        let allowed =
            preview_boundary_policy_file(&path, "run-1", &snapshot(vec![rule.clone()])).unwrap();
        assert_eq!(allowed["would_absorb"], 1);
        assert_eq!(allowed["examples"][0]["classification"], "approved_noise");
        assert!(
            !allowed.to_string().contains("changed"),
            "preview exposes no raw args"
        );
        row["served_event_global_sequence"] = serde_json::Value::Null;
        std::fs::write(&path, format!("{row}\n")).unwrap();
        let execute_pair =
            preview_boundary_policy_file(&path, "run-1", &snapshot(vec![rule.clone()])).unwrap();
        assert_eq!(execute_pair["would_absorb"], 1);
        assert_eq!(
            execute_pair["examples"][0]["classification"],
            "approved_noise"
        );
        row["semantic_pair"] = serde_json::json!(false);
        std::fs::write(&path, format!("{row}\n")).unwrap();
        let untrusted =
            preview_boundary_policy_file(&path, "run-1", &snapshot(vec![rule])).unwrap();
        assert_eq!(untrusted["would_absorb"], 0);
        assert_eq!(untrusted["would_remain_blocking"], 1);
        assert_eq!(untrusted["examples"][0]["classification"], "untrusted_pair");
    }

    /// A compose run in `status`, with `ledger` as its call ledger if given.
    fn run_with_ledger(
        dir: &std::path::Path,
        id: &str,
        status: RunStatus,
        ledger: Option<&str>,
    ) -> AppState {
        let st = test_state(dir);
        let mut run = pending_run(id);
        run.status = status;
        deja_orchestrator::write_json(&st.root.run_path(id), &run).unwrap();
        if let Some(ledger) = ledger {
            std::fs::write(st.root.call_ledger_path(id), ledger).unwrap();
        }
        st
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A missing ledger is pending while the run can still publish one, and
    /// refused once it has finished without one: only the first is worth
    /// asking again about.
    #[test]
    fn a_missing_ledger_is_pending_until_the_run_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let running = run_with_ledger(dir.path(), "run-a", RunStatus::Running, None);
        let finished = run_with_ledger(dir.path(), "run-b", RunStatus::Completed, None);
        let rt = rt();
        match rt.block_on(behaviour_tree_for(&running, "run-a")) {
            Err(why @ Unavailable::Pending(_)) => assert_eq!(why.kind(), "pending"),
            other => panic!("expected pending, got {other:?}"),
        }
        match rt.block_on(behaviour_tree_for(&finished, "run-b")) {
            Err(why @ Unavailable::Refused(_)) => assert_eq!(why.kind(), "refused"),
            other => panic!("expected refused, got {other:?}"),
        }
    }

    /// A published artifact that has not been hydrated yet will arrive, so it
    /// is pending even for a finished run.
    #[test]
    fn a_registered_but_absent_artifact_is_pending() {
        let dir = tempfile::tempdir().unwrap();
        let st = run_with_ledger(dir.path(), "run-c", RunStatus::Completed, Some(LEDGER_ROW));
        let registered: std::collections::BTreeSet<String> = ["call_ledger", "http_diffs"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        match tree_sources(&st, "run-c", Some(&registered), Some("completed")) {
            Err(Unavailable::Pending(why)) => assert!(why.contains("http diffs"), "{why}"),
            Err(other) => panic!("expected pending, got {other:?}"),
            Ok(_) => panic!("expected pending, got sources"),
        }
        assert!(
            tree_sources(&st, "run-c", None, Some("completed")).is_ok(),
            "unregistered diffs are simply none"
        );
    }

    /// A ledger that does not parse whole builds nothing and caches nothing: a
    /// short tree would read the addresses past the cut as reproduced.
    #[test]
    fn a_torn_ledger_builds_no_tree_and_caches_none() {
        let dir = tempfile::tempdir().unwrap();
        let torn = format!("{LEDGER_ROW}\n{{\"correlation_id\":\"c2\",\"bound");
        let st = run_with_ledger(dir.path(), "run-d", RunStatus::Completed, Some(&torn));
        let cache = st
            .root
            .call_ledger_path("run-d")
            .with_extension("behaviour-tree.jsonl");
        match rt().block_on(behaviour_tree_for(&st, "run-d")) {
            Err(Unavailable::Refused(why)) => assert!(why.contains("line 2"), "{why}"),
            other => panic!("expected refused, got {other:?}"),
        }
        assert!(!cache.exists(), "nothing short is cached");

        let whole = run_with_ledger(dir.path(), "run-e", RunStatus::Completed, Some(LEDGER_ROW));
        let tree = rt().block_on(behaviour_tree_for(&whole, "run-e")).unwrap();
        assert_eq!(tree.correlations.len(), 1);
        assert!(whole
            .root
            .call_ledger_path("run-e")
            .with_extension("behaviour-tree.jsonl")
            .exists());
    }

    /// The tree records the event schema its candidate captured under, read
    /// off the observed stream.
    #[test]
    fn the_tree_carries_the_candidates_event_schema() {
        let dir = tempfile::tempdir().unwrap();
        let st = run_with_ledger(dir.path(), "run-f", RunStatus::Completed, Some(LEDGER_ROW));
        std::fs::write(
            st.root.observed_path("run-f"),
            r#"{"record_kind":"boundary_event","event_schema_version":10}"#,
        )
        .unwrap();
        let tree = rt().block_on(behaviour_tree_for(&st, "run-f")).unwrap();
        assert_eq!(tree.event_schema_versions, [10].into_iter().collect());
    }

    #[test]
    fn tree_cache_tracks_published_http_decisions_without_rewriting_the_scorecard() {
        use divergence::{
            behaviour_tree::{Address, BehaviourTree, HttpComparisonMode},
            HttpBodyClassification, HttpComparison, HttpResponseComparison, Scorecard,
        };
        let dir = tempfile::tempdir().unwrap();
        let st = run_with_ledger(
            dir.path(),
            "run-http",
            RunStatus::Completed,
            Some(LEDGER_ROW),
        );
        let diff: deja_kernel::HttpDiff = serde_json::from_value(serde_json::json!({
            "correlation_id":"c1", "request_sequence":0, "request_path":"/test",
            "status_baseline":200, "status_candidate":200, "status_match":true,
            "body_diff":[{"json_path":"$.items[0]", "baseline":1, "candidate":2}]
        }))
        .unwrap();
        std::fs::write(
            st.root.http_diff_path("run-http"),
            format!("{}\n", serde_json::to_string(&diff).unwrap()),
        )
        .unwrap();
        let before = rt().block_on(behaviour_tree_for(&st, "run-http")).unwrap();
        assert!(before
            .entries
            .iter()
            .any(|e| matches!(e.address, Address::Body { .. })));
        let mut card = Scorecard::empty("run-http".into());
        card.http_comparison = Some(HttpComparison {
            version: 1,
            responses: vec![HttpResponseComparison {
                correlation_id: "c1".into(),
                request_sequence: 0,
                body: HttpBodyClassification::default(),
            }],
        });
        let published = serde_json::to_string(&card).unwrap();
        std::fs::write(st.root.scorecard_path("run-http"), &published).unwrap();
        let native = rt().block_on(behaviour_tree_for(&st, "run-http")).unwrap();
        assert_eq!(native.http_comparison_mode, HttpComparisonMode::Classified);
        assert!(!native
            .entries
            .iter()
            .any(|e| matches!(e.address, Address::Body { .. })));
        let compatible = rt()
            .block_on(behaviour_tree_for_mode(
                &st,
                "run-http",
                Some(HttpComparisonMode::Legacy),
            ))
            .unwrap();
        assert_eq!(compatible.http_comparison_mode, HttpComparisonMode::Legacy);
        assert!(compatible
            .entries
            .iter()
            .any(|e| matches!(e.address, Address::Body { .. })));
        let cache =
            deja_orchestrator::behaviour_tree_cache_of(&st.root.call_ledger_path("run-http"));
        let cached = BehaviourTree::from_jsonl(&std::fs::read_to_string(cache).unwrap()).unwrap();
        assert_eq!(cached.http_comparison_mode, HttpComparisonMode::Classified);
        assert_eq!(
            std::fs::read_to_string(st.root.scorecard_path("run-http")).unwrap(),
            published
        );
        card.http_comparison.as_mut().unwrap().version = 2;
        std::fs::write(
            st.root.scorecard_path("run-http"),
            serde_json::to_string(&card).unwrap(),
        )
        .unwrap();
        assert!(
            matches!(rt().block_on(behaviour_tree_for(&st, "run-http")), Err(Unavailable::Refused(why)) if why.contains("unsupported HTTP comparison"))
        );
    }

    #[test]
    fn registered_scorecard_must_arrive_before_building_a_legacy_tree() {
        let dir = tempfile::tempdir().unwrap();
        let st = run_with_ledger(
            dir.path(),
            "run-card",
            RunStatus::Completed,
            Some(LEDGER_ROW),
        );
        let registered = [
            artifact_kinds::CALL_LEDGER.name,
            artifact_kinds::SCORECARD.name,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        assert!(
            matches!(tree_sources(&st, "run-card", Some(&registered), Some("completed")), Err(Unavailable::Pending(why)) if why.contains("scorecard"))
        );
    }

    #[test]
    fn the_row_says_which_kind_of_unavailable() {
        let computed = |pass| Ok(serde_json::json!({ "verdict": { "pass": pass } }));
        assert_eq!(delta_verdict_word(computed(true).as_ref()), "pass");
        assert_eq!(delta_verdict_word(computed(false).as_ref()), "fail");
        // Once acknowledgements are counted, the effective word is the row's.
        let overlaid =
            Ok(serde_json::json!({ "verdict": { "pass": false, "effective": "acknowledged" } }));
        assert_eq!(delta_verdict_word(overlaid.as_ref()), "acknowledged");
        assert_eq!(
            delta_verdict_word(Err(&Unavailable::Pending(String::new()))),
            "pending"
        );
        assert_eq!(
            delta_verdict_word(Err(&Unavailable::Refused(String::new()))),
            "refused"
        );
        // A reader sees a tape mismatch as its own kind; the run row keeps
        // its four words and records a refusal.
        let mismatch = Unavailable::TapeMismatch("different seals".to_owned());
        assert_eq!(mismatch.to_json()["unavailable_kind"], "tape_mismatch");
        assert_eq!(delta_verdict_word(Err(&mismatch)), "refused");
        // An overlay that could not happen is neither word: the bare
        // three-way is not a decision, and the row says so.
        let unknown = Ok(serde_json::json!({
            "verdict": { "pass": false, "overlay_failure": "the store is away" }
        }));
        assert_eq!(delta_verdict_word(unknown.as_ref()), "unknown");
    }

    /// The overlay tells "names no pull request" from "could not read the
    /// run", and says the second on the verdict rather than leaving the
    /// bare three-way to be read as a decision.
    #[tokio::test]
    async fn the_overlay_says_why_it_could_not_happen_and_stays_quiet_when_there_is_nothing_to_do()
    {
        let dir = tempfile::tempdir().unwrap();
        let st = test_state(dir.path());
        let three_way = || serde_json::json!({ "verdict": { "pass": false }, "rows": [] });

        // No pull request on the run: the normal case, nothing is touched.
        let mut run = pending_run("run-plain");
        deja_orchestrator::write_json(&st.root.run_path("run-plain"), &run).unwrap();
        let mut body = three_way();
        overlay_acknowledgements(&st, "run-plain", &mut body).await;
        assert_eq!(body, three_way());

        // A pull request, and no store to read its acknowledgements from.
        run.run_id = "run-pr".to_owned();
        run.spec.github = Some(deja_orchestrator::GithubRef {
            repo: "juspay/deja".into(),
            pr_number: 7,
            head_sha: "abcdef1".into(),
            change_id: Some("c1".into()),
        });
        deja_orchestrator::write_json(&st.root.run_path("run-pr"), &run).unwrap();
        let mut body = three_way();
        overlay_acknowledgements(&st, "run-pr", &mut body).await;
        assert_eq!(body["verdict"]["overlay_failure"], "the store is away");
        assert!(body["verdict"].get("effective").is_none());
        assert_eq!(delta_verdict_word(Ok(&body)), "unknown");

        // A run whose record will not read is a failure, not "no pull request".
        std::fs::write(st.root.run_path("run-torn"), b"{not json").unwrap();
        let mut body = three_way();
        overlay_acknowledgements(&st, "run-torn", &mut body).await;
        let why = body["verdict"]["overlay_failure"].as_str().unwrap();
        assert!(why.contains("would not read"), "{why}");
    }

    /// Creation keeps the repository in one spelling, so the store's
    /// lookups by `params.github.repo` find the run however it was typed.
    #[test]
    fn creation_admits_a_pull_request_in_one_spelling() {
        let mut spec = pending_run("run-x").spec;
        spec.github = Some(deja_orchestrator::GithubRef {
            repo: " Juspay/Hyperswitch-Prism ".into(),
            pr_number: 9,
            head_sha: "abcdef1".into(),
            change_id: Some(" c1 ".into()),
        });
        admit_github(&mut spec).unwrap();
        let gh = spec.github.as_ref().unwrap();
        assert_eq!(gh.repo, "juspay/hyperswitch-prism");
        assert_eq!(gh.change_id.as_deref(), Some("c1"));
        spec.github.as_mut().unwrap().change_id = None;
        assert!(admit_github(&mut spec).is_err());
    }

    /// Rows the overlay cannot decode are counted, not dropped on the quiet.
    #[test]
    fn undecodable_acknowledgement_rows_are_counted() {
        // Built through serde, as the store would hand it over, so the test
        // needs no clock of its own.
        let row = |pattern: serde_json::Value| -> deja_store::AcknowledgementRow {
            serde_json::from_value(serde_json::json!({
                "id": 1, "repo": "juspay/deja", "pr_number": 7, "change_id": "c1",
                "lane": null, "pattern": pattern, "value_hash": null, "note": "n",
                "origin_run_id": "run-pr", "proposed_by": "asha",
                "proposed_at": "2026-10-08T10:00:00Z",
                "acknowledged_by": null, "acknowledged_at": null,
                "withdrawn_by": null, "withdrawn_at": null
            }))
            .unwrap()
        };
        let rows = vec![
            row(serde_json::json!({ "kind": "status" })),
            row(serde_json::json!({ "kind": "something_from_the_future" })),
        ];
        let (acks, unread) = decode_acknowledgements(&rows);
        assert_eq!((acks.len(), unread), (1, 1));
    }

    /// One restate per pull request at a time; a decision that lands while
    /// one is running asks for exactly one more pass, not one per press.
    #[test]
    fn restates_run_single_file_per_pull_request() {
        let r = Restates::default();
        let key = ("juspay/deja".to_owned(), 7);
        assert!(r.begin(&key), "the first caller runs");
        assert!(!r.begin(&key), "a second caller only marks a rerun");
        assert!(!r.begin(&key));
        assert!(r.finish(&key), "one more pass is owed");
        assert!(!r.finish(&key), "and then the key is released");
        assert!(r.begin(&key));
    }

    /// The runner reports its result before it publishes the ledger and diffs,
    /// so settling on the result would always find nothing to compare.
    #[test]
    fn deltas_settle_on_finish_not_on_result() {
        use deja_orchestrator::lifecycle::store_ctx::RunEvent;
        assert!(settles_deltas(&RunEvent::Finish {
            ok: true,
            failure: None
        }));
        assert!(!settles_deltas(&RunEvent::Result {
            verdict: Some("pass".to_owned()),
            scorecard: None
        }));
    }

    fn test_state(dir: &std::path::Path) -> AppState {
        AppState {
            root: Arc::new(HarnessRoot::new(dir).unwrap()),
            store: None,
            noise_store_configured: false,
            mutation_auth: MutationAuth {
                service_token: None,
            },
            executor: Arc::new(ExecutorSelection::Compose),
            auth: deja_orchestrator::auth::AuthState::disabled(),
            restates: Arc::default(),
            cd: None,
            repoints: Arc::default(),
            reruns: Arc::default(),
        }
    }

    #[tokio::test]
    async fn replay_with_unavailable_noise_store_keeps_strict_file_only_admission() {
        let body = serde_json::json!({
            "mode":"replay",
            "candidate_spec":{"kind":"prebuilt_image","image":"local/no-store-smoke:unavailable"},
            "recording_id":"rec-not-on-disk"
        })
        .to_string();
        let request = |payload: &str| {
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/runs")
                .header("x-deja-actor", "file-only-test")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_owned()))
                .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let st = test_state(dir.path());
        let response = app_router(st.clone())
            .oneshot(request(&body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        let created: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let id = created["run_id"].as_str().expect("created run id");
        let run: Run = deja_orchestrator::read_json(&st.root.run_path(id)).unwrap();
        assert_eq!(run.spec.mode, deja_orchestrator::RunMode::Replay);
        assert!(run.spec.boundary_policy.is_none());

        let configured_dir = tempfile::tempdir().unwrap();
        let mut configured = test_state(configured_dir.path());
        configured.noise_store_configured = true;
        let response = app_router(configured.clone())
            .oneshot(request(&body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        let created: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let id = created["run_id"].as_str().expect("created run id");
        let run: Run = deja_orchestrator::read_json(&configured.root.run_path(id)).unwrap();
        assert_eq!(run.spec.mode, deja_orchestrator::RunMode::Replay);
        assert!(
            run.spec.boundary_policy.is_none(),
            "an unavailable configured rule store cannot approve differences"
        );
        let response = app_router(configured)
            .oneshot(
                Request::builder()
                    .uri(format!("/api/v1/runs/{id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "file-only run remains readable"
        );
    }

    /// The re-run of a pair that infrastructure failed, admitted for real:
    /// both runs again, from their own stored requests, the candidate measured
    /// against the new baseline. The Job API is a closed port, so the queued
    /// Jobs are never created; what is checked is what was admitted.
    #[tokio::test]
    async fn a_rerun_admits_the_pair_again_with_its_own_requests() {
        let Ok(db_url) = std::env::var("DEJA_TEST_DB_URL") else {
            eprintln!("skipped: DEJA_TEST_DB_URL is not set");
            return;
        };
        let incluster = {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let sa = tempfile::tempdir().unwrap();
            std::fs::write(sa.path().join("ca.crt"), "ca").unwrap();
            std::fs::write(sa.path().join("namespace"), "ns\n").unwrap();
            std::fs::write(sa.path().join("token"), "tok").unwrap();
            std::env::set_var("KUBERNETES_SERVICE_HOST", "127.0.0.1");
            std::env::set_var("KUBERNETES_SERVICE_PORT", "1");
            let incluster = InClusterConfig::from_env_at(sa.path()).unwrap();
            std::env::remove_var("KUBERNETES_SERVICE_HOST");
            std::env::remove_var("KUBERNETES_SERVICE_PORT");
            incluster
        };
        let dir = tempfile::tempdir().unwrap();
        let mut st = test_state(dir.path());
        st.executor = Arc::new(ExecutorSelection::K8s(Box::new(K8sExecutor {
            incluster,
            cfg: K8sExecutorConfig::from_env(),
            scheduler_capacity: 1,
        })));
        let store = Arc::new(Store::connect(&db_url).await.expect("test Postgres"));
        st.store = Some(store.clone());

        let (base, cand) = (
            deja_orchestrator::new_id("base"),
            deja_orchestrator::new_id("cand"),
        );
        let image = serde_json::json!({"kind":"prebuilt_image","image":"local/x:1"});
        let orphan = serde_json::json!({"message":"no Job found for run (state 'pending') after grace period"});
        // A failed request as the store keeps it, with `extra` laid over.
        let seed = |id: String, extra: serde_json::Value| {
            let (store, image, orphan) = (store.clone(), image.clone(), orphan.clone());
            async move {
                let mut params = serde_json::json!({
                    "mode":"replay", "candidate_spec":image,
                    // As a stored group run reads once its recording resolved.
                    "recording_group":"abc1234-1217", "recording_id":"abc1234-1217",
                    "correlation_filter":["c-1","c-2"]
                });
                params
                    .as_object_mut()
                    .unwrap()
                    .extend(extra.as_object().unwrap().clone());
                store
                    .insert_run(
                        &id,
                        "replay",
                        None,
                        &image,
                        &params,
                        Some("pass"),
                        "jenkins",
                    )
                    .await
                    .unwrap();
                store
                    .update_run_state(&id, "failed", Some(&orphan))
                    .await
                    .unwrap();
            }
        };
        let post = |id: String| {
            let st = st.clone();
            async move {
                let response = app_router(st)
                    .oneshot(
                        Request::builder()
                            .method(Method::POST)
                            .uri(format!("/api/v1/runs/{id}/rerun"))
                            .header("x-deja-actor", "asha")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), 1 << 16)
                    .await
                    .unwrap();
                (status, body)
            }
        };
        seed(
            base.clone(),
            serde_json::json!({"purpose":"baseline","label":"main"}),
        )
        .await;
        seed(
            cand.clone(),
            serde_json::json!({
                "delta_against": base,
                "github": {"repo":"o/r","pr_number":7,"head_sha":"abcdef1234","change_id":"c1"}
            }),
        )
        .await;

        let (status, body) = post(cand.clone()).await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let runs = body["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 2, "{body}");
        assert_eq!(runs[0]["rerun_of"], base.as_str(), "the baseline first");
        assert_eq!(
            body["run_id"], runs[1]["run_id"],
            "the pressed run's re-run"
        );
        let new_base = runs[0]["run_id"].as_str().unwrap();
        let new_cand = runs[1]["run_id"].as_str().unwrap();

        let params_of = |id: &str| {
            let store = store.clone();
            let id = id.to_owned();
            async move { store.get_run(&id).await.unwrap().expect("admitted").params }
        };
        let b = params_of(new_base).await;
        assert_eq!(b["purpose"], "baseline");
        assert_eq!(b["rerun_of"], base.as_str());
        assert_eq!(b["expectation"], "pass");
        let c = params_of(new_cand).await;
        assert_eq!(c["rerun_of"], cand.as_str());
        assert_eq!(
            c["delta_against"], new_base,
            "measured against the new baseline"
        );
        assert_eq!(c["recording_group"], "abc1234-1217");
        assert!(c.get("recording_id").is_none_or(|v| v.is_null()), "{c}");
        assert_eq!(c["correlation_filter"], serde_json::json!(["c-1", "c-2"]));
        assert_eq!(c["github"]["pr_number"], 7);
        assert_eq!(c["candidate_spec"], image);
        let row = store.get_run(new_cand).await.unwrap().unwrap();
        assert_eq!(row.created_by, "asha");

        // The fake cluster fails the admitted runs a moment later, and a failed
        // run stays failed; stand in live re-runs of the pair, as a cluster runs them.
        let live = |of: &str, extra: serde_json::Value| {
            let (store, image) = (store.clone(), image.clone());
            let (id, mut params) = (deja_orchestrator::new_id("live"), extra);
            params["rerun_of"] = of.into();
            async move {
                store
                    .insert_run(&id, "replay", None, &image, &params, None, "asha")
                    .await
                    .unwrap();
                id
            }
        };
        let live_base = live(&base, serde_json::json!({"purpose":"baseline"})).await;
        let live_cand = live(&cand, serde_json::json!({"delta_against": live_base})).await;

        // A second press while the re-run is live starts nothing.
        let (status, body) = post(cand.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(
            String::from_utf8_lossy(&body).contains(&live_cand),
            "names it"
        );

        // Another candidate of the same failed baseline is measured against
        // the baseline's live re-run; the baseline is not re-run a second time.
        let cand2 = deja_orchestrator::new_id("cand");
        seed(cand2.clone(), serde_json::json!({"delta_against": base})).await;
        let (status, body) = post(cand2.clone()).await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["runs"].as_array().unwrap().len(), 1, "{body}");
        let c2 = params_of(body["run_id"].as_str().unwrap()).await;
        assert_eq!(c2["delta_against"], live_base.as_str());

        // A run admitted under noise rules that are no longer active, or with a
        // scope `POST /runs` refuses, is not repeated.
        let withdrawn = deja_orchestrator::new_id("cand");
        seed(
            withdrawn.clone(),
            serde_json::json!({"boundary_policy":{"revision_id":1,"digest":"withdrawn","rules":[]}}),
        )
        .await;
        let (status, body) = post(withdrawn).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(String::from_utf8_lossy(&body).contains("no longer active"));
        let wide = deja_orchestrator::new_id("cand");
        let ids: Vec<String> = (0..=deja_orchestrator::scope::MAX_CORRELATIONS_PER_RUN)
            .map(|i| format!("c-{i}"))
            .collect();
        seed(wide.clone(), serde_json::json!({"correlation_filter": ids})).await;
        assert_eq!(post(wide).await.0, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn queued_kubernetes_requires_a_store_row_before_admission() {
        let incluster = {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let sa = tempfile::tempdir().unwrap();
            std::fs::write(sa.path().join("ca.crt"), "ca").unwrap();
            std::fs::write(sa.path().join("namespace"), "ns\n").unwrap();
            std::fs::write(sa.path().join("token"), "tok").unwrap();
            std::env::set_var("KUBERNETES_SERVICE_HOST", "127.0.0.1");
            std::env::set_var("KUBERNETES_SERVICE_PORT", "1");
            let incluster = InClusterConfig::from_env_at(sa.path()).unwrap();
            std::env::remove_var("KUBERNETES_SERVICE_HOST");
            std::env::remove_var("KUBERNETES_SERVICE_PORT");
            incluster
        };
        let dir = tempfile::tempdir().unwrap();
        let mut st = test_state(dir.path());
        st.noise_store_configured = true;
        st.executor = Arc::new(ExecutorSelection::K8s(Box::new(K8sExecutor {
            incluster,
            cfg: K8sExecutorConfig::from_env(),
            scheduler_capacity: 1,
        })));
        let payload = serde_json::json!({
            "mode":"replay",
            "recording_id":"rec-not-on-disk",
            "candidate_spec":{"kind":"prebuilt_image","image":"local/queued-smoke:unavailable"}
        })
        .to_string();
        let request = || {
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/runs")
                .header("x-deja-actor", "queued-outage-smoke")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.clone()))
                .unwrap()
        };
        let response = app_router(st.clone()).oneshot(request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            std::fs::read_dir(st.root.root.join("runs"))
                .unwrap()
                .count(),
            0,
            "no file-only queued run or suspended Job may outlive the refusal"
        );

        if let Ok(url) = std::env::var("DEJA_TEST_DB_URL") {
            let store = Arc::new(Store::connect(&url).await.unwrap());
            st.store = Some(store.clone());
            let response = app_router(st).oneshot(request()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 1 << 16)
                .await
                .unwrap();
            let created: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let id = created["run_id"].as_str().unwrap();
            assert!(
                store.get_run(id).await.unwrap().is_some(),
                "a recovered queued run must be visible to the scheduler registry"
            );
        }
    }

    fn pending_run(run_id: &str) -> Run {
        Run {
            run_id: run_id.to_owned(),
            spec: deja_orchestrator::RunSpec {
                label: None,
                github: None,
                rerun_of: None,
                delta_against: None,
                boundary_policy: None,
                purpose: None,
                scored_span_namespaces: Vec::new(),
                mode: deja_orchestrator::RunMode::Replay,
                system_under_test: None,
                candidate_spec: deja_orchestrator::CandidateSpec::PrebuiltImage {
                    image: "deja-demo".to_owned(),
                },
                candidate_repo: None,
                recording_id: Some("rec-1".to_owned()),
                recording_group: None,
                s3_source: None,
                correlation_filter: None,
                workload: serde_json::Value::Null,
            },
            status: RunStatus::Pending,
            recording_id: None,
            candidate_image: None,
            failure_reason: None,
            stage: None,
            step: 0,
            steps_total: 0,
            stage_updated_ms: 0,
        }
    }

    /// An unrouted `/api/v1/...` path does NOT 404: `spa_fallback` claims every
    /// URL the API router does not and answers `index.html` with 200 OK and
    /// `text/html`. So a route that was never registered fails as a confusing
    /// success, and no request against it can tell you it is missing. This
    /// asserts registration by the one thing that differs — who answered.
    #[tokio::test]
    async fn the_correlations_route_is_claimed_by_the_api_not_the_spa_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let answer = |uri: String| {
            let state = test_state(dir.path());
            async move {
                let req = Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap();
                let resp = app_router(state).oneshot(req).await.unwrap();
                let content_type = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                (resp.status(), content_type)
            }
        };

        // A blank id is refused before any bucket work, so this reaches the
        // handler without needing a store to talk to.
        let (status, content_type) = answer("/api/v1/recordings/%20/correlations".to_owned()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            content_type.starts_with("application/json"),
            "the API must answer this path, not the SPA: {content_type}"
        );

        // The control: this is what an UNREGISTERED api path does, and why the
        // assertion above is about content type rather than status.
        let (status, content_type) = answer("/api/v1/recordings/x/not-a-route".to_owned()).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            content_type.starts_with("text/html"),
            "expected the SPA fallback to claim an unrouted api path: {content_type}"
        );
    }

    async fn post_event(state: AppState, run_id: &str, body: serde_json::Value) -> StatusCode {
        let req = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/runs/{run_id}/events"))
            .header("X-Deja-Actor", "system:test-runner")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        app_router(state).oneshot(req).await.unwrap().status()
    }

    async fn put_baseline_full(
        state: AppState,
        run_id: &str,
        body: serde_json::Value,
        actor: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut req = Request::builder()
            .method(Method::PUT)
            .uri(format!("/api/v1/runs/{run_id}/baseline"))
            .header("content-type", "application/json");
        if let Some(actor) = actor {
            req = req.header("X-Deja-Actor", actor);
        }
        let req = req.body(Body::from(body.to_string())).unwrap();
        let response = app_router(state).oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn put_baseline(
        state: AppState,
        run_id: &str,
        body: serde_json::Value,
        actor: Option<&str>,
    ) -> StatusCode {
        put_baseline_full(state, run_id, body, actor).await.0
    }

    fn finished_run(state: &AppState, id: &str, against: Option<&str>) {
        let mut run = pending_run(id);
        run.status = deja_orchestrator::RunStatus::Completed;
        run.spec.delta_against = against.map(str::to_owned);
        deja_orchestrator::write_json(&state.root.run_path(id), &run).unwrap();
    }

    fn baseline_of(state: &AppState, id: &str) -> Option<String> {
        let run: Run = deja_orchestrator::read_json(&state.root.run_path(id)).unwrap();
        run.spec.delta_against
    }

    /// Two re-points of one run do not interleave: a re-point waits for the
    /// one in flight, and reads the record that one wrote.
    #[tokio::test]
    async fn overlapping_repoints_are_serialised() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        finished_run(&state, "run-y", Some("run-m1"));
        for id in ["run-m1", "run-m2", "run-m3"] {
            finished_run(&state, id, None);
        }
        let against = |id: &str| serde_json::json!({ "delta_against": id });

        // A re-point in flight: the next one waits on it, and the record is
        // untouched while it waits.
        let in_flight = state.repoints.clone().lock_owned().await;
        let waiting = tokio::spawn(put_baseline_full(
            state.clone(),
            "run-y",
            against("run-m2"),
            Some("ci"),
        ));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiting.is_finished(),
            "a re-point does not run past one in flight"
        );
        assert_eq!(baseline_of(&state, "run-y").as_deref(), Some("run-m1"));
        drop(in_flight);
        let (status, body) = waiting.await.unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["previous"], "run-m1");
        assert_eq!(baseline_of(&state, "run-y").as_deref(), Some("run-m2"));

        // Two at once, neither to the baseline the record names now: the
        // earlier one reads the record as it was, the later one reads what the
        // earlier one wrote, and the record ends as the later one left it.
        let (first, second) = tokio::join!(
            put_baseline_full(state.clone(), "run-y", against("run-m3"), Some("ci")),
            put_baseline_full(state.clone(), "run-y", against("run-m1"), Some("ci")),
        );
        assert_eq!((first.0, second.0), (StatusCode::OK, StatusCode::OK));
        let last = baseline_of(&state, "run-y").unwrap();
        let (earlier, later) = if first.1["previous"] == "run-m2" {
            (&first, &second)
        } else {
            (&second, &first)
        };
        assert_eq!(
            earlier.1["previous"], "run-m2",
            "the earlier one read the record as it was"
        );
        assert_eq!(
            later.1["previous"], earlier.1["delta_against"],
            "the later one read what the earlier one wrote"
        );
        assert_eq!(serde_json::json!(last), later.1["delta_against"]);
    }

    /// A trailing recording event must preserve a baseline written by a
    /// concurrent re-point. The held lock makes ingest wait before it snapshots
    /// the completed run; without the wait, the request can write stale state.
    #[tokio::test]
    async fn trailing_recording_event_preserves_concurrent_repoint() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        finished_run(&state, "run-y", Some("run-m1"));
        finished_run(&state, "run-m2", None);

        let in_flight = state.repoints.clone().lock_owned().await;
        let recording = tokio::spawn(post_event(
            state.clone(),
            "run-y",
            serde_json::json!({ "event": "recording", "recording_id": "rec-late" }),
        ));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(
            !recording.is_finished(),
            "file-mutating ingest waits for an in-flight re-point"
        );
        let repoint = tokio::spawn(put_baseline(
            state.clone(),
            "run-y",
            serde_json::json!({ "delta_against": "run-m2" }),
            Some("ci"),
        ));
        drop(in_flight);

        assert_eq!(recording.await.unwrap(), StatusCode::ACCEPTED);
        assert_eq!(repoint.await.unwrap(), StatusCode::OK);
        let run: Run = deja_orchestrator::read_json(&state.root.run_path("run-y")).unwrap();
        assert_eq!(run.spec.delta_against.as_deref(), Some("run-m2"));
        assert_eq!(run.recording_id.as_deref(), Some("rec-late"));
    }

    /// A run re-pointed at another baseline names that baseline from then on,
    /// where its delta is read from. Each refusal is the kind the pipeline
    /// would otherwise discover later: no actor, no such run, a baseline that
    /// is not a run id, a run named as its own baseline.
    #[tokio::test]
    async fn a_run_can_be_repointed_at_another_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        let mut run = pending_run("run-y");
        run.status = deja_orchestrator::RunStatus::Completed;
        run.spec.delta_against = Some("run-m1".to_owned());
        deja_orchestrator::write_json(&state.root.run_path("run-y"), &run).unwrap();
        deja_orchestrator::write_json(&state.root.run_path("run-m2"), &pending_run("run-m2"))
            .unwrap();
        deja_orchestrator::write_json(&state.root.run_path("run-live"), &pending_run("run-live"))
            .unwrap();
        let against = |id: &str| serde_json::json!({ "delta_against": id });

        assert_eq!(
            put_baseline(state.clone(), "run-y", against("run-m2"), None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            put_baseline(state.clone(), "run-missing", against("run-m2"), Some("ci")).await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            put_baseline(state.clone(), "run-y", against("../run-m2"), Some("ci")).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            put_baseline(state.clone(), "run-y", against("run-y"), Some("ci")).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            put_baseline(state.clone(), "run-y", against("run-nowhere"), Some("ci")).await,
            StatusCode::NOT_FOUND,
            "a baseline that does not exist is refused here, not at the settle"
        );
        assert_eq!(
            put_baseline(state.clone(), "run-live", against("run-m2"), Some("ci")).await,
            StatusCode::CONFLICT,
            "a run still driving would write the old baseline back over a re-point"
        );
        let untouched: Run = deja_orchestrator::read_json(&state.root.run_path("run-y")).unwrap();
        assert_eq!(
            untouched.spec.delta_against.as_deref(),
            Some("run-m1"),
            "a refused re-point changes nothing"
        );

        assert_eq!(
            put_baseline(state.clone(), "run-y", against("run-m2"), Some("ci")).await,
            StatusCode::OK
        );
        let run: Run = deja_orchestrator::read_json(&state.root.run_path("run-y")).unwrap();
        assert_eq!(run.spec.delta_against.as_deref(), Some("run-m2"));
        assert_eq!(
            run_params_for(&state, "run-y")
                .await
                .and_then(|p| p.delta_against)
                .as_deref(),
            Some("run-m2"),
            "the delta reads the baseline from the same record"
        );
    }

    #[tokio::test]
    async fn ingest_mirrors_stage_and_finish_into_the_run_record() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        let run = pending_run("run-ev");
        deja_orchestrator::write_json(&state.root.run_path("run-ev"), &run).unwrap();

        let status = post_event(
            state.clone(),
            "run-ev",
            serde_json::json!({"event": "stage", "stage": "seeding", "step": 5, "total": 6}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let run: Run = deja_orchestrator::read_json(&state.root.run_path("run-ev")).unwrap();
        assert_eq!(run.stage.as_deref(), Some("seeding"));
        assert_eq!((run.step, run.steps_total), (5, 6));
        assert!(run.stage_updated_ms > 0);

        let status = post_event(
            state.clone(),
            "run-ev",
            serde_json::json!({"event": "finish", "ok": false, "failure": "kernel failed"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let run: Run = deja_orchestrator::read_json(&state.root.run_path("run-ev")).unwrap();
        assert!(matches!(run.status, RunStatus::Failed));
        assert_eq!(run.failure_reason.as_deref(), Some("kernel failed"));
    }

    // V4: at-least-once push-back can reorder. Once a run is terminal, a stale
    // `state=running`, a late `stage`, and a conflicting `finish` must all be
    // accepted-but-ignored — the first terminal verdict is final.
    #[tokio::test]
    async fn ingest_terminal_guard_ignores_post_finish_events() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        deja_orchestrator::write_json(&state.root.run_path("run-t"), &pending_run("run-t"))
            .unwrap();

        // Settle the run as Failed.
        let status = post_event(
            state.clone(),
            "run-t",
            serde_json::json!({"event": "finish", "ok": false, "failure": "kernel failed"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // A stale "still running" delivered after the finish — accepted, ignored.
        let status = post_event(
            state.clone(),
            "run-t",
            serde_json::json!({"event": "state", "state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // A late progress stage — accepted, ignored.
        let status = post_event(
            state.clone(),
            "run-t",
            serde_json::json!({"event": "stage", "stage": "seeding", "step": 4, "total": 6}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);

        // A conflicting finish (ok=true) — must NOT flip the settled Failed.
        let status = post_event(
            state.clone(),
            "run-t",
            serde_json::json!({"event": "finish", "ok": true}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);

        let run: Run = deja_orchestrator::read_json(&state.root.run_path("run-t")).unwrap();
        assert!(
            matches!(run.status, RunStatus::Failed),
            "terminal verdict is final"
        );
        assert_eq!(run.failure_reason.as_deref(), Some("kernel failed"));
        // The dropped stage never touched progress.
        assert_ne!(run.stage.as_deref(), Some("seeding"));
    }

    #[tokio::test]
    async fn ingest_rejects_unknown_run_and_unknown_state() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        let status = post_event(
            state.clone(),
            "run-missing",
            serde_json::json!({"event": "state", "state": "running"}),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "unknown run must 404, not upsert"
        );

        deja_orchestrator::write_json(&state.root.run_path("run-ev2"), &pending_run("run-ev2"))
            .unwrap();
        let status = post_event(
            state.clone(),
            "run-ev2",
            serde_json::json!({"event": "state", "state": "sideways"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let status = post_event(
            state,
            "run-ev2",
            serde_json::json!({"event": "state", "state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
    }

    // -- an empty scorecard names WHICH of its causes applies -----------------
    //
    // The rule these serve is the repo's standing one: an empty result names
    // which of its possible causes applies. A run that failed at step 1 of 6
    // used to answer "no artifacts ingested for this run yet" — true about the
    // artifacts, silent about the run, and the "yet" told the reader more were
    // coming when the run had been dead for an hour.

    /// THE SEAM. The lifecycle's scorer writes this reason into the card it
    /// publishes, and the scorecard endpoint matches on it to decide whether to
    /// name the run's disposition. If the scorer's wording drifts, the endpoint
    /// stops matching and the naming silently stops happening — the exact
    /// producer/consumer split that keeps costing this repo.
    #[test]
    fn the_scorer_emits_exactly_the_reason_the_endpoint_matches_on() {
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        // No artifacts of any kind: the `nothing` arm of `detect`.
        let card =
            deja_orchestrator::divergence::detect_and_score(&root, "run-with-nothing").unwrap();
        assert!(
            card.verdict.inconclusive,
            "an artifact-less run is not judgeable"
        );
        assert!(!card.verdict.pass, "and it certainly does not pass");
        assert_eq!(
            card.verdict.reason,
            deja_orchestrator::divergence::NO_ARTIFACTS_REASON,
            "the endpoint keys off this exact string; if the scorer's wording moved, \
             `v1_scorecard` has silently stopped naming why runs are empty"
        );
    }

    /// A run that FAILED says so, and carries the failure that explains it.
    #[test]
    fn a_failed_run_says_the_run_failed_and_why() {
        let reason = empty_scorecard_reason(
            Some("failed"),
            Some("job did not reach a terminal state within the watch deadline"),
        );
        assert!(reason.contains("FAILED"), "{reason}");
        assert!(
            reason.contains("job did not reach a terminal state within the watch deadline"),
            "the run's own failure is the answer to \"why is this empty\": {reason}"
        );
        // The precise regression: no claim that anything is still on its way.
        assert!(
            !reason.contains(" yet"),
            "a finished run's scorecard must not imply artifacts are still coming: {reason}"
        );
    }

    /// A failed run with no recorded message still says the run failed. The
    /// missing message is named as missing rather than papered over with the
    /// in-progress wording, which would be the wrong answer entirely.
    #[test]
    fn a_failed_run_without_a_message_still_says_it_failed() {
        let reason = empty_scorecard_reason(Some("failed"), None);
        assert!(reason.contains("FAILED"), "{reason}");
        assert!(reason.contains("no failure message"), "{reason}");
        assert!(!reason.contains(" yet"), "{reason}");
    }

    /// A run still in flight keeps the honest in-progress reading — this is the
    /// one case where "more may arrive" is true, and it must not be lost to the
    /// fix for the case where it is false.
    #[test]
    fn a_running_run_is_not_reported_as_finished() {
        let reason = empty_scorecard_reason(Some("resolving"), None);
        assert!(reason.contains("still resolving"), "{reason}");
        assert!(!reason.contains("FAILED"), "{reason}");
    }

    /// COMPLETED with nothing ingested is the loudest of the three: the run did
    /// not fail, so nothing else will flag it, and a reader skimming for red has
    /// no other cue that the pipeline dropped the whole comparison.
    #[test]
    fn a_completed_run_that_ingested_nothing_is_called_out() {
        let reason = empty_scorecard_reason(Some("completed"), None);
        assert!(reason.contains("COMPLETED"), "{reason}");
        assert!(reason.contains("has not scored the candidate"), "{reason}");
    }

    /// Every arm names a cause. A bare restatement of the base reason would be
    /// the old behaviour wearing the new code's clothes, and this is what would
    /// catch a future arm added without one.
    #[test]
    fn no_arm_leaves_the_cause_unnamed() {
        let base = deja_orchestrator::divergence::NO_ARTIFACTS_REASON;
        for state in [Some("failed"), Some("completed"), Some("running"), None] {
            let reason = empty_scorecard_reason(state, None);
            assert!(
                reason.len() > base.len(),
                "state {state:?} added nothing to the bare reason: {reason}"
            );
            assert!(reason.starts_with(base), "state {state:?}: {reason}");
        }
    }

    // -- the API serves what the run published, and names what it did not ----
    //
    // Each detail endpoint has exactly three answers: the artifact parses and is
    // served; it is absent and the response says why; it is present and will not
    // parse, and the response refuses with a count. No endpoint computes an
    // artifact the run did not publish.

    fn run_in(state: &AppState, run_id: &str, status: RunStatus, failure: Option<&str>) {
        let mut run = pending_run(run_id);
        run.status = status;
        run.failure_reason = failure.map(str::to_owned);
        deja_orchestrator::write_json(&state.root.run_path(run_id), &run).unwrap();
    }

    async fn get_json(state: AppState, uri: String) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let resp = app_router(state).oneshot(req).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    fn error_of(body: &serde_json::Value) -> &str {
        body.get("error")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| panic!("expected an error body, got {body}"))
    }

    /// A failed run with no scorecard gets a refusal carrying the failure, not a
    /// card synthesised to look like a judgement.
    #[tokio::test]
    async fn an_absent_scorecard_is_refused_with_the_runs_failure() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(
            &state,
            "run-a",
            RunStatus::Failed,
            Some("session not found"),
        );

        let (status, body) = get_json(state, "/api/v1/runs/run-a/scorecard".into()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let err = error_of(&body);
        assert!(err.contains("scorecard"), "names the artifact: {err}");
        assert!(err.contains("FAILED"), "names the run's state: {err}");
        assert!(
            err.contains("session not found"),
            "carries the failure: {err}"
        );
    }

    /// Inputs on disk but no published ledger: the ledger is absent, not
    /// rebuilt from those inputs inside the API process.
    #[tokio::test]
    async fn an_absent_ledger_is_not_rebuilt_from_inputs_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-b", RunStatus::Completed, None);
        for path in [
            state.root.lookup_table_path("run-b"),
            state.root.observed_path("run-b"),
        ] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "").unwrap();
        }

        let (status, body) = get_json(state, "/api/v1/runs/run-b/calls".into()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let err = error_of(&body);
        assert!(err.contains("call_ledger"), "names the artifact: {err}");
        assert!(err.contains("COMPLETED"), "names the run's state: {err}");
    }

    /// A ledger the run published empty is a run that made no calls — a fact
    /// about the run, served as one.
    #[tokio::test]
    async fn a_published_empty_ledger_is_a_run_that_made_no_calls() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-c", RunStatus::Completed, None);
        let path = state.root.call_ledger_path("run-c");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "").unwrap();

        let (status, body) = get_json(state, "/api/v1/runs/run-c/calls".into()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, serde_json::json!([]));
    }

    /// A missing http-diff stream used to answer `[]`, which reads as "this run
    /// had no HTTP diffs".
    #[tokio::test]
    async fn an_absent_http_diff_stream_is_not_an_empty_one() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-d", RunStatus::Running, None);

        let (status, body) = get_json(state, "/api/v1/runs/run-d/http-diffs".into()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let err = error_of(&body);
        assert!(err.contains("http_diffs"), "names the artifact: {err}");
        assert!(
            err.contains("still running"),
            "names the run's state: {err}"
        );
    }

    /// An unparseable line is counted and refused, not dropped from a stream
    /// that is then served as whole.
    #[tokio::test]
    async fn an_unparseable_http_diff_line_is_refused_not_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-e", RunStatus::Completed, None);
        let path = state.root.http_diff_path("run-e");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "{\"correlation_id\":\"c1\"}\n{truncated\n").unwrap();

        let (status, body) = get_json(state, "/api/v1/runs/run-e/http-diffs".into()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        let err = error_of(&body);
        assert!(err.contains("1 of 2"), "counts the drop: {err}");
    }

    /// The other polarity: a stream the run published empty is served empty.
    #[tokio::test]
    async fn http_diff_api_resolves_field_addresses_without_rewriting_raw_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-addresses", RunStatus::Completed, None);
        let baseline = serde_json::json!({"a.b":0,"a":{"b":0}});
        let candidate = serde_json::json!({"a.b":1,"a":{"b":2}});
        let mut diff = deja_kernel::HttpDiff {
            correlation_id: "c".into(),
            request_sequence: 0,
            request_path: "/test".into(),
            status_baseline: 200,
            status_candidate: 200,
            status_match: true,
            body_diff: deja_kernel::diff_json(&baseline, &candidate, "$", &[]),
            baseline_body: Some(baseline),
            candidate_body: Some(candidate),
            transport_error: None,
        };
        let path = state.root.http_diff_path("run-addresses");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let raw = format!("{}\n", serde_json::to_string(&diff).unwrap());
        std::fs::write(&path, &raw).unwrap();
        let (status, response) = get_json(
            state.clone(),
            "/api/v1/runs/run-addresses/http-diffs".into(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response[0]["body_diff_address_version"], 1);
        let fields = response[0]["body_diff"].as_array().unwrap();
        assert_eq!(
            fields
                .iter()
                .find(|field| field["json_path"] == "$[\"a.b\"]")
                .unwrap()["candidate"],
            1
        );
        assert_eq!(
            fields
                .iter()
                .find(|field| field["json_path"] == "$.a.b")
                .unwrap()["candidate"],
            2
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
        diff.candidate_body = None;
        let raw = format!("{}\n", serde_json::to_string(&diff).unwrap());
        std::fs::write(&path, &raw).unwrap();
        let (status, response) =
            get_json(state, "/api/v1/runs/run-addresses/http-diffs".into()).await;
        assert_eq!(status, StatusCode::OK, "raw evidence remains inspectable");
        assert!(response[0]["body_diff_address_error"].is_string());
        assert!(response[0].get("body_diff_address_version").is_none());
        assert_eq!(
            response[0]["body_diff"],
            serde_json::to_value(&diff.body_diff).unwrap()
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), raw);
    }

    #[tokio::test]
    async fn a_published_empty_http_diff_stream_is_served_empty() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-f", RunStatus::Completed, None);
        let path = state.root.http_diff_path("run-f");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "").unwrap();

        let (status, body) = get_json(state, "/api/v1/runs/run-f/http-diffs".into()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, serde_json::json!([]));
    }

    /// A card the scorer PUBLISHED with nothing ingested still names the run's
    /// disposition. Produced by `detect_and_score`, the lifecycle's own writer,
    /// so this is the producer's wording meeting the endpoint's match.
    #[tokio::test]
    async fn a_published_empty_scorecard_names_the_runs_disposition() {
        let dir = tempfile::tempdir().unwrap();
        let state = test_state(dir.path());
        run_in(&state, "run-g", RunStatus::Completed, None);
        deja_orchestrator::divergence::detect_and_score(&state.root, "run-g").unwrap();
        assert!(
            state.root.scorecard_path("run-g").exists(),
            "precondition: the producer wrote the path the endpoint reads"
        );

        let (status, body) = get_json(state, "/api/v1/runs/run-g/scorecard".into()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let reason = body["verdict"]["reason"].as_str().unwrap_or_default();
        assert!(reason.contains("COMPLETED"), "{reason}");
    }

    /// Registered-but-absent is a serving fault and says where the object is;
    /// a DIFFERENT kind registered for the run is not this one.
    #[test]
    fn a_registered_artifact_that_is_absent_is_a_serving_fault() {
        let rows = vec![
            (
                "scorecard".to_owned(),
                "s3://b/runs/r/scorecard.json".to_owned(),
            ),
            (
                "call_ledger".to_owned(),
                "s3://b/runs/r/call_ledger.jsonl".to_owned(),
            ),
        ];
        let said = describe_registration(Some(Ok(rows.clone())), "call_ledger");
        assert!(said.contains("s3://b/runs/r/call_ledger.jsonl"), "{said}");
        assert!(said.contains("not on this host"), "{said}");

        let said = describe_registration(Some(Ok(rows)), "http_diffs");
        assert!(said.contains("never registered"), "{said}");
        assert!(
            said.contains("upload failed"),
            "names the case it cannot rule out: {said}"
        );
    }

    /// No store and an unreadable index are each their own answer.
    #[test]
    fn no_store_and_an_unreadable_index_are_named_apart() {
        let said = describe_registration(None, "http_diffs");
        assert!(said.contains("no artifact store"), "{said}");
        let said = describe_registration(Some(Err("pool timed out".to_owned())), "http_diffs");
        assert!(
            said.contains("could not be read (pool timed out)"),
            "{said}"
        );
    }

    // ---- grouping: a deployment and a day ----

    /// The group is derived from an id that already exists. Every recording ever
    /// sealed is groupable the moment this ships — nothing to mint, no new id
    /// shape, no migration.
    #[test]
    fn a_group_is_the_revision_and_the_day_of_an_existing_id() {
        let id = deja_orchestrator::parse_recording_id("rec-4157177-09101430-xc");
        assert_eq!(super::group_of(&id).as_deref(), Some("4157177-0910"));
    }

    /// Two pods, two half-hour windows, ONE group. This is the whole point: the
    /// recordings of a deployment's day are spread across dozens of pods because
    /// pods are replaced every thirty minutes, and picking one is picking a
    /// fraction for no reason a caller could state.
    #[test]
    fn every_pod_of_a_deployments_day_lands_in_one_group() {
        let a = deja_orchestrator::parse_recording_id("rec-4157177-09100030-aa");
        let b = deja_orchestrator::parse_recording_id("rec-4157177-09102330-zz");
        assert_eq!(super::group_of(&a), super::group_of(&b));

        // The precondition that makes this a test of grouping rather than of
        // two identical inputs: they really are different recordings.
        assert_ne!(
            "rec-4157177-09100030-aa", "rec-4157177-09102330-zz",
            "precondition: distinct recordings"
        );
    }

    /// A different day and a different revision are both different groups. A
    /// grouping that collapsed either would replay one deployment's traffic
    /// against another's candidate, or mix two days into a run whose scope
    /// nobody named.
    #[test]
    fn the_day_and_the_revision_both_separate_groups() {
        let base = deja_orchestrator::parse_recording_id("rec-4157177-09101430-xc");
        let other_day = deja_orchestrator::parse_recording_id("rec-4157177-09111430-xc");
        let other_rev = deja_orchestrator::parse_recording_id("rec-72b65cb-09101430-xc");
        assert_ne!(super::group_of(&base), super::group_of(&other_day));
        assert_ne!(super::group_of(&base), super::group_of(&other_rev));
    }

    /// A recording whose id names no revision has no group. Null rather than a
    /// bucket for the unidentifiable, which would be a group a replay could
    /// select and then have no candidate to compare against.
    #[test]
    fn a_recording_without_a_revision_has_no_group() {
        for id in ["run-1788907613122648573", "rec-nonsense", "whatever"] {
            assert_eq!(
                super::group_of(&deja_orchestrator::parse_recording_id(id)),
                None,
                "{id} must not be grouped"
            );
        }
    }

    /// A REVISION IS NOT ENOUGH — the day has to come from the id too.
    ///
    /// This is the case live data produced rather than one I imagined:
    /// `run-1789076520165195354` reports revision `28d8299` on its row, because
    /// the manifest answered when the id could not, and it holds 59
    /// correlations. The manifest supplies no DAY, so grouping it would mean
    /// guessing one — and a recording placed in the wrong day is a member of a
    /// selection whose scope nobody named.
    ///
    /// So a row can have `identity.revision` set and `group` null, and that is
    /// the intended answer rather than an oversight.
    #[test]
    fn a_manifest_supplied_revision_does_not_make_a_group() {
        let boot = deja_orchestrator::parse_recording_id("run-1789076520165195354");
        // The precondition: this really is the boot-derived shape, so the test
        // is about a revision arriving from elsewhere and not about a bad id.
        assert!(
            matches!(
                boot,
                deja_orchestrator::RecordingIdentity::BootDerived { .. }
            ),
            "precondition: boot-derived"
        );
        assert_eq!(super::group_of(&boot), None);
    }

    // ---- identity: the revision the envelopes claim ----

    fn refused(u: &super::Unavailable) -> Option<&str> {
        match u {
            super::Unavailable::Refused(why) | super::Unavailable::TapeMismatch(why) => Some(why),
            super::Unavailable::Pending(_) => None,
        }
    }

    /// A run's own delta cached before the tape check existed must not be
    /// served: the view goes to the computation. Without a store that refuses
    /// before reading a report, which is what is asserted. A checked copy is
    /// served, so the refusal is not the cache failing to be read.
    #[tokio::test]
    async fn a_cached_delta_is_served_only_once_its_tape_was_checked() {
        use divergence::behaviour_tree::CANON_VERSION;
        let dir = tempfile::tempdir().unwrap();
        let st = test_state(dir.path());
        let ledger = st.root.call_ledger_path("run-Y");
        std::fs::write(&ledger, "").unwrap();
        let cache = deja_orchestrator::delta_cache_of(&ledger);
        let mut doc = serde_json::json!({
            "y_run": "run-Y", "m_run": "run-M", "canon_version": CANON_VERSION,
            "semantic_revision": 1, "http_comparison_mode": "legacy", "verdict": {"pass": true}, "requests": {},
        });

        std::fs::write(&cache, doc.to_string()).unwrap();
        let served = super::delta_for_run(&st, "run-Y", "run-M").await;
        let why = served.as_ref().err().and_then(refused);
        assert!(
            why.is_some_and(|w| w.contains("ingest report")),
            "an unchecked cached delta was served: {served:?}"
        );

        let report = serde_json::json!({"members": ["rec-a"], "correlations": 3});
        divergence::tape::record_tape_check(
            &mut doc,
            "run-Y",
            Some(&report),
            "run-M",
            Some(&report),
        )
        .unwrap();
        std::fs::write(&cache, doc.to_string()).unwrap();
        let served = super::delta_for_run(&st, "run-Y", "run-M").await;
        assert_eq!(served.ok(), Some(doc));
    }

    /// A run `run-Y` measured against `run-M`, with its delta cached, two
    /// charged calls (one novel), one shared with main, and both ledgers.
    fn charged_run(dir: &std::path::Path) -> AppState {
        use divergence::behaviour_tree::CANON_VERSION;
        let st = test_state(dir);
        let mut run = pending_run("run-Y");
        run.status = RunStatus::Completed;
        run.spec.delta_against = Some("run-M".to_owned());
        deja_orchestrator::write_json(&st.root.run_path("run-Y"), &run).unwrap();
        run_in(&st, "run-M", RunStatus::Completed, None);

        let row = |event: Option<u64>, operation: &str, bucket: &str| {
            let mut row = serde_json::json!({
                "address": {"kind": "call", "correlation": "c1", "span_path": "a>b", "boundary": "db",
                            "operation": operation, "occurrence": 0},
                "bucket": bucket, "m": "tape", "y": {"hash": "h"}, "blocking": true,
            });
            if let Some(event) = event {
                row["address"]["recorded_event"] = serde_json::json!(event);
            }
            row
        };
        let mut doc = serde_json::json!({
            "y_run": "run-Y", "m_run": "run-M", "canon_version": CANON_VERSION,
            "semantic_revision": 1, "http_comparison_mode": "legacy", "verdict": {"pass": false}, "requests": {},
            "rows": [row(Some(7), "update", "introduced"), row(None, "insert", "introduced_novel"),
                     row(Some(9), "find", "inherited")],
        });
        let report = serde_json::json!({"members": ["rec-a"], "correlations": 1});
        divergence::tape::record_tape_check(
            &mut doc,
            "run-Y",
            Some(&report),
            "run-M",
            Some(&report),
        )
        .unwrap();
        let call = |tag: &str, correlation: &str, event: Option<u64>, operation: &str| {
            let mut call = serde_json::json!({
                "correlation_id": correlation, "boundary": "db", "method_name": operation, "tag": tag,
            });
            if let Some(event) = event {
                call["source_event_global_sequence"] = serde_json::json!(event);
            }
            format!("{call}\n")
        };
        let ledger = st.root.call_ledger_path("run-Y");
        std::fs::write(
            &ledger,
            [
                call("charged", "c1", Some(7), "update"),
                call("another request", "c2", Some(7), "update"),
                call("another event", "c1", Some(8), "update"),
                call("shared with main", "c1", Some(9), "find"),
                // Two novel calls at one site: which is charged can't be
                // told, so both are served and the reader sees it is unclear.
                call("novel", "c1", None, "insert"),
                call("novel twin", "c1", None, "insert"),
            ]
            .concat(),
        )
        .unwrap();
        std::fs::write(
            st.root.call_ledger_path("run-M"),
            [
                call("main's", "c1", Some(7), "update"),
                call("main's other", "c1", Some(8), "update"),
            ]
            .concat(),
        )
        .unwrap();
        std::fs::write(deja_orchestrator::delta_cache_of(&ledger), doc.to_string()).unwrap();
        st
    }

    #[tokio::test]
    async fn only_the_calls_the_delta_charges_are_served() {
        let dir = tempfile::tempdir().unwrap();
        let st = charged_run(dir.path());
        for (query, want) in [
            ("", vec!["charged", "novel", "novel twin"]),
            (
                "?against=run-M&side=y",
                vec!["charged", "novel", "novel twin"],
            ),
            ("?against=run-M&side=m", vec!["main's"]),
        ] {
            let uri = format!("/api/v1/runs/run-Y/delta/calls{query}");
            let (status, body) = get_json(st.clone(), uri).await;
            assert_eq!(status, StatusCode::OK, "{query}: {body}");
            let tags: Vec<&str> = body
                .as_array()
                .unwrap()
                .iter()
                .map(|call| call["tag"].as_str().unwrap())
                .collect();
            assert_eq!(tags, want, "{query}");
        }
    }

    /// An empty list would read as "this pull request changed no call".
    #[tokio::test]
    async fn charged_calls_that_cannot_be_read_are_refused_not_empty() {
        let dir = tempfile::tempdir().unwrap();
        let st = charged_run(dir.path());
        let refusal = |uri: &'static str| {
            let st = st.clone();
            async move {
                let (status, body) = get_json(st, uri.to_owned()).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
                error_of(&body).to_owned()
            }
        };
        let no_baseline = refusal("/api/v1/runs/run-M/delta/calls").await;
        assert!(
            no_baseline.contains("no baseline run named"),
            "{no_baseline}"
        );
        refusal("/api/v1/runs/run-unknown/delta/calls?against=run-M").await;

        std::fs::remove_file(st.root.call_ledger_path("run-M")).unwrap();
        let gone = refusal("/api/v1/runs/run-Y/delta/calls?side=m").await;
        assert!(gone.contains("no call_ledger artifact for run-M"), "{gone}");

        std::fs::write(st.root.call_ledger_path("run-M"), "{}\n{torn").unwrap();
        let (status, body) =
            get_json(st.clone(), "/api/v1/runs/run-Y/delta/calls?side=m".into()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert!(error_of(&body).contains("1 of 2 lines"), "{body}");
    }

    async fn encoding_of(
        st: &AppState,
        uri: &str,
        accept: Option<&str>,
    ) -> (Option<String>, Vec<u8>) {
        let mut req = Request::builder().uri(uri);
        if let Some(accept) = accept {
            req = req.header(header::ACCEPT_ENCODING, accept);
        }
        let resp = app_router(st.clone())
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        let encoding = resp
            .headers()
            .get(header::CONTENT_ENCODING)
            .map(|v| v.to_str().unwrap().to_owned());
        let body = axum::body::to_bytes(resp.into_body(), 1 << 24)
            .await
            .unwrap();
        (encoding, body.to_vec())
    }

    #[tokio::test]
    async fn responses_are_compressed_only_when_the_client_accepts_it() {
        use std::io::Read as _;
        let dir = tempfile::tempdir().unwrap();
        let st = charged_run(dir.path());
        let calls = "/api/v1/runs/run-Y/calls";
        let (encoding, plain) = encoding_of(&st, calls, None).await;
        assert_eq!(encoding, None);
        assert!(serde_json::from_slice::<serde_json::Value>(&plain).is_ok());

        let (encoding, packed) = encoding_of(&st, calls, Some("gzip, deflate, br")).await;
        assert_eq!(encoding.as_deref(), Some("gzip"));
        assert!(packed.len() < plain.len());
        let mut unpacked = Vec::new();
        flate2::read::GzDecoder::new(packed.as_slice())
            .read_to_end(&mut unpacked)
            .unwrap();
        assert_eq!(unpacked, plain);
        // What a browser offers over https; zstd is the smaller and faster.
        let (encoding, _) = encoding_of(&st, calls, Some("gzip, deflate, br, zstd")).await;
        assert_eq!(encoding.as_deref(), Some("zstd"));

        // The dashboard's own page is served by the fallback, not a route.
        let (encoding, _) = encoding_of(&st, "/", Some("gzip")).await;
        assert_eq!(encoding.as_deref(), Some("gzip"));
    }

    /// A compressed event stream would wait in the encoder; a font is
    /// compressed already.
    #[tokio::test]
    async fn event_streams_and_fonts_are_not_compressed() {
        let dir = tempfile::tempdir().unwrap();
        let st = charged_run(dir.path());
        let (encoding, body) = encoding_of(&st, "/api/v1/runs/run-Y/stream", Some("gzip")).await;
        assert_eq!(encoding, None);
        assert!(String::from_utf8_lossy(&body).contains("event: done"));
        let font = WebAssets::iter()
            .find(|name| name.ends_with(".woff2"))
            .unwrap();
        let (encoding, _) = encoding_of(&st, &format!("/{font}"), Some("gzip")).await;
        assert_eq!(encoding, None);
    }

    /// A baseline that has not ingested yet has no report: that is a wait,
    /// not a mismatch, and must not read as "never".
    #[test]
    fn a_missing_report_on_an_unfinished_run_is_pending() {
        for state in ["queued", "seeding", "running", "resolving"] {
            let gap = super::report_gap("run-M", Some(state), super::ReportGap::NotRegistered);
            assert!(
                refused(&gap).is_none(),
                "{state} must be pending, got {gap:?}"
            );
        }
    }

    #[test]
    fn a_missing_report_on_a_finished_or_unknown_run_is_refused() {
        for state in [Some("completed"), Some("failed"), None] {
            let gap = super::report_gap("run-M", state, super::ReportGap::NotRegistered);
            let why = refused(&gap).unwrap_or_default();
            assert!(
                why.contains("run run-M has no ingest report"),
                "{state:?}: {gap:?}"
            );
        }
    }

    /// An expired object never comes back, so it refuses whatever the run's
    /// state; a transient read failure does not.
    #[test]
    fn a_gone_report_refuses_and_an_unreadable_one_waits() {
        let gone = super::report_gap("run-M", Some("completed"), super::ReportGap::Gone);
        assert!(
            refused(&gone)
                .unwrap_or_default()
                .contains("no longer stored"),
            "{gone:?}"
        );
        let corrupt = super::report_gap(
            "run-M",
            Some("completed"),
            super::ReportGap::Corrupt("eof".into()),
        );
        assert!(
            refused(&corrupt).unwrap_or_default().contains("not JSON"),
            "{corrupt:?}"
        );
        let flaky = super::report_gap(
            "run-M",
            Some("completed"),
            super::ReportGap::Unreadable("503".into()),
        );
        assert!(refused(&flaky).is_none(), "{flaky:?}");
    }

    fn manifest_with_codes(shas: &[Option<&str>]) -> deja_compactor::SessionManifest {
        let code: Vec<serde_json::Value> = shas
            .iter()
            .map(|s| serde_json::json!({ "sha": s, "deja_version": null }))
            .collect();
        serde_json::from_value(serde_json::json!({
            "manifest_version": 1,
            "session_id": "s",
            "status": "sealed",
            "capture_mode": "session",
            "envelope_schema_versions": [1],
            "event_schema_versions": [1],
            "code": code,
            "instances": [],
            "counts": {
                "landing_objects": 1, "lines_in": 1, "events": 1,
                "duplicates_dropped": 0, "correlations": 1
            },
            "data_parts": [],
            "created_unix_ms": 0
        }))
        .unwrap()
    }

    /// The gap this closes: a recording whose ID names no revision still has one
    /// in its envelopes, and the seal already collected it.
    #[test]
    fn a_single_envelope_sha_is_the_recordings_revision() {
        let m = manifest_with_codes(&[Some("4157177")]);
        assert_eq!(super::manifest_revision(&m).as_deref(), Some("4157177"));
    }

    /// Several entries naming the SAME sha is one revision, not an ambiguity —
    /// the manifest holds one entry per distinct code identity, but nothing
    /// stops a repeat, and collapsing to a set is what makes that harmless.
    #[test]
    fn repeated_entries_naming_one_sha_are_not_ambiguous() {
        let m = manifest_with_codes(&[Some("4157177"), Some("4157177")]);
        assert_eq!(super::manifest_revision(&m).as_deref(), Some("4157177"));
    }

    /// Two different shas means the recording spans revisions, so it has no
    /// single one. Picking either would be a confident lie in exactly the case
    /// where a caller most needs to know it cannot compare a candidate to this
    /// tape.
    #[test]
    fn two_envelope_shas_read_as_unknown_not_as_a_pick() {
        let m = manifest_with_codes(&[Some("4157177"), Some("72b65cb")]);

        // The precondition: both really are present, so this is testing the
        // ambiguity rule and not an empty collection.
        assert_eq!(m.code.len(), 2, "precondition: two code identities");

        assert_eq!(super::manifest_revision(&m), None);
    }

    /// Absent and blank both mean "not stated". A blank would otherwise become
    /// a revision that renders as an empty string and compares equal to
    /// nothing, which is worse than reporting none.
    #[test]
    fn absent_or_blank_shas_are_not_a_revision() {
        assert_eq!(super::manifest_revision(&manifest_with_codes(&[])), None);
        assert_eq!(
            super::manifest_revision(&manifest_with_codes(&[None])),
            None
        );
        assert_eq!(
            super::manifest_revision(&manifest_with_codes(&[Some("   ")])),
            None
        );
        // ...and a blank alongside a real one does not make the real one
        // ambiguous.
        assert_eq!(
            super::manifest_revision(&manifest_with_codes(&[Some("  "), Some("4157177")]))
                .as_deref(),
            Some("4157177")
        );
    }

    // ---- recording selection: order, and which pods count ----

    fn landed(session_id: &str, date: &str, instances: &[&str]) -> deja_compactor::LandedRecording {
        deja_compactor::LandedRecording {
            session_id: session_id.to_owned(),
            dates: vec![date.to_owned()],
            prefix: format!("landing/v1/dt={date}/session={session_id}"),
            objects: 1,
            instances: instances.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    fn newest_first(mut rows: Vec<deja_compactor::LandedRecording>) -> Vec<String> {
        rows.sort_by_cached_key(super::selection_order_key);
        rows.reverse();
        rows.into_iter().map(|r| r.session_id).collect()
    }

    /// The sandbox failure written as a test. Two revisions recorded on the same
    /// day, and the raw session-id tiebreak preferred the OLDER tape because it
    /// compares the revision hex before the timestamp.
    #[test]
    fn ordering_tracks_time_not_the_revision_hex() {
        let older = landed("rec-72b65cb-09070800-y1", "2026-09-07", &["pod"]);
        let newer = landed("rec-4157177-09071400-xc", "2026-09-07", &["pod"]);

        // The precondition that makes this test about the fix rather than about
        // nothing: the order being replaced really does prefer the older tape.
        assert!(
            older.session_id > newer.session_id,
            "precondition: raw id order puts the 08:00 tape above the 14:00 one"
        );

        assert_eq!(
            newest_first(vec![older, newer])[0],
            "rec-4157177-09071400-xc",
            "the 14:00 recording is newer than the 08:00 one whatever its revision"
        );
    }

    /// A session that straddles midnight is ordered by the date it last wrote
    /// into, so yesterday's 23:50 tape does not outrank this morning's.
    #[test]
    fn a_later_write_date_outranks_an_earlier_one() {
        let yesterday = landed("rec-4157177-09062350-aa", "2026-09-06", &["pod"]);
        let today = landed("rec-4157177-09070100-bb", "2026-09-07", &["pod"]);
        assert_eq!(
            newest_first(vec![yesterday, today])[0],
            "rec-4157177-09070100-bb"
        );
    }

    /// prism mints `run-<nanos>` for every recording it makes, so its ids carry
    /// no parsed time and fall through to the session id — where a fixed-width
    /// nanosecond epoch sorts lexically exactly as it sorts numerically. That
    /// order was already correct; this change must leave it alone.
    #[test]
    fn boot_derived_ids_keep_their_nanosecond_order() {
        let older = landed("run-1788539093442862902", "2026-09-07", &["pod"]);
        let newer = landed("run-1788680145151199733", "2026-09-07", &["pod"]);
        assert_eq!(
            newest_first(vec![older, newer])[0],
            "run-1788680145151199733"
        );
    }

    /// Seed one hydrated artifact with a chosen size and modification time.
    fn hydrated(root: &HarnessRoot, run_id: &str, kind: &str, bytes: usize, age_secs: u64) {
        let path = super::cache_path_for_kind(root, run_id, kind).expect("known kind");
        std::fs::create_dir_all(path.parent().expect("kind dir")).expect("mkdir");
        std::fs::write(&path, vec![b'x'; bytes]).expect("write");
        let when = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(age_secs);
        let handle = std::fs::File::options()
            .write(true)
            .open(&path)
            .expect("open");
        handle
            .set_times(std::fs::FileTimes::new().set_modified(when))
            .expect("set mtime");
    }

    fn present(root: &HarnessRoot, run_id: &str, kind: &str) -> bool {
        super::cache_path_for_kind(root, run_id, kind).is_some_and(|path| path.exists())
    }

    /// Seed a file that is NOT a hydrated artifact, with a chosen age.
    fn resident(path: &std::path::Path, bytes: usize, age_secs: u64) {
        std::fs::create_dir_all(path.parent().expect("dir")).expect("mkdir");
        std::fs::write(path, vec![b'x'; bytes]).expect("write");
        let when = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(age_secs);
        std::fs::File::options()
            .write(true)
            .open(path)
            .expect("open")
            .set_times(std::fs::FileTimes::new().set_modified(when))
            .expect("set mtime");
    }

    /// The files that share a directory with hydrated artifacts and are not
    /// copies of anything: the run record is the only copy of a run's progress,
    /// and the ingest endpoint refuses every event for a run without one.
    fn residents(root: &HarnessRoot, run_id: &str) -> Vec<std::path::PathBuf> {
        vec![
            root.run_path(run_id),
            root.seed_certificate_path(run_id),
            root.record_graph_note_path(run_id),
            root.root
                .join("runs")
                .join(format!("{run_id}.manifest.json")),
        ]
    }

    /// THE bug: at boot nothing is protected, the budget forces eviction, and
    /// the oldest files in `runs/` are run records. Only the hydrated copy may go.
    #[test]
    fn the_boot_sweep_deletes_only_hydrated_copies() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        for path in residents(&root, "run-old") {
            resident(&path, 1_000, 10);
        }
        hydrated(&root, "run-cached", "scorecard", 1_000, 100);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        // Vacuity guard: the sweep really did evict.
        assert!(
            !present(&root, "run-cached", "scorecard"),
            "precondition: the budget forced eviction"
        );
        for path in residents(&root, "run-old") {
            assert!(path.exists(), "the sweep deleted {}", path.display());
        }
    }

    /// A name is not enough: `runs/<id>.jsonl` has the file name an observed
    /// stream would have, in a directory observed streams never live in.
    #[test]
    fn a_hydrated_name_in_the_wrong_directory_is_not_cache() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        let stray = root.root.join("runs").join("run-x.jsonl");
        resident(&stray, 1_000, 10);
        hydrated(&root, "run-cached", "scorecard", 1_000, 100);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        assert!(!present(&root, "run-cached", "scorecard"), "precondition");
        assert!(stray.exists(), "only the seam's exact path is cache");
    }

    /// Files that are not cache do not count toward the cache's budget. The
    /// run record is the NEWEST file here, so a sweep that counted it would
    /// evict both cached files to make room for it, and delete nothing it
    /// should not; only the count tells the two apart.
    #[test]
    fn only_cache_counts_toward_the_budget() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "run-a", "call_ledger", 1_000, 50);
        hydrated(&root, "run-b", "call_ledger", 1_000, 100);
        resident(&root.run_path("run-big"), 10_000, 200);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1500");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        assert!(
            !present(&root, "run-a", "call_ledger"),
            "precondition: 2,000 cached bytes over a 1,500 budget evicts the oldest"
        );
        assert!(
            present(&root, "run-b", "call_ledger"),
            "1,000 cached bytes remain, under budget: the record's bytes are not cache"
        );
        assert!(
            root.run_path("run-big").exists(),
            "a run record is not cache"
        );
    }

    /// The caches the orchestrator derives beside hydrated files are cache too:
    /// the behaviour tree is written when a run finishes, so leaving it out
    /// would grow the volume with every run executed.
    #[test]
    fn derived_caches_are_swept_and_the_record_beside_them_is_not() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        let derived = [
            root.behaviour_tree_path("run-old"),
            root.delta_cache_path("run-old"),
            root.change_coverage_path("run-old"),
        ];
        for path in &derived {
            resident(path, 1_000, 10);
        }
        resident(&root.run_path("run-old"), 1_000, 5);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        for path in &derived {
            assert!(
                !path.exists(),
                "a derived cache was left: {}",
                path.display()
            );
        }
        assert!(root.run_path("run-old").exists(), "the run record survives");
    }

    /// On compose the hydrated-kind files are the ONLY copy: the lifecycle ran
    /// in-process and registered local paths, and nothing was hydrated.
    /// Evicting those is deletion, whatever the budget says. A derived cache
    /// beside them is rebuilt on a miss, so it still goes.
    #[test]
    fn compose_evicts_derived_caches_and_never_its_only_copies() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "run-compose", "scorecard", 1_000, 10);
        hydrated(&root, "run-compose", "lookup_table", 1_000, 10);
        let tree = root.behaviour_tree_path("run-compose");
        resident(&tree, 1_000, 5);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(
            &root,
            "",
            super::LocalArtifacts::of(&ExecutorSelection::Compose),
        );
        assert!(!tree.exists(), "a derived cache is evicted on compose too");
        for kind in ["scorecard", "lookup_table"] {
            assert!(
                present(&root, "run-compose", kind),
                "compose's only copy of {kind} survives"
            );
        }
    }

    /// The k8s executor says the local files are copies of stored objects.
    #[test]
    fn a_k8s_executor_holds_copies_of_stored_objects() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sa = tempfile::tempdir().unwrap();
        std::fs::write(sa.path().join("ca.crt"), "ca").unwrap();
        std::fs::write(sa.path().join("namespace"), "ns\n").unwrap();
        std::fs::write(sa.path().join("token"), "tok").unwrap();
        std::env::set_var("KUBERNETES_SERVICE_HOST", "10.0.0.1");
        std::env::set_var("KUBERNETES_SERVICE_PORT", "443");
        let incluster = InClusterConfig::from_env_at(sa.path());
        std::env::remove_var("KUBERNETES_SERVICE_HOST");
        std::env::remove_var("KUBERNETES_SERVICE_PORT");
        let k8s = ExecutorSelection::K8s(Box::new(K8sExecutor {
            incluster: incluster.expect("in-cluster config from a fixture SA root"),
            cfg: K8sExecutorConfig::from_env(),
            scheduler_capacity: 0,
        }));
        assert_eq!(
            super::LocalArtifacts::of(&k8s),
            super::LocalArtifacts::CopiesOfStore
        );
    }

    /// The other polarity: where local files are copies of stored objects, the
    /// same fixture is evicted.
    #[test]
    fn copies_of_stored_objects_are_evicted_over_budget() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "run-k8s", "scorecard", 1_000, 10);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        assert!(!present(&root, "run-k8s", "scorecard"), "a copy is evicted");
    }

    /// `keep` protects one run, not every run whose id it prefixes.
    #[test]
    fn keep_protects_exactly_the_run_it_names() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "run-a", "scorecard", 1_000, 10);
        hydrated(&root, "run-ab", "scorecard", 1_000, 20);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(&root, "run-a", super::LocalArtifacts::CopiesOfStore);
        assert!(
            present(&root, "run-a", "scorecard"),
            "the served run is kept"
        );
        assert!(
            !present(&root, "run-ab", "scorecard"),
            "a run whose id merely starts with it is not"
        );
    }

    /// A cache under budget is left entirely alone — the sweep is a ceiling, not
    /// a scheduled deletion.
    #[test]
    fn a_cache_under_budget_loses_nothing() {
        // The budget is read from the process environment, which every test in
        // this binary shares — without the lock these race each other.
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "run-a", "observed", 1_000, 100);
        hydrated(&root, "run-b", "observed", 1_000, 200);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1000000");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        assert!(
            present(&root, "run-a", "observed"),
            "under budget, nothing goes"
        );
        assert!(present(&root, "run-b", "observed"));
    }

    /// Over budget, the OLDEST goes first and the sweep stops as soon as it is
    /// under — not "delete everything old", which would throw away a cache that
    /// is merely full.
    #[test]
    fn eviction_takes_the_oldest_first_and_stops_at_the_budget() {
        // The budget is read from the process environment, which every test in
        // this binary shares — without the lock these race each other.
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "oldest", "observed", 1_000, 100);
        hydrated(&root, "middle", "observed", 1_000, 200);
        hydrated(&root, "newest", "observed", 1_000, 300);
        // 3000 bytes present, budget 2500: exactly one file must go.
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "2500");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        assert!(
            !present(&root, "oldest", "observed"),
            "the oldest is evicted"
        );
        assert!(
            present(&root, "middle", "observed"),
            "and the sweep then stops"
        );
        assert!(present(&root, "newest", "observed"));
    }

    /// The run being served survives even when it is the oldest thing there.
    ///
    /// `hydrate_run_artifacts` writes then sweeps, so without this the very
    /// files a view just downloaded could be deleted before it reads them, and
    /// the view would render empty on a cache that was merely full.
    #[test]
    fn the_run_being_served_is_never_evicted() {
        // The budget is read from the process environment, which every test in
        // this binary shares — without the lock these race each other.
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "serving", "observed", 4_000, 1);
        hydrated(&root, "other", "observed", 1_000, 999);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "500");
        super::evict_cached_artifacts(&root, "serving", super::LocalArtifacts::CopiesOfStore);
        assert!(
            present(&root, "serving", "observed"),
            "the served run is kept"
        );
        assert!(
            !present(&root, "other", "observed"),
            "others go to make room"
        );
    }

    /// The raw endpoint takes its content type from the kind table, so a
    /// compose run's local path and an old object name are served by what the
    /// artifact is. No store-backed test reaches the endpoint, so the seam is
    /// held against the source. The needle is assembled so this test does not
    /// count itself.
    #[test]
    fn the_raw_endpoint_serves_by_kind() {
        let source = include_str!("main.rs");
        let needle = format!("artifact_kinds::{}(&art.kind", "served_content_type");
        assert_eq!(
            source.matches(&needle).count(),
            1,
            "v1_artifact_raw decides its content type through the kind table"
        );
    }

    /// Viewing a run does not pull its lookup table. Only scoring reads it,
    /// and scoring runs in the replay pod; `/raw` fetches the published object
    /// by its URI. Hydration skips a kind with no local path here.
    #[test]
    fn viewing_a_run_does_not_pull_its_lookup_table() {
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        assert!(
            local_path_for_artifact_kind(&root, "run-1", "lookup_table").is_none(),
            "no API path reads the orchestrator's copy of the lookup table"
        );
        assert!(
            local_path_for_artifact_kind(&root, "run-1", "call_ledger").is_some(),
            "a kind the API reads is still hydrated"
        );
        // Old copies are swept where hydration used to put them.
        assert_eq!(
            cache_path_for_kind(&root, "run-1", "lookup_table"),
            Some(artifact_kinds::LOOKUP_TABLE.path(&root, "run-1")),
            "the sweep looks for old copies where they are"
        );
        // Hydration asks the served-only seam, not the sweep's, which also
        // answers for the lookup table.
        let needle = format!(
            "let Some(local) = {}(&root, &run_id, &art.kind)",
            "local_path_for_artifact_kind"
        );
        assert_eq!(include_str!("main.rs").matches(&needle).count(), 1);
    }

    /// Every hydrated kind is swept, not only the big one. A kind added to the
    /// artifact-kind table as served joins the sweep by existing.
    #[test]
    fn every_hydrated_kind_is_swept() {
        // The budget is read from the process environment, which every test in
        // this binary shares — without the lock these race each other.
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        for kind in [
            "observed",
            "http_diffs",
            "lookup_table",
            "scorecard",
            "call_ledger",
            "record_graph",
        ] {
            hydrated(&root, "run-x", kind, 1_000, 100);
        }
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "1");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        for kind in [
            "observed",
            "http_diffs",
            "lookup_table",
            "scorecard",
            "call_ledger",
            "record_graph",
        ] {
            assert!(!present(&root, "run-x", kind), "{kind} was not swept");
        }
    }

    /// Zero disables the sweep, so a deployment can turn it off without editing
    /// the image.
    #[test]
    fn a_zero_budget_disables_the_sweep() {
        // The budget is read from the process environment, which every test in
        // this binary shares — without the lock these race each other.
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let root = HarnessRoot::new(dir.path()).unwrap();
        hydrated(&root, "run-a", "observed", 10_000, 100);
        std::env::set_var("DEJA_ARTIFACT_CACHE_MAX_BYTES", "0");
        super::evict_cached_artifacts(&root, "", super::LocalArtifacts::CopiesOfStore);
        assert!(present(&root, "run-a", "observed"), "zero means no ceiling");
    }

    /// The substring trap, and why the predicate anchors. The custom
    /// deployment's pod name CONTAINS the main deployment's name, so the
    /// `contains` rule its neighbour `instance_pattern` uses would admit exactly
    /// what this filter exists to exclude.
    #[test]
    fn main_deployment_match_is_anchored_not_a_substring() {
        const MAIN: &str = "sbx-hyperswitch-server-";
        let custom = landed(
            "run-1788680145151199733",
            "2026-09-07",
            &["sbx-custom-cug-hyperswitch-server-54d4746479-d2qr7"],
        );
        let main = landed(
            "rec-4157177-09071400-xc",
            "2026-09-07",
            &["sbx-hyperswitch-server-66d5b699fc-xx5tg"],
        );

        // The trap, stated exactly. A custom pod is NOT named
        // `sbx-hyperswitch-server-…` — so the anchored prefix rejects it on the
        // `sbx-` boundary. What it does contain is the bare service name
        // `hyperswitch-server`, and a bare service name is precisely the shape
        // `instance_pattern` takes elsewhere in this document (prism declares
        // `"ucs"`). So the substring rule that answers "which system minted
        // this" would answer "yes, main" here, and the anchor is what keeps the
        // two questions apart.
        assert!(
            custom.instances[0].contains("hyperswitch-server"),
            "precondition: a bare service-name pattern really does match a custom pod"
        );
        assert!(
            !custom.instances[0].starts_with(MAIN),
            "precondition: and the anchored prefix really does not"
        );

        assert!(super::from_main_deployment(&main, MAIN));
        assert!(
            !super::from_main_deployment(&custom, MAIN),
            "a custom deployment is not the main one however its name reads"
        );
    }

    /// `all` over an empty list is TRUE, so emptiness has to be its own
    /// assertion and has to come first. Without it, a recording whose `inst=`
    /// partitions the scan could not read passes the main-deployment filter —
    /// admitted precisely because nothing is known about it.
    #[test]
    fn a_recording_with_no_instances_is_not_from_the_main_deployment() {
        const MAIN: &str = "sbx-hyperswitch-server-";
        let unknown = landed("rec-4157177-09071400-xc", "2026-09-07", &[]);

        assert!(
            unknown.instances.iter().all(|i| i.starts_with(MAIN)),
            "precondition: the vacuous `all` really does pass on an empty list"
        );

        assert!(!super::from_main_deployment(&unknown, MAIN));
    }
}

#[cfg(test)]
mod acknowledgement_rules {
    use super::may_confirm;

    #[test]
    fn a_proposer_does_not_confirm_their_own_proposal() {
        assert!(!may_confirm("asha", "asha"));
        assert!(!may_confirm(" Asha ", "asha"));
        assert!(may_confirm("asha", "ravi"));
    }
}
#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod sign_in {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use deja_orchestrator::auth::{self, google, session, AuthConfig, AuthState};
    use tower::ServiceExt;

    async fn whoami(Extension(actor): Extension<AuthenticatedActor>) -> String {
        actor.0
    }

    fn state(auth: Arc<AuthState>, service_token: Option<&str>) -> AppState {
        let dir = tempfile::tempdir().unwrap();
        let root = Arc::new(HarnessRoot::new(dir.path()).unwrap());
        std::mem::forget(dir);
        AppState {
            root,
            store: None,
            noise_store_configured: true,
            mutation_auth: MutationAuth {
                service_token: service_token.map(Arc::<str>::from),
            },
            executor: Arc::new(ExecutorSelection::Compose),
            auth,
            restates: Arc::default(),
            cd: None,
            repoints: Arc::default(),
            reruns: Arc::default(),
        }
    }

    async fn whose(Extension(subject): Extension<ActorSubject>) -> String {
        subject.0.unwrap_or_else(|| "none".to_owned())
    }

    fn router(st: AppState) -> Router {
        let gated = middleware::from_fn_with_state(st.clone(), require_session);
        Router::new()
            .route("/gated", post(whoami).route_layer(gated.clone()))
            .route("/gated-subject", post(whose).route_layer(gated))
            .route("/api/v1/auth/me", get(v1_auth_me))
            .route("/auth/login/start", get(auth_login_start))
            .route("/auth/callback", get(auth_callback))
            .with_state(st)
    }

    fn enabled(maintainers: &[&str]) -> (Arc<AuthState>, session::Signer) {
        enabled_with(maintainers, &[])
    }

    /// Sign-in on, with the maintainer list and any other role lists.
    fn enabled_with(
        maintainers: &[&str],
        roles: &[(&str, &[&str])],
    ) -> (Arc<AuthState>, session::Signer) {
        let mut cfg = AuthConfig {
            enabled: true,
            client_id: "cid".into(),
            client_secret: "sec".into(),
            ..AuthConfig::default()
        };
        cfg.roles.insert(
            auth::ROLE_MAINTAINER.to_owned(),
            maintainers.iter().map(|m| m.to_string()).collect(),
        );
        for (role, members) in roles {
            cfg.roles.insert(
                (*role).to_owned(),
                members.iter().map(|m| m.to_string()).collect(),
            );
        }
        let state = AuthState::with_parts(
            cfg,
            session::Signer::new(b"test-key"),
            google::Verifier::with_keys("cid".into(), jsonwebtoken::jwk::JwkSet { keys: vec![] }),
        );
        (state, session::Signer::new(b"test-key"))
    }

    fn session_cookie(signer: &session::Signer, email: &str) -> String {
        let s = signer.new_session(
            &format!("sub-of-{email}"),
            email,
            "",
            "",
            std::time::Duration::from_secs(60),
        );
        format!("{}={}", auth::SESSION_COOKIE, signer.sign_session(&s))
    }

    async fn call(router: Router, req: Request<Body>) -> (StatusCode, String) {
        let resp = router.oneshot(req).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    fn cd_reader_router(st: AppState) -> Router {
        let reader = middleware::from_fn_with_state(st.clone(), require_cd_reader);
        Router::new()
            .route("/cd-read", get(whoami).route_layer(reader))
            .with_state(st)
    }

    #[tokio::test]
    async fn boundary_policy_routes_require_a_maintainer_session_not_a_service_identity() {
        let (auth, signer) = enabled(&["ravi@juspay.in"]);
        let app = app_router(state(auth, Some("pipeline-token")));
        let path = "/api/v1/systems/hyperswitch/boundary-policy";
        let (anonymous, _) = call(
            app.clone(),
            Request::builder()
                .uri(path)
                .header(header::AUTHORIZATION, "Bearer pipeline-token")
                .header("x-deja-actor", "ravi@juspay.in")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(anonymous, StatusCode::UNAUTHORIZED);
        let (viewer, _) = call(
            app.clone(),
            Request::builder()
                .uri(path)
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(viewer, StatusCode::FORBIDDEN);
        let (maintainer, _) = call(
            app,
            Request::builder()
                .uri(path)
                .header(header::COOKIE, session_cookie(&signer, "ravi@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            maintainer,
            StatusCode::SERVICE_UNAVAILABLE,
            "the signed-in maintainer reached the handler, whose test store is absent"
        );
    }

    /// A re-run is gated like acknowledging: with sign-in on, a typed name is
    /// not enough, and a signed-in person of any role gets through.
    #[tokio::test]
    async fn a_rerun_needs_a_signed_in_person_when_sign_in_is_on() {
        let (auth, signer) = enabled(&["ravi@juspay.in"]);
        let app = app_router(state(auth, Some("pipeline-token")));
        let path = "/api/v1/runs/rp-sbx-abc/rerun";
        let (typed, _) = call(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri(path)
                .header("x-deja-actor", "asha@juspay.in")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(typed, StatusCode::UNAUTHORIZED);
        let (signed_in, _) = call(
            app,
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            signed_in,
            StatusCode::SERVICE_UNAVAILABLE,
            "a signed-in non-maintainer reached the handler, whose test store is absent"
        );
    }

    /// The report and the action read one decision, from the store: a pair
    /// that infrastructure failed is offered as a pair; a runner OOMKill is
    /// not offered and the endpoint refuses it; a run already re-run is not
    /// offered again.
    #[tokio::test]
    async fn a_failed_run_says_whether_and_what_it_would_rerun() {
        let Ok(db_url) = std::env::var("DEJA_TEST_DB_URL") else {
            eprintln!("skipped: DEJA_TEST_DB_URL is not set");
            return;
        };
        let (auth, signer) = enabled(&["ravi@juspay.in"]);
        let mut st = state(auth, None);
        let store = Arc::new(Store::connect(&db_url).await.expect("test Postgres"));
        st.store = Some(store.clone());
        let run = |prefix: &str| deja_orchestrator::new_id(prefix);
        let insert = |id: String, extra: serde_json::Value, state: &'static str, why: String| {
            let store = store.clone();
            async move {
                let candidate = serde_json::json!({"kind":"prebuilt_image","image":"local/x:1"});
                let mut params = serde_json::json!({
                    "mode":"replay", "candidate_spec":candidate, "recording_group":"abc1234-1217"
                });
                params
                    .as_object_mut()
                    .unwrap()
                    .extend(extra.as_object().unwrap().clone());
                store
                    .insert_run(&id, "replay", None, &candidate, &params, None, "test")
                    .await
                    .unwrap();
                let failure = serde_json::json!({ "message": why });
                store
                    .update_run_state(&id, state, (state == "failed").then_some(&failure))
                    .await
                    .unwrap();
            }
        };
        let orphan = "no Job found for run (state 'pending') after grace period".to_owned();
        let (base, cand) = (run("base"), run("cand"));
        insert(
            base.clone(),
            serde_json::json!({"purpose":"baseline"}),
            "failed",
            orphan.clone(),
        )
        .await;
        insert(
            cand.clone(),
            serde_json::json!({"delta_against":base}),
            "failed",
            orphan.clone(),
        )
        .await;
        let (base2, oom) = (run("base"), run("oom"));
        insert(
            base2.clone(),
            serde_json::json!({"purpose":"baseline"}),
            "completed",
            String::new(),
        )
        .await;
        let oom_why = "job failed — runner: terminated reason=OOMKilled exitCode=137".to_owned();
        insert(
            oom.clone(),
            serde_json::json!({"delta_against":base2}),
            "failed",
            oom_why,
        )
        .await;

        let app = app_router(st.clone());
        let get = |id: &str| {
            Request::builder()
                .uri(format!("/api/v1/runs/{id}"))
                .body(Body::empty())
                .unwrap()
        };
        let rerun_of = |body: &str| -> serde_json::Value {
            serde_json::from_str::<serde_json::Value>(body).unwrap()["rerun"].clone()
        };

        let (status, body) = call(app.clone(), get(&cand)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let offer = rerun_of(&body);
        assert_eq!(offer["eligible"], true, "{offer}");
        assert_eq!(
            offer["baseline"],
            base.as_str(),
            "the failed baseline comes too"
        );
        assert_eq!(offer["candidate"], cand.as_str());

        let (_, body) = call(app.clone(), get(&oom)).await;
        assert_eq!(rerun_of(&body)["eligible"], false, "{body}");
        let (status, body) = call(
            app.clone(),
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/runs/{oom}/rerun"))
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(store
            .runs_naming("rerun_of", &oom, 5)
            .await
            .unwrap()
            .is_empty());

        let earlier = run("rerun");
        insert(
            earlier.clone(),
            serde_json::json!({"rerun_of":cand}),
            "running",
            String::new(),
        )
        .await;
        let (_, body) = call(app, get(&cand)).await;
        let offer = rerun_of(&body);
        assert_eq!(offer["eligible"], false, "{offer}");
        assert!(offer["why"].as_str().unwrap().contains(&earlier), "{offer}");
        assert_eq!(offer["reruns"][0]["run_id"], earlier.as_str());
    }

    #[tokio::test]
    async fn boundary_policy_preview_reads_durable_run_without_a_local_snapshot() {
        let Ok(db_url) = std::env::var("DEJA_TEST_DB_URL") else {
            eprintln!("skipped: DEJA_TEST_DB_URL is not set");
            return;
        };
        let (auth, signer) = enabled(&["alice@juspay.in"]);
        let mut st = state(auth, None);
        let store = Arc::new(Store::connect(&db_url).await.expect("test Postgres"));
        st.store = Some(store.clone());
        let run_id = deja_orchestrator::new_id("policy-preview");
        let candidate = serde_json::json!({"kind":"prebuilt_image","image":"local/preview:unused"});
        let params = serde_json::json!({
            "mode":"replay", "candidate_spec":candidate,
            "system_under_test":"hyperswitch", "recording_id":"rec-preview"
        });
        store
            .insert_run(
                &run_id,
                "replay",
                Some("rec-preview"),
                &candidate,
                &params,
                None,
                "alice@juspay.in",
            )
            .await
            .unwrap();
        // The ledger can be cached or hydrated from S3 independently of the
        // worker's run JSON, which does not survive a fresh orchestrator host.
        std::fs::write(st.root.call_ledger_path(&run_id), "").unwrap();
        assert!(!st.root.run_path(&run_id).exists());
        let app = app_router(st.clone());
        let request = |system: &str| {
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/systems/{system}/boundary-policy/preview"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::COOKIE, session_cookie(&signer, "alice@juspay.in"))
                .body(Body::from(
                    serde_json::json!({"run_id":run_id,"rules":[]}).to_string(),
                ))
                .unwrap()
        };
        let (status, body) = call(app, request("hyperswitch")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let preview: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(preview["run_id"], run_id);
        assert_eq!(preview["total_rows"], 0);
        assert!(!st.root.run_path(&run_id).exists());
    }

    #[tokio::test]
    async fn maintainer_can_activate_and_revoke_scoped_noise_through_api() {
        let Ok(db_url) = std::env::var("DEJA_TEST_DB_URL") else {
            eprintln!("skipped: DEJA_TEST_DB_URL is not set");
            return;
        };
        let (auth, signer) = enabled(&[
            "alice@juspay.in",
            "bob@juspay.in",
            "carol@juspay.in",
            "dave@juspay.in",
        ]);
        let mut st = state(auth, None);
        st.store = Some(Arc::new(
            Store::connect(&db_url).await.expect("test Postgres"),
        ));
        let app = app_router(st.clone());
        let base = "/api/v1/systems/hyperswitch/boundary-policy";
        let (status, body) = call(
            app.clone(),
            Request::builder()
                .uri(base)
                .header(header::COOKIE, session_cookie(&signer, "alice@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let active: serde_json::Value = serde_json::from_str(&body).unwrap();
        let previous = active["active"]["id"].as_i64();
        let original_rules = active["active"]["snapshot"]["rules"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("wall clock")
            .as_nanos();
        let rule = serde_json::json!({
            "selector":{
                "boundary":"api","trait_name":"service","method_name":format!("send-{suffix}")
            },
            "source_path":"/request/data",
            "target":{"kind":"header_group","json_pointer":"/headers"}
        });
        let post = |path: String, email: &str, body: serde_json::Value| {
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-deja-actor", email)
                .header(header::COOKIE, session_cookie(&signer, email))
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let (status, body) = call(
            app.clone(),
            post(
                format!("{base}/revisions"),
                "alice@juspay.in",
                serde_json::json!({
                    "action":"append","rule":rule.clone(),
                    "reason":"Header presentation from unstable collection order",
                    "expected_active_revision":previous
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let proposed: serde_json::Value = serde_json::from_str(&body).unwrap();
        let id = proposed["id"].as_i64().expect("revision id");
        let (same_actor, _) = call(
            app.clone(),
            post(
                format!("{base}/revisions/{id}/activate"),
                "alice@juspay.in",
                serde_json::json!({"expected_active_revision":previous}),
            ),
        )
        .await;
        assert_eq!(same_actor, StatusCode::FORBIDDEN);
        let (activated, body) = call(
            app.clone(),
            post(
                format!("{base}/revisions/{id}/activate"),
                "bob@juspay.in",
                serde_json::json!({"expected_active_revision":previous}),
            ),
        )
        .await;
        assert_eq!(activated, StatusCode::OK, "{body}");
        let activated_snapshot: serde_json::Value = serde_json::from_str(&body).unwrap();
        let (status, body) = call(
            app.clone(),
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/runs")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-deja-actor", "alice@juspay.in")
                .header(header::COOKIE, session_cookie(&signer, "alice@juspay.in"))
                .body(Body::from(
                    serde_json::json!({
                        "mode":"replay",
                        "system_under_test":"hyperswitch",
                        "recording_id":"rec-not-on-disk",
                        "candidate_spec":{"kind":"prebuilt_image","image":"local/policy-smoke:unavailable"}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let created: serde_json::Value = serde_json::from_str(&body).unwrap();
        let run_id = created["run_id"].as_str().unwrap();
        let pinned: Run = deja_orchestrator::read_json(&st.root.run_path(run_id)).unwrap();
        let snapshot = serde_json::to_value(pinned.spec.boundary_policy.as_ref().unwrap()).unwrap();
        assert_eq!(snapshot["revision_id"], id);
        assert_eq!(snapshot["digest"], activated_snapshot["snapshot"]["digest"]);
        assert!(snapshot["rules"].as_array().unwrap().contains(&rule));

        // The same activation automatically applies to later admissions;
        // neither the caller nor the maintainer approves each replay again.
        let (status, body) = call(
            app.clone(),
            post(
                "/api/v1/runs".into(),
                "alice@juspay.in",
                serde_json::json!({
                    "mode":"replay", "system_under_test":"hyperswitch",
                    "recording_id":"rec-not-on-disk-again",
                    "candidate_spec":{"kind":"prebuilt_image","image":"local/policy-smoke:unavailable"}
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let second_created: serde_json::Value = serde_json::from_str(&body).unwrap();
        let second_run_id = second_created["run_id"].as_str().unwrap();
        let second_pinned: Run =
            deja_orchestrator::read_json(&st.root.run_path(second_run_id)).unwrap();
        assert_eq!(
            second_pinned.spec.boundary_policy,
            pinned.spec.boundary_policy
        );

        let (status, body) = call(
            app.clone(),
            post(
                format!("{base}/revisions"),
                "carol@juspay.in",
                serde_json::json!({
                    "action":"revoke","rule":rule.clone(),
                    "reason":"Source became deterministic; revoke allowance",
                    "expected_active_revision":id
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let revoked: serde_json::Value = serde_json::from_str(&body).unwrap();
        let revoked_id = revoked["id"].as_i64().expect("new revision id");
        let (status, body) = call(
            app.clone(),
            post(
                format!("{base}/revisions/{revoked_id}/activate"),
                "dave@juspay.in",
                serde_json::json!({"expected_active_revision":id}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let unchanged: Run = deja_orchestrator::read_json(&st.root.run_path(run_id)).unwrap();
        assert_eq!(
            unchanged.spec.boundary_policy, pinned.spec.boundary_policy,
            "revocation must not rewrite a previously admitted replay"
        );
        let second_unchanged: Run =
            deja_orchestrator::read_json(&st.root.run_path(second_run_id)).unwrap();
        assert_eq!(
            second_unchanged.spec.boundary_policy,
            second_pinned.spec.boundary_policy
        );
        let (status, body) = call(
            app.clone(),
            post(
                "/api/v1/runs".into(),
                "alice@juspay.in",
                serde_json::json!({
                    "mode":"replay", "system_under_test":"hyperswitch",
                    "recording_id":"rec-after-revocation",
                    "candidate_spec":{"kind":"prebuilt_image","image":"local/policy-smoke:unavailable"}
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let after_created: serde_json::Value = serde_json::from_str(&body).unwrap();
        let after: Run = deja_orchestrator::read_json(
            &st.root.run_path(after_created["run_id"].as_str().unwrap()),
        )
        .unwrap();
        let after_rules = after
            .spec
            .boundary_policy
            .as_ref()
            .map(|snapshot| serde_json::to_value(&snapshot.rules).unwrap())
            .unwrap_or_else(|| serde_json::json!([]));
        assert_eq!(after_rules, serde_json::json!(original_rules));
        assert!(!after_rules.as_array().unwrap().contains(&rule));
        let (status, body) = call(
            app,
            Request::builder()
                .uri(base)
                .header(header::COOKIE, session_cookie(&signer, "bob@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let policy: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(policy["active"]["id"], revoked_id);
        assert_eq!(
            policy["active"]["snapshot"]["rules"],
            serde_json::json!(original_rules)
        );
        assert!(policy["revisions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|revision| {
                revision["id"] == id
                    && revision["snapshot"]["rules"]
                        .as_array()
                        .is_some_and(|rules| rules.contains(&rule))
            }));
    }

    fn get_cd_read() -> axum::http::request::Builder {
        Request::builder().method(Method::GET).uri("/cd-read")
    }

    #[tokio::test]
    async fn deployments_reads_are_for_maintainers_and_the_pipeline() {
        let (auth, signer) = enabled(&["ravi@juspay.in"]);
        let st = state(auth, Some("tok"));
        // Anonymous: sign in.
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read().body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED, "{body}");
        assert!(body.contains("beta"), "{body}");
        // A typed name is nobody.
        let (code, _) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header("x-deja-actor", "ravi@juspay.in")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
        // Signed in, not a maintainer.
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        // A maintainer reads, as themselves.
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header(header::COOKIE, session_cookie(&signer, "ravi@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((code, body.as_str()), (StatusCode::OK, "ravi@juspay.in"));
        // The pipeline's token reads; a wrong one does not.
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header(header::AUTHORIZATION, "Bearer tok")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((code, body.as_str()), (StatusCode::OK, SERVICE_ACTOR));
        let (code, _) = call(
            cd_reader_router(st),
            get_cd_read()
                .header(header::AUTHORIZATION, "Bearer nope")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
    }
    /// The person who presses Promote is an environment's upgrader, often not a
    /// maintainer; the dialog's reads must answer them, and nobody else who is
    /// merely signed in.
    #[tokio::test]
    async fn an_upgrader_reads_deployments_without_being_a_maintainer() {
        let (auth, signer) = enabled_with(
            &["ravi@juspay.in"],
            &[("sandbox_upgrader", &["qa-1@juspay.in"])],
        );
        let st = state(auth, Some("tok"));
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header(header::COOKIE, session_cookie(&signer, "qa-1@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((code, body.as_str()), (StatusCode::OK, "qa-1@juspay.in"));
        let (code, body) = call(
            cd_reader_router(st),
            get_cd_read()
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("upgraders"), "{body}");
    }

    #[tokio::test]
    async fn absent_service_token_rejects_bearer_but_allows_maintainer_cookie() {
        let (auth, signer) = enabled(&["ravi@juspay.in"]);
        let st = state(auth, None);
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header(header::AUTHORIZATION, "Bearer attacker-chosen")
                .header(header::COOKIE, session_cookie(&signer, "ravi@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED, "{body}");

        let (code, body) = call(
            cd_reader_router(st),
            get_cd_read()
                .header(header::COOKIE, session_cookie(&signer, "ravi@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((code, body.as_str()), (StatusCode::OK, "ravi@juspay.in"));
    }

    #[tokio::test]
    async fn without_sign_in_only_the_pipeline_reads_deployments() {
        let st = state(AuthState::disabled(), Some("tok"));
        let (code, body) = call(
            cd_reader_router(st.clone()),
            get_cd_read()
                .header("x-deja-actor", "ravi")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
        assert!(body.contains("sign-in is not configured"), "{body}");
        let (code, _) = call(
            cd_reader_router(st),
            get_cd_read()
                .header(header::AUTHORIZATION, "Bearer tok")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(code, StatusCode::OK);
    }

    #[test]
    fn upgraders_and_in_beta_maintainers_promote() {
        let (auth, _) = enabled(&["ravi@juspay.in"]);
        let mut cfg = auth.config();
        cfg.roles
            .insert("sandbox_upgrader".into(), vec!["qa-1@example.com".into()]);
        assert_eq!(
            promote_refusal(&cfg, "sandbox", "qa-1@example.com", Some("s-qa")),
            None
        );
        assert_eq!(
            promote_refusal(&cfg, "sandbox", "ravi@juspay.in", Some("s-ravi")),
            None
        );
        assert!(promote_refusal(&cfg, "sandbox", "asha@juspay.in", Some("s-asha")).is_some());
        assert!(promote_refusal(&cfg, "sandbox", "qa-1@example.com", None).is_some());
        assert!(promote_refusal(&cfg, "sandbox", SERVICE_ACTOR, None).is_some());
        assert!(
            promote_refusal(&AuthState::disabled().config(), "sandbox", "qa", Some("s")).is_some()
        );
    }

    #[test]
    fn only_a_signed_in_maintainer_pauses() {
        let (auth, _) = enabled(&["ravi@juspay.in"]);
        let cfg = auth.config();
        assert_eq!(pause_refusal(&cfg, "ravi@juspay.in", Some("s-ravi")), None);
        assert!(pause_refusal(&cfg, "asha@juspay.in", Some("s-asha")).is_some());
        assert!(pause_refusal(&cfg, SERVICE_ACTOR, None).is_some());
        assert!(pause_refusal(&cfg, "ravi@juspay.in", None).is_some());
        assert!(pause_refusal(&AuthState::disabled().config(), "ravi", Some("s")).is_some());
    }

    fn post_gated() -> axum::http::request::Builder {
        Request::builder().method(Method::POST).uri("/gated")
    }

    #[tokio::test]
    async fn with_sign_in_off_the_typed_name_still_works_and_nothing_else_is_needed() {
        let r = router(state(AuthState::disabled(), None));
        let (st, body) = call(
            r.clone(),
            post_gated()
                .header("X-Deja-Actor", "asha")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((st, body.as_str()), (StatusCode::OK, "asha"));
        let (st, _) = call(r, post_gated().body(Body::empty()).unwrap()).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn with_sign_in_on_a_typed_name_is_not_enough() {
        let (a, _) = enabled(&[]);
        let r = router(state(a, None));
        let (st, _) = call(
            r,
            post_gated()
                .header("X-Deja-Actor", "asha")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn a_session_cookie_makes_the_email_the_actor() {
        let (a, signer) = enabled(&[]);
        let r = router(state(a, None));
        let (st, body) = call(
            r,
            post_gated()
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((st, body.as_str()), (StatusCode::OK, "asha@juspay.in"));
    }

    #[tokio::test]
    async fn a_bad_bearer_token_never_falls_back_to_the_cookie() {
        let (a, signer) = enabled(&[]);
        let r = router(state(a, Some("right")));
        let (st, _) = call(
            r.clone(),
            post_gated()
                .header(header::AUTHORIZATION, "Bearer wrong")
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        let (st, body) = call(
            r,
            post_gated()
                .header(header::AUTHORIZATION, "Bearer right")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!((st, body.as_str()), (StatusCode::OK, "svc:pipeline"));
    }

    #[tokio::test]
    async fn a_tampered_or_foreign_cookie_is_anonymous() {
        let (a, _) = enabled(&[]);
        let other = session::Signer::new(b"someone-elses-key");
        let r = router(state(a, None));
        let (st, _) = call(
            r,
            post_gated()
                .header(header::COOKIE, session_cookie(&other, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_account_outside_the_allowed_domains_is_out_even_with_a_live_cookie() {
        let (a, signer) = enabled(&[]);
        let r = router(state(a, None));
        let (st, _) = call(
            r,
            post_gated()
                .header(header::COOKIE, session_cookie(&signer, "asha@example.com"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn who_am_i_tells_the_viewer_what_to_draw() {
        let r = router(state(AuthState::disabled(), None));
        let me = || Request::builder().uri("/api/v1/auth/me");
        let (_, body) = call(r, me().body(Body::empty()).unwrap()).await;
        assert!(body.contains("\"configured\":false"));
        let (a, signer) = enabled(&["ravi@juspay.in"]);
        let r = router(state(a, None));
        let (_, body) = call(r.clone(), me().body(Body::empty()).unwrap()).await;
        assert!(body.contains("\"configured\":true") && body.contains("\"authenticated\":false"));
        let (_, body) = call(
            r,
            me().header(header::COOKIE, session_cookie(&signer, "ravi@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert!(body.contains("\"email\":\"ravi@juspay.in\"") && body.contains("maintainer"));
    }

    #[tokio::test]
    async fn login_start_sends_the_browser_to_google_with_a_state_cookie() {
        let (a, _) = enabled(&[]);
        let r = router(state(a, None));
        let resp = r
            .oneshot(
                Request::builder()
                    .uri("/auth/login/start?return_url=/r/x")
                    .header("host", "deja.example")
                    .header("x-forwarded-proto", "https")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SEE_OTHER);
        let loc = resp
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(loc.starts_with("https://accounts.google.com/o/oauth2/v2/auth?client_id=cid"));
        assert!(loc.contains("redirect_uri=https%3A%2F%2Fdeja.example%2Fauth%2Fcallback"));
        let cookie = resp
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cookie.starts_with(&format!("{}=", auth::STATE_COOKIE)));
        assert!(cookie.contains("Secure") && cookie.contains("SameSite=Lax"));
    }

    #[tokio::test]
    async fn login_start_is_absent_when_sign_in_is_off_and_the_callback_checks_state() {
        let r = router(state(AuthState::disabled(), None));
        let (st, _) = call(
            r,
            Request::builder()
                .uri("/auth/login/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        let (a, signer) = enabled(&[]);
        let r = router(state(a, None));
        let cookie = format!(
            "{}={}",
            auth::STATE_COOKIE,
            signer.sign_state("abc", "n", "/r/x")
        );
        let resp = r
            .oneshot(
                Request::builder()
                    .uri("/auth/callback?code=c&state=not-abc")
                    .header(header::COOKIE, cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SEE_OTHER);
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            "/login?error=state_mismatch"
        );
    }

    #[test]
    fn the_confirm_and_withdraw_rules_follow_the_lists_once_sign_in_is_on() {
        let (a, _) = enabled(&["ravi@juspay.in"]);
        let cfg = a.config();
        let ok = |p: &str, ps: Option<&str>, a: &str, as_: Option<&str>| {
            may_confirm_under(&cfg, p, ps, a, as_)
        };
        assert!(ok(
            "asha@juspay.in",
            Some("s-asha"),
            "ravi@juspay.in",
            Some("s-ravi")
        ));
        assert!(
            !ok(
                "asha@juspay.in",
                Some("s-asha"),
                "dev@juspay.in",
                Some("s-dev")
            ),
            "not a maintainer"
        );
        assert!(
            !ok(
                "ravi@juspay.in",
                Some("s-ravi"),
                "ravi@juspay.in",
                Some("s-ravi")
            ),
            "own proposal"
        );
        // The epoch: a proposal without a subject was made before sign-in,
        // or by the pipeline's token, and each says which.
        assert_eq!(
            confirm_refusal(&cfg, "asha", None, "ravi@juspay.in", Some("s-ravi")),
            Some("this was proposed before sign-in; propose it again, signed in")
        );
        assert_eq!(
            confirm_refusal(&cfg, SERVICE_ACTOR, None, "ravi@juspay.in", Some("s-ravi")),
            Some("this was proposed by the pipeline's token; propose it signed in")
        );
        // One person under two emails is still the proposer.
        assert!(!ok(
            "old@juspay.in",
            Some("s-ravi"),
            "ravi@juspay.in",
            Some("s-ravi")
        ));
        // Confirming without a subject of one's own is refused, whoever asks.
        assert_eq!(
            confirm_refusal(
                &cfg,
                "asha@juspay.in",
                Some("s-asha"),
                "ravi@juspay.in",
                None
            ),
            Some("acknowledging needs a signed-in person")
        );
        // Withdrawing: a maintainer, or the proposer by subject; a row from
        // before sign-in is a maintainer's to withdraw.
        assert!(may_withdraw_under(
            &cfg,
            Some("s-asha"),
            "asha@juspay.in",
            Some("s-asha")
        ));
        assert!(
            may_withdraw_under(&cfg, Some("s-asha"), "ravi@juspay.in", Some("s-ravi")),
            "a maintainer"
        );
        assert!(!may_withdraw_under(
            &cfg,
            Some("s-asha"),
            "dev@juspay.in",
            Some("s-dev")
        ));
        assert!(
            !may_withdraw_under(&cfg, None, "asha@juspay.in", Some("s-asha")),
            "typed before sign-in"
        );
        assert!(may_withdraw_under(
            &cfg,
            None,
            "ravi@juspay.in",
            Some("s-ravi")
        ));
        // Off, the old rules: a second person confirms, anyone withdraws.
        let off = AuthState::disabled().config();
        assert!(may_confirm_under(&off, "asha", None, "dev", None));
        assert!(!may_confirm_under(&off, "asha", None, "asha", None));
        assert!(may_withdraw_under(&off, None, "dev", None));
    }

    /// The cookies carry `Secure` by the setting, not by a header the proxy
    /// may or may not send.
    #[tokio::test]
    async fn the_secure_flag_is_the_setting_not_the_forwarded_scheme() {
        let (a, _) = enabled(&[]);
        let r = router(state(a, None));
        let resp = r
            .oneshot(
                Request::builder()
                    .uri("/auth/login/start")
                    .header("host", "deja.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let cookie = resp
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cookie.contains("Secure"), "{cookie}");
    }

    /// The subject travels from the cookie to the handler beside the name;
    /// the token and a typed name carry none.
    #[tokio::test]
    async fn the_subject_reaches_the_handler_beside_the_name() {
        let (a, signer) = enabled(&[]);
        let r = router(state(a, Some("right")));
        let (st, body) = call(
            r.clone(),
            Request::builder()
                .method(Method::POST)
                .uri("/gated-subject")
                .header(header::COOKIE, session_cookie(&signer, "asha@juspay.in"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            (st, body.as_str()),
            (StatusCode::OK, "sub-of-asha@juspay.in")
        );
        let (_, body) = call(
            r,
            Request::builder()
                .method(Method::POST)
                .uri("/gated-subject")
                .header(header::AUTHORIZATION, "Bearer right")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(body, "none");
    }
}
