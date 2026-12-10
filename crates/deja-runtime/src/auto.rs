//! The automatic replace boundary: a function whose recorded result stands in for its body on
//! replay.
//!
//! The host marks functions with `#[deja::auto]`; which functions is the host's rule, not
//! deja's. A marked call is replaced on replay only when both hold:
//!
//! - its result was recorded in a form that can be rebuilt, and
//! - nothing below it crossed an effect boundary (database, cache, network) while recording.
//!   Replacing a call that wrote something would leave replay's state without the write.
//!
//! Every other marked call runs its body on replay, as does one the recording has no row for.
//! Nothing stops the request.
//!
//! While a marked call records, the events of the calls below it are held instead of written.
//! When the call turns out to be replaceable they are dropped: replay never makes those calls,
//! so the recording has no use for them. Otherwise they are written as usual.

use std::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
};

use crate::{
    start_boundary_event_lazy_with_state, substitute_observe_boundary, substitute_peek_boundary,
    BoundaryEvent, CrossingObservation, DejaHook, RuntimeMode, SubstituteOutcome, SubstitutePeek,
};

/// The boundary name of every automatic replace boundary.
pub const BOUNDARY: &str = "auto";

/// One marked call that is recording.
#[derive(Default)]
struct Scope {
    /// An effect boundary was crossed below this call.
    effects: AtomicBool,
    /// Events of the calls below it, not yet written.
    held: Mutex<Vec<BoundaryEvent>>,
}

thread_local! {
    /// The marked calls this thread is inside of, outermost first. A future that is inside one
    /// puts it here for the length of each poll.
    static SCOPES: RefCell<Vec<Arc<Scope>>> = const { RefCell::new(Vec::new()) };
}

/// Keeps a scope on [`SCOPES`] until dropped.
struct Entered;

impl Entered {
    fn new(scope: &Arc<Scope>) -> Self {
        SCOPES.with(|scopes| scopes.borrow_mut().push(Arc::clone(scope)));
        Self
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        SCOPES.with(|scopes| {
            scopes.borrow_mut().pop();
        });
    }
}

/// A future that is inside a marked call each time it is polled.
struct Scoped<Fut> {
    scope: Arc<Scope>,
    inner: Pin<Box<Fut>>,
}

impl<Fut: Future> Future for Scoped<Fut> {
    type Output = Fut::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _entered = Entered::new(&self.scope);
        self.inner.as_mut().poll(cx)
    }
}

/// Whether an event of `boundary` is an effect: neither a marked call nor a source of time,
/// identifiers or randomness, nor a plain instrumented function.
fn is_effect(boundary: &str) -> bool {
    boundary != BOUNDARY && boundary != "function" && !crate::replay::is_pure_boundary(boundary)
}

/// Writes a finished event, or holds it for the marked call it happened below.
pub(crate) fn record(hook: &dyn DejaHook, event: BoundaryEvent) {
    let stack: Vec<Arc<Scope>> = SCOPES.with(|scopes| scopes.borrow().clone());
    let Some(innermost) = stack.last() else {
        hook.record(event);
        return;
    };
    if is_effect(&event.boundary) {
        // Every marked call above this event now has an effect below it and will be written
        // out in full, so this event is written at once.
        for scope in &stack {
            scope.effects.store(true, Ordering::Relaxed);
        }
        hook.record(event);
        return;
    }
    let mut held = match innermost.held.lock() {
        Ok(held) => held,
        Err(poisoned) => poisoned.into_inner(),
    };
    held.push(event);
    drop(held);
}

impl Scope {
    fn take_held(&self) -> Vec<BoundaryEvent> {
        match self.held.lock() {
            Ok(mut held) => std::mem::take(&mut *held),
            Err(poisoned) => std::mem::take(&mut *poisoned.into_inner()),
        }
    }

    /// Ends the call. When it is replaceable, the events held for it are written as empty
    /// placeholders; otherwise they are written as they are. Either way they go to the hook,
    /// or to the marked call above this one if there is one.
    fn finish(&self, hook: &dyn DejaHook, replaceable: bool, under: u64) {
        for event in self.take_held() {
            let event = if replaceable {
                placeholder(event, under)
            } else {
                event
            };
            record(hook, event);
        }
    }
}

/// What is written in place of an event that happened below a replaceable call. Replay never
/// makes that call, so its arguments and result have no use and are not written. The event
/// itself is kept, because a recording is checked for gaps in its numbering. Its arguments
/// name the call it sat under, so no lookup on replay can match it, and it does not count
/// among the occurrences of the real calls at its site.
fn placeholder(mut event: BoundaryEvent, under: u64) -> BoundaryEvent {
    if event.boundary == BOUNDARY && event.args.to_string().contains("\"deja_nested_under\"") {
        return event;
    }
    let args = crate::Payload::from(serde_json::json!({ "deja_nested_under": under }));
    let result = crate::Payload::from(serde_json::Value::Null);
    event.boundary = BOUNDARY.to_string();
    event.request = args.clone();
    event.args = args;
    event.response = result.clone();
    event.result = result;
    event.is_error = false;
    event.receiver = None;
    event.result_image = None;
    event.pre_image = None;
    event.read_set = Vec::new();
    event.write_set = Vec::new();
    event.value_digest = None;
    event.entropy_source = None;
    event.raw_draw = None;
    event.declaration = None;
    event.replay_strategy = crate::ReplayStrategy::Substitute;
    event
}

/// What a marked call records as its result.
fn recorded_result(replaceable: bool, value: Option<serde_json::Value>) -> serde_json::Value {
    serde_json::json!({ "replace": replaceable, "value": value })
}

/// The value to rebuild from what a marked call recorded, when the call is to be replaced.
fn replaceable_value(recorded: serde_json::Value) -> Option<serde_json::Value> {
    let serde_json::Value::Object(mut recorded) = recorded else {
        return None;
    };
    if recorded.get("replace") != Some(&serde_json::Value::Bool(true)) {
        return None;
    }
    recorded.remove("value").filter(|value| !value.is_null())
}

/// Captures a result inside the recorder's panic firewall: a capture that panics is a result
/// that cannot be rebuilt. `capture` may also rewrite the call's recorded arguments; if it
/// panics they are not recorded at all.
fn captured<T>(
    capture: impl FnOnce(&T, &mut serde_json::Value) -> Option<serde_json::Value>,
    out: &T,
    args: &mut serde_json::Value,
) -> Option<serde_json::Value> {
    let _capturing = Capturing::enter();
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| capture(out, args))) {
        Ok(value) => value,
        Err(_) => {
            *args = serde_json::json!({ "deja_capture_failed": "panicked" });
            None
        }
    }
}

thread_local! {
    /// How many recorded values this thread is rebuilding right now.
    static REBUILDING: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Whether this thread is rebuilding a value from a recording. A constructor that checks its
/// input can skip the check then: the value passed it when it was recorded. A marked function
/// reached while rebuilding runs as plain code.
pub fn rebuilding() -> bool {
    REBUILDING.with(|depth| depth.get() > 0)
}

/// Marks this thread as rebuilding a recorded value until dropped.
pub struct Rebuilding(());

impl Rebuilding {
    pub fn enter() -> Self {
        REBUILDING.with(|depth| depth.set(depth.get() + 1));
        Self(())
    }
}

impl Drop for Rebuilding {
    fn drop(&mut self) {
        REBUILDING.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

thread_local! {
    /// How many values this thread is capturing right now.
    static CAPTURING: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Marks this thread as capturing a value for the recorder until dropped. Capturing a value
/// serializes it, and serializing can call a marked function, a `serialize` method for one.
/// Inside a capture that call must run as plain code, or it would capture itself without end.
pub struct Capturing(());

impl Capturing {
    pub fn enter() -> Self {
        CAPTURING.with(|depth| depth.set(depth.get() + 1));
        Self(())
    }
}

impl Drop for Capturing {
    fn drop(&mut self) {
        CAPTURING.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

/// Whether a marked function reached now must run as plain code: the recorder is capturing
/// or rebuilding a value on this thread.
pub fn busy() -> bool {
    rebuilding() || CAPTURING.with(|depth| depth.get() > 0)
}

/// Rebuilds a result inside the same firewall: a rebuild that panics runs the body.
fn rebuilt<T>(
    rebuild: impl FnOnce(serde_json::Value) -> Option<T>,
    peek: &mut SubstitutePeek,
) -> Option<T> {
    let value = replaceable_value(peek.recorded.take()?)?;
    let _rebuilding = Rebuilding::enter();
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rebuild(value)))
        .ok()
        .flatten()
}

fn observe(peek: SubstitutePeek, outcome: SubstituteOutcome) {
    if let Some(token) = peek.token {
        substitute_observe_boundary(token, outcome);
    }
}

/// One marked call of a sync function. `capture` returns `None` for a result that cannot be
/// rebuilt; `rebuild` returns `None` when the recorded form does not rebuild.
pub fn dispatch_auto<T, A, F, C, R>(
    obs: CrossingObservation,
    args: A,
    run: F,
    rebuild: C,
    capture: R,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    F: FnOnce() -> T,
    C: FnOnce(serde_json::Value) -> Option<T>,
    R: FnOnce(&T, &mut serde_json::Value) -> Option<serde_json::Value>,
{
    match crate::runtime_mode() {
        RuntimeMode::Disabled | RuntimeMode::Record => {
            let Some((hook, mut event)) = start_boundary_event_lazy_with_state(
                obs.caller,
                obs.spec,
                obs.correlation_id,
                args,
                Some(obs.identity),
                obs.state_capture,
            ) else {
                return run();
            };
            let scope = Arc::new(Scope::default());
            let out = {
                let _entered = Entered::new(&scope);
                run()
            };
            let value = captured(capture, &out, &mut event.args);
            let replaceable = value.is_some() && !scope.effects.load(Ordering::Relaxed);
            scope.finish(&*hook, replaceable, event.global_sequence);
            event.finish(&*hook, recorded_result(replaceable, value), false);
            out
        }
        RuntimeMode::Replay => {
            let boundary_args = args();
            let mut peek = substitute_peek_boundary(
                obs.caller,
                &obs.spec,
                &boundary_args,
                Some(&obs.identity),
            );
            match rebuilt(rebuild, &mut peek) {
                Some(replayed) => {
                    observe(peek, SubstituteOutcome::Substituted);
                    replayed
                }
                None => {
                    observe(peek, SubstituteOutcome::Ran);
                    run()
                }
            }
        }
    }
}

/// [`dispatch_auto`] for an async function.
///
/// The body's future is always boxed. Held inline, it would sit in this future once for each
/// branch that awaits it, and marked functions nest: the size of the outermost future would
/// grow with every level until polling it overflowed the stack.
pub async fn dispatch_auto_async<T, A, Fut, F, C, R>(
    obs: CrossingObservation,
    args: A,
    run: F,
    rebuild: C,
    capture: R,
) -> T
where
    A: FnOnce() -> serde_json::Value,
    Fut: Future<Output = T>,
    F: FnOnce() -> Fut,
    C: FnOnce(serde_json::Value) -> Option<T>,
    R: FnOnce(&T, &mut serde_json::Value) -> Option<serde_json::Value>,
{
    match crate::runtime_mode() {
        RuntimeMode::Disabled | RuntimeMode::Record => {
            let Some((hook, mut event)) = start_boundary_event_lazy_with_state(
                obs.caller,
                obs.spec,
                obs.correlation_id,
                args,
                Some(obs.identity),
                obs.state_capture,
            ) else {
                return Box::pin(run()).await;
            };
            let scope = Arc::new(Scope::default());
            let out = Scoped {
                scope: Arc::clone(&scope),
                inner: Box::pin(run()),
            }
            .await;
            let value = captured(capture, &out, &mut event.args);
            let replaceable = value.is_some() && !scope.effects.load(Ordering::Relaxed);
            scope.finish(&*hook, replaceable, event.global_sequence);
            event.finish(&*hook, recorded_result(replaceable, value), false);
            out
        }
        RuntimeMode::Replay => {
            let boundary_args = args();
            let mut peek = substitute_peek_boundary(
                obs.caller,
                &obs.spec,
                &boundary_args,
                Some(&obs.identity),
            );
            match rebuilt(rebuild, &mut peek) {
                Some(replayed) => {
                    observe(peek, SubstituteOutcome::Substituted);
                    replayed
                }
                None => {
                    observe(peek, SubstituteOutcome::Ran);
                    Box::pin(run()).await
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_replaceable_recorded_result_is_rebuilt() {
        let value = serde_json::json!({ "v": 7 });
        assert_eq!(
            replaceable_value(recorded_result(true, Some(value.clone()))),
            Some(value.clone())
        );
        assert_eq!(replaceable_value(recorded_result(false, Some(value))), None);
        assert_eq!(replaceable_value(recorded_result(false, None)), None);
        assert_eq!(replaceable_value(serde_json::json!(7)), None);
    }

    #[test]
    fn effect_boundaries_are_told_from_the_rest() {
        for effect in ["db", "redis", "http_outgoing", "imc", "km"] {
            assert!(is_effect(effect), "{effect}");
        }
        for other in [BOUNDARY, "function", "time", "id"] {
            assert!(!is_effect(other), "{other}");
        }
    }
}
