//! Go `service/worker/scheduler/workflow.go` and the workflow half of
//! `backfill.go` (`handleBackfill`, `processBackfills`).
//!
//! `input` is owned by the workflow and mutated in place, like Go's
//! `input`/`state := &input.State`. The describe query reads a snapshot that
//! is refreshed before every point where the workflow blocks.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use super::cron::{parse_standard, Schedule};
use super::policy::{
    effective_buffer_limit, BUFFER_OVERFLOW_REASON_SYSTEM_LIMIT, DEFAULT_CATCH_UP_WINDOW_NANOS,
    MAX_BUFFERED_FIRES_SYSTEM_LIMIT, SCHEDULE_STATE_ACTIVE, SCHEDULE_STATE_PAUSED,
};
use super::types::*;
use super::{
    QUERY_DESCRIBE, SIGNAL_BACKFILL, SIGNAL_DELETE, SIGNAL_PAUSE, SIGNAL_UNPAUSE, SIGNAL_UPDATE,
    WATCH_WORKFLOW_ACTIVITY, WORKFLOW_TYPE,
};
use crate::sdk::converter;
use crate::sdk::core::{
    ActivityFuture, ActivityOptions, RetryPolicy, SignalChannel, TimerFuture, WorkflowContext,
    WorkflowError, WorkflowResult, DEFAULT_VERSION,
};
use crate::sdk::features::{LocalActivityOptions, LocalFailure, CADENCE_CHANGE_VERSION};
use crate::sdk::selector::Selector;

/// Go `processScheduleFireActivity` (local activity type name).
pub const PROCESS_FIRE_ACTIVITY_TYPE: &str = "processScheduleFireActivity";
pub(crate) const RECOUNT_BACKFILL_ACTIVITY: &str = "recountBackfillActivity";
const FRACTIONAL_START_CHANGE: &str = "scheduler-fractional-start-time";

const MAX_ITERATIONS_BEFORE_CONTINUE_AS_NEW: i64 = 500;
const MAX_ACTIVITIES_PER_EXECUTION: i64 = 500;
const MAX_PENDING_BACKFILLS: usize = 10;
const MAX_BACKFILL_RUNS_TOTAL_COUNT: usize = 100_000;
const MAX_CATCH_UP_FIRES: usize = 1000;
const SECOND: i64 = 1_000_000_000;

const WATCHER_SCHEDULE_TO_CLOSE: Duration = Duration::from_secs(24 * 3600);
const WATCHER_HEARTBEAT: Duration = Duration::from_secs(65);

pub const SIGNAL_RECEIVED: &str = "scheduler_signal_received_count_per_domain";
pub const MISSED_FIRED: &str = "scheduler_missed_fired_count_per_domain";
pub const MISSED_SKIPPED: &str = "scheduler_missed_skipped_count_per_domain";
pub const BACKFILL_FIRED: &str = "scheduler_backfill_fired_count_per_domain";
pub const BACKFILL_REJECTED: &str = "scheduler_backfill_rejected_count_per_domain";
pub const CONTINUE_AS_NEW: &str = "scheduler_continue_as_new_count_per_domain";
pub const BUFFER_OVERFLOW: &str = "scheduler_buffer_overflow_count_per_domain";

const SIGNAL_TYPE_TAG: &str = "signal_type";
const CATCH_UP_POLICY_TAG: &str = "catch_up_policy";
const REASON_TAG: &str = "reason";

const CAN_MISSED_RUN: &str = "missed_run";
const CAN_BACKFILL: &str = "back_fill";
const CAN_BUFFER_DRAIN: &str = "buffer_drain";
const CAN_SIGNAL: &str = "signal";
const CAN_ITERATION_CAP: &str = "iteration_cap";

const SA_STATE: &str = "CadenceScheduleState";
const SA_CRON: &str = "CadenceScheduleCron";
const SA_WORKFLOW_TYPE: &str = "CadenceScheduleWorkflowType";

/// Counter sink: `(metric, delta, extra tags)`. The domain tag is added by
/// the sink (Go `scope.Tagged({"domain": input.Domain})`).
pub type CounterFn = Rc<dyn Fn(&'static str, i64, &[(&'static str, String)])>;

/// The local activity body (Go `processScheduleFireActivity`).
pub type ProcessFireFn = Rc<dyn Fn(&ProcessFireRequest) -> Result<ProcessFireResult, LocalFailure>>;

/// Go replay-aware `workflow.GetMetricsScope`: nothing is emitted on replay.
struct Scope<'a> {
    ctx: &'a WorkflowContext,
    counter: &'a CounterFn,
}

impl Scope<'_> {
    fn inc(&self, name: &'static str, delta: i64, tags: &[(&'static str, String)]) {
        if !self.ctx.is_replaying() {
            (self.counter)(name, delta, tags);
        }
    }
}

struct Env<'a> {
    ctx: &'a WorkflowContext,
    scope: Scope<'a>,
    fire: &'a ProcessFireFn,
    snapshot: &'a Rc<RefCell<SchedulerWorkflowInput>>,
}

impl Env<'_> {
    fn now(&self) -> GoTime {
        GoTime::from_unix_nanos(self.ctx.now_nanos())
    }
    fn sync(&self, input: &SchedulerWorkflowInput) {
        *self.snapshot.borrow_mut() = input.clone();
    }
    fn log(&self, msg: impl FnOnce() -> String) {
        if !self.ctx.is_replaying() {
            eprintln!("scheduler: {}", msg());
        }
    }
}

struct Channels {
    pause: SignalChannel,
    unpause: SignalChannel,
    update: SignalChannel,
    backfill: SignalChannel,
    delete: SignalChannel,
}

#[derive(PartialEq, Eq)]
enum FireOutcome {
    Done,
    Buffered,
}

async fn receive_signal<T: serde::de::DeserializeOwned + Default>(channel: &SignalChannel) -> T {
    // Go drops corrupt payloads. Once selected, Receive waits on this same
    // channel until a valid signal arrives.
    loop {
        if let Some(signal) = channel.receive::<Option<T>>().await {
            return signal.unwrap_or_default();
        }
    }
}

fn receive_buffered_signal<T: serde::de::DeserializeOwned + Default>(
    channel: &SignalChannel,
) -> Option<T> {
    while let Some(raw) = channel.receive_async_raw() {
        if let Ok(signal) = converter::decode::<Option<T>>(&raw) {
            return Some(signal.unwrap_or_default());
        }
    }
    None
}

/// Go `SchedulerWorkflow`.
pub async fn scheduler_workflow(
    ctx: WorkflowContext,
    raw: Vec<u8>,
    counter: CounterFn,
    fire: ProcessFireFn,
) -> WorkflowResult {
    let mut input: SchedulerWorkflowInput =
        converter::decode(&raw).map_err(|e| WorkflowError::generic(e.to_string()))?;
    let snapshot = Rc::new(RefCell::new(input.clone()));
    let env = Env {
        ctx: &ctx,
        scope: Scope {
            ctx: &ctx,
            counter: &counter,
        },
        fire: &fire,
        snapshot: &snapshot,
    };
    env.log(|| {
        format!(
            "scheduler workflow started domain={} scheduleId={} paused={}",
            input.domain, input.schedule_id, input.state.paused
        )
    });

    if input.state.create_time.is_zero() {
        ensure_policy_defaults(&mut input.policies);
        init_state_on_first_execution(&mut input.state, env.now());
    }
    env.sync(&input);

    let q = snapshot.clone();
    ctx.set_query_handler(QUERY_DESCRIBE, move |_| {
        converter::encode(&build_schedule_description(&q.borrow())).map_err(|e| e.to_string())
    });

    if let Err(e) = upsert(&ctx, build_schedule_search_attributes(&input)) {
        env.log(|| format!("failed to upsert schedule search attributes: {e}"));
    }

    let chs = Channels {
        pause: ctx.signal_channel(SIGNAL_PAUSE),
        unpause: ctx.signal_channel(SIGNAL_UNPAUSE),
        update: ctx.signal_channel(SIGNAL_UPDATE),
        backfill: ctx.signal_channel(SIGNAL_BACKFILL),
        delete: ctx.signal_channel(SIGNAL_DELETE),
    };

    let mut sched = match parse_standard(&input.spec.cron_expression) {
        Ok(s) => s,
        Err(e) => {
            return Err(WorkflowError::generic(format!(
                "invalid cron expression {:?}: {e}",
                input.spec.cron_expression
            )))
        }
    };
    if input.spec.start_time.nanos != 0
        && ctx.get_version_with_minimum(FRACTIONAL_START_CHANGE, DEFAULT_VERSION, 1)? == 1
    {
        sched = Schedule::FractionalStart {
            base: Box::new(sched),
            start: input.spec.start_time,
        };
        let next = input.state.next_run_time;
        if !next.is_zero() && next.before(&input.spec.start_time) {
            input.state.next_run_time = compute_next_run_time(&sched, next, &input.spec);
        }
    }
    reconcile_backfill_totals(
        &env,
        &sched,
        &input.spec,
        &mut input.state.pending_backfills,
    )
    .await?;

    let mut budget = MAX_ACTIVITIES_PER_EXECUTION;
    // Go `watcherFuture`/`watcherCancel`: both are set or both are nil.
    let mut watcher: Option<ActivityFuture> = None;

    if process_missed_runs(&env, &sched, &mut input, &mut budget).await {
        return safe_continue_as_new(&env, CAN_MISSED_RUN, &chs.delete, input);
    }
    if process_backfills(&env, &sched, &mut input, &mut budget).await {
        return safe_continue_as_new(&env, CAN_BACKFILL, &chs.delete, input);
    }

    loop {
        input.state.iterations += 1;

        if !input.state.paused {
            let head_blocked = drain_buffered_fires(&env, &mut input, &mut budget).await;
            if budget <= 0 && !input.state.buffered_fires.is_empty() {
                if let Some(w) = &watcher {
                    w.cancel();
                }
                return safe_continue_as_new(&env, CAN_BUFFER_DRAIN, &chs.delete, input);
            }
            if head_blocked && input.state.last_started_workflow.is_some() && watcher.is_none() {
                let last = input
                    .state
                    .last_started_workflow
                    .clone()
                    .unwrap_or_default();
                let opts = ActivityOptions {
                    schedule_to_close: WATCHER_SCHEDULE_TO_CLOSE,
                    heartbeat: WATCHER_HEARTBEAT,
                    ..Default::default()
                };
                watcher = Some(ctx.execute_activity_args(
                    WATCH_WORKFLOW_ACTIVITY,
                    &opts,
                    &[
                        input.domain.clone().into(),
                        last.workflow_id.into(),
                        last.run_id.into(),
                    ],
                ));
            } else if !head_blocked || input.state.buffered_fires.is_empty() {
                if let Some(w) = watcher.take() {
                    w.cancel();
                }
            }
        }

        let mut timer: Option<TimerFuture> = None;
        if !input.state.paused {
            let now = env.now();
            let next_run = compute_next_run_time(&sched, now, &input.spec);
            if next_run.is_zero() {
                env.log(|| "schedule has no more runs (past end time), completing".into());
                env.sync(&input);
                return Ok(None);
            }
            input.state.next_run_time = next_run;
            let dur = next_run.sub(&now).max(0);
            timer = Some(ctx.timer(Duration::from_nanos(dur as u64)));
        }

        let previous_paused = input.state.paused;
        env.sync(&input);
        let (changed, timer_fired, watcher_done) =
            apply_all_inputs(&env, timer.as_mut(), watcher.as_ref(), &chs, &mut input).await;
        if let Some(t) = &timer {
            t.cancel();
        }
        if watcher_done {
            watcher = None;
        }

        if input.state.paused != previous_paused {
            let sa = BTreeMap::from([(
                SA_STATE.to_owned(),
                encode_search_string(schedule_state_from_paused(input.state.paused)),
            )]);
            if let Err(e) = upsert(&ctx, Ok(sa)) {
                env.log(|| format!("failed to upsert schedule state search attribute: {e}"));
            }
        }

        if input.state.deleted {
            env.log(|| "schedule deleted".into());
            env.sync(&input);
            return Ok(None);
        }

        if timer_fired && !input.state.paused {
            let t = input.state.next_run_time;
            let overlap = input.policies.overlap_policy;
            process_schedule_fire(&env, &mut input, t, TRIGGER_SOURCE_SCHEDULE, overlap, "").await;
        }

        if changed || input.state.iterations >= MAX_ITERATIONS_BEFORE_CONTINUE_AS_NEW {
            let reason = if changed {
                CAN_SIGNAL
            } else {
                CAN_ITERATION_CAP
            };
            if let Some(w) = &watcher {
                w.cancel();
            }
            return safe_continue_as_new(&env, reason, &chs.delete, input);
        }
    }
}

type SearchAttrs = BTreeMap<String, Vec<u8>>;

fn upsert(ctx: &WorkflowContext, sa: Result<SearchAttrs, String>) -> Result<(), String> {
    let sa = sa?;
    if sa.contains_key(CADENCE_CHANGE_VERSION) {
        return Err(
            "CadenceChangeVersion is a reserved key that cannot be set, please use other key"
                .into(),
        );
    }
    ctx.core.borrow_mut().upsert_search_attributes(sa, None)
}

/// Go `applyAllInputs`.
async fn apply_all_inputs(
    env: &Env<'_>,
    timer: Option<&mut TimerFuture>,
    watcher: Option<&ActivityFuture>,
    chs: &Channels,
    input: &mut SchedulerWorkflowInput,
) -> (bool, bool, bool) {
    let (mut state_changed, mut timer_fired, mut watcher_done) = (false, false, false);
    let mut selector = Selector::new();
    let timer_case = timer.as_deref().map(|t| selector.add(t));
    let watcher_case = watcher.map(|w| selector.add(w));
    let pause_case = selector.add(&chs.pause);
    let unpause_case = selector.add(&chs.unpause);
    let update_case = selector.add(&chs.update);
    let backfill_case = selector.add(&chs.backfill);
    let delete_case = selector.add(&chs.delete);
    let picked = selector.select().await;
    drop(selector);

    if let Some(timer) = timer.filter(|_| picked == timer_case) {
        timer_fired = timer.await.is_ok();
    } else if picked.is_some() && picked == watcher_case {
        watcher_done = true;
    } else if picked == Some(pause_case) {
        let sig = receive_signal(&chs.pause).await;
        signal_metric(env, "pause");
        if handle_pause(env, &sig, &mut input.state, env.now()) {
            state_changed = true;
        }
    } else if picked == Some(unpause_case) {
        let sig = receive_signal(&chs.unpause).await;
        signal_metric(env, "unpause");
        if handle_unpause(env, &sig, &mut input.state) {
            state_changed = true;
        }
    } else if picked == Some(update_case) {
        let sig = receive_signal(&chs.update).await;
        signal_metric(env, "update");
        if handle_update(env, sig, input) {
            input.state.last_update_time = env.now();
            state_changed = true;
        }
    } else if picked == Some(backfill_case) {
        let sig = receive_signal(&chs.backfill).await;
        signal_metric(env, "backfill");
        if handle_backfill(env, &sig, &mut input.state) {
            state_changed = true;
        }
    } else if picked == Some(delete_case) {
        chs.delete.receive_async_raw();
        signal_metric(env, "delete");
        input.state.deleted = true;
    }

    let now = env.now();
    if drain_buffered_signals(env, now, chs, input) {
        state_changed = true;
    }
    (state_changed, timer_fired, watcher_done)
}

fn signal_metric(env: &Env<'_>, kind: &'static str) {
    env.scope
        .inc(SIGNAL_RECEIVED, 1, &[(SIGNAL_TYPE_TAG, kind.to_owned())]);
}

/// Go `drainBufferedSignals`.
fn drain_buffered_signals(
    env: &Env<'_>,
    now: GoTime,
    chs: &Channels,
    input: &mut SchedulerWorkflowInput,
) -> bool {
    if chs.delete.receive_async_raw().is_some() {
        signal_metric(env, "delete");
        input.state.deleted = true;
        return false;
    }
    let mut state_changed = false;
    while let Some(sig) = receive_buffered_signal(&chs.pause) {
        signal_metric(env, "pause");
        if handle_pause(env, &sig, &mut input.state, now) {
            state_changed = true;
        }
    }
    while let Some(sig) = receive_buffered_signal(&chs.unpause) {
        signal_metric(env, "unpause");
        if handle_unpause(env, &sig, &mut input.state) {
            state_changed = true;
        }
    }
    while let Some(sig) = receive_buffered_signal(&chs.update) {
        signal_metric(env, "update");
        if handle_update(env, sig, input) {
            input.state.last_update_time = now;
            state_changed = true;
        }
    }
    while let Some(sig) = receive_buffered_signal(&chs.backfill) {
        signal_metric(env, "backfill");
        if handle_backfill(env, &sig, &mut input.state) {
            state_changed = true;
        }
    }
    state_changed
}

fn schedule_state_from_paused(paused: bool) -> &'static str {
    if paused {
        SCHEDULE_STATE_PAUSED
    } else {
        SCHEDULE_STATE_ACTIVE
    }
}

/// Go `buildScheduleSearchAttributes`. A user value that is not valid JSON
/// makes the upsert fail, like Go's `json.RawMessage` encoding.
fn build_schedule_search_attributes(input: &SchedulerWorkflowInput) -> Result<SearchAttrs, String> {
    let mut sa = BTreeMap::from([(
        SA_STATE.to_owned(),
        encode_search_string(schedule_state_from_paused(input.state.paused)),
    )]);
    if !input.spec.cron_expression.is_empty() {
        sa.insert(
            SA_CRON.to_owned(),
            encode_search_string(&input.spec.cron_expression),
        );
    }
    if let Some(name) = input
        .action
        .start_workflow
        .as_ref()
        .and_then(|sw| sw.workflow_type.as_ref())
        .map(|t| t.name.as_str())
        .filter(|n| !n.is_empty())
    {
        sa.insert(SA_WORKFLOW_TYPE.to_owned(), encode_search_string(name));
    }
    if let Some(attrs) = &input.search_attributes {
        for (k, v) in &attrs.indexed_fields {
            if k.starts_with("CadenceSchedule") {
                continue;
            }
            let raw: &serde_json::value::RawValue = serde_json::from_slice(v).map_err(|e| {
                format!("json: error calling MarshalJSON for type json.RawMessage: {e}")
            })?;
            sa.insert(k.clone(), compact_search_json(raw.get()));
        }
    }
    Ok(sa)
}

fn encode_search_string(value: &str) -> Vec<u8> {
    escape_search_json(serde_json::to_string(value).expect("strings are JSON serializable"))
}

/// Go's JSON marshaler compacts RawMessage without decoding its numbers,
/// property names or string escapes into new values.
fn compact_search_json(json: &str) -> Vec<u8> {
    let mut compact = String::with_capacity(json.len());
    let mut in_string = false;
    let mut escaped = false;
    for ch in json.chars() {
        if in_string || !matches!(ch, ' ' | '\t' | '\n' | '\r') {
            compact.push(ch);
        }
        if escaped {
            escaped = false;
        } else if ch == '"' {
            in_string = !in_string;
        } else if ch == '\\' && in_string {
            escaped = true;
        }
    }
    escape_search_json(compact)
}

fn escape_search_json(json: String) -> Vec<u8> {
    json.replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
        .into_bytes()
}

/// Go `handlePause`.
fn handle_pause(
    env: &Env<'_>,
    sig: &PauseSignal,
    state: &mut SchedulerWorkflowState,
    now: GoTime,
) -> bool {
    if state.paused {
        env.log(|| "ignoring pause signal, schedule is already paused".into());
        return false;
    }
    state.paused = true;
    state.pause_reason = sig.reason.clone();
    state.paused_by = sig.paused_by.clone();
    state.paused_at = now;
    env.log(|| {
        format!(
            "schedule paused reason={} pausedBy={}",
            sig.reason, sig.paused_by
        )
    });
    true
}

/// Go `handleUnpause`.
fn handle_unpause(env: &Env<'_>, sig: &UnpauseSignal, state: &mut SchedulerWorkflowState) -> bool {
    if !state.paused {
        env.log(|| "ignoring unpause signal, schedule is not paused".into());
        return false;
    }
    state.paused = false;
    state.pause_reason.clear();
    state.paused_by.clear();
    state.paused_at = GoTime::ZERO;
    if !sig.catch_up_policy.is_invalid() {
        state.unpause_catch_up_policy = sig.catch_up_policy;
    }
    env.log(|| format!("schedule unpaused reason={}", sig.reason));
    true
}

/// Go `handleUpdate`.
fn handle_update(env: &Env<'_>, sig: UpdateSignal, input: &mut SchedulerWorkflowInput) -> bool {
    if sig.spec.is_none()
        && sig.action.is_none()
        && sig.policies.is_none()
        && sig.search_attributes.is_none()
    {
        env.log(|| "ignoring empty update signal".into());
        return false;
    }
    let mut changed = false;
    if let Some(spec) = sig.spec {
        if let Err(e) = parse_standard(&spec.cron_expression) {
            env.log(|| {
                format!(
                    "ignoring update with invalid cron expression {}: {e}",
                    spec.cron_expression
                )
            });
        } else {
            input.spec = spec;
            changed = true;
            if !input.state.pending_backfills.is_empty() {
                input.state.pending_backfills.clear();
            }
        }
    }
    if let Some(action) = sig.action {
        input.action = action;
        changed = true;
    }
    if let Some(policies) = sig.policies {
        let previous_overlap = input.policies.overlap_policy;
        let prev_window = input.policies.catch_up_window;
        input.policies = policies;
        if input.policies.catch_up_window <= 0 && prev_window > 0 {
            input.policies.catch_up_window = prev_window;
        }
        changed = true;
        let state = &mut input.state;
        if previous_overlap == OverlapPolicy::BUFFER
            && input.policies.overlap_policy != OverlapPolicy::BUFFER
            && !state.buffered_fires.is_empty()
        {
            state.skipped_runs += state.buffered_fires.len() as i64;
            state.buffered_fires.clear();
        }
        let new_overlap = input.policies.overlap_policy;
        let new_limit = input.policies.concurrency_limit;
        if previous_overlap == OverlapPolicy::CONCURRENT
            && (new_overlap != OverlapPolicy::CONCURRENT || new_limit == 0)
            && !state.running_workflows.is_empty()
        {
            state.running_workflows.clear();
        }
    }
    if let Some(sa) = sig.search_attributes {
        input.search_attributes = Some(sa);
        changed = true;
    }
    if changed {
        env.log(|| "schedule updated".into());
    }
    changed
}

/// Go `processScheduleFire`.
async fn process_schedule_fire(
    env: &Env<'_>,
    input: &mut SchedulerWorkflowInput,
    scheduled_time: GoTime,
    trigger: &str,
    overlap: OverlapPolicy,
    backfill_id: &str,
) {
    if overlap == OverlapPolicy::BUFFER && !input.state.buffered_fires.is_empty() {
        if scheduled_time.after(&input.state.last_run_time) {
            input.state.last_run_time = scheduled_time;
        }
        enqueue_buffered_fire(env, input, scheduled_time, trigger, overlap, backfill_id);
        return;
    }
    if try_start_fire(env, input, scheduled_time, trigger, overlap, backfill_id).await
        == FireOutcome::Buffered
    {
        enqueue_buffered_fire(env, input, scheduled_time, trigger, overlap, backfill_id);
    }
}

/// Go `defaultActivityOptions`.
fn default_local_activity_options() -> LocalActivityOptions {
    LocalActivityOptions {
        schedule_to_close: Duration::from_secs(60),
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::from_secs(1),
            maximum_interval: Duration::from_secs(10),
            maximum_attempts: 3,
            backoff_coefficient: 2.0,
            ..Default::default()
        }),
    }
}

/// Go `tryStartFire`.
async fn try_start_fire(
    env: &Env<'_>,
    input: &mut SchedulerWorkflowInput,
    scheduled_time: GoTime,
    trigger: &str,
    overlap: OverlapPolicy,
    backfill_id: &str,
) -> FireOutcome {
    let state = &mut input.state;
    if scheduled_time.after(&state.last_run_time) {
        state.last_run_time = scheduled_time;
    }
    env.log(|| {
        format!(
            "schedule fired scheduledTime={}",
            scheduled_time.format_rfc3339_nano()
        )
    });
    let Some(action) = input.action.start_workflow.clone() else {
        input.state.missed_runs += 1;
        env.log(|| "schedule action has no StartWorkflow configuration".into());
        return FireOutcome::Done;
    };
    let req = ProcessFireRequest {
        domain: input.domain.clone(),
        schedule_id: input.schedule_id.clone(),
        action,
        scheduled_time,
        trigger_source: trigger.to_owned(),
        overlap_policy: overlap,
        last_started_workflow: input.state.last_started_workflow.clone(),
        concurrency_limit: input.policies.concurrency_limit,
        running_workflows: input.state.running_workflows.clone(),
        backfill_id: backfill_id.to_owned(),
    };
    env.sync(input);
    let fire = env.fire.clone();
    let result = env
        .ctx
        .execute_local_activity(
            PROCESS_FIRE_ACTIVITY_TYPE,
            &default_local_activity_options(),
            move || fire(&req),
        )
        .get::<ProcessFireResult>()
        .await;
    let state = &mut input.state;
    let result = match result {
        Ok(r) => r,
        Err(e) => {
            state.missed_runs += 1;
            env.log(|| format!("processScheduleFireActivity failed: {e:?}"));
            return FireOutcome::Done;
        }
    };
    if result.buffered {
        return FireOutcome::Buffered;
    }
    state.total_runs += result.total_delta;
    state.skipped_runs += result.skipped_delta;
    if result.started_workflow.is_some() {
        state.last_started_workflow = result.started_workflow.clone();
    }
    if let Some(active) = result.active_workflows {
        state.running_workflows = active;
    }
    FireOutcome::Done
}

/// Go `enqueueBufferedFire`.
fn enqueue_buffered_fire(
    env: &Env<'_>,
    input: &mut SchedulerWorkflowInput,
    scheduled_time: GoTime,
    trigger: &str,
    overlap: OverlapPolicy,
    backfill_id: &str,
) {
    let (effective, reason) = effective_buffer_limit(input.policies.buffer_limit);
    let state = &mut input.state;
    if state.buffered_fires.len() >= effective {
        state.skipped_runs += 1;
        env.scope
            .inc(BUFFER_OVERFLOW, 1, &[(REASON_TAG, reason.to_owned())]);
        env.log(|| {
            format!(
                "buffer cap reached; dropping fire reason={reason} effectiveLimit={effective} systemLimit={MAX_BUFFERED_FIRES_SYSTEM_LIMIT} systemReason={BUFFER_OVERFLOW_REASON_SYSTEM_LIMIT}"
            )
        });
        return;
    }
    state.buffered_fires.push(BufferedFire {
        scheduled_time,
        trigger_source: trigger.to_owned(),
        overlap_policy: overlap,
        backfill_id: backfill_id.to_owned(),
    });
}

/// Go `drainBufferedFires`; returns `headBlocked`.
async fn drain_buffered_fires(
    env: &Env<'_>,
    input: &mut SchedulerWorkflowInput,
    budget: &mut i64,
) -> bool {
    while !input.state.buffered_fires.is_empty() {
        if *budget <= 0 {
            return false;
        }
        let head = input.state.buffered_fires[0].clone();
        let mut head_overlap = head.overlap_policy;
        if head_overlap.is_invalid() {
            head_overlap = input.policies.overlap_policy;
        }
        if try_start_fire(
            env,
            input,
            head.scheduled_time,
            &head.trigger_source,
            head_overlap,
            &head.backfill_id,
        )
        .await
            == FireOutcome::Buffered
        {
            return true;
        }
        input.state.buffered_fires.remove(0);
        *budget -= 1;
    }
    false
}

/// Go `initStateOnFirstExecution`.
fn init_state_on_first_execution(state: &mut SchedulerWorkflowState, now: GoTime) {
    state.create_time = now;
    state.last_update_time = now;
    if state.paused {
        state.paused_at = now;
    }
}

/// Go `ensurePolicyDefaults`.
fn ensure_policy_defaults(p: &mut SchedulePolicies) {
    let uses_window =
        p.catch_up_policy == CatchUpPolicy::ONE || p.catch_up_policy == CatchUpPolicy::ALL;
    if uses_window && p.catch_up_window <= 0 {
        p.catch_up_window = DEFAULT_CATCH_UP_WINDOW_NANOS;
    }
}

/// Go `computeNextRunTime`.
fn compute_next_run_time(sched: &Schedule, mut now: GoTime, spec: &ScheduleSpec) -> GoTime {
    if !spec.start_time.is_zero() && now.before(&spec.start_time) {
        now = spec.start_time.add_secs(-1);
    }
    let next = sched.next(&now);
    if !spec.end_time.is_zero() && next.after(&spec.end_time) {
        return GoTime::ZERO;
    }
    next
}

/// Go `computeMissedFireTimes`: `(times, truncated)`.
fn compute_missed_fire_times(
    sched: &Schedule,
    last_run: GoTime,
    now: GoTime,
    spec: &ScheduleSpec,
) -> (Vec<GoTime>, bool) {
    let mut missed = Vec::new();
    let mut t = last_run;
    while missed.len() < MAX_CATCH_UP_FIRES {
        let next = compute_next_run_time(sched, t, spec);
        if next.is_zero() || next.after(&now) {
            return (missed, false);
        }
        missed.push(next);
        t = next;
    }
    (missed, true)
}

/// Go `applyMissedRunPolicy`: `(toFire, skipped)`.
fn apply_missed_run_policy(
    env: &Env<'_>,
    policy: CatchUpPolicy,
    window: i64,
    missed: &[GoTime],
    now: GoTime,
) -> (Vec<GoTime>, i64) {
    let eligible: Vec<GoTime> = missed
        .iter()
        .copied()
        .filter(|t| window <= 0 || now.sub(t) <= window)
        .collect();
    let out_of_window = (missed.len() - eligible.len()) as i64;
    if policy == CatchUpPolicy::ONE {
        match eligible.last() {
            None => (Vec::new(), missed.len() as i64),
            Some(l) => (vec![*l], out_of_window + eligible.len() as i64 - 1),
        }
    } else if policy == CatchUpPolicy::ALL {
        (eligible, out_of_window)
    } else if policy == CatchUpPolicy::SKIP {
        (Vec::new(), missed.len() as i64)
    } else {
        env.log(|| {
            format!(
                "unknown catch-up policy, defaulting to skip policy={}",
                policy.0
            )
        });
        (Vec::new(), missed.len() as i64)
    }
}

/// Go `processMissedRuns`.
async fn process_missed_runs(
    env: &Env<'_>,
    sched: &Schedule,
    input: &mut SchedulerWorkflowInput,
    budget: &mut i64,
) -> bool {
    let watermark = catch_up_watermark(&input.state);
    if input.state.paused || watermark.is_zero() {
        return false;
    }
    let now = env.now();
    process_missed_runs_at(env, sched, input, watermark, now, budget).await
}

/// Go `catchUpWatermark`.
fn catch_up_watermark(state: &SchedulerWorkflowState) -> GoTime {
    let mut watermark = state.last_processed_time;
    if state.last_run_time.after(&watermark) {
        watermark = state.last_run_time;
    }
    if !state.create_time.is_zero() && state.create_time.after(&watermark) {
        watermark = state.create_time;
    }
    watermark
}

/// Go `processMissedRunsAt`.
async fn process_missed_runs_at(
    env: &Env<'_>,
    sched: &Schedule,
    input: &mut SchedulerWorkflowInput,
    watermark: GoTime,
    now: GoTime,
    budget: &mut i64,
) -> bool {
    let (times, truncated) = compute_missed_fire_times(sched, watermark, now, &input.spec);
    if times.is_empty() {
        input.state.unpause_catch_up_policy = CatchUpPolicy::INVALID;
        return false;
    }
    if *budget <= 0 {
        return true;
    }
    let mut effective = input.policies.catch_up_policy;
    if !input.state.unpause_catch_up_policy.is_invalid() {
        effective = input.state.unpause_catch_up_policy;
    }
    let (to_fire, skipped) =
        apply_missed_run_policy(env, effective, input.policies.catch_up_window, &times, now);
    let mut fired = 0usize;
    for t in &to_fire {
        if *budget <= 0 {
            break;
        }
        let overlap = input.policies.overlap_policy;
        process_schedule_fire(env, input, *t, TRIGGER_SOURCE_SCHEDULE, overlap, "").await;
        fired += 1;
        *budget -= 1;
    }
    let unfired = (to_fire.len() - fired) as i64;
    if fired > 0 {
        env.scope.inc(MISSED_FIRED, fired as i64, &[]);
    }
    if skipped > 0 {
        env.scope.inc(
            MISSED_SKIPPED,
            skipped,
            &[(CATCH_UP_POLICY_TAG, effective.as_go_string())],
        );
        input.state.skipped_runs += skipped;
    }
    if unfired > 0 {
        input.state.last_processed_time = to_fire[fired - 1];
    } else if let Some(last) = times.last() {
        if last.after(&input.state.last_processed_time) {
            input.state.last_processed_time = *last;
        }
    }
    let more = unfired > 0 || truncated;
    if !more {
        input.state.unpause_catch_up_policy = CatchUpPolicy::INVALID;
    }
    more
}

/// Go `buildScheduleDescription`.
fn build_schedule_description(input: &SchedulerWorkflowInput) -> ScheduleDescription {
    let state = &input.state;
    ScheduleDescription {
        schedule_id: input.schedule_id.clone(),
        domain: input.domain.clone(),
        spec: input.spec.clone(),
        action: input.action.clone(),
        policies: input.policies.clone(),
        paused: state.paused,
        pause_reason: state.pause_reason.clone(),
        paused_by: state.paused_by.clone(),
        paused_at: state.paused_at,
        last_run_time: state.last_run_time,
        next_run_time: state.next_run_time,
        total_runs: state.total_runs,
        missed_runs: state.missed_runs,
        skipped_runs: state.skipped_runs,
        buffered_fire_count: state.buffered_fires.len() as i64,
        running_workflow_count: state.running_workflows.len() as i64,
        create_time: state.create_time,
        last_update_time: state.last_update_time,
        memo: input.memo.clone(),
        search_attributes: input.search_attributes.clone(),
        ongoing_backfills: state
            .pending_backfills
            .iter()
            .map(|bf| BackfillInfo {
                backfill_id: bf.backfill_id.clone(),
                start_time: bf.start_time,
                end_time: bf.end_time,
                runs_completed: bf.runs_completed,
                runs_total: bf.runs_total,
            })
            .collect(),
    }
}

/// Go `safeContinueAsNew`.
fn safe_continue_as_new(
    env: &Env<'_>,
    cause: &'static str,
    delete: &SignalChannel,
    mut input: SchedulerWorkflowInput,
) -> WorkflowResult {
    if delete.receive_async_raw().is_some() {
        env.log(|| "schedule deleted (caught before ContinueAsNew)".into());
        return Ok(None);
    }
    env.scope
        .inc(CONTINUE_AS_NEW, 1, &[(REASON_TAG, cause.to_owned())]);
    input.state.iterations = 0;
    env.sync(&input);
    match env.ctx.continue_as_new(&input) {
        WorkflowError::ContinueAsNew(mut p) => {
            p.workflow_type = Some(WORKFLOW_TYPE.to_owned());
            Err(WorkflowError::ContinueAsNew(p))
        }
        other => Err(other),
    }
}

// ---------------------------------------------------------------- backfill

/// Go `handleBackfill`.
fn handle_backfill(
    env: &Env<'_>,
    sig: &BackfillSignal,
    state: &mut SchedulerWorkflowState,
) -> bool {
    if !sig.end_time.after(&sig.start_time) {
        env.scope.inc(
            BACKFILL_REJECTED,
            1,
            &[(REASON_TAG, "invalid_range".to_owned())],
        );
        env.log(|| "ignoring backfill with invalid time range".into());
        return false;
    }
    if state.pending_backfills.len() >= MAX_PENDING_BACKFILLS {
        env.scope.inc(
            BACKFILL_REJECTED,
            1,
            &[(REASON_TAG, "queue_full".to_owned())],
        );
        env.log(|| {
            format!(
                "ignoring backfill: pending backfill queue is full backfillId={}",
                sig.backfill_id
            )
        });
        return false;
    }
    for existing in &state.pending_backfills {
        if !sig.backfill_id.is_empty() && existing.backfill_id == sig.backfill_id {
            env.scope.inc(
                BACKFILL_REJECTED,
                1,
                &[(REASON_TAG, "duplicate_id".to_owned())],
            );
            env.log(|| format!("ignoring duplicate backfill backfillId={}", sig.backfill_id));
            return false;
        }
    }
    state.pending_backfills.push(BackfillRequest {
        start_time: sig.start_time,
        end_time: sig.end_time,
        overlap_policy: sig.overlap_policy,
        backfill_id: sig.backfill_id.clone(),
        ..Default::default()
    });
    true
}

/// Go `effectiveFireOverlap`.
fn effective_fire_overlap(
    trigger: &str,
    backfill_overlap: OverlapPolicy,
    schedule_overlap: OverlapPolicy,
) -> OverlapPolicy {
    if trigger == TRIGGER_SOURCE_BACKFILL && !backfill_overlap.is_invalid() {
        return backfill_overlap;
    }
    schedule_overlap
}

/// Go `countCronFires`.
fn count_cron_fires(
    sched: &Schedule,
    start: GoTime,
    end: GoTime,
    spec: &ScheduleSpec,
    limit: usize,
    cancelled: impl Fn() -> bool,
) -> usize {
    let mut count = 0;
    let mut t = start;
    while count < limit && !cancelled() {
        let next = compute_next_run_time(sched, t, spec);
        if next.is_zero() || next.after(&end) {
            break;
        }
        count += 1;
        t = next;
    }
    count
}

pub(crate) fn backfill_total(
    sched: &Schedule,
    spec: &ScheduleSpec,
    backfill: &BackfillRequest,
    completed: i32,
    cancelled: impl Fn() -> bool,
) -> i32 {
    let completed = completed.clamp(0, MAX_BACKFILL_RUNS_TOTAL_COUNT as i32);
    let remaining = count_cron_fires(
        sched,
        backfill.start_time.add_secs(-1),
        backfill.end_time,
        spec,
        MAX_BACKFILL_RUNS_TOTAL_COUNT - completed as usize,
        cancelled,
    );
    completed + remaining as i32
}

fn repeats_before_start(sched: &Schedule, spec: &ScheduleSpec, start: GoTime, end: GoTime) -> bool {
    let cursor = start.add_secs(-1);
    if !cursor.before(&spec.start_time) {
        return false;
    }
    let first = compute_next_run_time(sched, cursor, spec);
    !first.is_zero() && first.before(&spec.start_time) && !first.after(&end)
}

async fn reconcile_backfill_totals(
    env: &Env<'_>,
    sched: &Schedule,
    spec: &ScheduleSpec,
    pending: &mut [BackfillRequest],
) -> Result<(), WorkflowError> {
    let fractional = matches!(sched, Schedule::FractionalStart { .. });
    let options = ActivityOptions {
        schedule_to_start: Duration::from_secs(60),
        start_to_close: Duration::from_secs(60),
        ..Default::default()
    };
    let mut recounts = Vec::new();
    for (i, bf) in pending.iter_mut().enumerate() {
        if !bf.runs_total_computed || bf.runs_total_with_fractional_start == fractional {
            continue;
        }
        if let Schedule::FractionalStart { base, .. } = sched {
            let start = if bf.runs_completed > 0 {
                spec.start_time
            } else {
                bf.start_time
            };
            let limit = MAX_BACKFILL_RUNS_TOTAL_COUNT as i32;
            if bf.runs_total == limit
                && bf.runs_completed < limit
                && repeats_before_start(base, spec, start, bf.end_time)
            {
                recounts.push((
                    i,
                    env.ctx.execute_activity_args(
                        RECOUNT_BACKFILL_ACTIVITY,
                        &options,
                        &[serde_json::json!(spec), serde_json::json!(bf)],
                    ),
                ));
                continue;
            }
        } else if repeats_before_start(sched, spec, bf.start_time, bf.end_time) {
            bf.runs_total = MAX_BACKFILL_RUNS_TOTAL_COUNT as i32;
        }
        bf.runs_total_with_fractional_start = fractional;
    }
    for (i, recount) in recounts {
        match recount.get::<i32>().await {
            Ok(total) => {
                pending[i].runs_total = total;
                pending[i].runs_total_with_fractional_start = true;
            }
            Err(_) if env.ctx.cancel_requested() => return Err(WorkflowError::Canceled),
            Err(error) => env.log(|| {
                format!(
                    "could not refresh backfill total backfillId={}: {error:?}",
                    pending[i].backfill_id
                )
            }),
        }
    }
    Ok(())
}

/// Go `processBackfills`.
async fn process_backfills(
    env: &Env<'_>,
    sched: &Schedule,
    input: &mut SchedulerWorkflowInput,
    budget: &mut i64,
) -> bool {
    if input.state.pending_backfills.is_empty() {
        return false;
    }
    let fractional = matches!(sched, Schedule::FractionalStart { .. });
    for bf in &mut input.state.pending_backfills {
        if bf.runs_total_computed {
            continue;
        }
        bf.runs_total = backfill_total(
            sched,
            &input.spec,
            bf,
            if fractional { bf.runs_completed } else { 0 },
            || false,
        );
        bf.runs_total_computed = true;
        bf.runs_total_with_fractional_start = fractional;
    }
    if input.state.paused {
        return false;
    }
    let mut fired: i64 = 0;
    while !input.state.pending_backfills.is_empty() {
        let bf = input.state.pending_backfills[0].clone();
        let (times, truncated) =
            compute_missed_fire_times(sched, bf.start_time.add_secs(-1), bf.end_time, &input.spec);
        for t in &times {
            if *budget <= 0 {
                input.state.pending_backfills[0].start_time = *t;
                env.scope.inc(BACKFILL_FIRED, fired, &[]);
                return true;
            }
            let overlap = effective_fire_overlap(
                TRIGGER_SOURCE_BACKFILL,
                bf.overlap_policy,
                input.policies.overlap_policy,
            );
            process_schedule_fire(
                env,
                input,
                *t,
                TRIGGER_SOURCE_BACKFILL,
                overlap,
                &bf.backfill_id,
            )
            .await;
            fired += 1;
            // Go mutates `&state.PendingBackfills[0]`; a fire never changes
            // the pending queue, so index 0 is still this backfill.
            input.state.pending_backfills[0].runs_completed += 1;
            *budget -= 1;
        }
        if truncated {
            if let Some(last) = times.last() {
                input.state.pending_backfills[0].start_time = last.add_nanos(SECOND);
            }
            env.scope.inc(BACKFILL_FIRED, fired, &[]);
            return true;
        }
        input.state.pending_backfills.remove(0);
    }
    if fired > 0 {
        env.scope.inc(BACKFILL_FIRED, fired, &[]);
    }
    false
}

#[cfg(test)]
mod tests {
    use cadence_proto::api as pb;
    use cadence_proto::api::decision::Attributes as D;
    use cadence_proto::api::history_event::Attributes as H;

    use super::*;
    use crate::sdk::registry::Registry;
    use crate::sdk::replay::{process_decision_task, Query, TaskInput};

    #[test]
    fn fractional_start_keeps_the_first_eligible_backfill_tick() {
        let minute = GoTime::from_unix_nanos(1_767_225_600 * SECOND);
        let spec = ScheduleSpec {
            cron_expression: "* * * * *".into(),
            start_time: minute.add_nanos(500_000_000),
            ..Default::default()
        };
        let backfill = BackfillRequest {
            start_time: minute.add_secs(-60),
            end_time: minute.add_secs(60),
            ..Default::default()
        };
        let base = parse_standard(&spec.cron_expression).unwrap();
        assert!(repeats_before_start(
            &base,
            &spec,
            backfill.start_time,
            backfill.end_time
        ));
        let sched = Schedule::FractionalStart {
            base: Box::new(base),
            start: spec.start_time,
        };
        assert_eq!(
            compute_next_run_time(&sched, minute, &spec),
            backfill.end_time
        );
        assert_eq!(backfill_total(&sched, &spec, &backfill, 0, || false), 1);
    }

    fn event(event_id: i64, attributes: H) -> pb::HistoryEvent {
        pb::HistoryEvent {
            event_id,
            event_time: Some(prost_types::Timestamp {
                seconds: 1_767_225_600,
                nanos: 0,
            }),
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    fn task(events: Vec<pb::HistoryEvent>) -> TaskInput {
        TaskInput {
            workflow_id: "scheduler".to_owned(),
            run_id: "run".to_owned(),
            workflow_type: WORKFLOW_TYPE.to_owned(),
            domain: "test".to_owned(),
            events,
            queries: vec![Query {
                id: "describe".to_owned(),
                query_type: QUERY_DESCRIBE.to_owned(),
                args: Vec::new(),
            }],
        }
    }

    fn initial_events(input: &SchedulerWorkflowInput) -> Vec<pb::HistoryEvent> {
        vec![
            event(
                1,
                H::WorkflowExecutionStartedEventAttributes(
                    pb::WorkflowExecutionStartedEventAttributes {
                        input: Some(pb::Payload {
                            data: converter::encode(input).unwrap(),
                        }),
                        ..Default::default()
                    },
                ),
            ),
            event(
                2,
                H::DecisionTaskScheduledEventAttributes(Default::default()),
            ),
            event(3, H::DecisionTaskStartedEventAttributes(Default::default())),
        ]
    }

    #[test]
    fn replays_go_local_activity_result_without_firing_again() {
        let mut registry = Registry::default();
        registry.register_workflow(WORKFLOW_TYPE, |ctx, raw| {
            scheduler_workflow(
                ctx,
                raw,
                Rc::new(|_, _, _| {}),
                Rc::new(|_| panic!("replay must use the recorded local activity result")),
            )
        });
        let now = GoTime::parse_rfc3339("2026-01-01T00:00:00Z").unwrap();
        let input = SchedulerWorkflowInput {
            spec: ScheduleSpec {
                cron_expression: "@every 1s".to_owned(),
                end_time: now,
                ..Default::default()
            },
            action: ScheduleAction {
                start_workflow: Some(StartWorkflowAction::default()),
            },
            policies: SchedulePolicies {
                catch_up_policy: CatchUpPolicy::ALL,
                ..Default::default()
            },
            state: SchedulerWorkflowState {
                create_time: now.add_secs(-1),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut events = initial_events(&input);
        events.extend([
            event(4, H::DecisionTaskCompletedEventAttributes(Default::default())),
            event(5, H::UpsertWorkflowSearchAttributesEventAttributes(Default::default())),
            event(
                6,
                H::MarkerRecordedEventAttributes(pb::MarkerRecordedEventAttributes {
                    marker_name: "LocalActivity".to_owned(),
                    details: Some(pb::Payload {
                        data: br#"{"activityId":"1","activityType":"github.com/uber/cadence/service/worker/scheduler.processScheduleFireActivity","resultJson":"{\"startedWorkflow\":{\"workflowId\":\"target\",\"runId\":\"run\"},\"totalDelta\":1,\"skippedDelta\":0}\n","replayTime":"2026-01-01T00:00:00Z"}"#
                            .to_vec(),
                    }),
                    ..Default::default()
                }),
            ),
            event(
                7,
                H::WorkflowExecutionCompletedEventAttributes(Default::default()),
            ),
        ]);
        let output = process_decision_task(&registry, task(events)).unwrap();
        assert!(output.decisions.is_empty());
        let description: ScheduleDescription =
            converter::decode(output.query_results[0].1.as_ref().unwrap()).unwrap();
        assert_eq!(description.total_runs, 1);
        assert_eq!(description.last_run_time, now);
    }

    #[test]
    fn corrupt_pause_does_not_change_state() {
        let mut registry = Registry::default();
        registry.register_workflow(WORKFLOW_TYPE, |ctx, raw| {
            scheduler_workflow(
                ctx,
                raw,
                Rc::new(|_, _, _| {}),
                Rc::new(|_| panic!("the timer is still pending")),
            )
        });
        let mut events = initial_events(&SchedulerWorkflowInput {
            spec: ScheduleSpec {
                cron_expression: "@every 1m".to_owned(),
                ..Default::default()
            },
            ..Default::default()
        });
        events.insert(
            1,
            event(
                2,
                H::WorkflowExecutionSignaledEventAttributes(
                    pb::WorkflowExecutionSignaledEventAttributes {
                        signal_name: SIGNAL_PAUSE.to_owned(),
                        input: Some(pb::Payload {
                            data: br#"{"reason":42}"#.to_vec(),
                        }),
                        ..Default::default()
                    },
                ),
            ),
        );
        events[2].event_id = 3;
        events[3].event_id = 4;
        let output = process_decision_task(&registry, task(events)).unwrap();
        assert_eq!(output.decisions.len(), 2);
        assert!(matches!(
            output.decisions[1].attributes,
            Some(D::StartTimerDecisionAttributes(_))
        ));
        let description: ScheduleDescription =
            converter::decode(output.query_results[0].1.as_ref().unwrap()).unwrap();
        assert!(!description.paused);
    }

    #[test]
    fn search_attributes_preserve_raw_json_tokens() {
        let input = SchedulerWorkflowInput {
            search_attributes: Some(SearchAttributes {
                indexed_fields: BTreeMap::from([(
                    "CustomField".to_owned(),
                    br#" [ 123456789012345678901234567890, "\u0061 < b", 1e+12 ] "#.to_vec(),
                )]),
            }),
            ..Default::default()
        };
        let attrs = build_schedule_search_attributes(&input).unwrap();
        assert_eq!(
            attrs["CustomField"],
            br#"[123456789012345678901234567890,"\u0061 \u003c b",1e+12]"#
        );
    }
}
