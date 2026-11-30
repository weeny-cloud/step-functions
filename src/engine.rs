use crate::{
    App, asl, fanout,
    store::{Callback, Run, io, new_id, now},
    tasks::{self, Call, Outcome},
};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

pub(crate) fn context(r: &Run) -> Value {
    json!({"Execution":{"Id":r.execution_id(),"Name":r.name},"StateMachine":{"Id":r.machine},"State":{"Name":r.state,"RetryCount":r.retries.iter().sum::<u64>()}})
}
fn definition(db: &Connection, r: &Run) -> Result<Value> {
    Ok(serde_json::from_str(&r.definition(db)?)?)
}
pub(crate) fn exit_state(
    db: &Connection,
    r: &mut Run,
    s: &Value,
    data: Value,
    next: Option<&str>,
) -> Result<()> {
    let data = match asl::encoded(&data) {
        Ok(v) => v,
        Err(e) => return expression_error(db, r, s, e),
    };
    r.data = data;
    let mut body = io("output", &r.data);
    body["name"] = json!(r.state);
    r.event(
        db,
        &format!("{}StateExited", s["Type"].as_str().unwrap()),
        "stateExitedEventDetails",
        body,
    )?;
    if let Some(name) = next {
        r.state = name.to_owned();
        r.phase = "ready".into();
        r.retries.clear();
        r.due = now();
        Ok(())
    } else {
        r.close(db, "SUCCEEDED", None, None)
    }
}
fn fail(db: &Connection, r: &mut Run, code: &str, cause: &str) -> Result<()> {
    r.close(db, "FAILED", Some(code.into()), Some(cause.into()))
}
pub(crate) fn expression_error(
    db: &Connection,
    r: &mut Run,
    s: &Value,
    e: anyhow::Error,
) -> Result<()> {
    let code = if e.is::<asl::PayloadLimit>() {
        "States.DataLimitExceeded"
    } else if e.is::<asl::ResultPathConflict>() {
        "States.ResultPathMatchFailure"
    } else {
        return fail(db, r, "States.Runtime", &e.to_string());
    };
    if s["Type"] == "Task" {
        handle_failure(db, r, s, code.into(), e.to_string())
    } else {
        fail(db, r, code, &e.to_string())
    }
}
pub(crate) fn matches(rule: &Value, code: &str) -> bool {
    rule["ErrorEquals"].as_array().unwrap().iter().any(|e| {
        e == code
            || (code != "States.DataLimitExceeded" && e == "States.ALL")
            || (e == "States.TaskFailed"
                && !matches!(code, "States.Timeout" | "States.DataLimitExceeded"))
    })
}
pub(crate) fn handle_failure(
    db: &Connection,
    r: &mut Run,
    s: &Value,
    code: String,
    cause: String,
) -> Result<()> {
    let (kind, field, details) = match s["Type"].as_str() {
        Some("Map") => (
            "MapStateFailed",
            "mapStateFailedEventDetails",
            json!({"error":code,"cause":cause}),
        ),
        Some("Parallel") => ("ParallelStateFailed", "", Value::Null),
        _ if s["Resource"]
            .as_str()
            .is_some_and(crate::activity::resource) =>
        {
            let (kind, field) =
                if matches!(code.as_str(), "States.Timeout" | "States.HeartbeatTimeout") {
                    ("ActivityTimedOut", "activityTimedOutEventDetails")
                } else {
                    ("ActivityFailed", "activityFailedEventDetails")
                };
            (kind, field, json!({"error":code,"cause":cause}))
        }
        _ if matches!(code.as_str(), "States.Timeout" | "States.HeartbeatTimeout") => {
            let (resource_type, resource) = resource_names(s);
            (
                "TaskTimedOut",
                "taskTimedOutEventDetails",
                json!({"resourceType":resource_type,"resource":resource,"error":code,"cause":cause}),
            )
        }
        _ => {
            let (resource_type, resource) = resource_names(s);
            (
                "TaskFailed",
                "taskFailedEventDetails",
                json!({"resourceType":resource_type,"resource":resource,"error":code,"cause":cause}),
            )
        }
    };
    r.event(db, kind, field, details)?;
    if let Some(rules) = s["Retry"].as_array() {
        r.retries.resize(rules.len(), 0);
        for (i, h) in rules.iter().enumerate() {
            if matches(h, &code) {
                if r.retries[i] < h["MaxAttempts"].as_u64().unwrap_or(3) {
                    let interval = h["IntervalSeconds"].as_u64().unwrap_or(1) as f64;
                    let mut delay = interval
                        * h["BackoffRate"]
                            .as_f64()
                            .unwrap_or(2.0)
                            .powf(r.retries[i] as f64)
                        * 1000.0;
                    if let Some(max) = h["MaxDelaySeconds"].as_u64() {
                        delay = delay.min(max as f64 * 1000.0);
                    }
                    if h["JitterStrategy"] == "FULL" {
                        let sample = (new_id().as_u128() >> 64) as u64;
                        delay *= (sample as f64) / (u64::MAX as f64);
                    }
                    fanout::discard(db, r)?;
                    r.retries[i] += 1;
                    r.due = now().saturating_add(delay as i64);
                    r.phase = "retry".into();
                    return Ok(());
                }
                break;
            }
        }
    }
    if let Some(h) = s["Catch"]
        .as_array()
        .and_then(|a| a.iter().find(|h| matches(h, &code)))
    {
        match asl::merge(
            serde_json::from_str(&r.data)?,
            json!({"Error":code,"Cause":cause}),
            h.get("ResultPath"),
        )
        .and_then(|v| asl::encoded(&v))
        {
            Ok(v) => {
                fanout::discard(db, r)?;
                r.data = v;
                r.state = asl::string(h, "Next")?.into();
                r.retries.clear();
                r.phase = "ready".into();
                r.due = now();
                return Ok(());
            }
            Err(e) if e.is::<asl::PayloadLimit>() => {
                return fail(db, r, "States.DataLimitExceeded", &e.to_string());
            }
            Err(e) if e.is::<asl::ResultPathConflict>() => {
                return fail(db, r, "States.ResultPathMatchFailure", &e.to_string());
            }
            Err(e) => return fail(db, r, "States.Runtime", &e.to_string()),
        }
    }
    fail(db, r, &code, &cause)
}
fn resource_names(s: &Value) -> (&'static str, &'static str) {
    if matches!(s["Resource"].as_str(), Some(asl::SQS | asl::SQS_CALLBACK)) {
        ("sqs", "sendMessage")
    } else {
        ("events", "putEvents")
    }
}
fn tick(db: &Connection, r: &mut Run, s: &Value, region: &str) -> Result<Option<Call>> {
    if r.expired(db)? {
        fanout::cancel(db, &r.arn)?;
        return Ok(None);
    }
    if r.phase == "activity" {
        return fail(db, r, "States.Runtime", "activity is unavailable").map(|_| None);
    }
    if r.phase == "callback" {
        let error = if r.callback.as_ref().is_some_and(|c| now() < c.deadline) {
            "States.HeartbeatTimeout"
        } else {
            "States.Timeout"
        };
        r.clear_task(db)?;
        handle_failure(db, r, s, error.into(), "callback expired".into())?;
        return Ok(None);
    }
    if r.phase == "uncertain" {
        handle_failure(
            db,
            r,
            s,
            "Weeny.AmbiguousTask".into(),
            "process restarted with a committed dispatch and no committed result".into(),
        )?;
        return Ok(None);
    }
    let ty = asl::string(s, "Type")?;
    if r.phase == "ready" {
        let mut detail = io("input", &r.data);
        detail["name"] = json!(r.state);
        r.event(
            db,
            &format!("{ty}StateEntered"),
            "stateEnteredEventDetails",
            detail,
        )?;
    }
    let raw: Value = serde_json::from_str(&r.data)?;
    // Map expression errors to terminal ASL failures, keeping database errors outside this boundary.
    macro_rules! evaluate {
        ($x:expr) => {
            match $x {
                Ok(v) => v,
                Err(e) => {
                    expression_error(db, r, s, e)?;
                    return Ok(None);
                }
            }
        };
    }
    let input = evaluate!(asl::select(&raw, s.get("InputPath")));
    let mut next = s["Next"].as_str();
    let output = match ty {
        "Task" => {
            let resource = asl::string(s, "Resource")?;
            let callback = resource == asl::SQS_CALLBACK;
            let activity = crate::activity::resource(resource);
            let timeout = evaluate!(task_millis(
                s,
                &input,
                "TimeoutSeconds",
                "TimeoutSecondsPath"
            ));
            let heartbeat = evaluate!(task_millis(
                s,
                &input,
                "HeartbeatSeconds",
                "HeartbeatSecondsPath"
            ));
            if heartbeat.is_some()
                && (!(callback || activity) || heartbeat >= Some(timeout.unwrap_or(31_536_000_000)))
            {
                return expression_error(db, r, s, anyhow::anyhow!("invalid heartbeat deadline"))
                    .map(|_| None);
            }
            let token = callback.then(|| new_id().to_string());
            let mut ctx = context(r);
            if let Some(token) = &token {
                ctx["Task"] = json!({"Token":token});
            }
            let p = evaluate!(asl::parameters(s, &input, &ctx, "Parameters"));
            let encoded = evaluate!(asl::encoded(&p));
            if activity {
                if crate::activity::exists(db, resource)? {
                    crate::activity::schedule(db, r, resource, encoded, timeout, heartbeat)?;
                } else {
                    fail(db, r, "States.Runtime", "activity does not exist")?;
                }
                return Ok(None);
            }
            let (rt, op) = resource_names(s);
            r.event(
                db,
                "TaskScheduled",
                "taskScheduledEventDetails",
                json!({"resourceType":rt,"resource":op,"parameters":encoded,"region":region}),
            )?;
            r.event(
                db,
                "TaskStarted",
                "taskStartedEventDetails",
                json!({"resourceType":rt,"resource":op}),
            )?;
            let time = now();
            r.task_deadline = timeout.map(|ms| time.saturating_add(ms));
            if let Some(token) = token {
                db.execute("INSERT INTO task_tokens VALUES(?,?)", (&token, &r.arn))?;
                r.callback = Some(Callback {
                    deadline: r.deadline().min(r.task_deadline.unwrap_or(i64::MAX)),
                    heartbeat_ms: heartbeat,
                    heartbeat_due: heartbeat.map(|ms| time.saturating_add(ms)),
                });
            }
            r.phase = "inflight".into();
            return Ok(Some(Call {
                execution: r.arn.clone(),
                claim: r.last,
                resource: resource.into(),
                started: r.start,
                execution_id: r.execution_id().to_owned(),
                timeout_ms: timeout.map(|ms| ms as u64),
                parameters: p,
                machine: r.machine.clone(),
            }));
        }
        "Parallel" | "Map" => {
            if r.phase == "join" {
                fanout::join(db, r, s)?;
            } else {
                let settings = if crate::map_run::distributed(s) {
                    Some(evaluate!(crate::map_run::settings(s, &input)))
                } else {
                    None
                };
                let inputs = evaluate!(fanout::inputs(r, s, input));
                fanout::start(db, r, s, inputs, settings)?;
            }
            return Ok(None);
        }
        "Pass" => {
            let result = match s.get("Result") {
                Some(v) => v.clone(),
                None => evaluate!(asl::parameters(s, &input, &context(r), "Parameters")),
            };
            evaluate!(asl::merge(raw, result, s.get("ResultPath")))
        }
        "Wait" => {
            if r.phase != "waiting" {
                r.due = evaluate!(asl::deadline(s, &input, now()));
                r.phase = "waiting".into();
                return Ok(None);
            }
            input
        }
        "Choice" => {
            next = evaluate!(asl::choice(s, &input));
            if next.is_none() {
                fail(
                    db,
                    r,
                    "States.NoChoiceMatched",
                    "no rule matched and no Default",
                )?;
                return Ok(None);
            }
            input
        }
        "Succeed" => input,
        "Fail" => {
            r.close(
                db,
                "FAILED",
                s["Error"].as_str().map(String::from),
                s["Cause"].as_str().map(String::from),
            )?;
            return Ok(None);
        }
        _ => unreachable!(),
    };
    let data = evaluate!(asl::select(&output, s.get("OutputPath")));
    exit_state(db, r, s, data, next)?;
    Ok(None)
}
// Cap local work so loops regularly release the database to SDK requests and other runs.
const LOCAL_STEPS: usize = 8;
const OUTBOUND_LIMIT: usize = 4;

fn advance(db: &Connection, arn: &str, region: &str) -> Result<Option<Call>> {
    let Some(mut r) = Run::load(db, arn)? else {
        return Ok(None);
    };
    if !matches!(
        r.phase.as_str(),
        "ready" | "waiting" | "retry" | "uncertain" | "callback" | "join" | "blocked" | "activity"
    ) {
        return Ok(None);
    }
    let machine = definition(db, &r)?;
    let mut dispatch = None;
    for _ in 0..LOCAL_STEPS {
        let state = &fanout::scope(&machine, r.branch.as_ref())["States"][&r.state];
        match tick(db, &mut r, state, region) {
            Err(e) if e.is::<crate::store::HistoryLimit>() => {
                fail_history(db, &mut r, &e.to_string())?;
            }
            result => dispatch = result?,
        }
        if dispatch.is_some() || r.phase != "ready" {
            break;
        }
    }
    r.save(db)?;
    Ok(dispatch)
}

fn complete(db: &Connection, call: &Call, outcome: Outcome) -> Result<()> {
    let Some(mut r) = Run::load(db, &call.execution)? else {
        return Ok(());
    };
    if r.phase != "inflight" || r.last != call.claim || r.start != call.started {
        return Ok(());
    }
    if !r.expired(db)? {
        if let Some(callback) = &r.callback
            && (outcome.is_ok()
                || outcome
                    .as_ref()
                    .is_err_and(|(e, _)| e == "Weeny.AmbiguousTask"))
        {
            r.phase = "callback".into();
            r.due = callback.due();
            return r.save(db);
        }
        let timed_out = r.task_deadline.is_some_and(|due| now() >= due);
        finish_task(
            db,
            &mut r,
            if timed_out {
                Err(("States.Timeout".into(), "task expired".into()))
            } else {
                outcome
            },
        )?;
    }
    r.save(db)
}

pub fn finish_task(db: &Connection, r: &mut Run, outcome: Outcome) -> Result<()> {
    r.clear_task(db)?;
    match apply_outcome(db, r, outcome) {
        Err(e) if e.is::<crate::store::HistoryLimit>() => fail_history(db, r, &e.to_string()),
        result => result,
    }
}

pub(crate) fn fail_history(db: &Connection, run: &mut Run, message: &str) -> Result<()> {
    if run.branch.is_some() && run.map_run.is_none() {
        let mut root = Run::load(db, run.execution_id())?.unwrap();
        fanout::cancel(db, &root.arn)?;
        fail(db, &mut root, "States.HistoryLimitExceeded", message)?;
        root.save(db)?;
        *run = Run::load(db, &run.arn)?.unwrap();
        Ok(())
    } else {
        fanout::cancel(db, &run.arn)?;
        fail(db, run, "States.HistoryLimitExceeded", message)
    }
}

fn task_millis(s: &Value, input: &Value, fixed: &str, path: &str) -> Result<Option<i64>> {
    let v = match s.get(path) {
        Some(path) => asl::select(input, Some(path))?,
        None => match s.get(fixed) {
            Some(v) => v.clone(),
            None => return Ok(None),
        },
    };
    v.as_i64()
        .filter(|n| (1..=31_536_000).contains(n))
        .map(|n| Some(n * 1000))
        .ok_or_else(|| anyhow::anyhow!("{fixed} must resolve to a positive integer"))
}

const RUNNABLE: &str =
    "phase IN ('ready','waiting','retry','uncertain','callback','join','blocked','activity')";

pub fn has_due(db: &Connection) -> Result<bool> {
    Ok(db
        .prepare_cached(&format!(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE {RUNNABLE} AND due<=?)"
        ))?
        .query_row([now()], |r| r.get(0))?)
}

pub fn apply_round(
    db: &Connection,
    region: &str,
    finished: Vec<(Call, Outcome)>,
    slots: usize,
    prune: bool,
) -> Result<(Vec<Call>, bool)> {
    if prune {
        crate::lifecycle::prune(db)?;
    }
    for (call, outcome) in finished {
        complete(db, &call, outcome)?;
    }
    let ids = db
        .prepare_cached(&format!(
            "SELECT arn FROM runs WHERE {RUNNABLE} AND due<=? ORDER BY due,arn LIMIT ?"
        ))?
        .query_map((now(), slots), |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let progressed = !ids.is_empty();
    let mut calls = Vec::new();
    for arn in ids {
        if let Some(call) = advance(db, &arn, region)? {
            calls.push(call);
        }
    }
    Ok((calls, progressed))
}

fn apply_outcome(db: &Connection, r: &mut Run, outcome: Outcome) -> Result<()> {
    let machine = definition(db, r)?;
    let s = &fanout::scope(&machine, r.branch.as_ref())["States"][&r.state];
    match outcome {
        Err((e, c)) => handle_failure(db, r, s, e, c)?,
        Ok(v) if v.to_string().len() > 262144 => {
            expression_error(db, r, s, asl::PayloadLimit.into())?
        }
        Ok(v) => {
            let (rt, op) = resource_names(s);
            let mut detail = io("output", &v.to_string());
            detail["resourceType"] = json!(rt);
            detail["resource"] = json!(op);
            if s["Resource"]
                .as_str()
                .is_some_and(crate::activity::resource)
            {
                r.event(
                    db,
                    "ActivitySucceeded",
                    "activitySucceededEventDetails",
                    io("output", &v.to_string()),
                )?;
            } else {
                r.event(db, "TaskSucceeded", "taskSucceededEventDetails", detail)?;
            }
            let data = asl::parameters(s, &v, &context(r), "ResultSelector")
                .and_then(|v| asl::merge(serde_json::from_str(&r.data)?, v, s.get("ResultPath")))
                .and_then(|v| asl::select(&v, s.get("OutputPath")));
            match data {
                Ok(data) => exit_state(db, r, s, data, s["Next"].as_str())?,
                Err(e) => expression_error(db, r, s, e)?,
            }
        }
    }
    Ok(())
}
pub async fn worker(app: Arc<App>, mut stop: tokio::sync::watch::Receiver<bool>) -> Result<()> {
    let mut jobs = tokio::task::JoinSet::new();
    let mut finished = Vec::new();
    let mut term_seen = None;
    let mut next_prune = 0;
    loop {
        while let Some(result) = jobs.try_join_next() {
            finished.push(result?);
        }
        let draining = *stop.borrow();
        if draining && jobs.is_empty() && finished.is_empty() {
            return Ok(());
        }
        let slots = if draining {
            0
        } else {
            OUTBOUND_LIMIT - jobs.len()
        };
        if slots > 0 || !finished.is_empty() {
            let mut prune = false;
            if !draining
                && next_prune <= now()
                && app.cluster.as_ref().is_none_or(|c| c.term().is_some())
            {
                prune = crate::lifecycle::needs_prune(&app.db.lock().unwrap())?;
                if !prune {
                    next_prune = now() + 30_000;
                }
            }
            let (calls, progressed) = if let Some(cluster) = &app.cluster {
                let current = cluster.term();
                if let Some(term) = current {
                    if current != term_seen
                        || !finished.is_empty()
                        || prune
                        || has_due(&app.db.lock().unwrap())?
                    {
                        let action = crate::cluster::Action::Round {
                            term,
                            finished: std::mem::take(&mut finished),
                            slots,
                            prune,
                        };
                        match cluster.submit(action).await {
                            Ok(crate::cluster::Answer::Round(calls, progressed))
                                if cluster.term() == current =>
                            {
                                term_seen = current;
                                if prune {
                                    next_prune = now() + 250;
                                }
                                (calls, progressed)
                            }
                            Ok(_) => (Vec::new(), false),
                            Err(error) => {
                                if cluster.term() == current {
                                    eprintln!("workflow dispatch unavailable: {error:#}");
                                }
                                (Vec::new(), false)
                            }
                        }
                    } else {
                        (Vec::new(), false)
                    }
                } else {
                    finished.clear();
                    (Vec::new(), false)
                }
            } else {
                let mut db = app.db.lock().unwrap();
                let tx = db.transaction()?;
                let answer = apply_round(
                    &tx,
                    &app.cfg.region,
                    std::mem::take(&mut finished),
                    slots,
                    prune,
                )?;
                tx.commit()?;
                if prune {
                    next_prune = now() + 250;
                }
                answer
            };
            for call in calls {
                app.dispatches.fetch_add(1, Ordering::Relaxed);
                let app = app.clone();
                jobs.spawn(async move {
                    let outcome = tasks::send(&app, &call).await;
                    (call, outcome)
                });
            }
            if progressed && jobs.len() < OUTBOUND_LIMIT {
                tokio::task::yield_now().await;
                continue;
            }
        }
        if draining && jobs.is_empty() {
            return Ok(());
        }
        tokio::select! {
            Some(result) = jobs.join_next(), if !jobs.is_empty() => finished.push(result?),
            _ = stop.changed(), if !draining => {},
            _ = app.notify.notified(), if !draining && jobs.len() < OUTBOUND_LIMIT => {},
            _ = tokio::time::sleep(Duration::from_millis(25)), if !draining && jobs.len() < OUTBOUND_LIMIT => {},
        }
    }
}
pub fn recover(tx: &Connection) -> Result<()> {
    let ids: Vec<String> = tx
        .prepare("SELECT arn FROM runs WHERE phase='inflight' ORDER BY arn")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for arn in ids {
        let mut r = Run::load(tx, &arn)?.unwrap();
        if let Some(callback) = &r.callback {
            r.phase = "callback".into();
            r.due = callback.due();
        } else {
            r.phase = "uncertain".into();
            r.due = now();
        }
        r.save(tx)?;
    }
    Ok(())
}
