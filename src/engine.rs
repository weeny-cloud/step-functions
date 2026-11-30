use crate::{
    App, asl, fanout, query,
    store::{Callback, Run, io, new_id, new_task_token, now},
    tasks::{self, Call, Outcome},
};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

pub(crate) fn context(db: &Connection, r: &Run, retriable: bool) -> Result<Value> {
    let root = if r.execution_id() == r.arn {
        None
    } else {
        Run::load(db, r.execution_id())?
    };
    let original = root.as_ref().unwrap_or(r);
    let iso = |time| {
        chrono::DateTime::from_timestamp_millis(time)
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
    };
    let mut ctx = json!({
        "Execution":{"Id":r.execution_id(),"Name":original.name,"Input":serde_json::from_str::<Value>(&original.input)?,
            "StartTime":iso(original.start)},
        "StateMachine":{"Id":r.machine,"Name":r.machine.rsplit(':').next()},
        "State":{"Name":r.state,"EnteredTime":iso(r.entered.map_or(r.start, |(_, t)| t))}});
    if retriable || !r.retries.is_empty() {
        ctx["State"]["RetryCount"] = json!(r.retries.iter().sum::<u64>());
    }
    if original.redrive_count > 0 {
        ctx["Execution"]["RedriveCount"] = json!(original.redrive_count);
        ctx["Execution"]["RedriveTime"] = json!(original.redrive_date.and_then(iso));
    }
    Ok(ctx)
}

pub(crate) fn select_state(
    db: &Connection,
    r: &Run,
    input: &Value,
    path: Option<&Value>,
) -> Result<Value> {
    if let Some(path) = path
        .and_then(Value::as_str)
        .filter(|path| path.starts_with("$$"))
    {
        asl::dynamic_path(input, &context(db, r, false)?, path)
    } else {
        asl::select(input, path)
    }
}

fn runtime_cause(r: &Run, message: impl std::fmt::Display) -> String {
    let id = r.entered.map_or(r.last, |(id, _)| id);
    format!(
        "An error occurred while executing the state '{}' (entered at the event id #{id}). {message}",
        r.state
    )
}

fn definition(db: &Connection, r: &Run) -> Result<Value> {
    let mut document = serde_json::from_str(&r.definition(db)?)?;
    query::inherit(&mut document, false);
    Ok(document)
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
    r.close(
        db,
        "FAILED",
        Some(code.into()),
        (!cause.is_empty()).then(|| cause.into()),
    )
}
pub(crate) fn expression_error(
    db: &Connection,
    r: &mut Run,
    s: &Value,
    e: anyhow::Error,
) -> Result<()> {
    let mut cause = e.to_string();
    let code = if e.is::<asl::PayloadLimit>() {
        "States.DataLimitExceeded"
    } else if let Some(e) = e.downcast_ref::<query::QueryError>() {
        cause = runtime_cause(r, e);
        let location = if e.location.chars().count() <= 256 {
            e.location.as_str()
        } else {
            e.location.split(['/', '[']).next().unwrap_or(&e.location)
        };
        r.event(db, "EvaluationFailed", "evaluationFailedEventDetails",
            json!({"state":r.state,"location":location,"error":"States.QueryEvaluationError","cause":cause}))?;
        "States.QueryEvaluationError"
    } else if e.is::<asl::ResultPathConflict>() {
        return fail(db, r, "States.ReferencePathConflict", &cause);
    } else {
        return fail(db, r, "States.Runtime", &runtime_cause(r, e));
    };
    if matches!(s["Type"].as_str(), Some("Task" | "Parallel" | "Map")) {
        handle_failure(db, r, s, code.into(), cause)
    } else {
        fail(db, r, code, &cause)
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

fn retry_backoff(rule: &Value, retries: u64) -> f64 {
    let interval = rule["IntervalSeconds"].as_u64().unwrap_or(1) as f64;
    let rate = rule["BackoffRate"].as_f64().unwrap_or(2.0);
    interval * rate.powf(retries as f64)
}

pub(crate) fn retry_delay_seconds(rule: &Value, retries: u64) -> u64 {
    (retry_backoff(rule, retries) as u64).min(rule["MaxDelaySeconds"].as_u64().unwrap_or(u64::MAX))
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
                    let mut delay = if crate::store::standard_runtime() {
                        retry_delay_seconds(h, r.retries[i]) as f64 * 1000.0
                    } else {
                        let delay = retry_backoff(h, r.retries[i]) * 1000.0;
                        h["MaxDelaySeconds"]
                            .as_u64()
                            .map_or(delay, |cap| delay.min(cap as f64 * 1000.0))
                    };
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
        let raw: Value = serde_json::from_str(&r.data)?;
        let details = json!({"Error":code,"Cause":cause});
        let rescued = if query::jsonata(s) {
            let eval = query::Eval::new(
                &r.variables,
                context(db, r, true)?,
                &raw,
                None,
                Some(&details),
            );
            query::transition(&eval, r, h, None, details)
        } else {
            asl::merge(raw, details, h.get("ResultPath"))
        };
        match rescued.and_then(|v| asl::encoded(&v)) {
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
                return fail(db, r, "States.ReferencePathConflict", &e.to_string());
            }
            Err(e) if e.is::<query::QueryError>() => {
                return fail(db, r, "States.QueryEvaluationError", &runtime_cause(r, e));
            }
            Err(e) => return fail(db, r, "States.Runtime", &runtime_cause(r, e)),
        }
    }
    fail(db, r, &code, &cause)
}
fn resource_names(s: &Value) -> (&'static str, &'static str) {
    match s["Resource"].as_str() {
        Some(asl::SQS_CALLBACK) => ("sqs", "sendMessage.waitForTaskToken"),
        Some(asl::SQS | asl::SQS_SDK) => ("sqs", "sendMessage"),
        _ => ("events", "putEvents"),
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
        let activity = s["Resource"]
            .as_str()
            .is_some_and(crate::activity::resource);
        let heartbeat = r.callback.as_ref().is_some_and(|c| now() < c.deadline);
        let (error, cause) = if activity {
            ("States.Timeout", "")
        } else if heartbeat {
            ("States.HeartbeatTimeout", "callback expired")
        } else {
            ("States.Timeout", "callback expired")
        };
        r.clear_task(db)?;
        handle_failure(db, r, s, error.into(), cause.into())?;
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
        r.entered = Some((r.last, now()));
    }
    let mut raw: Value = serde_json::from_str(&r.data)?;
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
    let jsonata = query::jsonata(s);
    let input = evaluate!(select_state(db, r, &raw, s.get("InputPath")));
    let mut rule = None;
    let mut next = s["Next"].as_str();
    let output = match ty {
        "Task" => {
            let resource = asl::string(s, "Resource")?;
            let callback = resource == asl::SQS_CALLBACK;
            let activity = crate::activity::resource(resource);
            let token = callback.then(new_task_token);
            let mut ctx = if jsonata || s.get("Parameters").is_some() {
                context(db, r, true)?
            } else {
                Value::Null
            };
            if let Some(token) = &token
                && !ctx.is_null()
            {
                ctx["Task"] = json!({"Token":token});
            }
            let (timeout, heartbeat, p) = if jsonata {
                let eval = query::Eval::new(&r.variables, ctx, &input, None, None);
                let timing = |key| -> Result<Option<i64>> {
                    eval.field(s, key)?
                        .map(|v| {
                            v.as_i64()
                                .filter(|n| (1..=99_999_999).contains(n))
                                .map(|n| n * 1000)
                                .ok_or_else(|| query::error(key, "expected a positive integer"))
                        })
                        .transpose()
                };
                let timeout = evaluate!(timing("TimeoutSeconds"));
                let heartbeat = evaluate!(timing("HeartbeatSeconds"));
                let p = evaluate!(eval.field(s, "Arguments")).unwrap_or_else(|| input.clone());
                if !p.is_object() && !activity {
                    return expression_error(
                        db,
                        r,
                        s,
                        query::error("Arguments", "expected an object"),
                    )
                    .map(|_| None);
                }
                (timeout, heartbeat, p)
            } else {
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
                (
                    timeout,
                    heartbeat,
                    evaluate!(asl::parameters(s, &input, &ctx, "Parameters")),
                )
            };
            if heartbeat.is_some()
                && (!(callback || activity) || heartbeat >= Some(timeout.unwrap_or(99_999_999_000)))
            {
                return expression_error(db, r, s, anyhow::anyhow!("invalid heartbeat deadline"))
                    .map(|_| None);
            }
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
                machine_created: r.machine_created,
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
                let overrides = if jsonata && s.get("MaxConcurrency").is_some() {
                    let eval =
                        query::Eval::new(&r.variables, context(db, r, true)?, &input, None, None);
                    let mut configured = s.clone();
                    configured["MaxConcurrency"] =
                        evaluate!(eval.field(s, "MaxConcurrency")).unwrap();
                    let max = if crate::map_run::distributed(s) {
                        10_000
                    } else {
                        40
                    };
                    if !configured["MaxConcurrency"]
                        .as_u64()
                        .is_some_and(|n| n <= max)
                    {
                        return expression_error(
                            db,
                            r,
                            s,
                            query::error(
                                "MaxConcurrency",
                                format_args!("expected 0 through {max}"),
                            ),
                        )
                        .map(|_| None);
                    }
                    Some(configured)
                } else {
                    None
                };
                let s = overrides.as_ref().unwrap_or(s);
                let settings = if crate::map_run::distributed(s) {
                    Some(evaluate!(crate::map_run::settings(s, &input)))
                } else {
                    None
                };
                let inputs = evaluate!(fanout::inputs(db, r, s, input));
                fanout::start(db, r, s, inputs, settings)?;
            }
            return Ok(None);
        }
        "Pass" if jsonata => input,
        "Pass" => {
            let result = match s.get("Result") {
                Some(v) => v.clone(),
                None if s.get("Parameters").is_some() => evaluate!(asl::parameters(
                    s,
                    &input,
                    &context(db, r, false)?,
                    "Parameters"
                )),
                None => input,
            };
            evaluate!(asl::merge(
                std::mem::take(&mut raw),
                result,
                s.get("ResultPath")
            ))
        }
        "Wait" => {
            if r.phase != "waiting" {
                r.due = if jsonata {
                    let eval =
                        query::Eval::new(&r.variables, context(db, r, false)?, &input, None, None);
                    let key = if s.get("Timestamp").is_some() {
                        "Timestamp"
                    } else {
                        "Seconds"
                    };
                    let duration = evaluate!(eval.field(s, key)).unwrap();
                    let rendered = json!({(key):duration});
                    evaluate!(
                        asl::deadline(&rendered, &input, now())
                            .map_err(|err| query::error(key, err))
                    )
                } else {
                    evaluate!(asl::deadline(s, &input, now()))
                };
                r.phase = "waiting".into();
                return Ok(None);
            }
            input
        }
        "Choice" => {
            if jsonata {
                let eval =
                    query::Eval::new(&r.variables, context(db, r, false)?, &input, None, None);
                for (index, choice) in s["Choices"].as_array().unwrap().iter().enumerate() {
                    let field = format!("Choices[{index}]/Condition");
                    let condition = evaluate!(eval.field_at(choice, "Condition", &field)).unwrap();
                    let matched = evaluate!(
                        condition
                            .as_bool()
                            .ok_or_else(|| query::error(&field, "expected a boolean"))
                    );
                    if matched {
                        rule = Some(choice);
                        break;
                    }
                }
                next = rule
                    .and_then(|choice| choice["Next"].as_str())
                    .or(s["Default"].as_str());
            } else {
                next = evaluate!(asl::choice(s, &input, &context(db, r, false)?));
            }
            if next.is_none() {
                fail(
                    db,
                    r,
                    "States.Runtime",
                    &runtime_cause(
                        r,
                        "The Choice state's conditions did not match any of the input, and no Default was specified.",
                    ),
                )?;
                return Ok(None);
            }
            input
        }
        "Succeed" => input,
        "Fail" => {
            let ctx = context(db, r, false)?;
            let (error, cause) = if jsonata {
                let eval = query::Eval::new(&r.variables, ctx, &raw, None, None);
                (
                    evaluate!(eval.string_field(s, "Error")),
                    evaluate!(eval.string_field(s, "Cause")),
                )
            } else {
                (
                    evaluate!(asl::fail_value(s, &raw, &ctx, "Error", "ErrorPath")),
                    evaluate!(asl::fail_value(s, &raw, &ctx, "Cause", "CausePath")),
                )
            };
            r.close(db, "FAILED", error, cause)?;
            return Ok(None);
        }
        _ => unreachable!(),
    };
    let data = if jsonata {
        let eval = query::Eval::new(&r.variables, context(db, r, false)?, &raw, None, None);
        evaluate!(query::transition(&eval, r, s, rule, output))
    } else {
        evaluate!(select_state(db, r, &output, s.get("OutputPath")))
    };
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
    if r.phase != "inflight"
        || r.last != call.claim
        || r.start != call.started
        || r.machine_created != call.machine_created
    {
        return Ok(());
    }
    if !r.expired(db)? {
        if let Some(callback) = &r.callback
            && (outcome.is_ok()
                || outcome
                    .as_ref()
                    .is_err_and(|(e, _)| e == "Weeny.AmbiguousTask"))
        {
            let due = callback.due();
            if let Ok(output) = &outcome {
                let encoded = output.to_string();
                let mut detail = io("output", &encoded);
                detail["resourceType"] = json!("sqs");
                detail["resource"] = json!("sendMessage.waitForTaskToken");
                if let Err(e) = r.event(db, "TaskSubmitted", "taskSubmittedEventDetails", detail) {
                    if !e.is::<crate::store::HistoryLimit>() {
                        return Err(e);
                    }
                    fail_history(db, &mut r, &e.to_string())?;
                    return r.save(db);
                }
            }
            r.phase = "callback".into();
            r.due = due;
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
    let min = if s.get(path).is_some() { 0 } else { 1 };
    v.as_i64().filter(|n| (min..=99_999_999).contains(n)).map(|n| Some(n * 1000))
       .ok_or_else(|| anyhow::anyhow!("The value referenced by {path} must be an integer between {min} and 99999999 but was {v}"))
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
            let data = if query::jsonata(s) {
                let raw: Value = serde_json::from_str(&r.data)?;
                let eval =
                    query::Eval::new(&r.variables, context(db, r, true)?, &raw, Some(&v), None);
                query::transition(&eval, r, s, None, v)
            } else {
                let context = if s.get("ResultSelector").is_some() {
                    context(db, r, true)?
                } else {
                    Value::Null
                };
                asl::parameters(s, &v, &context, "ResultSelector")
                    .and_then(|v| {
                        asl::merge(serde_json::from_str(&r.data)?, v, s.get("ResultPath"))
                    })
                    .and_then(|v| select_state(db, r, &v, s.get("OutputPath")))
            };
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
