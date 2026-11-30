use crate::{
    App, asl,
    store::{Run, io, now},
    tasks::{self, Call, Outcome},
};
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

fn context(r: &Run) -> Value {
    json!({"Execution":{"Id":r.arn,"Name":r.name},"StateMachine":{"Id":r.machine},"State":{"Name":r.state,"RetryCount":r.retries.iter().sum::<u64>()}})
}
fn definition(db: &Connection, r: &Run) -> Result<Value> {
    let raw: String = db.query_row(
        "SELECT definition FROM machines WHERE arn=?",
        [&r.machine],
        |row| row.get(0),
    )?;
    Ok(serde_json::from_str::<Value>(&raw)?["States"][&r.state].clone())
}
fn exit_state(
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
fn expression_error(db: &Connection, r: &mut Run, s: &Value, e: anyhow::Error) -> Result<()> {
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
fn matches(rule: &Value, code: &str) -> bool {
    rule["ErrorEquals"].as_array().unwrap().iter().any(|e| {
        e == code
            || (code != "States.DataLimitExceeded" && e == "States.ALL")
            || (e == "States.TaskFailed"
                && !matches!(code, "States.Timeout" | "States.DataLimitExceeded"))
    })
}
fn handle_failure(
    db: &Connection,
    r: &mut Run,
    s: &Value,
    code: String,
    cause: String,
) -> Result<()> {
    let (resource_type, resource) = resource_names(s);
    r.event(
        db,
        "TaskFailed",
        "taskFailedEventDetails",
        json!({"resourceType":resource_type,"resource":resource,"error":code,"cause":cause}),
    )?;
    if let Some(rules) = s["Retry"].as_array() {
        r.retries.resize(rules.len(), 0);
        for (i, h) in rules.iter().enumerate() {
            if matches(h, &code) {
                if r.retries[i] < h["MaxAttempts"].as_u64().unwrap_or(3) {
                    let interval = h["IntervalSeconds"].as_u64().unwrap_or(1) as f64;
                    let delay = interval
                        * h["BackoffRate"]
                            .as_f64()
                            .unwrap_or(2.0)
                            .powf(r.retries[i] as f64)
                        * 1000.0;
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
    if s["Resource"] == asl::SQS {
        ("sqs", "sendMessage")
    } else {
        ("events", "putEvents")
    }
}
fn tick(db: &Connection, r: &mut Run, s: &Value, region: &str) -> Result<Option<Call>> {
    if r.expired(db)? {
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
            let p = evaluate!(asl::parameters(s, &input, &context(r), "Parameters"));
            let encoded = evaluate!(asl::encoded(&p));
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
            r.phase = "inflight".into();
            return Ok(Some(Call {
                execution: r.arn.clone(),
                claim: r.last,
                resource: asl::string(s, "Resource")?.into(),
                parameters: p,
                machine: r.machine.clone(),
            }));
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
fn claim(app: &App) -> Result<Option<Option<Call>>> {
    let mut db = app.db.lock().unwrap();
    let tx = db.transaction()?;
    let arn:Option<String>=tx.query_row("SELECT arn FROM runs WHERE phase IN ('ready','waiting','retry','uncertain') AND due<=? ORDER BY due, rowid LIMIT 1",[now()],|r|r.get(0)).optional()?;
    let Some(arn) = arn else { return Ok(None) };
    let mut r = Run::load(&tx, &arn)?.unwrap();
    let s = definition(&tx, &r)?;
    let call = match tick(&tx, &mut r, &s, &app.cfg.region) {
        Err(e) if e.is::<crate::store::HistoryLimit>() => {
            fail(&tx, &mut r, "States.HistoryLimitExceeded", &e.to_string())?;
            None
        }
        result => result?,
    };
    r.save(&tx)?;
    tx.commit()?;
    Ok(Some(call))
}
fn complete(app: &App, call: &Call, outcome: Outcome) -> Result<()> {
    let mut db = app.db.lock().unwrap();
    let tx = db.transaction()?;
    let mut r = Run::load(&tx, &call.execution)?.unwrap();
    if r.phase != "inflight" || r.last != call.claim {
        return Ok(());
    }
    if !r.expired(&tx)? {
        match apply_outcome(&tx, &mut r, outcome) {
            Err(e) if e.is::<crate::store::HistoryLimit>() => {
                fail(&tx, &mut r, "States.HistoryLimitExceeded", &e.to_string())?
            }
            result => result?,
        }
    }
    r.save(&tx)?;
    tx.commit()?;
    Ok(())
}
fn apply_outcome(db: &Connection, r: &mut Run, outcome: Outcome) -> Result<()> {
    let s = definition(db, r)?;
    match outcome {
        Err((e, c)) => handle_failure(db, r, &s, e, c)?,
        Ok(v) if v.to_string().len() > 262144 => {
            expression_error(db, r, &s, asl::PayloadLimit.into())?
        }
        Ok(v) => {
            let (rt, op) = resource_names(&s);
            let mut detail = io("output", &v.to_string());
            detail["resourceType"] = json!(rt);
            detail["resource"] = json!(op);
            r.event(db, "TaskSucceeded", "taskSucceededEventDetails", detail)?;
            let data = asl::parameters(&s, &v, &context(r), "ResultSelector")
                .and_then(|v| asl::merge(serde_json::from_str(&r.data)?, v, s.get("ResultPath")))
                .and_then(|v| asl::select(&v, s.get("OutputPath")));
            match data {
                Ok(data) => exit_state(db, r, &s, data, s["Next"].as_str())?,
                Err(e) => expression_error(db, r, &s, e)?,
            }
        }
    }
    Ok(())
}
pub async fn worker(app: Arc<App>) -> Result<()> {
    loop {
        match claim(&app)? {
            Some(Some(call)) => {
                let result = tasks::send(&app, &call).await;
                complete(&app, &call, result)?;
            }
            Some(None) => tokio::task::yield_now().await,
            None => {
                tokio::select! {_=app.notify.notified()=>{},_=tokio::time::sleep(Duration::from_millis(25))=>{}}
            }
        }
    }
}
pub fn recover(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    let ids: Vec<String> = tx
        .prepare("SELECT arn FROM runs WHERE phase='inflight'")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for arn in ids {
        let mut r = Run::load(&tx, &arn)?.unwrap();
        r.phase = "uncertain".into();
        r.due = now();
        r.save(&tx)?;
    }
    tx.commit()?;
    Ok(())
}
