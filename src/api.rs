use crate::{
    App, asl, auth,
    store::{Run, io, now, seconds},
};
use anyhow::{Result, anyhow, bail};
use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::Sha256;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug)]
struct ApiError(&'static str, String);
impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.1)
    }
}
impl std::error::Error for ApiError {}
fn err(code: &'static str, message: impl Into<String>) -> anyhow::Error {
    anyhow!(ApiError(code, message.into()))
}
fn invalid(m: &str) -> anyhow::Error {
    err("ValidationException", m)
}
fn string<'a>(p: &'a Value, k: &str) -> Result<&'a str> {
    asl::string(p, k).map_err(|e| invalid(&e.to_string()))
}
fn name(s: &str) -> Result<()> {
    if s.is_empty()
        || s.chars().count() > 80
        || s.chars().any(|c| {
            c.is_control() || c.is_whitespace() || "<>[]{}?*\u{22}#%\\^|~\u{60}$&,;:/".contains(c)
        })
    {
        bail!(err("InvalidName", "invalid resource name"))
    }
    Ok(())
}
fn arn<'a>(app: &App, p: &'a Value, k: &str, kind: &str) -> Result<&'a str> {
    let a = string(p, k)?;
    let prefix = format!(
        "arn:aws:states:{}:{}:{kind}:",
        app.cfg.region, app.cfg.account_id
    );
    let pieces: Vec<_> = a.strip_prefix(&prefix).unwrap_or("").split(':').collect();
    if pieces.len() != if kind == "execution" { 2 } else { 1 }
        || pieces.iter().any(|s| name(s).is_err())
    {
        bail!(err("InvalidArn", format!("Invalid Arn: '{a}'")))
    }
    Ok(a)
}
fn fields(p: &Value, allowed: &[&str]) -> Result<()> {
    if !p
        .as_object()
        .is_some_and(|o| o.keys().all(|k| allowed.contains(&k.as_str())))
    {
        bail!(invalid("unsupported or invalid request fields"))
    }
    Ok(())
}
fn machine(db: &Connection, arn: &str) -> Result<(String, i64)> {
    db.query_row(
        "SELECT definition,created FROM machines WHERE arn=?",
        [arn],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()?
    .ok_or_else(|| {
        err(
            "StateMachineDoesNotExist",
            format!("State Machine Does Not Exist: '{arn}'"),
        )
    })
}
fn cursor_mac(app: &App, arn: &str, reverse: bool, include: bool, data: &str) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(app.cfg.secret_key.as_bytes()).unwrap();
    mac.update(format!("history/{arn}/{reverse}/{include}/{data}").as_bytes());
    mac
}
fn history(app: &App, db: &Connection, r: &Run, p: &Value) -> Result<Value> {
    fields(
        p,
        &[
            "executionArn",
            "maxResults",
            "reverseOrder",
            "includeExecutionData",
            "nextToken",
        ],
    )?;
    let flag = |k: &str, default| {
        p.get(k).map_or(Ok(default), |v| {
            v.as_bool().ok_or_else(|| invalid("expected boolean"))
        })
    };
    let reverse = flag("reverseOrder", false)?;
    let include = flag("includeExecutionData", true)?;
    let limit = match p.get("maxResults") {
        None => 100,
        Some(v) => match v.as_u64() {
            Some(0) => 100,
            Some(n @ 1..=1000) => n,
            _ if v.is_i64() || v.is_u64() => {
                let bound = if v.as_i64().is_some_and(|n| n < 0) {
                    "greater than or equal to 0"
                } else {
                    "less than or equal to 1000"
                };
                bail!(invalid(&format!(
                    "1 validation error detected: Value '{v}' at 'maxResults' failed to satisfy constraint: Member must have value {bound}"
                )))
            }
            _ => bail!(invalid("maxResults must be an integer")),
        },
    };
    let bad = || err("InvalidToken", "invalid or expired history token");
    let (after, expires) = if let Some(token) = p.get("nextToken") {
        let (data, sig) = token
            .as_str()
            .and_then(|s| s.split_once('.'))
            .ok_or_else(bad)?;
        let (id, expiry) = data.split_once('/').ok_or_else(bad)?;
        let expires: i64 = expiry.parse().map_err(|_| bad())?;
        if expires < now()
            || cursor_mac(app, &r.arn, reverse, include, data)
                .verify_slice(&hex::decode(sig).map_err(|_| bad())?)
                .is_err()
        {
            bail!(bad())
        }
        (id.parse::<i64>().map_err(|_| bad())?, expires)
    } else {
        (if reverse { i64::MAX } else { 0 }, now() + 86400000)
    };
    let sql = if reverse {
        "SELECT event FROM history WHERE arn=? AND id<? ORDER BY id DESC LIMIT ?"
    } else {
        "SELECT event FROM history WHERE arn=? AND id>? ORDER BY id LIMIT ?"
    };
    let mut stmt = db.prepare(sql)?;
    let mut events = Vec::new();
    let mut bytes = 0usize;
    let mut more = false;
    for raw in stmt.query_map(params![r.arn, after, limit + 1], |r| r.get::<_, String>(0))? {
        let raw = raw?;
        if !events.is_empty() && (events.len() >= limit as usize || bytes + raw.len() > 1024 * 1024)
        {
            more = true;
            break;
        }
        bytes += raw.len();
        let mut e: Value = serde_json::from_str(&raw)?;
        if !include {
            for detail in e
                .as_object_mut()
                .unwrap()
                .values_mut()
                .filter_map(Value::as_object_mut)
            {
                for k in [
                    "input",
                    "inputDetails",
                    "output",
                    "outputDetails",
                    "parameters",
                ] {
                    detail.remove(k);
                }
            }
        }
        events.push(e);
    }
    let mut response = json!({});
    if more {
        let data = format!("{}/{expires}", events.last().unwrap()["id"]);
        response["nextToken"] = json!(format!(
            "{data}.{}",
            hex::encode(
                cursor_mac(app, &r.arn, reverse, include, &data)
                    .finalize()
                    .into_bytes()
            )
        ));
    }
    response["events"] = Value::Array(events);
    Ok(response)
}
fn dispatch(app: &App, op: &str, p: &Value) -> Result<Value> {
    let mut db = app.db.lock().unwrap();
    let tx = db.transaction()?;
    let result = match op {
        "CreateStateMachine" => {
            fields(p, &["name", "definition", "roleArn", "type"])?;
            let n = string(p, "name")?;
            name(n)?;
            if p.get("type").is_some_and(|v| v != "STANDARD") {
                bail!(err(
                    "StateMachineTypeNotSupported",
                    "only STANDARD is supported"
                ))
            }
            let role = string(p, "roleArn")?;
            if role != app.cfg.role_arn {
                bail!(err("AccessDeniedException", "role is not bound"))
            }
            let raw = string(p, "definition")?;
            if raw.len() > 1048576 {
                bail!(err("InvalidDefinition", "definition exceeds 1 MiB"))
            }
            let d: Value =
                serde_json::from_str(raw).map_err(|e| err("InvalidDefinition", e.to_string()))?;
            asl::validate(&d).map_err(|e| err("InvalidDefinition", e.to_string()))?;
            let a = format!(
                "arn:aws:states:{}:{}:stateMachine:{n}",
                app.cfg.region, app.cfg.account_id
            );
            tx.execute(
                "INSERT INTO machines VALUES(?,?,?) ON CONFLICT(arn) DO NOTHING",
                params![a, raw, now()],
            )?;
            let (old, date) = machine(&tx, &a)?;
            if old != raw {
                bail!(err(
                    "StateMachineAlreadyExists",
                    format!("State Machine Already Exists: '{a}'")
                ))
            }
            json!({"stateMachineArn":a,"creationDate":seconds(date)})
        }
        "DescribeStateMachine" => {
            fields(p, &["stateMachineArn"])?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            let (raw, date) = machine(&tx, a)?;
            json!({"stateMachineArn":a,"name":a.rsplit(':').next(),"definition":raw,"roleArn":app.cfg.role_arn,"type":"STANDARD","status":"ACTIVE","creationDate":seconds(date),"loggingConfiguration":{"level":"OFF","includeExecutionData":false},"tracingConfiguration":{"enabled":false},"encryptionConfiguration":{"type":"AWS_OWNED_KEY"}})
        }
        "StartExecution" => {
            fields(p, &["stateMachineArn", "name", "input"])?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            let (raw, _) = machine(&tx, a)?;
            let n = match p.get("name") {
                None => Uuid::new_v4().to_string(),
                Some(_) => string(p, "name")?.into(),
            };
            name(&n)?;
            let input = match p.get("input") {
                None => "{}",
                Some(_) => string(p, "input")?,
            };
            if input.len() > 262144 || serde_json::from_str::<Value>(input).is_err() {
                bail!(err("InvalidExecutionInput", "expected JSON up to 256 KiB"))
            }
            let execution = format!("{}:{n}", a.replacen(":stateMachine:", ":execution:", 1));
            let mut date = now();
            let old = Run::load(&tx, &execution)?;
            if let Some(old) = old.filter(|r| r.stop.is_none_or(|t| t > date - 90 * 86400000i64)) {
                if old.status != "RUNNING" || old.input != input {
                    bail!(err(
                        "ExecutionAlreadyExists",
                        format!("Execution Already Exists: '{execution}'")
                    ))
                }
                date = old.start;
            } else {
                tx.execute("DELETE FROM runs WHERE arn=?", [&execution])?;
                let def: Value = serde_json::from_str(&raw)?;
                let mut r = Run {
                    arn: execution.clone(),
                    machine: a.into(),
                    name: n,
                    input: input.into(),
                    state: asl::string(&def, "StartAt")?.into(),
                    data: input.into(),
                    status: "RUNNING".into(),
                    start: date,
                    stop: None,
                    error: None,
                    cause: None,
                    phase: "ready".into(),
                    due: date,
                    retries: vec![],
                    last: 0,
                };
                r.save(&tx)?;
                let mut body = io("input", input);
                body["roleArn"] = json!(app.cfg.role_arn);
                r.event(
                    &tx,
                    "ExecutionStarted",
                    "executionStartedEventDetails",
                    body,
                )?;
                r.save(&tx)?;
            }
            json!({"executionArn":execution,"startDate":seconds(date)})
        }
        "GetExecutionHistory" | "DescribeExecution" | "StopExecution" => {
            let a = arn(app, p, "executionArn", "execution")?;
            let mut r = Run::load(&tx, a)?.ok_or_else(|| {
                err(
                    "ExecutionDoesNotExist",
                    format!("Execution Does Not Exist: '{a}'"),
                )
            })?;
            match op {
                "StopExecution" => {
                    fields(p, &["executionArn", "error", "cause"])?;
                    for (k, max) in [("error", 256), ("cause", 32768)] {
                        if p.get(k).is_some() && string(p, k)?.chars().count() > max {
                            bail!(invalid("stop detail too long"))
                        }
                    }
                    if r.stop.is_none() {
                        r.close(
                            &tx,
                            "ABORTED",
                            p["error"].as_str().map(String::from),
                            p["cause"].as_str().map(String::from),
                        )?;
                        r.save(&tx)?;
                    }
                    json!({"stopDate":seconds(r.stop.unwrap())})
                }
                "GetExecutionHistory" => history(app, &tx, &r, p)?,
                _ => {
                    fields(p, &["executionArn"])?;
                    let mut v = json!({"executionArn":a,"stateMachineArn":r.machine,"name":r.name,"status":r.status,"startDate":seconds(r.start),"input":r.input,"inputDetails":{"included":true},"redriveCount":0});
                    v["redriveStatus"] = json!("NOT_REDRIVABLE");
                    v["redriveStatusReason"] =
                        if matches!(r.status.as_str(), "RUNNING" | "SUCCEEDED") {
                            json!(format!("Execution is {} and cannot be redriven", r.status))
                        } else {
                            json!("Redrive is unavailable on this endpoint")
                        };
                    if let Some(t) = r.stop {
                        v["stopDate"] = json!(seconds(t));
                    }
                    if r.status == "SUCCEEDED" {
                        v["output"] = json!(r.data);
                        v["outputDetails"] = json!({"included":true});
                    }
                    if matches!(r.status.as_str(), "FAILED" | "ABORTED" | "TIMED_OUT") {
                        if let Some(e) = r.error {
                            v["error"] = json!(e)
                        }
                        if let Some(c) = r.cause {
                            v["cause"] = json!(c)
                        }
                    }
                    v
                }
            }
        }
        _ => bail!(err("UnknownOperationException", "unsupported operation")),
    };
    tx.commit()?;
    if op == "StartExecution" {
        app.notify.notify_one();
    }
    Ok(result)
}
pub async fn request(
    State(app): State<Arc<App>>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let result = (|| {
        if auth::verify(&Method::POST, &uri, &headers, &body, &app.cfg.region, |k| {
            (k == app.cfg.access_key).then_some(app.cfg.secret_key.as_str())
        })
        .is_none()
        {
            bail!(err(
                "InvalidSignatureException",
                "invalid request signature"
            ))
        }
        let op = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("AWSStepFunctions."))
            .ok_or_else(|| invalid("invalid X-Amz-Target"))?;
        dispatch(
            &app,
            op,
            &serde_json::from_slice(&body).map_err(|_| invalid("invalid JSON"))?,
        )
    })();
    let (status, v) = match result {
        Ok(v) => (StatusCode::OK, v),
        Err(e) => match e.downcast_ref::<ApiError>() {
            Some(ApiError(code, message)) => (
                if matches!(*code, "InvalidSignatureException" | "AccessDeniedException") {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::BAD_REQUEST
                },
                json!({"__type":code,"message":message}),
            ),
            None => {
                eprintln!("storage error: {e:#}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"__type":"InternalFailure","message":"storage operation failed"}),
                )
            }
        },
    };
    (
        status,
        [
            ("content-type", "application/x-amz-json-1.0"),
            ("x-amzn-requestid", &Uuid::new_v4().to_string()),
        ],
        Json(v),
    )
        .into_response()
}
