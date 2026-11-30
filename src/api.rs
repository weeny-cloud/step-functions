use crate::{
    App, Config, asl, auth, catalog,
    store::{Run, io, new_id, now, seconds},
};
use anyhow::{Result, anyhow, bail};
use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::Sha256;
use std::sync::{Arc, atomic::Ordering};
use uuid::Uuid;

#[derive(Debug)]
pub(crate) struct ApiError(pub String, pub String, pub Option<String>);
impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.1)
    }
}
impl std::error::Error for ApiError {}
pub(crate) fn err(code: impl Into<String>, message: impl Into<String>) -> anyhow::Error {
    anyhow!(ApiError(code.into(), message.into(), None))
}
pub(crate) fn validation_reason(message: impl Into<String>, reason: &'static str) -> anyhow::Error {
    anyhow!(ApiError(
        "ValidationException".into(),
        message.into(),
        Some(reason.into())
    ))
}
pub(crate) fn invalid(m: &str) -> anyhow::Error {
    err("ValidationException", m)
}
pub(crate) fn string<'a>(p: &'a Value, k: &str) -> Result<&'a str> {
    if p.get(k).is_none_or(Value::is_null) {
        bail!(invalid(&format!(
            "1 validation error detected: Value null at '{k}' failed to satisfy constraint: Member must not be null"
        )));
    }
    asl::string(p, k).map_err(|e| invalid(&e.to_string()))
}
pub(crate) fn length<'a>(p: &'a Value, key: &str, min: usize, max: usize) -> Result<&'a str> {
    let text = string(p, key)?;
    let size = text.chars().count();
    if !(min..=max).contains(&size) {
        let bound = if size < min {
            format!("greater than or equal to {min}")
        } else {
            format!("less than or equal to {max}")
        };
        bail!(invalid(&format!(
            "1 validation error detected: Value '{text}' at '{key}' failed to satisfy constraint: Member must have length {bound}"
        )));
    }
    Ok(text)
}
pub(crate) fn pagination_limit(p: &Value, max: u64, default: u64) -> Result<u64> {
    let key = "maxResults";
    let Some(value) = p.get(key) else {
        return Ok(default);
    };
    if value == 0 {
        return Ok(default);
    }
    if let Some(n) = value.as_u64().filter(|n| *n <= max) {
        return Ok(n);
    }
    if !value.is_i64() && !value.is_u64() {
        bail!(invalid("maxResults must be an integer"));
    }
    let bound = if value.as_i64().is_some_and(|n| n < 0) {
        "greater than or equal to 0".into()
    } else {
        format!("less than or equal to {max}")
    };
    bail!(invalid(&format!(
        "1 validation error detected: Value '{value}' at '{key}' failed to satisfy constraint: Member must have value {bound}"
    )));
}
pub(crate) fn encode_cursor(data: &str, mac: Hmac<Sha256>) -> String {
    URL_SAFE_NO_PAD.encode(format!(
        "{data}.{}",
        hex::encode(mac.finalize().into_bytes())
    ))
}
pub(crate) fn decode_cursor(token: &str) -> Option<String> {
    // Old v0.2 clients may be holding the signed pre-upgrade representation.
    if token.contains('.') {
        Some(token.to_owned())
    } else {
        String::from_utf8(URL_SAFE_NO_PAD.decode(token).ok()?).ok()
    }
}
pub(crate) fn name(s: &str) -> Result<()> {
    if s.is_empty()
        || s.chars().count() > 80
        || s.chars().any(|c| {
            c.is_control() || c.is_whitespace() || "<>[]{}?*\u{22}#%\\^|~\u{60}$&,;:/".contains(c)
        })
    {
        let escaped: String = s
            .chars()
            .flat_map(|c| match c {
                '\x00'..='\x1f' if !matches!(c, '\t' | '\r' | '\n') => {
                    ['^', char::from_u32(c as u32 + 64).unwrap()]
                        .into_iter()
                        .take(2)
                }
                _ => [c, '\0'].into_iter().take(1),
            })
            .collect();
        bail!(err("InvalidName", format!("Invalid Name: '{escaped}'")))
    }
    Ok(())
}
pub(crate) fn arn<'a>(cfg: &Config, p: &'a Value, k: &str, kind: &str) -> Result<&'a str> {
    let a = length(p, k, 1, 256)?;
    let rest = local_arn(cfg, a, kind)?;
    let pieces: Vec<_> = rest.split(':').collect();
    if pieces.len() != if kind == "execution" { 2 } else { 1 }
        || pieces.iter().enumerate().any(|(i, s)| {
            if kind == "execution"
                && i == 0
                && let Some((machine, label)) = s.split_once('/')
            {
                return name(machine).is_err() || name(label).is_err();
            }
            s.is_empty() || s.chars().any(|c| c.is_control() || c.is_whitespace())
        })
    {
        bail!(err("InvalidArn", format!("Invalid Arn: '{a}'")))
    }
    Ok(a)
}
pub(crate) fn local_arn<'a>(cfg: &Config, a: &'a str, kind: &str) -> Result<&'a str> {
    let invalid_arn = |reason: String| err("InvalidArn", format!("Invalid Arn: '{reason}'"));
    let mut parts = a.splitn(7, ':');
    if !matches!(
        (parts.next(), parts.next(), parts.next()),
        (Some("arn"), Some("aws"), Some("states"))
    ) {
        return Err(invalid_arn(format!("Invalid ARN prefix: {a}")));
    }
    let (Some(region), Some(account), Some(resource), Some(rest)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid_arn(format!("Invalid ARN prefix: {a}")));
    };
    if region.is_empty() || account.is_empty() || rest.is_empty() {
        return Err(invalid_arn(format!("Resource path not valid: {a}")));
    }
    if region != cfg.region {
        return Err(invalid_arn(format!(
            "Expected the ARN {a} to be within region ({}).",
            cfg.region
        )));
    }
    if resource != kind {
        return Err(invalid_arn(format!(
            "Resource type not valid in this context: {resource}"
        )));
    }
    if account != cfg.account_id {
        return Err(invalid_arn(a.to_owned()));
    }
    Ok(rest)
}
pub(crate) fn missing_execution(a: &str) -> anyhow::Error {
    err(
        "ExecutionDoesNotExist",
        format!("Execution Does Not Exist: '{a}'"),
    )
}
pub(crate) fn fields(p: &Value, allowed: &[&str]) -> Result<()> {
    if !p
        .as_object()
        .is_some_and(|o| o.keys().all(|k| allowed.contains(&k.as_str())))
    {
        bail!(invalid("unsupported or invalid request fields"))
    }
    Ok(())
}
pub(crate) fn machine(db: &Connection, arn: &str) -> Result<(String, i64)> {
    let (doc, created, deleting) = machine_record(db, arn)?;
    if deleting {
        bail!(err(
            "StateMachineDeleting",
            format!("State Machine is being deleted: '{arn}'")
        ));
    }
    Ok((doc, created))
}
pub(crate) fn machine_record(db: &Connection, arn: &str) -> Result<(String, i64, bool)> {
    let row = db
        .query_row(
            "SELECT definition,coalesce(created_override,created),coalesce(deleted,0),
            CASE WHEN deleted=1 THEN EXISTS(SELECT 1 FROM runs
                WHERE json_extract(snapshot,'$.machine')=? AND phase!='closed') ELSE 0 END
         FROM machines LEFT JOIN machine_heads ON machine=arn WHERE arn=?",
            params![arn, arn],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, bool>(3)?,
                ))
            },
        )
        .optional()?;
    if let Some((doc, created, deleted, running)) = row
        && (!deleted || running)
    {
        return Ok((doc, created, deleted));
    }
    Err(err(
        "StateMachineDoesNotExist",
        format!("State Machine Does Not Exist: '{arn}'"),
    ))
}
fn cursor_mac(cfg: &Config, arn: &str, reverse: bool, include: bool, data: &str) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(cfg.secret_key.as_bytes()).unwrap();
    mac.update(format!("history/{arn}/{reverse}/{include}/{data}").as_bytes());
    mac
}
fn history(cfg: &Config, db: &Connection, r: &Run, p: &Value) -> Result<Value> {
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
    let limit = pagination_limit(p, 1000, 100)?;
    let bad = || err("InvalidToken", "Invalid Token");
    let (after, expires) = if p.get("nextToken").is_some() {
        let token = decode_cursor(length(p, "nextToken", 1, 1024)?).ok_or_else(bad)?;
        let (data, sig) = token.split_once('.').ok_or_else(bad)?;
        let (id, expiry) = data.split_once('/').ok_or_else(bad)?;
        let expires: i64 = expiry.parse().map_err(|_| bad())?;
        if expires < now()
            || cursor_mac(cfg, &r.arn, reverse, include, data)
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
        response["nextToken"] = json!(encode_cursor(
            &data,
            cursor_mac(cfg, &r.arn, reverse, include, &data)
        ));
    }
    response["events"] = Value::Array(events);
    Ok(response)
}
pub(crate) fn execution_input(p: &Value) -> Result<&str> {
    let input = if p.get("input").is_some() {
        string(p, "input")?
    } else {
        "{}"
    };
    if input.len() > 262144 {
        bail!(err(
            "InvalidExecutionInput",
            "execution input exceeds 256 KiB"
        ));
    }
    serde_json::from_str::<Value>(input).map_err(|e| {
        err(
            "InvalidExecutionInput",
            format!(
                "Invalid State Machine Execution Input: '{}'",
                crate::diagnostics::json_error(input, &e)
            ),
        )
    })?;
    Ok(input)
}
pub(crate) fn apply(cfg: &Config, tx: &Connection, op: &str, p: &Value) -> Result<Value> {
    let result = match op {
        "CreateStateMachine" => {
            fields(
                p,
                &[
                    "name",
                    "definition",
                    "roleArn",
                    "type",
                    "publish",
                    "versionDescription",
                    "tags",
                    "loggingConfiguration",
                    "tracingConfiguration",
                    "encryptionConfiguration",
                ],
            )?;
            crate::metadata::options(p)?;
            let n = length(p, "name", 1, 80)?;
            name(n)?;
            let kind = p
                .get("type")
                .map(|_| string(p, "type"))
                .transpose()?
                .unwrap_or("STANDARD");
            if !matches!(kind, "STANDARD" | "EXPRESS") {
                bail!(invalid("invalid state machine type"));
            }
            let role = length(p, "roleArn", 1, 256)?;
            if role != cfg.role_arn {
                bail!(err("AccessDeniedException", "role is not bound"))
            }
            let raw = string(p, "definition")?;
            catalog::definition_for(raw, kind)?;
            let a = format!(
                "arn:aws:states:{}:{}:stateMachine:{n}",
                cfg.region, cfg.account_id
            );
            let existed = match machine(tx, &a) {
                Ok(_) => true,
                Err(e)
                    if e.downcast_ref::<ApiError>()
                        .is_some_and(|e| e.0 == "StateMachineDoesNotExist") =>
                {
                    false
                }
                Err(e) => return Err(e),
            };
            if existed && crate::express::machine_type(tx, &a)? != kind {
                bail!(err(
                    "StateMachineAlreadyExists",
                    "state machine already exists with different type"
                ));
            }
            let date = catalog::create(cfg, tx, &a, raw)?;
            crate::tags::create(tx, &a, p.get("tags"), existed)?;
            if kind == "EXPRESS" {
                tx.execute(
                    "INSERT INTO express_machines VALUES(?) ON CONFLICT DO NOTHING",
                    [&a],
                )?;
            } else {
                tx.execute("DELETE FROM express_machines WHERE machine=?", [&a])?;
            }
            let mut result = json!({"stateMachineArn":a,"creationDate":seconds(date)});
            if let Some(version) = catalog::publish_created(tx, &a, raw, p)? {
                result["stateMachineVersionArn"] = json!(version);
            }
            result
        }
        "DescribeStateMachine" => {
            fields(p, &["stateMachineArn", "includedData"])?;
            let requested = length(p, "stateMachineArn", 1, 256)?;
            let target = catalog::describe(cfg, tx, requested)?;
            let a = &target.machine;
            let (raw, date) = (&target.definition, target.created);
            let mut response = json!({"stateMachineArn":requested,"name":a.rsplit(':').next(),"definition":raw,"roleArn":cfg.role_arn,"type":crate::express::machine_type(tx,a)?,"status":if target.deleting { "DELETING" } else { "ACTIVE" },"creationDate":seconds(date),"loggingConfiguration":{"level":"OFF","includeExecutionData":false},"tracingConfiguration":{"enabled":false},"encryptionConfiguration":{"type":"AWS_OWNED_KEY"}});
            if let Some(version) = &target.version
                && let Some(description) = catalog::version_description(tx, a, version)?
            {
                response["description"] = json!(description);
            }
            if let Some(revision) = target.revision {
                response["revisionId"] = json!(revision);
            }
            if crate::metadata::metadata_only(p)? {
                response.as_object_mut().unwrap().remove("definition");
            } else {
                let document = serde_json::from_str(raw)?;
                let references = crate::query::variable_references(&document);
                if !references.is_empty() {
                    response["variableReferences"] = json!(references);
                }
            }
            response
        }
        "StartExecution" => {
            fields(p, &["stateMachineArn", "name", "input", "traceHeader"])?;
            let trace_header = crate::metadata::trace(p)?.map(str::to_owned);
            let target = catalog::resolve(cfg, tx, length(p, "stateMachineArn", 1, 256)?, true)?;
            let a = target.machine.as_str();
            let raw = &target.definition;
            if crate::express::machine_type(tx, a)? == "EXPRESS" {
                bail!(err(
                    "StateMachineTypeNotSupported",
                    "Express workflows require StartSyncExecution on this endpoint"
                ));
            }
            let n = match p.get("name") {
                None => new_id().to_string(),
                Some(_) => length(p, "name", 1, 80)?.into(),
            };
            name(&n)?;
            let input = execution_input(p)?;
            let execution = format!("{}:{n}", a.replacen(":stateMachine:", ":execution:", 1));
            let mut date = now();
            let old = Run::load(tx, &execution)?;
            if let Some(old) = old.filter(|r| {
                (!crate::store::standard_runtime() || r.belongs_to_machine(target.created))
                    && r.stop.is_none_or(|t| t > date - 90 * 86400000i64)
            }) {
                if old.status != "RUNNING" || old.input != input {
                    bail!(err(
                        "ExecutionAlreadyExists",
                        format!("Execution Already Exists: '{execution}'")
                    ))
                }
                date = old.start;
            } else {
                crate::fanout::delete_descendants(tx, &execution)?;
                tx.execute("DELETE FROM runs WHERE arn=?", [&execution])?;
                let def: Value = serde_json::from_str(raw)?;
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
                    revision: target.revision,
                    version: target.version,
                    alias: target.alias,
                    redrive_count: 0,
                    redrive_date: None,
                    callback: None,
                    task_deadline: None,
                    branch: None,
                    fanout: None,
                    map_run: None,
                    deadline_ms: None,
                    ephemeral: false,
                    trace_header,
                    entered: None,
                    machine_created: crate::store::standard_runtime().then_some(target.created),
                    variables: Default::default(),
                };
                r.restart_deadline(&def, date, None);
                r.save(tx)?;
                let mut body = io("input", input);
                body["roleArn"] = json!(cfg.role_arn);
                r.event(tx, "ExecutionStarted", "executionStartedEventDetails", body)?;
                r.save(tx)?;
            }
            json!({"executionArn":execution,"startDate":seconds(date)})
        }
        "GetExecutionHistory" | "DescribeExecution" | "StopExecution" => {
            let a = arn(cfg, p, "executionArn", "execution")?;
            let mut r = Run::load_current(tx, a)?.ok_or_else(|| {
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
                        crate::fanout::cancel(tx, &r.arn)?;
                        r.close(
                            tx,
                            "ABORTED",
                            p["error"].as_str().map(String::from),
                            p["cause"].as_str().map(String::from),
                        )?;
                        r.save(tx)?;
                    }
                    json!({"stopDate":seconds(r.stop.unwrap())})
                }
                "GetExecutionHistory" => history(cfg, tx, &r, p)?,
                _ => {
                    fields(p, &["executionArn", "includedData"])?;
                    let metadata_only = crate::metadata::metadata_only(p)?;
                    let mut v = json!({"executionArn":a,"stateMachineArn":r.machine,"name":r.name,"status":r.status,"startDate":seconds(r.start),"input":r.input,"inputDetails":{"included":true},"redriveCount":r.redrive_count});
                    if metadata_only {
                        v.as_object_mut().unwrap().remove("input");
                        v.as_object_mut().unwrap().remove("inputDetails");
                    }
                    if let Some(header) = &r.trace_header {
                        v["traceHeader"] = json!(header);
                    }
                    if let Some(map) = &r.map_run {
                        v["mapRunArn"] = json!(map);
                    }
                    if let Some(a) = &r.version {
                        v["stateMachineVersionArn"] = json!(a);
                    }
                    if let Some(a) = &r.alias {
                        v["stateMachineAliasArn"] = json!(a);
                    }
                    if let Some(t) = r.redrive_date {
                        v["redriveDate"] = json!(seconds(t));
                    }
                    if let Some(reason) = crate::lifecycle::not_redrivable(tx, &r, now())? {
                        v["redriveStatus"] = json!("NOT_REDRIVABLE");
                        v["redriveStatusReason"] = json!(reason);
                    } else {
                        v["redriveStatus"] = json!("REDRIVABLE");
                    }
                    if let Some(t) = r.stop {
                        v["stopDate"] = json!(seconds(t));
                    }
                    if r.status == "SUCCEEDED" && !metadata_only {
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
        "RedriveExecution" => crate::lifecycle::redrive(cfg, tx, p)?,
        "SendTaskSuccess" | "SendTaskFailure" | "SendTaskHeartbeat" => {
            crate::lifecycle::callback(tx, op, p)?
        }
        "CreateActivity" | "DeleteActivity" | "DescribeActivity" | "ListActivities"
        | "GetActivityTask" => crate::activity::apply(cfg, tx, op, p)?,
        "ListTagsForResource" | "TagResource" | "UntagResource" => {
            crate::tags::apply(cfg, tx, op, p)?
        }
        "DescribeMapRun" | "ListMapRuns" | "UpdateMapRun" => crate::map_run::apply(cfg, tx, op, p)?,
        _ => catalog::apply(cfg, tx, op, p)?,
    };
    Ok(result)
}
fn writes(op: &str) -> bool {
    matches!(
        op,
        "CreateStateMachine"
            | "UpdateStateMachine"
            | "DeleteStateMachine"
            | "StartExecution"
            | "StopExecution"
            | "RedriveExecution"
            | "PublishStateMachineVersion"
            | "DeleteStateMachineVersion"
            | "CreateStateMachineAlias"
            | "UpdateStateMachineAlias"
            | "DeleteStateMachineAlias"
            | "SendTaskSuccess"
            | "SendTaskFailure"
            | "SendTaskHeartbeat"
            | "UpdateMapRun"
            | "TagResource"
            | "UntagResource"
            | "CreateActivity"
            | "DeleteActivity"
            | "GetActivityTask"
    )
}

pub(crate) fn unavailable() -> anyhow::Error {
    err(
        "ServiceUnavailable",
        "workflow leader with quorum is unavailable",
    )
}
async fn dispatch(app: &App, op: &str, p: Value) -> Result<Value> {
    match op {
        "GetActivityTask" => crate::activity::poll(app, p).await,
        "TestState" => crate::state_test::test(app, p).await,
        "StartSyncExecution" => crate::express::start(app, p).await,
        _ => dispatch_one(app, op, p).await,
    }
}
pub(crate) async fn dispatch_one(app: &App, op: &str, p: Value) -> Result<Value> {
    let mutating = writes(op);
    let result = if let Some(cluster) = &app.cluster {
        if cluster.term().is_none() {
            return Err(unavailable());
        }
        if mutating {
            let answer = tokio::time::timeout(
                std::time::Duration::from_secs(4),
                cluster.submit(crate::cluster::Action::Api {
                    operation: op.to_owned(),
                    payload: p,
                }),
            )
            .await
            .map_err(|_| unavailable())?
            .map_err(|e| {
                eprintln!("workflow write unavailable: {e:#}");
                unavailable()
            })?;
            match answer {
                crate::cluster::Answer::Api(value) => value,
                crate::cluster::Answer::Rejected(code, message, reason) => {
                    return Err(anyhow!(ApiError(code, message, reason)));
                }
                _ => return Err(unavailable()),
            }
        } else {
            if !cluster.ready().await {
                return Err(unavailable());
            }
            apply(&app.cfg, &app.db.lock().unwrap(), op, &p)?
        }
    } else {
        let mut db = app.db.lock().unwrap();
        let tx = db.transaction()?;
        let value = apply(&app.cfg, &tx, op, &p)?;
        tx.commit()?;
        value
    };
    if mutating {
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
    app.requests.fetch_add(1, Ordering::Relaxed);
    let result = async {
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
            serde_json::from_slice(&body).map_err(|_| invalid("invalid JSON"))?,
        )
        .await
    }
    .await;
    if result.is_err() {
        app.request_errors.fetch_add(1, Ordering::Relaxed);
    }
    let (status, v) = match result {
        Ok(v) => (StatusCode::OK, v),
        Err(e) => match e.downcast_ref::<ApiError>() {
            Some(ApiError(code, message, reason)) => (
                if matches!(
                    code.as_str(),
                    "InvalidSignatureException" | "AccessDeniedException"
                ) {
                    StatusCode::FORBIDDEN
                } else if code == "ServiceUnavailable" {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::BAD_REQUEST
                },
                {
                    let qualified = match code.as_str() {
                        "ValidationException"
                            if message.contains("failed to satisfy constraint") =>
                        {
                            format!("com.amazon.coral.validate#{code}")
                        }
                        "InvalidArn"
                        | "InvalidName"
                        | "InvalidDefinition"
                        | "InvalidExecutionInput"
                        | "InvalidOutput"
                        | "InvalidToken"
                        | "InvalidLoggingConfiguration"
                        | "InvalidEncryptionConfiguration"
                        | "ResourceNotFound"
                        | "ConflictException"
                        | "ActivityDoesNotExist"
                        | "ActivityAlreadyExists"
                        | "StateMachineDoesNotExist"
                        | "StateMachineAlreadyExists"
                        | "StateMachineDeleting"
                        | "StateMachineTypeNotSupported"
                        | "ExecutionDoesNotExist"
                        | "ExecutionAlreadyExists"
                        | "ExecutionNotRedrivable"
                        | "TaskTimedOut"
                        | "TaskDoesNotExist"
                        | "MissingRequiredParameter"
                        | "TooManyTags"
                        | "ValidationException"
                        | "ServiceQuotaExceededException" => {
                            format!("com.amazonaws.swf.service.v2.model#{code}")
                        }
                        _ => code.clone(),
                    };
                    let mut body = json!({"__type":qualified,"message":message});
                    if let Some(reason) = reason {
                        body["reason"] = json!(reason);
                    }
                    body
                },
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
