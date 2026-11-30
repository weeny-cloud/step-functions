use crate::{
    Config,
    api::{arn, err, fields, invalid, missing_execution, string},
    engine, fanout,
    store::{Run, now, seconds, token_digest},
};
use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

const REDRIVE_WINDOW: i64 = 14 * 86_400_000;
const TOKEN_WINDOW: i64 = 15 * 60_000;
const HISTORY_RETENTION: i64 = 90 * 86_400_000;

pub fn not_redrivable(db: &Connection, run: &Run, time: i64) -> Result<Option<String>> {
    let standard_runtime = crate::store::standard_runtime();
    if standard_runtime {
        let deleting = db
            .query_row(
                "SELECT deleted FROM machine_heads WHERE machine=?",
                [&run.machine],
                |r| r.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false);
        if deleting {
            return Ok(Some("State machine is in DELETING status".into()));
        }
    }
    if matches!(run.status.as_str(), "RUNNING" | "SUCCEEDED") {
        return Ok(Some(format!(
            "Execution is {} and cannot be redriven",
            run.status
        )));
    }
    if run.error.as_deref() == Some("States.Runtime") {
        return Ok(Some("Unrecoverable workflow runtime error".into()));
    }
    if run.map_run.is_some() {
        return Ok(Some(
            "Redrive the parent execution to resume this Map Run child".into(),
        ));
    }
    if !standard_runtime && run.deadline() <= time {
        return Ok(Some(
            "Execution has exceeded the maximum execution time".into(),
        ));
    }
    if standard_runtime && run.maximum_deadline() <= time {
        return Ok(Some("Execution has exceeded the max execution time".into()));
    }
    if run.stop.is_none_or(|t| t <= time - REDRIVE_WINDOW) {
        return Ok(Some("Execution redrivable period exceeded".into()));
    }
    if run.last >= 24999 {
        return Ok(Some("Execution history event limit exceeded".into()));
    }
    Ok(None)
}

pub fn redrive(cfg: &Config, db: &Connection, p: &Value) -> Result<Value> {
    fields(p, &["executionArn", "clientToken"])?;
    let arn = arn(cfg, p, "executionArn", "execution")?;
    let mut run = Run::load_current(db, arn)?.ok_or_else(|| missing_execution(arn))?;
    let token = p
        .get("clientToken")
        .map(|_| string(p, "clientToken"))
        .transpose()?;
    let time = now();
    if let Some(token) = token {
        if !(1..=64).contains(&token.chars().count()) {
            bail!(invalid("clientToken requires 1 to 64 characters"));
        }
        let found: Option<i64> = db
            .query_row(
                "SELECT time FROM redrive_tokens WHERE execution=? AND token=? AND time>?",
                params![arn, token, time - TOKEN_WINDOW],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(found) = found {
            return Ok(json!({"redriveDate":seconds(found)}));
        }
    }
    if let Some(reason) = not_redrivable(db, &run, time)? {
        bail!(err(
            "ExecutionNotRedrivable",
            format!("Execution {arn} invalid for redrive as: {reason}")
        ));
    }
    let failed = run.status == "FAILED";
    run.clear_task(db)?;
    run.status = "RUNNING".into();
    run.stop = None;
    run.error = None;
    run.cause = None;
    let def: Value = serde_json::from_str(&run.definition(db)?)?;
    run.phase = if run.fanout.is_some() {
        "join"
    } else if def["States"][&run.state]["Type"] == "Fail" && failed {
        "retry"
    } else {
        "ready"
    }
    .into();
    if crate::store::standard_runtime() {
        run.restart_deadline(&def, time, None);
    }
    fanout::resume(db, &run, &def, time)?;
    run.due = time;
    run.retries.clear();
    run.redrive_count += 1;
    run.redrive_date = Some(time);
    run.event_at(
        db,
        "ExecutionRedriven",
        "executionRedrivenEventDetails",
        json!({"redriveCount":run.redrive_count}),
        time,
    )?;
    run.save(db)?;
    if let Some(token) = token {
        db.execute("INSERT INTO redrive_tokens VALUES(?,?,?) ON CONFLICT(execution,token) DO UPDATE SET time=excluded.time",params![arn,token,time])?;
        db.execute("DELETE FROM redrive_tokens WHERE execution=? AND token NOT IN
            (SELECT token FROM redrive_tokens WHERE execution=? AND time>? ORDER BY time DESC,token DESC LIMIT 10)",
            params![arn,arn,time-TOKEN_WINDOW])?;
    }
    Ok(json!({"redriveDate":seconds(time)}))
}

fn task_timed_out(activity: Option<&str>) -> anyhow::Error {
    err(
        "TaskTimedOut",
        activity.map_or_else(
            || "Task Timed Out".into(),
            |activity| format!("Task Timed Out: '{activity}'"),
        ),
    )
}

pub fn callback(db: &Connection, op: &str, p: &Value) -> Result<Value> {
    fields(
        p,
        match op {
            "SendTaskSuccess" => &["taskToken", "output"],
            "SendTaskFailure" => &["taskToken", "error", "cause"],
            _ => &["taskToken"],
        },
    )?;
    let token = string(p, "taskToken")?;
    let length = token.chars().count();
    if !(1..=2048).contains(&length) {
        let (value, bound) = if length == 0 {
            ("Value".to_owned(), "greater than or equal to 1")
        } else {
            (format!("Value '{token}'"), "less than or equal to 2048")
        };
        bail!(invalid(&format!(
            "1 validation error detected: {value} at 'taskToken' failed to satisfy constraint: Member must have length {bound}"
        )));
    }
    let execution: Option<String> = db
        .query_row(
            "SELECT execution FROM task_tokens WHERE token=?",
            [token],
            |r| r.get(0),
        )
        .optional()?;
    let Some(execution) = execution else {
        let closed = db
            .query_row(
                "SELECT activity,deleted FROM closed_task_tokens WHERE digest=?",
                [token_digest(token)],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, bool>(1)?)),
            )
            .optional()?;
        return Err(match closed {
            Some((Some(activity), true)) => err(
                "TaskDoesNotExist",
                format!("Activity Does Not Exist: '{activity}'"),
            ),
            Some((activity, _)) => task_timed_out(activity.as_deref()),
            None => err("InvalidToken", "Invalid Token: 'Invalid token'"),
        });
    };
    let mut run = Run::load(db, &execution)?
        .ok_or_else(|| err("TaskDoesNotExist", "task token is unavailable"))?;
    let callback = run
        .callback
        .as_mut()
        .ok_or_else(|| err("TaskDoesNotExist", "task token is unavailable"))?;
    let time = now();
    if callback.due() <= time {
        let activity = db
            .query_row(
                "SELECT activity FROM activity_tasks WHERE execution=?",
                [&execution],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        return Err(task_timed_out(activity.as_deref()));
    }
    match op {
        "SendTaskHeartbeat" => {
            callback.heartbeat_due = callback.heartbeat_ms.map(|ms| time.saturating_add(ms));
            if run.phase == "callback" {
                run.due = callback.due();
            }
        }
        "SendTaskSuccess" => {
            let output = string(p, "output")?;
            if output.len() > 262144 {
                bail!(err("InvalidOutput", "output exceeds 256 KiB"));
            }
            let output = serde_json::from_str(output).map_err(|_| {
                err(
                    "InvalidOutput",
                    format!("Invalid Output: '{output}' is not valid JSON."),
                )
            })?;
            engine::finish_task(db, &mut run, Ok(output))?;
        }
        _ => {
            let mut details = ["States.TaskFailed".to_owned(), String::new()];
            for (i, key, max) in [(0, "error", 256), (1, "cause", 32768)] {
                if p.get(key).is_some() {
                    let v = string(p, key)?;
                    if v.chars().count() > max {
                        bail!(invalid("task failure detail too long"));
                    }
                    details[i] = v.to_owned();
                }
            }
            let [error, cause] = details;
            engine::finish_task(db, &mut run, Err((error, cause)))?;
        }
    }
    run.save(db)?;
    Ok(json!({}))
}

pub fn needs_prune(db: &Connection) -> Result<bool> {
    Ok(db.prepare_cached("SELECT EXISTS (SELECT 1 FROM runs WHERE phase='closed' AND json_extract(snapshot,'$.branch') IS NULL AND json_extract(snapshot,'$.stop')<=?)")?
        .query_row([now() - HISTORY_RETENTION], |row| row.get(0))?)
}

pub fn prune(db: &Connection) -> Result<usize> {
    let ids = db.prepare("SELECT arn FROM runs WHERE phase='closed' AND json_extract(snapshot,'$.branch') IS NULL AND json_extract(snapshot,'$.stop')<=? ORDER BY json_extract(snapshot,'$.stop'),arn LIMIT 32")?
        .query_map([now() - HISTORY_RETENTION], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for id in &ids {
        fanout::delete_descendants(db, id)?;
        db.execute("DELETE FROM runs WHERE arn=?", [id])?;
    }
    Ok(ids.len())
}
