use crate::{
    App, Config,
    api::{arn, err, fields, invalid, string},
    catalog::list_page,
    store::{Callback, Run, new_task_token, now, retire_task_token, seconds},
};
use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;

pub fn resource(value: &str) -> bool {
    let parts: Vec<_> = value.split(':').collect();
    matches!(parts.as_slice(), ["arn", "aws", "states", region, account, "activity", name]
        if !region.is_empty() && account.len()==12 && account.bytes().all(|v|v.is_ascii_digit())
          && crate::api::name(name).is_ok())
}

pub fn exists(db: &Connection, activity: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM activities WHERE arn=?)",
        [activity],
        |r| r.get(0),
    )?)
}

pub fn missing(activity: &str) -> anyhow::Error {
    err(
        "ActivityDoesNotExist",
        format!("Activity Does Not Exist: '{activity}'"),
    )
}

pub fn schedule(
    db: &Connection,
    run: &mut Run,
    activity: &str,
    input: String,
    timeout: Option<i64>,
    heartbeat: Option<i64>,
) -> Result<()> {
    run.event(
        db,
        "ActivityScheduled",
        "activityScheduledEventDetails",
        json!({
            "resource":activity, "input":input, "inputDetails":{"truncated":false},
            "timeoutInSeconds":timeout.map(|s|s/1000).unwrap_or(31_536_000),
            "heartbeatInSeconds":heartbeat.map(|s|s/1000).unwrap_or(31_536_000),
        }),
    )?;
    let due = run.deadline();
    db.execute(
        "INSERT INTO activity_tasks VALUES(?,?,?,?,?,?)",
        params![run.arn, activity, input, timeout, heartbeat, now()],
    )?;
    run.phase = "activity".into();
    run.due = due;
    Ok(())
}

fn poll_params<'a>(cfg: &Config, p: &'a Value) -> Result<(&'a str, Option<&'a str>)> {
    fields(p, &["activityArn", "workerName"])?;
    let a = arn(cfg, p, "activityArn", "activity")?;
    let worker = p
        .get("workerName")
        .map(|_| string(p, "workerName"))
        .transpose()?;
    if worker.is_some_and(|n| n.is_empty() || n.chars().count() > 80) {
        bail!(invalid("workerName must contain 1 through 80 characters"));
    }
    Ok((a, worker))
}

pub async fn poll(app: &App, p: Value) -> Result<Value> {
    let (a, _) = poll_params(&app.cfg, &p)?;
    let end = Instant::now() + Duration::from_secs(60);
    let term = app.cluster.as_ref().and_then(|c| c.term());
    if let Some(c) = &app.cluster
        && !c.ready().await
    {
        bail!(crate::api::unavailable());
    }
    loop {
        if app.cluster.as_ref().is_some_and(|c| c.term() != term) {
            bail!(crate::api::unavailable());
        }
        if app.draining.load(std::sync::atomic::Ordering::Relaxed) {
            bail!(crate::api::unavailable());
        }
        let pending = {
            let db = app.db.lock().unwrap();
            if !exists(&db, a)? {
                bail!(missing(a));
            }
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM activity_tasks JOIN runs ON arn=execution
                WHERE activity=? AND runs.phase='activity' AND runs.due>?)",
                params![a, now()],
                |r| r.get::<_, bool>(0),
            )?
        };
        if pending {
            let claimed = crate::api::dispatch_one(app, "GetActivityTask", p.clone()).await?;
            if claimed.get("taskToken").is_some() {
                return Ok(claimed);
            }
        }
        if Instant::now() >= end {
            if let Some(c) = &app.cluster
                && !c.ready().await
            {
                bail!(crate::api::unavailable());
            }
            return Ok(json!({}));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn claim(cfg: &Config, db: &Connection, p: &Value) -> Result<Value> {
    let (a, worker) = poll_params(cfg, p)?;
    if !exists(db, a)? {
        bail!(missing(a));
    }
    let task=db.query_row(
        "SELECT execution,input,timeout,heartbeat FROM activity_tasks JOIN runs ON arn=execution
         WHERE activity=? AND runs.phase='activity' AND runs.due>? ORDER BY queued,execution LIMIT 1",
        params![a,now()], |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<i64>>(2)?,r.get::<_,Option<i64>>(3)?)),
    ).optional()?;
    let Some((execution, input, timeout, heartbeat)) = task else {
        return Ok(json!({}));
    };
    let mut r = Run::load(db, &execution)?.unwrap();
    let id = new_task_token();
    let time = now();
    let lease = Callback {
        deadline: r
            .deadline()
            .min(timeout.map_or(i64::MAX, |ms| time.saturating_add(ms))),
        heartbeat_ms: heartbeat,
        heartbeat_due: heartbeat.map(|ms| time.saturating_add(ms)),
    };
    if let Err(e) = r.event(
        db,
        "ActivityStarted",
        "activityStartedEventDetails",
        json!({"workerName":worker.unwrap_or("")}),
    ) {
        if !e.is::<crate::store::HistoryLimit>() {
            return Err(e);
        }
        crate::engine::fail_history(db, &mut r, &e.to_string())?;
        r.save(db)?;
        return Ok(json!({}));
    }
    db.execute(
        "INSERT INTO task_tokens VALUES(?,?)",
        params![id, execution],
    )?;
    r.phase = "callback".into();
    r.due = lease.due();
    r.callback = Some(lease);
    r.save(db)?;
    Ok(json!({"taskToken":id,"input":input}))
}

pub fn apply(cfg: &Config, db: &Connection, op: &str, p: &Value) -> Result<Value> {
    match op {
        "CreateActivity" => {
            fields(p, &["name", "tags", "encryptionConfiguration"])?;
            crate::metadata::encryption(p)?;
            let name = string(p, "name")?;
            if name.chars().count() > 80 {
                bail!(invalid(&format!(
                    "1 validation error detected: Value '{name}' at 'name' failed to satisfy constraint: Member must have length less than or equal to 80"
                )));
            }
            crate::api::name(name)?;
            let activity = format!(
                "arn:aws:states:{}:{}:activity:{name}",
                cfg.region, cfg.account_id
            );
            let existed = exists(db, &activity)?;
            db.execute(
                "INSERT INTO activities VALUES(?,?,?) ON CONFLICT(arn) DO NOTHING",
                params![activity, name, now()],
            )?;
            crate::tags::create(db, &activity, p.get("tags"), existed)?;
            let created: i64 = db.query_row(
                "SELECT created FROM activities WHERE arn=?",
                [&activity],
                |r| r.get(0),
            )?;
            Ok(json!({"activityArn":activity,"creationDate":seconds(created)}))
        }
        "DescribeActivity" => {
            fields(p, &["activityArn"])?;
            let a = arn(cfg, p, "activityArn", "activity")?;
            db.query_row("SELECT name,created FROM activities WHERE arn=?",[a],|r|Ok(json!({
                "activityArn":a,"name":r.get::<_,String>(0)?,"creationDate":seconds(r.get(1)?),"encryptionConfiguration":{"type":"AWS_OWNED_KEY"}
            }))).optional()?.ok_or_else(|| missing(a))
        }
        "DeleteActivity" => {
            fields(p, &["activityArn"])?;
            let a = arn(cfg, p, "activityArn", "activity")?;
            db.execute("DELETE FROM activities WHERE arn=?", [a])?;
            crate::tags::delete(db, a)?;
            db.execute("UPDATE runs SET due=?2,snapshot=json_set(snapshot,'$.due',?2) WHERE phase='activity'
                AND arn IN (SELECT execution FROM activity_tasks WHERE activity=?1)",params![a,now()])?;
            let leases = db.prepare("SELECT execution FROM activity_tasks JOIN task_tokens USING(execution) WHERE activity=?")?
                .query_map([a], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for execution in leases {
                retire_task_token(db, &execution, Some(a), true)?;
            }
            db.execute(
                "UPDATE activity_tasks SET activity='' WHERE activity=?",
                [a],
            )?;
            Ok(json!({}))
        }
        "ListActivities" => {
            fields(p, &["maxResults", "nextToken"])?;
            list_page(
                db,
                cfg,
                op,
                p,
                (
                    "activities",
                    "SELECT arn,name,created FROM activities WHERE arn>? ORDER BY arn LIMIT ?",
                ),
                &[],
                |r| {
                    let a: String = r.get(0)?;
                    Ok((
                        a.clone(),
                        json!({"activityArn":a,"name":r.get::<_,String>(1)?,"creationDate":seconds(r.get(2)?)}),
                    ))
                },
            )
        }
        _ => claim(cfg, db, p),
    }
}
