use crate::{
    Config,
    api::{arn, err, fields, invalid, length, local_arn, missing_execution},
    asl,
    catalog::list_page,
    store::{Run, new_id, now, seconds},
};
use anyhow::{Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const MAX_CONCURRENCY: u64 = 10_000;
pub const DEFAULT_CONCURRENCY: u64 = 1_000;
pub const EXCEEDED: &str = "States.ExceedToleratedFailureThreshold";

pub fn distributed(state: &Value) -> bool {
    state["ItemProcessor"]["ProcessorConfig"]["Mode"] == "DISTRIBUTED"
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Settings {
    pub concurrency: u64,
    #[serde(default)]
    requested: Option<u64>,
    pub count: Option<u64>,
    pub percentage: Option<f64>,
}
impl Settings {
    pub fn permits(&self, failures: usize, total: usize) -> bool {
        if self.count.is_none() && self.percentage.is_none() {
            return failures == 0;
        }
        self.count.is_none_or(|n| failures as u64 <= n)
            && self
                .percentage
                .is_none_or(|p| 100.0 * failures as f64 <= p * total as f64)
    }
}

pub fn settings(state: &Value, input: &Value) -> Result<Settings> {
    let option = |literal: &str, path: &str| -> Result<Option<Value>> {
        if let Some(path) = state.get(path) {
            Ok(Some(asl::select(input, Some(path))?))
        } else {
            Ok(state.get(literal).cloned())
        }
    };
    let concurrency = option("MaxConcurrency", "MaxConcurrencyPath")?
        .map_or(Some(0), |v| v.as_u64())
        .filter(|n| *n <= MAX_CONCURRENCY)
        .ok_or_else(|| anyhow::anyhow!("invalid MaxConcurrency"))?;
    let count = option("ToleratedFailureCount", "ToleratedFailureCountPath")?
        .map(|v| {
            v.as_u64()
                .ok_or_else(|| anyhow::anyhow!("invalid ToleratedFailureCount"))
        })
        .transpose()?;
    let percentage = option(
        "ToleratedFailurePercentage",
        "ToleratedFailurePercentagePath",
    )?
    .map(|v| {
        v.as_f64()
            .filter(|p| (0.0..=100.).contains(p))
            .ok_or_else(|| anyhow::anyhow!("invalid ToleratedFailurePercentage"))
    })
    .transpose()?;
    Ok(Settings {
        concurrency: effective_concurrency(concurrency),
        requested: (concurrency > 0).then_some(concurrency),
        count,
        percentage,
    })
}

fn effective_concurrency(n: u64) -> u64 {
    if n == 0 { DEFAULT_CONCURRENCY } else { n }
}

pub fn validate(state: &Value) -> Result<()> {
    for (literal, path) in [
        ("MaxConcurrency", "MaxConcurrencyPath"),
        ("ToleratedFailureCount", "ToleratedFailureCountPath"),
        (
            "ToleratedFailurePercentage",
            "ToleratedFailurePercentagePath",
        ),
    ] {
        ensure!(
            !(state.get(literal).is_some() && state.get(path).is_some()),
            "conflicting {literal} fields"
        );
        asl::validate_path(state, path)?;
    }
    let mut literals = state.clone();
    for path in [
        "MaxConcurrencyPath",
        "ToleratedFailureCountPath",
        "ToleratedFailurePercentagePath",
    ] {
        literals.as_object_mut().unwrap().remove(path);
    }
    settings(&literals, &Value::Null)?;
    if state.get("Label").is_some() {
        let label = asl::string(state, "Label")?;
        ensure!(
            (1..=40).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "invalid Map label"
        );
    }
    Ok(())
}

pub fn begin(db: &Connection, run: &mut Run, state: &Value, settings: &Settings) -> Result<String> {
    let label = state["Label"].as_str().unwrap_or("map");
    let prefix = run.machine.replacen(":stateMachine:", ":mapRun:", 1);
    let id = format!("{prefix}/{label}:{}", new_id());
    db.execute(
        "INSERT INTO map_runs VALUES(?,? ,?,'RUNNING',?,NULL,?,0,NULL)",
        params![
            id,
            run.execution_id(),
            run.arn,
            now(),
            serde_json::to_string(settings)?
        ],
    )?;
    run.event(
        db,
        "MapRunStarted",
        "mapRunStartedEventDetails",
        json!({"mapRunArn":id}),
    )?;
    Ok(id)
}

pub fn config(db: &Connection, id: &str) -> Result<Settings> {
    let raw: String = db.query_row("SELECT settings FROM map_runs WHERE arn=?", [id], |r| {
        r.get(0)
    })?;
    Ok(serde_json::from_str(&raw)?)
}

pub fn finish(db: &Connection, run: &mut Run, status: &str) -> Result<()> {
    let Some(id) = run.fanout.as_ref().and_then(|f| f.map_run.clone()) else {
        return Ok(());
    };
    if db.execute(
        "UPDATE map_runs SET status=?2,stop=?3 WHERE arn=?1 AND status='RUNNING'",
        params![id, status, now()],
    )? == 0
    {
        return Ok(());
    }
    let kind = match status {
        "SUCCEEDED" => "MapRunSucceeded",
        "ABORTED" => "MapRunAborted",
        _ => "MapRunFailed",
    };
    // These event types have no details member in the AWS history response.
    if run.last < 24998
        && let Err(e) = run.event(db, kind, "", Value::Null)
        && !e.is::<crate::store::HistoryLimit>()
    {
        return Err(e);
    }
    Ok(())
}

pub fn abort(db: &Connection, frame: &str) -> Result<()> {
    db.execute(
        "UPDATE map_runs SET status='ABORTED',stop=?2 WHERE frame=?1 AND status='RUNNING'",
        params![frame, now()],
    )?;
    Ok(())
}

pub fn resume(db: &Connection, id: &str, time: i64) -> Result<()> {
    db.execute("UPDATE map_runs SET status='RUNNING',stop=NULL,redrive_count=redrive_count+1,redrive_date=?2 WHERE arn=?1 AND status!='RUNNING'",params![id,time])?;
    Ok(())
}

pub fn lookup(cfg: &Config, db: &Connection, id: &str) -> Result<()> {
    let remainder = local_arn(cfg, id, "mapRun")?;
    let valid = remainder.split_once(':').is_some_and(|(s, n)| {
        s.split_once('/').is_some_and(|(machine, label)| {
            crate::api::name(machine).is_ok() && crate::api::name(label).is_ok()
        }) && crate::api::name(n).is_ok()
    });
    if !valid {
        bail!(err(
            "InvalidArn",
            format!("Invalid Arn: 'Resource path not valid: {id}'")
        ));
    }
    let parent: Option<String> = db
        .query_row("SELECT parent FROM map_runs WHERE arn=?", [id], |r| {
            r.get(0)
        })
        .optional()?;
    if let Some(parent) = parent
        && Run::load_current(db, &parent)?.is_some()
    {
        return Ok(());
    }
    bail!(err(
        "ResourceNotFound",
        format!("Resource not found: '{id}'")
    ));
}

fn counts(db: &Connection, id: &str) -> Result<Value> {
    let mut counts = json!({"aborted":0,"failed":0,"failuresNotRedrivable":0,"pending":0,"pendingRedrive":0,"resultsWritten":0,
        "running":0,"succeeded":0,"timedOut":0,"total":0});
    let mut statement=db.prepare("SELECT CASE WHEN phase='queued' THEN 'pending' ELSE json_extract(snapshot,'$.status') END, count(*)
        FROM runs WHERE json_extract(snapshot,'$.map_run')=? GROUP BY 1")?;
    let rows = statement.query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
    let mut total = 0;
    let mut written = 0;
    for row in rows {
        let (status, count) = row?;
        let key = match status.as_str() {
            "TIMED_OUT" => "timedOut",
            "RUNNING" => "running",
            "FAILED" => "failed",
            "ABORTED" => "aborted",
            "SUCCEEDED" => "succeeded",
            _ => "pending",
        };
        counts[key] = json!(count);
        if matches!(key, "succeeded" | "timedOut" | "failed") {
            written += count;
        }
        total += count;
    }
    counts["total"] = json!(total);
    counts["resultsWritten"] = json!(written);
    Ok(counts)
}

pub fn apply(cfg: &Config, db: &Connection, op: &str, p: &Value) -> Result<Value> {
    match op {
        "ListMapRuns" => {
            fields(p, &["executionArn", "maxResults", "nextToken"])?;
            let parent = arn(cfg, p, "executionArn", "execution")?;
            let run = Run::load_current(db, parent)?.ok_or_else(|| missing_execution(parent))?;
            list_page(db,cfg,op,p,("mapRuns","WITH results AS (
                SELECT printf('%020d:',9999999999999999-start)||arn AS cursor,arn,start,stop FROM map_runs WHERE parent=?
                ) SELECT cursor,arn,start,stop FROM results WHERE cursor>? ORDER BY cursor LIMIT ?"),
                &[&parent],|r|{
                let id:String=r.get(1)?;
                let label=id.rsplit_once(':').unwrap().0.rsplit_once('/').unwrap().1;
                let qualified=format!("{}/{label}",run.machine);
                let mut v=json!({"mapRunArn":id,"executionArn":parent,"stateMachineArn":qualified,"startDate":seconds(r.get(2)?)});
                if let Some(t)=r.get::<_,Option<i64>>(3)? {v["stopDate"]=json!(seconds(t));}
                Ok((r.get(0)?,v))
            })
        }
        "DescribeMapRun" => {
            fields(p, &["mapRunArn"])?;
            let id = length(p, "mapRunArn", 1, 2000)?;
            lookup(cfg, db, id)?;
            let (parent,status,start,stop,redrives,redrive_date)=db.query_row("SELECT parent,status,start,stop,redrive_count,redrive_date FROM map_runs WHERE arn=?",[id],
                |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,i64>(2)?,r.get::<_,Option<i64>>(3)?,r.get::<_,i64>(4)?,r.get::<_,Option<i64>>(5)?)))?;
            let settings = config(db, id)?;
            let counts = counts(db, id)?;
            let mut v = json!({"executionArn":parent,"mapRunArn":id,"status":status,"startDate":seconds(start),
                "maxConcurrency":settings.requested.unwrap_or(2_147_483_647),"toleratedFailureCount":settings.count.unwrap_or(0),
                "toleratedFailurePercentage":settings.percentage.unwrap_or(0.),"executionCounts":counts,"itemCounts":counts,"redriveCount":redrives});
            if let Some(t) = stop {
                v["stopDate"] = json!(seconds(t));
            }
            if let Some(t) = redrive_date {
                v["redriveDate"] = json!(seconds(t));
            }
            Ok(v)
        }
        _ => {
            fields(
                p,
                &[
                    "mapRunArn",
                    "maxConcurrency",
                    "toleratedFailureCount",
                    "toleratedFailurePercentage",
                ],
            )?;
            let id = length(p, "mapRunArn", 1, 2000)?;
            let required_number = |field, max| -> Result<Option<f64>> {
                p.get(field).map(|value| {
                    let value_number = value.as_f64().ok_or_else(|| invalid("expected numeric Map setting"))?;
                    if !(0.0..=max).contains(&value_number) {
                        let constraint = if value_number < 0.0 { "greater than or equal to 0".to_owned() }
                            else { format!("less than or equal to {max}") };
                        bail!(invalid(&format!("1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: Member must have value {constraint}")));
                    }
                    Ok(value_number)
                }).transpose()
            };
            let requested = required_number("maxConcurrency", MAX_CONCURRENCY as f64)?;
            let count = required_number("toleratedFailureCount", i32::MAX as f64)?;
            let percentage = required_number("toleratedFailurePercentage", 100.0)?;
            for number in [requested, count].into_iter().flatten() {
                if number.fract() != 0.0 {
                    bail!(invalid(
                        "map concurrency and failure count must be integers"
                    ));
                }
            }

            lookup(cfg, db, id)?;
            let frame: Option<String> = db
                .query_row(
                    "SELECT frame FROM map_runs WHERE arn=? AND status='RUNNING'",
                    [id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(frame) = frame else {
                bail!(err("ValidationException", "Map Run is no longer running"));
            };
            let mut config = config(db, id)?;
            if let Some(requested) = requested {
                config.concurrency = effective_concurrency(requested as u64);
                config.requested = (requested > 0.0).then_some(requested as u64);
            }
            if let Some(count) = count {
                config.count = Some(count as u64);
            }
            if let Some(percentage) = percentage {
                config.percentage = Some(percentage);
            }
            db.execute(
                "UPDATE map_runs SET settings=?2 WHERE arn=?1",
                params![id, serde_json::to_string(&config)?],
            )?;
            db.execute("UPDATE runs SET phase='join',due=?2,snapshot=json_set(snapshot,'$.phase','join','$.due',?2) WHERE arn=?1 AND phase='blocked'",
                params![frame,now()])?;
            Ok(json!({}))
        }
    }
}
