use crate::{
    App,
    api::{err, execution_input, fields, name, string},
    asl, catalog, engine,
    store::{Run, new_id, now, seconds},
    tasks,
};
use anyhow::{Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::time::Duration;

pub fn machine_type(db: &Connection, id: &str) -> Result<&'static str> {
    let exists = db
        .query_row(
            "SELECT 1 FROM express_machines WHERE machine=?",
            [id],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    Ok(if exists { "EXPRESS" } else { "STANDARD" })
}

pub fn validate(definition: &Value) -> Result<()> {
    for state in definition["States"]
        .as_object()
        .into_iter()
        .flat_map(|states| states.values())
    {
        let resource = state["Resource"].as_str().unwrap_or("");
        ensure!(
            !crate::activity::resource(resource)
                && resource != asl::SQS_CALLBACK
                && !crate::map_run::distributed(state),
            "Express does not support Activities, task-token callbacks or Distributed Map"
        );
        for branch in state["Branches"].as_array().into_iter().flatten() {
            validate(branch)?;
        }
        if let Some(processor) = state.get("ItemProcessor").or_else(|| state.get("Iterator")) {
            validate(processor)?;
        }
    }
    Ok(())
}

pub async fn start(app: &App, p: Value) -> Result<Value> {
    fields(
        &p,
        &[
            "stateMachineArn",
            "name",
            "input",
            "traceHeader",
            "includedData",
        ],
    )?;
    if let Some(c) = &app.cluster
        && !c.ready().await
    {
        bail!(crate::api::unavailable());
    }
    let trace = crate::metadata::trace(&p)?;
    let metadata_only = crate::metadata::metadata_only(&p)?;
    let requested = string(&p, "stateMachineArn")?;
    let target = {
        let db = app.db.lock().unwrap();
        let target = catalog::resolve(&app.cfg, &db, requested, true)?;
        if machine_type(&db, &target.machine)? != "EXPRESS" {
            bail!(err(
                "StateMachineTypeNotSupported",
                "This operation is not supported by this type of state machine"
            ));
        }
        target
    };
    let name_value = p
        .get("name")
        .map(|_| string(&p, "name"))
        .transpose()?
        .map_or_else(|| new_id().to_string(), str::to_owned);
    name(&name_value)?;
    let input = execution_input(&p)?.to_owned();
    let _permit = app.express_slots.try_acquire().map_err(|_| {
        err(
            "ExecutionLimitExceeded",
            "synchronous Express capacity reached",
        )
    })?;
    let time = now();
    let doc: Value = serde_json::from_str(&target.definition)?;
    let execution = format!(
        "{}:{name_value}:{}",
        target.machine.replacen(":stateMachine:", ":express:", 1),
        new_id()
    );
    let mut db = Connection::open_in_memory()?;
    crate::store::init(&db)?;
    db.execute(
        "INSERT INTO machines VALUES(?,?,?)",
        rusqlite::params![target.machine, target.definition, time],
    )?;
    let duration = doc["TimeoutSeconds"].as_u64().unwrap_or(300).min(300);
    let run = Run {
        arn: execution.clone(),
        machine: target.machine,
        name: name_value,
        input: input.clone(),
        state: asl::string(&doc, "StartAt")?.to_owned(),
        data: input.clone(),
        status: "RUNNING".into(),
        start: time,
        stop: None,
        error: None,
        cause: None,
        phase: "ready".into(),
        due: time,
        retries: vec![],
        last: 0,
        revision: None,
        version: None,
        alias: None,
        redrive_count: 0,
        redrive_date: None,
        callback: None,
        task_deadline: None,
        branch: None,
        fanout: None,
        map_run: None,
        deadline_ms: Some(time + duration as i64 * 1000),
        ephemeral: true,
        trace_header: None,
        entered: None,
        machine_created: Some(target.created),
        variables: Default::default(),
    };
    run.save(&db)?;
    let cap = tokio::time::Instant::now() + Duration::from_secs(duration);
    let result = tokio::time::timeout_at(cap, drive(app, &mut db, &execution)).await;
    let stop = now();
    let billed_ms = (stop.saturating_sub(time).max(1) as u64).div_ceil(100) * 100;
    let mut response = json!({"executionArn":execution,"stateMachineArn":run.machine,"name":run.name,"startDate":seconds(time),"stopDate":seconds(stop),
        "input":input,"inputDetails":{"included":true},
        "billingDetails":{"billedDurationInMilliseconds":billed_ms,"billedMemoryUsedInMB":64}});
    if metadata_only {
        response.as_object_mut().unwrap().remove("input");
        response.as_object_mut().unwrap().remove("inputDetails");
    } else {
        response["outputDetails"] = json!({"included":true});
    }
    if let Some(trace) = trace {
        response["traceHeader"] = json!(trace);
    }
    match result {
        Ok(Ok(run)) => {
            response["status"] = json!(run.status);
            if run.status == "SUCCEEDED" && !metadata_only {
                response["output"] = json!(run.data);
                response["outputDetails"] = json!({"included":true});
            }
            if let Some(e) = run.error {
                response["error"] = json!(e);
            }
            if let Some(c) = run.cause {
                response["cause"] = json!(c);
            }
        }
        Ok(Err(e)) => return Err(e),
        Err(_) => {
            response["status"] = json!("TIMED_OUT");
            response["error"] = json!("States.Timeout");
            response["cause"] = json!("Synchronous Express execution exceeded its time limit");
        }
    }
    Ok(response)
}

async fn drive(app: &App, db: &mut Connection, id: &str) -> Result<Run> {
    use futures_util::{StreamExt, stream::FuturesUnordered};
    let mut requests = FuturesUnordered::new();
    let mut finished = Vec::new();
    loop {
        let run = Run::load(db, id)?.unwrap();
        if run.status != "RUNNING" {
            return Ok(run);
        }
        let (calls, progressed) = {
            let tx = db.transaction()?;
            let next = engine::apply_round(
                &tx,
                &app.cfg.region,
                std::mem::take(&mut finished),
                4 - requests.len(),
                false,
            )?;
            tx.commit()?;
            next
        };
        for call in calls {
            requests.push(async move {
                let outcome = tasks::send(app, &call).await;
                (call, outcome)
            });
        }
        if progressed && requests.len() < 4 {
            tokio::task::yield_now().await;
        } else if requests.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        } else if let Ok(Some(outcome)) =
            tokio::time::timeout(Duration::from_millis(20), requests.next()).await
        {
            finished.push(outcome);
        }
    }
}
