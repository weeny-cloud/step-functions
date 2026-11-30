use crate::{
    asl, engine,
    store::{Branch, Fanout, Run, Scope, now},
};
use anyhow::{Result, anyhow, ensure};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

fn processor(state: &Value) -> &Value {
    state.get("ItemProcessor").unwrap_or(&state["Iterator"])
}

pub fn scope<'a>(mut doc: &'a Value, branch: Option<&Branch>) -> &'a Value {
    if let Some(branch) = branch {
        for entry in &branch.scope {
            let state = &doc["States"][&entry.state];
            doc = match entry.parallel_index {
                Some(i) => &state["Branches"][i],
                None => processor(state),
            };
        }
    }
    doc
}

pub fn inputs(run: &Run, state: &Value, input: Value) -> Result<Vec<String>> {
    let ctx = engine::context(run);
    let parts = if state["Type"] == "Parallel" {
        let parameters = asl::parameters(state, &input, &ctx, "Parameters")?;
        vec![asl::encoded(&parameters)?; state["Branches"].as_array().unwrap().len()]
    } else {
        let items = asl::select(&input, state.get("ItemsPath"))?;
        let items = items
            .as_array()
            .ok_or_else(|| anyhow!("ItemsPath must select an array"))?;
        ensure!(
            items.len() <= 1000,
            "inline Map allows at most 1,000 items locally"
        );
        let select = if state.get("ItemSelector").is_some() {
            "ItemSelector"
        } else {
            "Parameters"
        };
        items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let mut ctx = ctx.clone();
                ctx["Map"] = json!({"Item":{"Value":item,"Index":index,"Source":"STATE_DATA"}});
                let value = if state.get(select).is_some() {
                    asl::parameters(state, &input, &ctx, select)?
                } else {
                    item.clone()
                };
                asl::encoded(&value)
            })
            .collect::<Result<Vec<_>>>()?
    };
    ensure!(
        parts.iter().map(String::len).sum::<usize>() <= 10 * 1024 * 1024,
        "branch inputs exceed the 10 MiB local aggregate limit"
    );
    Ok(parts)
}

pub fn start(db: &Connection, run: &mut Run, state: &Value, inputs: Vec<String>) -> Result<()> {
    let map = state["Type"] == "Map";
    let concurrency = if map {
        state["MaxConcurrency"]
            .as_u64()
            .filter(|n| *n > 0)
            .unwrap_or(40) as usize
    } else {
        40
    };
    run.event(
        db,
        if map {
            "MapStateStarted"
        } else {
            "ParallelStateStarted"
        },
        if map {
            "mapStateStartedEventDetails"
        } else {
            ""
        },
        json!({"length":inputs.len()}),
    )?;
    let time = now();
    for (index, input) in inputs.into_iter().enumerate() {
        let doc = if map {
            processor(state)
        } else {
            &state["Branches"][index]
        };
        let mut scope = run
            .branch
            .as_ref()
            .map_or_else(Vec::new, |b| b.scope.clone());
        scope.push(Scope {
            state: run.state.clone(),
            parallel_index: (!map).then_some(index),
        });
        let mut child = Run {
            arn: format!("{}~{}~{index}", run.arn, run.last),
            machine: run.machine.clone(),
            name: run.name.clone(),
            input: input.clone(),
            state: asl::string(doc, "StartAt")?.into(),
            data: input,
            status: "RUNNING".into(),
            start: run.start,
            stop: None,
            error: None,
            cause: None,
            phase: if index < concurrency {
                "ready"
            } else {
                "queued"
            }
            .into(),
            due: time,
            retries: vec![],
            last: run.last,
            revision: run.revision.clone(),
            version: None,
            alias: None,
            redrive_count: 0,
            redrive_date: None,
            callback: None,
            task_deadline: None,
            branch: Some(Branch {
                parent: run.arn.clone(),
                root: run.execution_id().into(),
                scope,
                index,
                label: run.state.clone(),
                map,
            }),
            fanout: None,
        };
        if child.phase == "ready" {
            iteration_started(db, &mut child)?;
        }
        child.save(db)?;
        db.execute(
            "INSERT INTO branches VALUES(?,?,?)",
            params![child.arn, run.arn, index],
        )?;
    }
    run.fanout = Some(Fanout { concurrency, map });
    run.phase = "join".into();
    run.due = time;
    Ok(())
}

fn iteration_started(db: &Connection, child: &mut Run) -> Result<()> {
    let info = child.branch.as_ref().unwrap();
    if info.map {
        child.event(
            db,
            "MapIterationStarted",
            "mapIterationStartedEventDetails",
            json!({"index":info.index,"name":info.label}),
        )?;
    }
    Ok(())
}

fn children(db: &Connection, parent: &str) -> Result<Vec<(String, String, String)>> {
    Ok(db.prepare("SELECT child,phase,json_extract(snapshot,'$.status') FROM branches JOIN runs ON arn=child WHERE parent=? ORDER BY idx")?
        .query_map([parent],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?)
}
pub fn join(db: &Connection, run: &mut Run, state: &Value) -> Result<()> {
    let fanout = run.fanout.clone().unwrap();
    let children = children(db, &run.arn)?;
    if let Some((id, _, _)) = children
        .iter()
        .find(|(_, _, status)| status == "FAILED" || status == "TIMED_OUT")
    {
        let failed = Run::load(db, id)?.unwrap();
        cancel(db, &run.arn)?;
        let error = failed.error.as_deref().unwrap_or("States.BranchFailed");
        if error == "States.Runtime" || error == "States.HistoryLimitExceeded" {
            return run.close(db, "FAILED", Some(error.to_owned()), failed.cause);
        }
        return engine::handle_failure(
            db,
            run,
            state,
            error.to_owned(),
            failed.cause.unwrap_or_default(),
        );
    }
    if children.iter().all(|(_, _, status)| status == "SUCCEEDED") {
        let mut bytes = 0;
        let mut outputs = Vec::with_capacity(children.len());
        for (id, _, _) in &children {
            let raw: String = db.query_row(
                "SELECT json_extract(snapshot,'$.data') FROM runs WHERE arn=?",
                [id],
                |r| r.get(0),
            )?;
            bytes += raw.len();
            if bytes > 10 * 1024 * 1024 {
                return engine::handle_failure(
                    db,
                    run,
                    state,
                    "States.DataLimitExceeded".into(),
                    "branch outputs exceed 10 MiB aggregate limit".into(),
                );
            }
            outputs.push(serde_json::from_str(&raw)?);
        }
        let selected = asl::parameters(
            state,
            &Value::Array(outputs),
            &engine::context(run),
            "ResultSelector",
        )
        .and_then(|v| asl::merge(serde_json::from_str(&run.data)?, v, state.get("ResultPath")))
        .and_then(|v| asl::select(&v, state.get("OutputPath")));
        let data = match selected {
            Ok(data) => data,
            Err(e) => {
                if e.is::<asl::PayloadLimit>() || e.is::<asl::ResultPathConflict>() {
                    let code = if e.is::<asl::PayloadLimit>() {
                        "States.DataLimitExceeded"
                    } else {
                        "States.ResultPathMatchFailure"
                    };
                    return engine::handle_failure(db, run, state, code.into(), e.to_string());
                }
                return engine::expression_error(db, run, state, e);
            }
        };
        run.event(
            db,
            if fanout.map {
                "MapStateSucceeded"
            } else {
                "ParallelStateSucceeded"
            },
            "",
            Value::Null,
        )?;
        discard(db, run)?;
        return engine::exit_state(db, run, state, data, state["Next"].as_str());
    }
    let occupied = children
        .iter()
        .filter(|(_, phase, status)| status == "RUNNING" && phase != "queued")
        .count();
    for (id, _, _) in children
        .into_iter()
        .filter(|(_, phase, _)| phase == "queued")
        .take(fanout.concurrency.saturating_sub(occupied))
    {
        let mut child = Run::load(db, &id)?.unwrap();
        child.phase = if child.fanout.is_some() {
            "join"
        } else {
            "ready"
        }
        .into();
        child.due = now();
        resume(db, &child)?;
        iteration_started(db, &mut child)?;
        child.save(db)?;
    }
    run.phase = "blocked".into();
    run.due = run.deadline();
    Ok(())
}

// Materialize descendant IDs before modifying the links used for traversal.
fn descendants(db: &Connection, parent: &str) -> Result<Vec<String>> {
    Ok(db
        .prepare(
            "WITH RECURSIVE tree(id,depth) AS (
        SELECT child,1 FROM branches WHERE parent=? UNION ALL
        SELECT child,depth+1 FROM branches JOIN tree ON parent=id)
        SELECT id FROM tree ORDER BY depth DESC,id",
        )?
        .query_map([parent], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn cancel(db: &Connection, parent: &str) -> Result<()> {
    for id in descendants(db, parent)? {
        let mut c = Run::load(db, &id)?.unwrap();
        if c.status == "RUNNING" {
            c.clear_task(db)?;
            c.phase = "closed".into();
            c.status = "ABORTED".into();
            c.stop = Some(now());
            c.save(db)?;
        }
    }
    Ok(())
}

pub fn delete_descendants(db: &Connection, parent: &str) -> Result<()> {
    for id in descendants(db, parent)? {
        db.execute("DELETE FROM runs WHERE arn=?", [id])?;
    }
    Ok(())
}

pub fn discard(db: &Connection, parent: &mut Run) -> Result<()> {
    if parent.fanout.take().is_some() {
        delete_descendants(db, &parent.arn)?;
    }
    Ok(())
}

pub fn resume(db: &Connection, parent: &Run) -> Result<()> {
    let Some(fanout) = &parent.fanout else {
        return Ok(());
    };
    let mut available = fanout.concurrency;
    for (id, _, status) in children(db, &parent.arn)? {
        if status == "SUCCEEDED" {
            continue;
        }
        let mut child = Run::load(db, &id)?.unwrap();
        let has_children = child.fanout.is_some();
        if available > 0 {
            available -= 1;
            child.phase = if has_children { "join" } else { "ready" }.into();
            resume(db, &child)?;
        } else {
            child.phase = "queued".into();
        }
        child.status = "RUNNING".into();
        child.stop = None;
        child.error = None;
        child.cause = None;
        child.retries.clear();
        child.due = now();
        child.save(db)?;
    }
    Ok(())
}
