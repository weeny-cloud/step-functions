use crate::{
    asl, engine, map_run,
    store::{Branch, Fanout, Run, Scope, now},
};
use anyhow::{Result, anyhow, ensure};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

pub(crate) fn processor(state: &Value) -> &Value {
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

pub fn inputs(db: &Connection, run: &Run, state: &Value, input: Value) -> Result<Vec<String>> {
    let ctx = engine::context(db, run, true)?;
    let parts = if state["Type"] == "Parallel" {
        let parameters = if crate::query::jsonata(state) {
            crate::query::Eval::new(&run.variables, ctx, &input, None, None)
                .field(state, "Arguments")?
                .unwrap_or(input)
        } else {
            asl::parameters(state, &input, &ctx, "Parameters")?
        };
        vec![asl::encoded(&parameters)?; state["Branches"].as_array().unwrap().len()]
    } else {
        let items = if crate::query::jsonata(state) {
            crate::query::Eval::new(&run.variables, ctx.clone(), &input, None, None)
                .field(state, "Items")?
                .unwrap_or_else(|| input.clone())
        } else {
            engine::select_state(db, run, &input, state.get("ItemsPath"))?
        };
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
                    if crate::query::jsonata(state) {
                        crate::query::Eval::new(&run.variables, ctx, &input, None, None)
                            .field(state, select)?
                            .unwrap()
                    } else {
                        asl::parameters(state, &input, &ctx, select)?
                    }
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

pub fn start(
    db: &Connection,
    run: &mut Run,
    state: &Value,
    inputs: Vec<String>,
    settings: Option<map_run::Settings>,
) -> Result<()> {
    let map = state["Type"] == "Map";
    let concurrency = if let Some(settings) = &settings {
        settings.concurrency as usize
    } else if map {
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
    let map_run = settings
        .as_ref()
        .map(|settings| map_run::begin(db, run, state, settings))
        .transpose()?;
    let public_prefix = map_run.as_deref().map(|id| {
        id.rsplit_once(':')
            .unwrap()
            .0
            .replacen(":mapRun:", ":execution:", 1)
    });
    let time = now();
    let generation = run.last;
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
        let name = if map_run.is_some() {
            crate::store::new_id().to_string()
        } else {
            run.name.clone()
        };
        let arn = if let Some(prefix) = &public_prefix {
            format!("{prefix}:{name}")
        } else {
            format!("{}~{}~{index}", run.arn, run.last)
        };
        let mut child = Run {
            arn,
            machine: run.machine.clone(),
            name,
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
            last: if map_run.is_some() { 0 } else { run.last },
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
                generation,
            }),
            fanout: None,
            map_run: map_run.clone(),
            deadline_ms: None,
            ephemeral: run.ephemeral,
            trace_header: run.trace_header.clone(),
            entered: None,
            machine_created: run.machine_created,
            variables: if map_run.is_some() {
                Default::default()
            } else {
                run.variables.clone()
            },
        };
        let parent_deadline = if !crate::store::standard_runtime() && doc["TimeoutSeconds"].is_i64()
        {
            Some(run.deadline())
        } else {
            run.deadline_ms
        };
        child.restart_deadline(doc, time, parent_deadline);
        child.save(db)?;
        if child.phase == "ready" {
            iteration_started(db, &mut child)?;
            child.save(db)?;
        }
        db.execute(
            "INSERT INTO branches VALUES(?,?,?)",
            params![child.arn, run.arn, index],
        )?;
    }
    run.fanout = Some(Fanout {
        concurrency,
        map,
        map_run,
        generation,
    });
    run.phase = "join".into();
    run.due = time;
    Ok(())
}

fn iteration_started(db: &Connection, child: &mut Run) -> Result<()> {
    let info = child.branch.as_ref().unwrap();
    if child.map_run.is_some() {
        if child.last == 0 {
            child.event(
                db,
                "ExecutionStarted",
                "executionStartedEventDetails",
                crate::store::io("input", &child.input),
            )?;
        }
    } else if info.map {
        child.event(
            db,
            "MapIterationStarted",
            "mapIterationStartedEventDetails",
            json!({"index":info.index,"name":info.label}),
        )?;
    }
    Ok(())
}

fn children(db: &Connection, run: &Run) -> Result<Vec<(String, String, String)>> {
    let group = run
        .fanout
        .as_ref()
        .and_then(|f| f.map_run.as_deref())
        .unwrap_or_default();
    let generation = run.fanout.as_ref().map_or(0, |f| f.generation);
    Ok(db.prepare("SELECT child,phase,json_extract(snapshot,'$.status') FROM branches JOIN runs ON arn=child
        WHERE parent=? AND coalesce(json_extract(snapshot,'$.map_run'),'')=? AND coalesce(json_extract(snapshot,'$.branch.generation'),0)=? ORDER BY idx")?
        .query_map((&run.arn,group,generation),|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?.collect::<rusqlite::Result<_>>()?)
}
pub fn join(db: &Connection, run: &mut Run, state: &Value) -> Result<()> {
    let fanout = run.fanout.clone().unwrap();
    let children = children(db, run)?;
    let config = fanout
        .map_run
        .as_deref()
        .map(|id| map_run::config(db, id))
        .transpose()?;
    let failed = children
        .iter()
        .filter(|(_, _, status)| matches!(status.as_str(), "FAILED" | "TIMED_OUT" | "ABORTED"))
        .count();
    if config
        .as_ref()
        .is_some_and(|config| !config.permits(failed, children.len()))
    {
        cancel(db, &run.arn)?;
        map_run::finish(db, run, "FAILED")?;
        return engine::handle_failure(
            db,
            run,
            state,
            map_run::EXCEEDED.into(),
            "Distributed Map failure threshold exceeded".into(),
        );
    }
    if config.is_none()
        && let Some((id, _, _)) = children
            .iter()
            .find(|(_, _, status)| matches!(status.as_str(), "FAILED" | "TIMED_OUT" | "ABORTED"))
    {
        let failed = Run::load(db, id)?.unwrap();
        cancel(db, &run.arn)?;
        let error = failed.error.as_deref().unwrap_or("States.BranchFailed");
        if matches!(
            error,
            "States.Runtime" | "States.ReferencePathConflict" | "States.HistoryLimitExceeded"
        ) {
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
    if children
        .iter()
        .all(|(_, _, status)| status == "SUCCEEDED" || (config.is_some() && status != "RUNNING"))
    {
        let mut bytes = 0;
        let mut outputs = Vec::with_capacity(children.len());
        for (id, _, status) in &children {
            if status != "SUCCEEDED" {
                let child = Run::load(db, id)?.unwrap();
                outputs.push(json!({"Error":child.error,"Cause":child.cause}));
                continue;
            }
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
        let result = Value::Array(outputs);
        let selected = if crate::query::jsonata(state) {
            let input = serde_json::from_str(&run.data)?;
            let eval = crate::query::Eval::new(
                &run.variables,
                engine::context(db, run, true)?,
                &input,
                Some(&result),
                None,
            );
            crate::query::transition(&eval, run, state, None, result)
        } else {
            asl::parameters(
                state,
                &result,
                &engine::context(db, run, true)?,
                "ResultSelector",
            )
            .and_then(|v| asl::merge(serde_json::from_str(&run.data)?, v, state.get("ResultPath")))
            .and_then(|v| engine::select_state(db, run, &v, state.get("OutputPath")))
        };
        let data = match selected {
            Ok(data) => data,
            Err(e) => {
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
        map_run::finish(db, run, "SUCCEEDED")?;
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
        .take(
            config
                .map_or(fanout.concurrency, |c| c.concurrency as usize)
                .saturating_sub(occupied),
        )
    {
        let mut child = Run::load(db, &id)?.unwrap();
        child.phase = if child.fanout.is_some() {
            "join"
        } else {
            "ready"
        }
        .into();
        let time = now();
        child.due = time;
        if child.fanout.is_some() {
            let definition = serde_json::from_str(&child.definition(db)?)?;
            resume(db, &child, &definition, time)?;
        }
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
            map_run::abort(db, &c.arn)?;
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
    if let Some(group) = parent.fanout.take()
        && group.map_run.is_none()
    {
        let ids=db.prepare("SELECT child FROM branches JOIN runs ON arn=child WHERE parent=?
            AND json_extract(snapshot,'$.map_run') IS NULL AND coalesce(json_extract(snapshot,'$.branch.generation'),0)=? ORDER BY idx")?
            .query_map((&parent.arn,group.generation),|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        for id in ids {
            let public: bool = db.query_row(
                "WITH RECURSIVE tree(id) AS (
                VALUES(?) UNION ALL SELECT child FROM branches JOIN tree ON parent=id
                ) SELECT EXISTS(SELECT 1 FROM map_runs JOIN tree ON frame=id)",
                [&id],
                |r| r.get(0),
            )?;
            if !public {
                delete_descendants(db, &id)?;
                db.execute("DELETE FROM runs WHERE arn=?", [id])?;
            }
        }
    }

    Ok(())
}

pub fn resume(db: &Connection, parent: &Run, definition: &Value, time: i64) -> Result<()> {
    let Some(fanout) = &parent.fanout else {
        return Ok(());
    };
    let mut available = if let Some(id) = &fanout.map_run {
        map_run::resume(db, id, time)?;
        map_run::config(db, id)?.concurrency as usize
    } else {
        fanout.concurrency
    };
    for (id, _, status) in children(db, parent)? {
        if status == "SUCCEEDED" {
            continue;
        }
        let mut child = Run::load(db, &id)?.unwrap();
        if crate::store::standard_runtime() {
            child.restart_deadline(
                scope(definition, child.branch.as_ref()),
                time,
                parent.deadline_ms,
            );
        }
        let has_children = child.fanout.is_some();
        if available > 0 {
            available -= 1;
            child.phase = if has_children { "join" } else { "ready" }.into();
            resume(db, &child, definition, time)?;
        } else {
            child.phase = "queued".into();
        }
        if child.map_run.is_some() && child.last > 0 {
            child.redrive_count += 1;
            child.redrive_date = Some(time);
            child.event_at(
                db,
                "ExecutionRedriven",
                "executionRedrivenEventDetails",
                json!({"redriveCount":child.redrive_count}),
                time,
            )?;
        }
        child.status = "RUNNING".into();
        child.stop = None;
        child.error = None;
        child.cause = None;
        child.retries.clear();
        child.due = time;
        child.save(db)?;
    }
    Ok(())
}
