use crate::{
    Config,
    api::{
        arn, decode_cursor, encode_cursor, err, fields, invalid, length, local_arn, machine,
        machine_record, missing_execution, name, pagination_limit, string, validation_reason,
    },
    asl,
    store::{Run, new_id, now, seconds},
};
use anyhow::{Result, bail};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::Sha256;

pub struct Target {
    pub machine: String,
    pub definition: String,
    pub created: i64,
    pub revision: Option<String>,
    pub version: Option<String>,
    pub alias: Option<String>,
    pub deleting: bool,
}

pub fn version_description(
    db: &Connection,
    machine: &str,
    version_arn: &str,
) -> Result<Option<String>> {
    let version = version_arn
        .rsplit(':')
        .next()
        .and_then(|v| v.parse::<i64>().ok());
    Ok(db
        .query_row(
            "SELECT description FROM machine_versions WHERE machine=? AND version=?",
            params![machine, version],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

pub fn definition_for(raw: &str, kind: &str) -> Result<()> {
    if raw.len() > 1048576 {
        bail!(err("InvalidDefinition", "definition exceeds 1 MiB"));
    }
    let rejection = |error: anyhow::Error| {
        let diagnostics = crate::diagnostics::diagnose(raw, false);
        let detail = diagnostics
            .first()
            .map_or_else(|| error.to_string(), |d| d.message());
        err(
            "InvalidDefinition",
            format!("Invalid State Machine Definition: '{detail}'"),
        )
    };
    let doc = serde_json::from_str(raw).map_err(|e| rejection(e.into()))?;
    asl::validate(&doc)
        .and_then(|()| {
            if kind == "EXPRESS" {
                crate::express::validate(&doc)
            } else {
                Ok(())
            }
        })
        .map_err(rejection)
}

fn base_arn<'a>(app: &Config, target: &'a str) -> Result<(&'a str, Option<&'a str>)> {
    let rest = local_arn(app, target, "stateMachine")?;
    let invalid = || err("InvalidArn", format!("Invalid Arn: '{target}'"));
    let Some((machine, qualifier)) = rest.split_once(':') else {
        name(rest).map_err(|_| invalid())?;
        return Ok((target, None));
    };
    name(machine).map_err(|_| invalid())?;
    name(qualifier).map_err(|_| invalid())?;
    Ok((
        &target[..target.len() - qualifier.len() - 1],
        Some(qualifier),
    ))
}

pub fn resolve(
    app: &Config,
    db: &Connection,
    requested: &str,
    route_alias: bool,
) -> Result<Target> {
    resolve_inner(app, db, requested, route_alias, false)
}

pub fn describe(app: &Config, db: &Connection, requested: &str) -> Result<Target> {
    resolve_inner(app, db, requested, false, true)
}

fn resolve_inner(
    app: &Config,
    db: &Connection,
    requested: &str,
    route_alias: bool,
    describe: bool,
) -> Result<Target> {
    let (base, qualifier) = base_arn(app, requested)?;
    let (original, created, deleting) = if describe {
        machine_record(db, base)?
    } else {
        let (original, created) = machine(db, base)?;
        (original, created, false)
    };
    let revision = match qualifier {
        Some(q) if q.bytes().all(|b| b.is_ascii_digit()) => {
            let version = q.parse::<i64>().map_err(|_| invalid("invalid version"))?;
            db.query_row(
                "SELECT revision FROM machine_versions WHERE machine=? AND version=?",
                params![base, version],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| {
                err(
                    "StateMachineDoesNotExist",
                    format!("State Machine Version Does Not Exist: '{requested}'"),
                )
            })
            .map(Some)?
        }
        Some(_) if route_alias => {
            let metadata = alias_row(db, requested)?;
            let pick = (new_id().as_u128() % 100) as u64;
            let routes = metadata["routingConfiguration"].as_array().unwrap();
            let index = usize::from(pick >= routes[0]["weight"].as_u64().unwrap());
            let mut target = resolve(
                app,
                db,
                routes[index]["stateMachineVersionArn"].as_str().unwrap(),
                false,
            )?;
            target.alias = Some(requested.into());
            return Ok(target);
        }
        Some(_) => bail!(missing(requested)),
        None => db
            .query_row(
                "SELECT revision FROM machine_heads WHERE machine=?",
                [base],
                |r| r.get(0),
            )
            .optional()?,
    };
    let revision = revision.filter(|id| !id.is_empty());
    let (definition, _updated) = match &revision {
        Some(id) => db.query_row(
            "SELECT definition,updated FROM revisions WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?,
        None => (original, created),
    };
    let version = qualifier.map(|_| requested.to_owned());
    Ok(Target {
        machine: base.into(),
        definition,
        created,
        revision,
        version,
        alias: None,
        deleting,
    })
}

fn missing(a: &str) -> anyhow::Error {
    err(
        "StateMachineDoesNotExist",
        format!("State Machine Does Not Exist: '{a}'"),
    )
}

fn put_revision(db: &Connection, machine: &str, raw: &str) -> Result<String> {
    let id = new_id().to_string();
    db.execute(
        "INSERT INTO revisions VALUES(?,?,?,?)",
        params![id, machine, raw, now()],
    )?;
    db.execute("INSERT INTO machine_heads(machine,revision) VALUES(?,?) ON CONFLICT(machine) DO UPDATE SET revision=excluded.revision,deleted=0", params![machine, id])?;
    Ok(id)
}

pub fn create(app: &Config, db: &Connection, app_arn: &str, raw: &str) -> Result<i64> {
    match resolve(app, db, app_arn, false) {
        Ok(old)
            if old.definition == raw
                || serde_json::from_str::<Value>(&old.definition)?
                    == serde_json::from_str::<Value>(raw)? =>
        {
            Ok(old.created)
        }
        Ok(_) => bail!(err(
            "StateMachineAlreadyExists",
            format!("State Machine Already Exists: '{app_arn}'")
        )),
        Err(e)
            if e.downcast_ref::<crate::api::ApiError>()
                .is_some_and(|e| e.0 == "StateMachineDoesNotExist") =>
        {
            let mut epoch = now();
            let exists = db.execute(
                "INSERT INTO machines VALUES(?,?,?) ON CONFLICT(arn) DO NOTHING",
                params![app_arn, raw, epoch],
            )? == 0;
            if exists && crate::store::standard_runtime() {
                let previous = db.query_row(
                    "SELECT coalesce(h.created_override,m.created) FROM machines m
                     LEFT JOIN machine_heads h ON h.machine=m.arn WHERE m.arn=?",
                    [app_arn],
                    |r| r.get::<_, i64>(0),
                )?;
                // Older snapshots identify their machine by the execution's start time.
                let last_legacy_start = db.query_row(
                    "SELECT max(json_extract(snapshot,'$.start')) FROM runs
                     WHERE json_extract(snapshot,'$.machine')=?
                     AND json_extract(snapshot,'$.machine_created') IS NULL",
                    [app_arn],
                    |r| r.get::<_, Option<i64>>(0),
                )?;
                epoch = epoch.max(
                    last_legacy_start
                        .unwrap_or(previous)
                        .max(previous)
                        .saturating_add(1),
                );
            }
            if exists {
                put_revision(db, app_arn, raw)?;
                db.execute(
                    "UPDATE machine_heads SET created_override=? WHERE machine=?",
                    params![epoch, app_arn],
                )?;
            }
            Ok(epoch)
        }
        Err(e) => Err(e),
    }
}

fn role(app: &Config, value: &Value) -> Result<()> {
    if value.get("roleArn").is_some() && length(value, "roleArn", 1, 256)? != app.role_arn {
        bail!(err("AccessDeniedException", "role is not bound"));
    }
    Ok(())
}

fn boolean(p: &Value, key: &str) -> Result<bool> {
    p.get(key).map_or(Ok(false), |v| {
        v.as_bool().ok_or_else(|| invalid("expected boolean"))
    })
}

fn optional_text<'a>(p: &'a Value, key: &str, max: usize) -> Result<Option<&'a str>> {
    p.get(key)
        .map(|_| {
            let text = string(p, key)?;
            if text.chars().count() > max {
                bail!(invalid("string exceeds maximum length"));
            }
            Ok(text)
        })
        .transpose()
}

fn publish(
    db: &Connection,
    machine: &str,
    revision: &str,
    description: Option<&str>,
) -> Result<(String, i64)> {
    let existing: Option<(i64, i64)> = db
        .query_row(
            "SELECT version,created FROM machine_versions WHERE machine=? AND revision=?",
            params![machine, revision],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (version, created) = match existing {
        Some(v) => v,
        None => {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM machine_versions WHERE machine=?",
                [machine],
                |r| r.get(0),
            )?;
            if count >= 1000 {
                bail!(err(
                    "ServiceQuotaExceededException",
                    format!(
                        "Limit on maximum number of versions for state machine {} reached",
                        machine.rsplit(':').next().unwrap_or(machine)
                    )
                ));
            }
            let version = db.query_row("UPDATE machine_heads SET next_version=next_version+1 WHERE machine=? RETURNING next_version-1",
                [machine], |r| r.get::<_,i64>(0))?;
            let created = now();
            db.execute(
                "INSERT INTO machine_versions VALUES(?,?,?,?,?)",
                params![machine, version, revision, created, description],
            )?;
            (version, created)
        }
    };
    Ok((format!("{machine}:{version}"), created))
}

pub fn publish_created(db: &Connection, arn: &str, raw: &str, p: &Value) -> Result<Option<String>> {
    if !boolean(p, "publish")? {
        return Ok(None);
    }
    let revision = db
        .query_row(
            "SELECT revision FROM machine_heads WHERE machine=?",
            [arn],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    let revision = match revision {
        Some(id) => id,
        None => put_revision(db, arn, raw)?,
    };
    Ok(Some(
        publish(
            db,
            arn,
            &revision,
            optional_text(p, "versionDescription", 256)?,
        )?
        .0,
    ))
}

fn alias_row(db: &Connection, arn: &str) -> Result<Value> {
    let row = db
        .query_row(
            "SELECT routes,description,created,updated FROM machine_aliases WHERE arn=?",
            [arn],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| {
            err(
                "ResourceNotFound",
                "Request references a resource that does not exist.",
            )
        })?;
    let routes: Value = serde_json::from_str(&row.0)?;
    let mut v = json!({"stateMachineAliasArn":arn,"name":arn.rsplit(':').next(),"routingConfiguration":routes,"creationDate":seconds(row.2),"updateDate":seconds(row.3)});
    if let Some(d) = row.1 {
        v["description"] = json!(d);
    }
    Ok(v)
}

fn routes(app: &Config, db: &Connection, base: &str, p: &Value) -> Result<String> {
    let entries = p["routingConfiguration"]
        .as_array()
        .filter(|x| (1..=2).contains(&x.len()))
        .ok_or_else(|| invalid("routingConfiguration requires one or two versions"))?;
    let mut used = std::collections::BTreeSet::new();
    let mut weights = Vec::with_capacity(entries.len());
    for entry in entries {
        fields(entry, &["stateMachineVersionArn", "weight"])?;
        let version = string(entry, "stateMachineVersionArn")?;
        let (machine, qualifier) = base_arn(app, version)?;
        if machine != base || qualifier.is_none_or(|q| !q.bytes().all(|b| b.is_ascii_digit())) {
            bail!(err(
                "ResourceNotFound",
                "Request references a resource that does not exist."
            ));
        }
        resolve(app, db, version, false).map_err(|error| {
            if error
                .downcast_ref::<crate::api::ApiError>()
                .is_some_and(|error| error.0 == "StateMachineDoesNotExist")
            {
                err(
                    "ResourceNotFound",
                    "Request references a resource that does not exist.",
                )
            } else {
                error
            }
        })?;
        if !used.insert(version) {
            bail!(validation_reason(
                "Routing configuration must contain distinct state machine versions.",
                "INVALID_ROUTING_CONFIGURATION"
            ));
        }
        let weight = entry["weight"]
            .as_i64()
            .ok_or_else(|| invalid("expected integer weight"))?;
        if !(0..=100).contains(&weight) {
            let bound = if weight < 0 {
                "greater than or equal to 0"
            } else {
                "less than or equal to 100"
            };
            bail!(invalid(&format!(
                "1 validation error detected: Value '{weight}' at 'routingConfiguration.{}.member.weight' failed to satisfy constraint: Member must have value {bound}",
                weights.len() + 1
            )));
        }
        weights.push(weight);
    }
    if weights.iter().sum::<i64>() != 100 {
        bail!(validation_reason(
            format!("Sum of routing configuration weights must equal 100. Received: {weights:?}"),
            "INVALID_ROUTING_CONFIGURATION"
        ));
    }
    Ok(p["routingConfiguration"].to_string())
}

fn alias_arn<'a>(app: &Config, p: &'a Value) -> Result<&'a str> {
    let a = length(p, "stateMachineAliasArn", 1, 256)?;
    let (_, q) = base_arn(app, a)?;
    if q.is_none_or(|n| n.bytes().all(|b| b.is_ascii_digit())) {
        bail!(err("InvalidArn", "expected an alias ARN"));
    }
    Ok(a)
}

pub(crate) fn list_page(
    db: &Connection,
    app: &Config,
    op: &str,
    p: &Value,
    query: (&str, &str),
    filter: &[&dyn rusqlite::ToSql],
    row: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<(String, Value)>,
) -> Result<Value> {
    let (output, sql) = query;
    let limit = pagination_limit(p, 1000, 100)? as i64;
    let mut params = p.clone();
    params.as_object_mut().unwrap().remove("nextToken");
    params.sort_all_objects();
    let mac = |data: &str| {
        let mut mac = Hmac::<Sha256>::new_from_slice(app.secret_key.as_bytes()).unwrap();
        mac.update(format!("list/{op}/{params}/{data}").as_bytes());
        mac
    };
    let bad = || err("InvalidToken", "Invalid Token: 'Invalid token'");
    let (after, expires) = if p.get("nextToken").is_some() {
        let token = decode_cursor(length(
            p,
            "nextToken",
            1,
            if op == "ListExecutions" { 3096 } else { 1024 },
        )?)
        .ok_or_else(bad)?;
        let (head, sig) = token.split_once('.').ok_or_else(bad)?;
        mac(head)
            .verify_slice(&hex::decode(sig).map_err(|_| bad())?)
            .map_err(|_| bad())?;
        let (expiry, key) = head.split_once(':').ok_or_else(bad)?;
        let expiry: i64 = expiry.parse().map_err(|_| bad())?;
        if expiry < now() {
            bail!(bad());
        }
        (
            String::from_utf8(hex::decode(key).map_err(|_| bad())?).map_err(|_| bad())?,
            expiry,
        )
    } else {
        (String::new(), now() + 86_400_000)
    };
    let extra = limit + 1;
    let mut values = filter.to_vec();
    values.extend([&after as &dyn rusqlite::ToSql, &extra]);
    let mut stmt = db.prepare(sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(values))?;
    let mut result = Vec::new();
    let mut last = String::new();
    let mut more = false;
    while let Some(r) = rows.next()? {
        if result.len() == limit as usize {
            more = true;
            break;
        }
        let (key, out) = row(r)?;
        result.push(out);
        last = key;
    }
    let mut response = json!({(output):result});
    if more {
        let head = format!("{expires}:{}", hex::encode(last));
        response["nextToken"] = json!(encode_cursor(&head, mac(&head)));
    }
    Ok(response)
}

pub fn apply(app: &Config, db: &Connection, op: &str, p: &Value) -> Result<Value> {
    match op {
        "ValidateStateMachineDefinition" => {
            fields(p, &["definition", "type", "severity", "maxResults"])?;
            let kind = p
                .get("type")
                .map(|_| string(p, "type"))
                .transpose()?
                .unwrap_or("STANDARD");
            if !matches!(kind, "STANDARD" | "EXPRESS") {
                bail!(invalid("invalid state machine type"));
            }
            let severity = p
                .get("severity")
                .map(|_| string(p, "severity"))
                .transpose()?
                .unwrap_or("ERROR");
            if !matches!(severity, "ERROR" | "WARNING") {
                bail!(invalid(&format!(
                    "1 validation error detected: Value '{severity}' at 'severity' failed to satisfy constraint: Member must satisfy enum value set: [ERROR, WARNING]"
                )));
            }
            let limit = pagination_limit(p, 100, 100)? as usize;
            let raw = string(p, "definition")?;
            if raw.len() > 1_048_576 {
                bail!(invalid("definition exceeds 1 MiB"));
            }
            let mut diagnostics = crate::diagnostics::diagnose(raw, severity == "WARNING");
            let success = !diagnostics.iter().any(|diag| diag.is_error());
            let truncated = diagnostics.len() > limit;
            diagnostics.truncate(limit);
            Ok(
                json!({"result":if success { "OK" } else { "FAIL" }, "diagnostics":diagnostics, "truncated":truncated}),
            )
        }
        "UpdateStateMachine" => {
            fields(
                p,
                &[
                    "stateMachineArn",
                    "definition",
                    "roleArn",
                    "publish",
                    "versionDescription",
                    "loggingConfiguration",
                    "tracingConfiguration",
                    "encryptionConfiguration",
                ],
            )?;
            crate::metadata::options(p)?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            let target = resolve(app, db, a, false)?;
            role(app, p)?;
            if [
                "definition",
                "roleArn",
                "loggingConfiguration",
                "tracingConfiguration",
                "encryptionConfiguration",
            ]
            .iter()
            .all(|key| p.get(*key).is_none())
            {
                bail!(err(
                    "MissingRequiredParameter",
                    "Either the definition, the role ARN, the LoggingConfiguration, or the TracingConfiguration must be specified"
                ));
            }
            let raw = p
                .get("definition")
                .map(|_| string(p, "definition"))
                .transpose()?
                .unwrap_or(&target.definition);
            definition_for(raw, crate::express::machine_type(db, a)?)?;
            let revision = put_revision(db, a, raw)?;
            let mut result = json!({"updateDate":seconds(now()),"revisionId":revision});
            if boolean(p, "publish")? {
                result["stateMachineVersionArn"] = json!(
                    publish(
                        db,
                        a,
                        &revision,
                        optional_text(p, "versionDescription", 256)?
                    )?
                    .0
                );
            }
            Ok(result)
        }
        "DeleteStateMachine" => {
            fields(p, &["stateMachineArn"])?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            if db
                .query_row("SELECT 1 FROM machines WHERE arn=?", [a], |_| Ok(()))
                .optional()?
                .is_some()
            {
                db.execute("INSERT INTO machine_heads(machine,revision,deleted) VALUES(?,'',1) ON CONFLICT(machine) DO UPDATE SET deleted=1",[a])?;
                crate::tags::delete(db, a)?;
                db.execute("DELETE FROM machine_aliases WHERE machine=?", [a])?;
                db.execute("DELETE FROM machine_versions WHERE machine=?", [a])?;
            }
            Ok(json!({}))
        }
        "DescribeStateMachineForExecution" => {
            fields(p, &["executionArn", "includedData"])?;
            let a = arn(app, p, "executionArn", "execution")?;
            let run = Run::load_current(db, a)?.ok_or_else(|| missing_execution(a))?;
            let original: i64 = db.query_row(
                "SELECT created FROM machines WHERE arn=?",
                [&run.machine],
                |r| r.get(0),
            )?;
            let mut response = json!({"stateMachineArn":run.machine,"name":run.machine.rsplit(':').next(),
                "definition":run.definition(db)?,"roleArn":app.role_arn,"updateDate":seconds(original),
                "loggingConfiguration":{"level":"OFF","includeExecutionData":false},"tracingConfiguration":{"enabled":false},
                "encryptionConfiguration":{"type":"AWS_OWNED_KEY"}});
            if let Some(id) = &run.map_run {
                let definition: Value = serde_json::from_str(&run.definition(db)?)?;
                let mut child = crate::fanout::scope(&definition, run.branch.as_ref()).clone();
                child.as_object_mut().unwrap().remove("ProcessorConfig");
                response["mapRunArn"] = json!(id);
                response["definition"] = json!(child.to_string());
            }
            if let Some(id) = run.revision {
                let time: i64 =
                    db.query_row("SELECT updated FROM revisions WHERE id=?", [&id], |r| {
                        r.get(0)
                    })?;
                response["updateDate"] = json!(seconds(time));
                response["revisionId"] = json!(id);
            }
            match p.get("includedData") {
                Some(v) if v == "METADATA_ONLY" => {
                    response.as_object_mut().unwrap().remove("definition");
                }
                Some(v) if v != "ALL_DATA" => bail!(invalid("invalid includedData")),
                _ => {}
            }
            Ok(response)
        }
        "ListStateMachines" => {
            fields(p, &["maxResults", "nextToken"])?;
            list_page(
                db,
                app,
                op,
                p,
                (
                    "stateMachines",
                    "SELECT m.arn,coalesce(h.created_override,m.created),
                      CASE WHEN e.machine IS NOT NULL THEN 'EXPRESS' ELSE 'STANDARD' END
                    FROM machines m LEFT JOIN machine_heads h ON h.machine=m.arn
                    LEFT JOIN express_machines e ON e.machine=m.arn
                    WHERE m.arn>? AND coalesce(h.deleted,0)=0 ORDER BY m.arn LIMIT ?",
                ),
                &[],
                |r| {
                    let a: String = r.get(0)?;
                    Ok((
                        a.clone(),
                        json!({"stateMachineArn":a,"name":a.rsplit(':').next(),"type":r.get::<_,String>(2)?,"creationDate":seconds(r.get(1)?)}),
                    ))
                },
            )
        }
        "ListExecutions" => {
            fields(
                p,
                &[
                    "stateMachineArn",
                    "mapRunArn",
                    "statusFilter",
                    "redriveFilter",
                    "maxResults",
                    "nextToken",
                ],
            )?;
            let (requested, base, scope, map, created) = if p.get("mapRunArn").is_some() {
                if p.get("stateMachineArn").is_some() {
                    bail!(invalid("use one of mapRunArn or stateMachineArn"));
                }
                let map = string(p, "mapRunArn")?;
                crate::map_run::lookup(app, db, map)?;
                ("", "", "", map, 0)
            } else {
                let requested = string(p, "stateMachineArn")?;
                let (base, qualifier) = base_arn(app, requested)?;
                let (_, created) = machine(db, base)?;
                if crate::express::machine_type(db, base)? == "EXPRESS" {
                    bail!(err(
                        "StateMachineTypeNotSupported",
                        "This operation is not supported by this type of state machine"
                    ));
                }
                let scope = match qualifier {
                    None => "",
                    Some(q) if q.bytes().all(|c| c.is_ascii_digit()) => "version",
                    _ => "alias",
                };
                (requested, base, scope, "", created)
            };
            let status = optional_text(p, "statusFilter", 32)?.unwrap_or("");
            if !matches!(
                status,
                "" | "RUNNING"
                    | "SUCCEEDED"
                    | "FAILED"
                    | "TIMED_OUT"
                    | "ABORTED"
                    | "PENDING_REDRIVE"
            ) {
                bail!(invalid(&format!(
                    "1 validation error detected: Value '{status}' at 'statusFilter' failed to satisfy constraint: Member must satisfy enum value set: [SUCCEEDED, TIMED_OUT, PENDING_REDRIVE, ABORTED, RUNNING, FAILED]"
                )));
            }
            if map.is_empty() && status == "PENDING_REDRIVE" {
                bail!(invalid(
                    "StatusFilter of PENDING_REDRIVE cannot be applied to ListExecutions call with StateMachine ARN"
                ));
            }
            let redrive = optional_text(p, "redriveFilter", 32)?.unwrap_or("");
            if !redrive.is_empty()
                && (map.is_empty() || !matches!(redrive, "REDRIVEN" | "NOT_REDRIVEN"))
            {
                bail!(invalid(
                    "redriveFilter requires mapRunArn and a valid filter"
                ));
            }
            list_page(db,app,op,p,("executions","WITH filtered AS (
                SELECT snapshot,printf('%020d:',9999999999999999-coalesce(json_extract(snapshot,'$.stop'),json_extract(snapshot,'$.redrive_date'),json_extract(snapshot,'$.start')))||arn AS cursor
                FROM runs WHERE ((?!='' AND json_extract(snapshot,'$.map_run')=? AND phase!='queued') OR
                (?='' AND json_extract(snapshot,'$.branch') IS NULL AND json_extract(snapshot,'$.machine')=?
                AND coalesce(json_extract(snapshot,'$.machine_created')=?,json_extract(snapshot,'$.start')>=?)
                AND (?='' OR json_extract(snapshot,'$.'||?)=?)))
                AND (?='' OR json_extract(snapshot,'$.status')=?)
                AND (?='' OR (?='REDRIVEN')=(coalesce(json_extract(snapshot,'$.redrive_count'),0)>0)))
                SELECT cursor,snapshot FROM filtered WHERE cursor>? ORDER BY cursor LIMIT ?"), &[&map,&map,&map,&base,&created,&created,&scope,&scope,&requested,&status,&status,&redrive,&redrive], |r| {
                    let raw:String=r.get(1)?;
                    let v:Value=serde_json::from_str(&raw).map_err(|e|rusqlite::Error::FromSqlConversionFailure(1,rusqlite::types::Type::Text,Box::new(e)))?;
                    let mut out=json!({"executionArn":v["arn"],"stateMachineArn":v["machine"],"name":v["name"],"status":v["status"],"startDate":seconds(v["start"].as_i64().unwrap()),"redriveCount":v["redrive_count"].as_u64().unwrap_or(0)});
                    for (from,to) in [("stop","stopDate"),("redrive_date","redriveDate")] { if let Some(t)=v[from].as_i64() {out[to]=json!(seconds(t));} }
                    for (from,to) in [("version","stateMachineVersionArn"),("alias","stateMachineAliasArn"),("map_run","mapRunArn")] {if let Some(x)=v.get(from) {out[to]=x.clone();}}
                    Ok((r.get(0)?,out))
                })
        }
        "PublishStateMachineVersion" => {
            fields(p, &["stateMachineArn", "revisionId", "description"])?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            let target = resolve(app, db, a, false)?;
            if let Some(expected) = optional_text(p, "revisionId", 128)?
                && target.revision.as_deref() != Some(expected)
            {
                bail!(err(
                    "ConflictException",
                    format!(
                        "Failed to publish the State Machine version for revision {expected}. The current State Machine revision is {}.",
                        target.revision.as_deref().unwrap_or("")
                    )
                ));
            }
            let revision = match target.revision {
                Some(r) => r,
                None => put_revision(db, a, &target.definition)?,
            };
            let (a, time) = publish(db, a, &revision, optional_text(p, "description", 256)?)?;
            Ok(json!({"stateMachineVersionArn":a,"creationDate":seconds(time)}))
        }
        "ListStateMachineVersions" => {
            fields(p, &["stateMachineArn", "maxResults", "nextToken"])?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            machine(db, a)?;
            list_page(
                db,
                app,
                op,
                p,
                (
                    "stateMachineVersions",
                    "WITH v AS (SELECT printf('%020d',9223372036854775807-version) AS cursor,version,created FROM machine_versions WHERE machine=?) SELECT cursor,version,created FROM v WHERE cursor>? ORDER BY cursor LIMIT ?",
                ),
                &[&a],
                |r| {
                    Ok((
                        r.get(0)?,
                        json!({"stateMachineVersionArn":format!("{a}:{}",r.get::<_,i64>(1)?),"creationDate":seconds(r.get(2)?)}),
                    ))
                },
            )
        }
        "DeleteStateMachineVersion" => {
            fields(p, &["stateMachineVersionArn"])?;
            let a = length(p, "stateMachineVersionArn", 1, 2000)?;
            let (base, q) = base_arn(app, a)?;
            let version = q
                .and_then(|x| x.parse::<i64>().ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| err("InvalidArn", "expected version ARN"))?;
            if db.query_row("SELECT 1 FROM machine_aliases,json_each(routes) WHERE machine=? AND json_extract(value,'$.stateMachineVersionArn')=? LIMIT 1",params![base,a], |_| Ok(())).optional()?.is_some() {
                bail!(err("ConflictException","version is routed by an alias"));
            }
            db.execute(
                "DELETE FROM machine_versions WHERE machine=? AND version=?",
                params![base, version],
            )?;
            Ok(json!({}))
        }
        "CreateStateMachineAlias" => {
            fields(p, &["name", "description", "routingConfiguration"])?;
            let alias = string(p, "name")?;
            name(alias)?;
            if alias.bytes().all(|b| b.is_ascii_digit()) {
                bail!(err("InvalidName", "alias cannot be all digits"));
            }
            let target = p["routingConfiguration"]
                .get(0)
                .ok_or_else(|| invalid("routingConfiguration is required"))?;
            let (base, _) = base_arn(app, string(target, "stateMachineVersionArn")?)?;
            let a = format!("{base}:{alias}");
            let configuration = routes(app, db, base, p)?;
            let description = optional_text(p, "description", 256)?;
            let date = now();
            let inserted = db.execute(
                "INSERT INTO machine_aliases VALUES(?,?,?,?,?,?) ON CONFLICT(arn) DO NOTHING",
                params![a, base, configuration, description, date, date],
            )?;
            if inserted == 0 {
                let row = alias_row(db, &a)?;
                if row["routingConfiguration"] != p["routingConfiguration"]
                    || row["description"].as_str() != description
                {
                    bail!(err(
                        "ConflictException",
                        "Failed to create alias because an alias with the same name and a different routing configuration already exists."
                    ));
                }
                return Ok(json!({"stateMachineAliasArn":a,"creationDate":row["creationDate"]}));
            }
            Ok(json!({"stateMachineAliasArn":a,"creationDate":seconds(date)}))
        }
        "UpdateStateMachineAlias" => {
            fields(
                p,
                &[
                    "stateMachineAliasArn",
                    "description",
                    "routingConfiguration",
                ],
            )?;
            let a = alias_arn(app, p)?;
            let old = alias_row(db, a)?;
            let (base, _) = base_arn(app, a)?;
            let new_routes = if p.get("routingConfiguration").is_some() {
                routes(app, db, base, p)?
            } else {
                old["routingConfiguration"].to_string()
            };
            let description = optional_text(p, "description", 256)?.or(old["description"].as_str());
            db.execute(
                "UPDATE machine_aliases SET routes=?,description=?,updated=? WHERE arn=?",
                params![new_routes, description, now(), a],
            )?;
            Ok(json!({"updateDate":seconds(now())}))
        }
        "DescribeStateMachineAlias" => {
            fields(p, &["stateMachineAliasArn"])?;
            alias_row(db, alias_arn(app, p)?)
        }
        "DeleteStateMachineAlias" => {
            fields(p, &["stateMachineAliasArn"])?;
            db.execute(
                "DELETE FROM machine_aliases WHERE arn=?",
                [alias_arn(app, p)?],
            )?;
            Ok(json!({}))
        }
        "ListStateMachineAliases" => {
            fields(p, &["stateMachineArn", "maxResults", "nextToken"])?;
            let a = arn(app, p, "stateMachineArn", "stateMachine")?;
            machine(db, a)?;
            list_page(
                db,
                app,
                op,
                p,
                (
                    "stateMachineAliases",
                    "SELECT arn,created,updated FROM machine_aliases WHERE machine=? AND arn>? ORDER BY arn LIMIT ?",
                ),
                &[&a],
                |r| {
                    let arn: String = r.get(0)?;
                    Ok((
                        arn.clone(),
                        json!({"stateMachineAliasArn":arn,"creationDate":seconds(r.get(1)?),"updateDate":seconds(r.get(2)?)}),
                    ))
                },
            )
        }
        _ => bail!(err("UnknownOperationException", "unsupported operation")),
    }
}
