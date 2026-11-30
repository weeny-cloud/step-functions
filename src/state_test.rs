use crate::{
    App,
    api::{err, fields, invalid, string},
    asl, engine,
    store::{new_id, now},
    tasks::{self, Call, Outcome},
};
use anyhow::{Result, bail};
use serde_json::{Value, json};
use std::time::Duration;

fn document(raw: &str, selected: Option<&str>) -> Result<Value> {
    if raw.len() > 1_048_576 {
        bail!(err("InvalidDefinition", "definition exceeds 1 MiB"));
    }
    let doc: Value =
        serde_json::from_str(raw).map_err(|e| err("InvalidDefinition", e.to_string()))?;
    let state = if let Some(selected) = selected {
        asl::validate(&doc).map_err(|e| err("InvalidDefinition", e.to_string()))?;
        doc["States"]
            .get(selected)
            .cloned()
            .ok_or_else(|| err("InvalidDefinition", "stateName does not exist"))?
    } else {
        doc
    };
    let mut state_map = serde_json::Map::from_iter([("Test".into(), state.clone())]);
    let targets = state
        .get("Next")
        .into_iter()
        .chain(state.get("Default"))
        .chain(
            state["Choices"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.get("Next")),
        )
        .chain(
            state["Catch"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v.get("Next")),
        );
    for target in targets.filter_map(Value::as_str) {
        state_map
            .entry(target.to_owned())
            .or_insert(json!({"Type":"Succeed"}));
    }
    if let Some(value) = state_map["Test"].as_object_mut()
        && matches!(
            state["Type"].as_str(),
            Some("Task" | "Pass" | "Wait" | "Parallel" | "Map")
        )
        && state.get("Next").is_none()
        && state.get("End").is_none()
    {
        value.insert("End".into(), json!(true));
    }
    // A stand-alone Choice can intentionally fail when none of its rules match.
    state_map.insert("__WeenyTestTerminal".into(), json!({"Type":"Succeed"}));
    asl::validate(&json!({"StartAt":"Test","States":state_map}))
        .map_err(|e| err("InvalidDefinition", e.to_string()))?;
    Ok(state)
}

fn mock_result(mock: Option<&Value>) -> Result<Option<Outcome>> {
    let Some(mock) = mock else {
        return Ok(None);
    };
    fields(mock, &["result", "errorOutput", "fieldValidationMode"])?;
    if mock
        .get("fieldValidationMode")
        .is_some_and(|v| !matches!(v.as_str(), Some("STRICT" | "PRESENT" | "NONE")))
    {
        bail!(invalid("invalid fieldValidationMode"));
    }
    if mock.get("result").is_some() == mock.get("errorOutput").is_some() {
        bail!(invalid(
            "mock requires exactly one of result or errorOutput"
        ));
    }
    if mock.get("result").is_some() {
        let result = string(mock, "result")?;
        if result.len() > 262144 {
            bail!(invalid("mock result exceeds 256 KiB"));
        }
        return Ok(Some(Ok(
            serde_json::from_str(result).map_err(|_| invalid("mock result must be JSON"))?
        )));
    }
    let error = &mock["errorOutput"];
    fields(error, &["error", "cause"])?;
    let code = string(error, "error")?;
    let cause = string(error, "cause")?;
    Ok(Some(Err((code.into(), cause.into()))))
}

fn failure(
    state: &Value,
    raw: Value,
    code: String,
    cause: String,
    retries: u64,
    inspect: &mut Value,
) -> Value {
    let mut response = json!({"status":"FAILED","error":code,"cause":cause});
    if code == "States.Runtime" {
        return response;
    }
    if let Some((index, rule)) = state["Retry"].as_array().and_then(|rules| {
        rules
            .iter()
            .enumerate()
            .find(|(_, rule)| engine::matches(rule, &code))
    }) && retries < rule["MaxAttempts"].as_u64().unwrap_or(3)
    {
        let delay = rule["IntervalSeconds"].as_u64().unwrap_or(1) as f64
            * rule["BackoffRate"]
                .as_f64()
                .unwrap_or(2.)
                .powf(retries as f64);
        inspect["errorDetails"] = json!({"retryIndex":index,"retryBackoffIntervalSeconds":delay.min(rule["MaxDelaySeconds"].as_u64().map_or(f64::MAX,|v|v as f64))});
        response["status"] = json!("RETRIABLE");
    } else if let Some((index, rule)) = state["Catch"].as_array().and_then(|rules| {
        rules
            .iter()
            .enumerate()
            .find(|(_, rule)| engine::matches(rule, &code))
    }) && let Ok(value) = asl::merge(
        raw,
        json!({"Error":code,"Cause":cause}),
        rule.get("ResultPath"),
    )
    .and_then(|x| asl::encoded(&x))
    {
        inspect["errorDetails"] = json!({"catchIndex":index});
        response["status"] = json!("CAUGHT_ERROR");
        response["nextState"] = rule["Next"].clone();
        response["output"] = json!(value);
    }
    response
}

pub async fn test(app: &App, p: Value) -> Result<Value> {
    fields(
        &p,
        &[
            "definition",
            "input",
            "roleArn",
            "inspectionLevel",
            "revealSecrets",
            "mock",
            "stateName",
            "context",
            "stateConfiguration",
            "variables",
        ],
    )?;
    if let Some(c) = &app.cluster
        && !c.ready().await
    {
        bail!(crate::api::unavailable());
    }
    if p.get("roleArn").is_some() && string(&p, "roleArn")? != app.cfg.role_arn {
        bail!(err("AccessDeniedException", "role is not bound"));
    }
    let level = p
        .get("inspectionLevel")
        .map(|_| string(&p, "inspectionLevel"))
        .transpose()?
        .unwrap_or("INFO");
    if !matches!(level, "INFO" | "DEBUG" | "TRACE") {
        bail!(invalid("invalid inspectionLevel"));
    }
    if p.get("revealSecrets").is_some_and(|v| !v.is_boolean()) {
        bail!(invalid("invalid revealSecrets"));
    }
    if p.get("variables").is_some() {
        bail!(invalid(
            "workflow variables are outside the JSONPath subset"
        ));
    }
    let selected = p
        .get("stateName")
        .map(|_| string(&p, "stateName"))
        .transpose()?;
    let state = document(string(&p, "definition")?, selected)?;
    let input = crate::api::execution_input(&p)?;
    let raw: Value = serde_json::from_str(input)?;
    let mut mock = mock_result(p.get("mock"))?;
    let ty = asl::string(&state, "Type")?;
    let resource = state["Resource"].as_str().unwrap_or("");
    if matches!(ty, "Map" | "Parallel")
        || resource == asl::SQS_CALLBACK
        || crate::activity::resource(resource)
    {
        if mock.is_none() {
            bail!(invalid(
                "test requires a mocked result or error for this state"
            ));
        }
    } else if ty != "Task" && mock.is_some() {
        bail!(invalid("mock is supported for Task, Parallel or Map"));
    }
    let mut ctx = json!({});
    if p.get("context").is_some() {
        if mock.is_none() {
            bail!(invalid("context requires mock"));
        }
        ctx = serde_json::from_str(string(&p, "context")?)
            .map_err(|_| invalid("context must be JSON"))?;
        if !ctx.is_object() {
            bail!(invalid("context must be an object"));
        }
    }
    let retries = if let Some(configuration) = p.get("stateConfiguration") {
        fields(configuration, &["retrierRetryCount"])?;
        configuration
            .get("retrierRetryCount")
            .map_or(Some(0), Value::as_u64)
            .filter(|n| *n <= 99_999_999)
            .ok_or_else(|| invalid("invalid retrierRetryCount"))?
    } else {
        0
    };
    let mut inspect = json!({"input":input});
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    let evaluated = async {
        let effective = asl::select(&raw, state.get("InputPath"))?;
        inspect["afterInputPath"] = json!(if effective == raw {
            input.to_owned()
        } else {
            effective.to_string()
        });
        let mut next = state["Next"].as_str();
        let output = match ty {
            "Task" | "Map" | "Parallel" => {
                let parameters = asl::parameters(&state, &effective, &ctx, "Parameters")?;
                inspect["afterParameters"] = json!(parameters.to_string());
                let result = match mock.take() {
                    Some(result) => result,
                    None => {
                        if p.get("roleArn").is_none() {
                            bail!(invalid("roleArn is required for live tasks"));
                        }
                        let machine = format!(
                            "arn:aws:states:{}:{}:stateMachine:TestState",
                            app.cfg.region, app.cfg.account_id
                        );
                        let execution = format!(
                            "arn:aws:states:{}:{}:execution:TestState:{}",
                            app.cfg.region,
                            app.cfg.account_id,
                            new_id()
                        );
                        tasks::send(
                            app,
                            &Call {
                                execution: execution.clone(),
                                execution_id: execution,
                                machine,
                                resource: resource.into(),
                                claim: 0,
                                started: now(),
                                timeout_ms: None,
                                parameters,
                            },
                        )
                        .await
                    }
                };
                let value = match result {
                    Ok(value) => value,
                    Err((code, cause)) => {
                        return Ok(failure(
                            &state,
                            raw.clone(),
                            code,
                            cause,
                            retries,
                            &mut inspect,
                        ));
                    }
                };
                inspect["result"] = json!(value.to_string());
                let selected = asl::parameters(&state, &value, &ctx, "ResultSelector")?;
                inspect["afterResultSelector"] = json!(selected.to_string());
                let merged = asl::merge(raw.clone(), selected, state.get("ResultPath"))?;
                inspect["afterResultPath"] = json!(merged.to_string());
                merged
            }
            "Pass" => {
                let parameters = asl::parameters(&state, &effective, &ctx, "Parameters")?;
                inspect["afterParameters"] = json!(parameters.to_string());
                let result = state.get("Result").cloned().unwrap_or(parameters);
                let merged = asl::merge(raw.clone(), result, state.get("ResultPath"))?;
                inspect["afterResultPath"] = json!(merged.to_string());
                merged
            }
            "Choice" => {
                next = asl::choice(&state, &effective)?;
                if next.is_none() {
                    return Ok(
                        json!({"status":"FAILED","error":"States.NoChoiceMatched","cause":"No Choice matched and no Default was provided"}),
                    );
                }
                effective
            }
            "Wait" => {
                let time = now();
                let due = asl::deadline(&state, &effective, time)?;
                if due > time {
                    tokio::time::sleep(Duration::from_millis((due - time) as u64)).await;
                }
                effective
            }
            "Fail" => {
                return Ok(
                    json!({"status":"FAILED","error":state["Error"].as_str().unwrap_or(""),"cause":state["Cause"].as_str().unwrap_or("")}),
                );
            }
            _ => effective,
        };
        let output = asl::select(&output, state.get("OutputPath"))?;
        let output = if output == raw {
            input.to_string()
        } else {
            asl::encoded(&output)?
        };
        let mut response = json!({"status":"SUCCEEDED","output":output});
        if let Some(next) = next {
            response["nextState"] = json!(next);
        }
        Ok::<_, anyhow::Error>(response)
    };
    let mut result = match tokio::time::timeout_at(deadline, evaluated).await {
        Ok(Ok(value)) => value,
        Ok(Err(e)) if e.is::<crate::api::ApiError>() => return Err(e),
        Ok(Err(e)) => {
            let code = if e.is::<asl::PayloadLimit>() {
                "States.DataLimitExceeded"
            } else if e.is::<asl::ResultPathConflict>() {
                "States.ResultPathMatchFailure"
            } else {
                "States.Runtime"
            };
            failure(
                &state,
                raw,
                code.into(),
                e.to_string(),
                retries,
                &mut inspect,
            )
        }
        Err(_) => {
            json!({"status":"FAILED","error":"States.Timeout","cause":"TestState exceeded five minutes"})
        }
    };
    if level != "INFO" {
        result["inspectionData"] = inspect;
    }
    Ok(result)
}
