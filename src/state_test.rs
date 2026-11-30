use crate::{
    App,
    api::{err, fields, invalid, length, string},
    asl, engine, query,
    store::{new_id, now},
    tasks::{self, Call, Outcome},
};
use anyhow::{Result, bail};
use serde_json::{Map, Value, json};
use std::time::Duration;

fn document(raw: &str, selected: Option<&str>) -> Result<Value> {
    if raw.len() > 1_048_576 {
        bail!(err("InvalidDefinition", "definition exceeds 1 MiB"));
    }
    let mut doc: Value = serde_json::from_str(raw).map_err(|_| {
        err(
            "InvalidDefinition",
            "The state definition must be valid JSON",
        )
    })?;
    let state = if let Some(selected) = selected {
        query::inherit(&mut doc, false);
        doc["States"]
            .get(selected)
            .cloned()
            .ok_or_else(|| invalid("State not found in definition"))?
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
    asl::validate_format(&json!({"StartAt":"Test","States":state_map}))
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
        bail!(invalid(&format!(
            "1 validation error detected: Value '{}' at 'mock.fieldValidationMode' failed to satisfy constraint: Member must satisfy enum value set: [STRICT, PRESENT, NONE]",
            mock["fieldValidationMode"].as_str().unwrap_or_default()
        )));
    }
    if mock.get("result").is_some() == mock.get("errorOutput").is_some() {
        bail!(invalid(
            "A test mock should have only one of the following fields: [result, errorOutput]."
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
    raw: &Value,
    (code, cause): (String, String),
    retries: u64,
    jsonata_context: Option<(&Map<String, Value>, &Value)>,
    inspect: &mut Value,
) -> Value {
    let mut response = json!({"status":"FAILED","error":code,"cause":cause});
    if matches!(
        code.as_str(),
        "States.Runtime" | "States.ReferencePathConflict"
    ) {
        return response;
    }
    if let Some((index, rule)) = state["Retry"].as_array().and_then(|rules| {
        rules
            .iter()
            .enumerate()
            .find(|(_, rule)| engine::matches(rule, &code))
    }) {
        inspect["errorDetails"] = json!({"retryIndex":index});
        if retries < rule["MaxAttempts"].as_u64().unwrap_or(3) {
            let delay = rule["IntervalSeconds"].as_u64().unwrap_or(1) as f64
                * rule["BackoffRate"]
                    .as_f64()
                    .unwrap_or(2.)
                    .powf(retries as f64);
            inspect["errorDetails"] = json!({"retryIndex":index,"retryBackoffIntervalSeconds":delay.min(rule["MaxDelaySeconds"].as_u64().map_or(f64::MAX,|v|v as f64))});
            response["status"] = json!("RETRIABLE");
            return response;
        }
    }
    if let Some((index, rule)) = state["Catch"].as_array().and_then(|rules| {
        rules
            .iter()
            .enumerate()
            .find(|(_, rule)| engine::matches(rule, &code))
    }) {
        let details = json!({"Error":code,"Cause":cause});
        let caught = if let Some((variables, context)) = jsonata_context {
            let eval = query::Eval::new(variables, context.clone(), raw, None, Some(&details));
            eval.field(rule, "Output")
                .map(|output| output.unwrap_or(details))
        } else {
            asl::merge(raw.clone(), details, rule.get("ResultPath"))
        };
        inspect["errorDetails"] = json!({"catchIndex":index});
        match caught.and_then(|value| asl::encoded(&value)) {
            Ok(value) => {
                response["status"] = json!("CAUGHT_ERROR");
                response["nextState"] = rule["Next"].clone();
                response["output"] = json!(value);
            }
            Err(error) => {
                response["error"] = json!(evaluation_code(&error));
                response["cause"] = json!(error.to_string());
            }
        }
    }
    response
}

fn evaluation_code(error: &anyhow::Error) -> &'static str {
    if error.is::<asl::PayloadLimit>() {
        "States.DataLimitExceeded"
    } else if error.is::<query::QueryError>() {
        "States.QueryEvaluationError"
    } else if error.is::<asl::ResultPathConflict>() {
        "States.ReferencePathConflict"
    } else {
        "States.Runtime"
    }
}

fn state_count(configuration: &Value, key: &str) -> Result<Option<u64>> {
    configuration.get(key).map(|value| {
        value.as_u64().filter(|n| *n <= 99_999_999).ok_or_else(|| {
            let bound = if value.as_i64().is_some_and(|n| n < 0) {
                "greater than or equal to 0"
            } else { "less than or equal to 99999999" };
            invalid(&format!("1 validation error detected: Value '{value}' at 'stateConfiguration.{key}' failed to satisfy constraint: Member must have value {bound}"))
        })
    }).transpose()
}

fn validate_mock_payload(
    mock: &Value,
    resource: &str,
    ty: &str,
    state: &Value,
    body: &Value,
) -> Result<()> {
    if ty == "Parallel"
        && body
            .as_array()
            .is_none_or(|a| a.len() != state["Branches"].as_array().unwrap().len())
    {
        bail!(invalid(
            "Mocked result must contain the same number of items as number of Parallel branches."
        ));
    }
    if mock["fieldValidationMode"] == "NONE" || resource.ends_with(".waitForTaskToken") {
        return Ok(());
    }
    let fields: &[(&str, &str)] = if resource.starts_with("arn:aws:states:::lambda:invoke") {
        &[("Payload", "string"), ("StatusCode", "number")]
    } else if resource.starts_with("arn:aws:states:::dynamodb:") {
        &[("Item", "object"), ("Attributes", "object")]
    } else if resource.starts_with("arn:aws:states:::glue:startJobRun") {
        &[("JobRun", "object")]
    } else {
        &[]
    };
    for (key, ty) in fields {
        if let Some(value) = body.get(key) {
            let valid = match *ty {
                "string" => value.is_string(),
                "object" => value.is_object(),
                _ => value.is_number(),
            };
            if !valid {
                let article = if *ty == "object" { "an" } else { "a" };
                bail!(invalid(&format!(
                    "Mock result schema validation error: Field '{key}' must be {article} {ty}"
                )));
            }
        }
    }
    Ok(())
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
    let role = p
        .get("roleArn")
        .map(|_| length(&p, "roleArn", 1, 256))
        .transpose()?;
    let level = p
        .get("inspectionLevel")
        .map(|_| string(&p, "inspectionLevel"))
        .transpose()?
        .unwrap_or("INFO");
    if !matches!(level, "INFO" | "DEBUG" | "TRACE") {
        bail!(invalid(&format!(
            "1 validation error detected: Value '{level}' at 'inspectionLevel' failed to satisfy constraint: Member must satisfy enum value set: [INFO, DEBUG, TRACE]"
        )));
    }
    if p.get("revealSecrets").is_some_and(|v| !v.is_boolean()) {
        bail!(invalid("invalid revealSecrets"));
    }
    let variables = p
        .get("variables")
        .map(|_| {
            string(&p, "variables").and_then(|text| {
                serde_json::from_str::<serde_json::Map<String, Value>>(text)
                    .map_err(|_| invalid("variables must be a JSON object"))
            })
        })
        .transpose()?
        .unwrap_or_default();
    let selected = p
        .get("stateName")
        .map(|_| {
            let value = string(&p, "stateName")?;
            if value.is_empty() {
                bail!(invalid("1 validation error detected: Value at 'stateName' failed to satisfy constraint: Member must have length greater than or equal to 1"));
            }
            length(&p, "stateName", 1, 80)
        })
        .transpose()?;
    let state = document(string(&p, "definition")?, selected)?;
    let input = crate::api::execution_input(&p)?;
    let raw: Value = serde_json::from_str(input)?;
    let mut mock = mock_result(p.get("mock"))?;
    let ty = asl::string(&state, "Type")?;
    let resource = state["Resource"].as_str().unwrap_or("");
    let jsonata = query::jsonata(&state);
    if mock.is_some() && p["revealSecrets"] == true {
        bail!(invalid(
            "TestState does not support RevealSecrets when a mock is specified."
        ));
    }
    if mock.is_none() && matches!(ty, "Map" | "Parallel") {
        bail!(err(
            "InvalidDefinition",
            "TestState API does not support Map or Parallel states. Supported state types include Pass, Wait, Choice, Succeed, Fail, and Task."
        ));
    }
    if mock.is_none()
        && (resource.ends_with(".waitForTaskToken")
            || resource.ends_with(".sync")
            || crate::activity::resource(resource))
    {
        bail!(invalid(
            "test requires a mocked result or error for this state"
        ));
    }
    if !matches!(ty, "Task" | "Map" | "Parallel") && mock.is_some() {
        bail!(invalid(&format!(
            "State type '{ty}' is not supported when a mock is specified"
        )));
    }
    if ty == "Task" && mock.is_none() {
        let role =
            role.ok_or_else(|| invalid("RoleArn must be specified when testing a Task state"))?;
        if role != app.cfg.role_arn {
            bail!(err("AccessDeniedException", "role is not bound"));
        }
        if !matches!(
            resource,
            asl::SQS | asl::SQS_SDK | asl::EVENTS | asl::EVENTS_SDK
        ) {
            bail!(invalid("this Task resource has no local live integration"));
        }
    }
    if let Some(Ok(result)) = &mock {
        validate_mock_payload(&p["mock"], resource, ty, &state, result)?;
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
    let configuration = &p["stateConfiguration"];
    if !configuration.is_null() {
        fields(
            configuration,
            &[
                "retrierRetryCount",
                "mapIterationFailureCount",
                "errorCausedByState",
            ],
        )?;
    }
    let retries = state_count(configuration, "retrierRetryCount")?.unwrap_or(0);
    let iteration_failures = state_count(configuration, "mapIterationFailureCount")?;
    if let Some(caused_by) = configuration.get("errorCausedByState") {
        let name = caused_by
            .as_str()
            .ok_or_else(|| invalid("invalid errorCausedByState"))?;
        if ty != "Map"
            || crate::fanout::processor(&state)["States"]
                .get(name)
                .is_none()
        {
            bail!(invalid(
                "The ErrorCausedByState specified was not found in the state definition"
            ));
        }
    }
    let mut inspect = json!({"input":input});
    let jsonata_context = jsonata.then_some((&variables, &ctx));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    let evaluated = async {
        let effective = asl::select(&raw, state.get("InputPath"))?;
        inspect["afterInputPath"] = json!(if effective == raw {
            input.to_owned()
        } else {
            effective.to_string()
        });
        let mut next = state["Next"].as_str();
        let mut rule = None;
        let eval =
            jsonata.then(|| query::Eval::new(&variables, ctx.clone(), &effective, None, None));
        let output = match ty {
            "Task" | "Map" | "Parallel" => {
                let parameters = if let Some(eval) = &eval {
                    eval.field(&state, "Arguments")?
                        .unwrap_or_else(|| effective.clone())
                } else {
                    asl::parameters(&state, &effective, &ctx, "Parameters")?
                };
                inspect[if jsonata {
                    "afterArguments"
                } else {
                    "afterParameters"
                }] = json!(parameters.to_string());
                if ty == "Map" {
                    let items = if let Some(eval) = &eval {
                        eval.field(&state, "Items")?
                            .unwrap_or_else(|| effective.clone())
                    } else {
                        asl::select(&effective, state.get("ItemsPath"))?
                    };
                    let items = items
                        .as_array()
                        .ok_or_else(|| invalid("Map items must be an array"))?;
                    if !jsonata {
                        inspect["afterItemsPath"] = json!(serde_json::to_string(items)?);
                    }
                    for (field, output) in [
                        ("MaxConcurrency", "maxConcurrency"),
                        ("ToleratedFailureCount", "toleratedFailureCount"),
                        ("ToleratedFailurePercentage", "toleratedFailurePercentage"),
                    ] {
                        if let Some(setting) = state.get(field) {
                            inspect[output] = setting.clone();
                        }
                    }
                    if iteration_failures.is_some_and(|n| n > items.len() as u64) {
                        bail!(invalid(
                            "Map iteration failure count must be less than or equal to the number of Map iterations"
                        ));
                    }
                    if let Some(selector) = state.get("ItemSelector")
                        && !jsonata
                    {
                        let transformed = items.iter().enumerate().map(|(index,item)| {
                            let mut context = ctx.clone();
                            context["Map"] = json!({"Item":{"Value":item,"Index":index,"Source":"STATE_DATA"}});
                            asl::parameters(&json!({"ItemSelector":selector}), &effective, &context, "ItemSelector")
                        }).collect::<Result<Vec<_>>>()?;
                        inspect["afterItemSelector"] = json!(Value::Array(transformed).to_string());
                    }
                    if let Some(count) = iteration_failures {
                        let failed_count = state["ToleratedFailureCount"]
                            .as_u64()
                            .is_some_and(|limit| count > limit);
                        let failed_fraction = state["ToleratedFailurePercentage"]
                            .as_f64()
                            .is_some_and(|limit| {
                                !items.is_empty()
                                    && 100.0 * count as f64 / items.len() as f64 > limit
                            });
                        if failed_count || failed_fraction {
                            mock = Some(Err((
                                "States.ExceedToleratedFailureThreshold".into(),
                                "The specified tolerated failure threshold was exceeded".into(),
                            )));
                        }
                    }
                }
                let result = match mock.take() {
                    Some(result) => result,
                    None => {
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
                            &raw,
                            (code, cause),
                            retries,
                            jsonata_context,
                            &mut inspect,
                        ));
                    }
                };
                inspect["result"] = json!(value.to_string());
                if jsonata {
                    let eval =
                        query::Eval::new(&variables, ctx.clone(), &effective, Some(&value), None);
                    let output = eval.field(&state, "Output")?.unwrap_or(value);
                    return Ok(
                        json!({"status":"SUCCEEDED","output":asl::encoded(&output)?,"nextState":next}),
                    );
                }
                let selected = asl::parameters(&state, &value, &ctx, "ResultSelector")?;
                inspect["afterResultSelector"] = json!(selected.to_string());
                let merged = asl::merge(raw.clone(), selected, state.get("ResultPath"))?;
                inspect["afterResultPath"] = json!(merged.to_string());
                merged
            }
            "Pass" if jsonata => effective,
            "Pass" => {
                let parameters = asl::parameters(&state, &effective, &ctx, "Parameters")?;
                inspect["afterParameters"] = json!(parameters.to_string());
                let result = state.get("Result").cloned().unwrap_or(parameters);
                inspect["afterResultSelector"] = json!(result.to_string());
                let merged = asl::merge(raw.clone(), result, state.get("ResultPath"))?;
                inspect["afterResultPath"] = json!(merged.to_string());
                merged
            }
            "Choice" => {
                if let Some(eval) = &eval {
                    for (index, choice) in state["Choices"].as_array().unwrap().iter().enumerate() {
                        let field = format!("Choices[{index}]/Condition");
                        let condition = eval.field_at(choice, "Condition", &field)?.unwrap();
                        if condition
                            .as_bool()
                            .ok_or_else(|| query::error(&field, "expected a boolean"))?
                        {
                            rule = Some(choice);
                            break;
                        }
                    }
                    next = rule
                        .and_then(|choice| choice["Next"].as_str())
                        .or(state["Default"].as_str());
                } else {
                    next = asl::choice(&state, &effective, &ctx)?;
                }
                if next.is_none() {
                    return Ok(
                        json!({"status":"FAILED","error":"States.Runtime","cause":"The Choice state's conditions did not match any of the input, and no Default was specified."}),
                    );
                }
                effective
            }
            "Wait" => {
                if let Some(eval) = &eval {
                    let key = if state.get("Timestamp").is_some() {
                        "Timestamp"
                    } else {
                        "Seconds"
                    };
                    let value = eval.field(&state, key)?.unwrap();
                    asl::deadline(&json!({(key):value}), &effective, now())
                        .map_err(|e| query::error(key, e))?;
                } else {
                    asl::deadline(&state, &effective, now())?;
                }
                effective
            }
            "Fail" => {
                let (error, cause) = if let Some(eval) = &eval {
                    (
                        eval.string_field(&state, "Error")?,
                        eval.string_field(&state, "Cause")?,
                    )
                } else {
                    (
                        asl::fail_value(&state, &raw, &ctx, "Error", "ErrorPath")?,
                        asl::fail_value(&state, &raw, &ctx, "Cause", "CausePath")?,
                    )
                };
                return Ok(
                    json!({"status":"FAILED","error":error.unwrap_or_default(),"cause":cause.unwrap_or_default()}),
                );
            }
            _ => effective,
        };
        let output = if let Some(eval) = &eval {
            eval.field(rule.unwrap_or(&state), "Output")?
                .unwrap_or(output)
        } else {
            asl::select(&output, state.get("OutputPath"))?
        };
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
        Ok(Err(error)) => failure(
            &state,
            &raw,
            (evaluation_code(&error).into(), error.to_string()),
            retries,
            jsonata_context,
            &mut inspect,
        ),
        Err(_) => {
            json!({"status":"FAILED","error":"States.Timeout","cause":"TestState exceeded five minutes"})
        }
    };
    if level != "INFO" {
        result["inspectionData"] = inspect;
    }
    Ok(result)
}
