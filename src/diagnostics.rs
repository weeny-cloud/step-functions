use crate::{asl, query};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;

const SCHEMA: &str = "SCHEMA_VALIDATION_FAILED";
const TRANSITION: &str = "MISSING_TRANSITION_TARGET";

#[derive(Serialize)]
pub struct Diagnostic {
    code: &'static str,
    message: String,
    severity: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<String>,
}

impl Diagnostic {
    fn error(code: &'static str, message: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            severity: "ERROR",
            location: Some(path.into()),
        }
    }

    pub fn message(&self) -> String {
        let at = self
            .location
            .as_ref()
            .map_or(String::new(), |loc| format!(" at {loc}"));
        format!("{}: {}{at}", self.code, self.message)
    }

    pub fn is_error(&self) -> bool {
        self.severity == "ERROR"
    }
}

fn location(path: &str, key: &str) -> String {
    format!("{path}/{}", key.replace('~', "~0").replace('/', "~1"))
}

fn required(body: &Value, keys: &[&str], path: &str, out: &mut Vec<Diagnostic>) {
    let absent: Vec<_> = keys
        .iter()
        .filter(|k| body.get(**k).is_none())
        .copied()
        .collect();
    if !absent.is_empty() {
        out.push(Diagnostic::error(
            SCHEMA,
            format!("These fields are required: [{}]", absent.join(", ")),
            path,
        ));
    }
}

fn exclusive(body: &Value, keys: &[&str], required: bool, path: &str, out: &mut Vec<Diagnostic>) {
    let present = keys.iter().filter(|k| body.get(**k).is_some()).count();
    let text = if present > 1 {
        "There should only be one"
    } else if present == 0 && required {
        "This object should have only one"
    } else {
        return;
    };
    out.push(Diagnostic::error(
        SCHEMA,
        format!("{text} of the following fields: [{}]", keys.join(", ")),
        path,
    ));
}

fn nonempty(body: &Value, key: &str, path: &str, out: &mut Vec<Diagnostic>) {
    if body[key].as_array().is_some_and(Vec::is_empty)
        || body[key].as_object().is_some_and(serde_json::Map::is_empty)
    {
        out.push(Diagnostic::error(
            SCHEMA,
            "Value cannot be empty",
            location(path, key),
        ));
    }
}

fn integer_bounds(
    body: &Value,
    key: &str,
    path: &str,
    min: i64,
    max: i64,
    out: &mut Vec<Diagnostic>,
) {
    if let Some(n) = body[key].as_i64() {
        let message = if n < min {
            format!("Minimum value is {min}")
        } else if n > max {
            format!("Maximum value is {max}")
        } else {
            return;
        };
        out.push(Diagnostic::error(SCHEMA, message, location(path, key)));
    }
}

fn target(
    states: &serde_json::Map<String, Value>,
    value: &Value,
    path: String,
    out: &mut Vec<Diagnostic>,
) {
    if let Some(name) = value.as_str()
        && !states.contains_key(name)
    {
        out.push(Diagnostic::error(
            TRANSITION,
            format!("Missing 'Next' target: {name}"),
            path,
        ));
    }
}

fn unsupported(field: &str, path: &str, out: &mut Vec<Diagnostic>) {
    out.push(Diagnostic::error(
        SCHEMA,
        format!("Field '{field}' is not supported"),
        path,
    ));
}

fn handlers(state: &Value, path: &str, out: &mut Vec<Diagnostic>) {
    for name in ["Retry", "Catch"] {
        if let Some(list) = state[name].as_array() {
            for (index, rule) in list.iter().enumerate() {
                let path = format!("{path}/{name}[{index}]");
                required(
                    rule,
                    if name == "Catch" {
                        &["Next"]
                    } else {
                        &["ErrorEquals"]
                    },
                    &path,
                    out,
                );
                nonempty(rule, "ErrorEquals", &path, out);
                if let Some(errors) = rule["ErrorEquals"].as_array()
                    && let Some(error_index) = errors.iter().position(|v| v == "States.ALL")
                    && (errors.len() != 1 || index + 1 != list.len())
                {
                    out.push(Diagnostic::error(
                        SCHEMA,
                        "States.ALL must appear alone and at end of list",
                        format!("{path}/ErrorEquals[{error_index}]"),
                    ));
                }
                if name == "Retry" {
                    if rule.get("JitterStrategy").is_some()
                        && !matches!(rule["JitterStrategy"].as_str(), Some("NONE" | "FULL"))
                    {
                        out.push(Diagnostic::error(
                            SCHEMA,
                            "Value should be one of the following: [NONE, FULL]",
                            format!("{path}/JitterStrategy"),
                        ));
                    }
                    if rule["BackoffRate"].as_f64().is_some_and(|n| n < 1.0) {
                        out.push(Diagnostic::error(
                            SCHEMA,
                            "Minimum value is 1.0",
                            format!("{path}/BackoffRate"),
                        ));
                    }
                    integer_bounds(rule, "MaxDelaySeconds", &path, 1, 99_999_999, out);
                }
            }
        }
    }
}

fn document(doc: &Value, parent: &str, names: &mut BTreeSet<String>, out: &mut Vec<Diagnostic>) {
    let root = if parent.is_empty() { "/" } else { parent };
    required(doc, &["States", "StartAt"], root, out);
    if doc.get("Version").is_some() && doc["Version"] != "1.0" {
        out.push(Diagnostic::error(
            SCHEMA,
            "Value should be one of the following: [1.0]",
            location(parent, "Version"),
        ));
    }
    integer_bounds(doc, "TimeoutSeconds", parent, 0, 31_536_000, out);
    nonempty(doc, "States", parent, out);
    let Some(states) = doc["States"].as_object() else {
        return;
    };
    let prefix = location(parent, "States");
    let mut graph = Vec::new();
    let mut terminal = false;
    for (name, state) in states {
        let at = location(&prefix, name);
        if !names.insert(name.clone()) {
            out.push(Diagnostic::error(
                "DUPLICATE_STATE_NAME",
                format!("Duplicate State name: {name}"),
                &at,
            ));
        }
        let ty = state["Type"].as_str().unwrap_or("");
        terminal |= matches!(ty, "Succeed" | "Fail") || state["End"] == true;
        if name.chars().count() > 80 {
            out.push(Diagnostic::error("INVALID_STATE_NAME",
                format!("Invalid State name: State '{name}' exceeds the 80-character limit allowed by the service"), &at));
        }

        match ty {
            "Task" | "Map" | "Pass" | "Wait" | "Parallel" => {
                exclusive(state, &["Next", "End"], true, &at, out)
            }
            "Fail" | "Succeed" => {
                for field in ["Next", "End"] {
                    if state.get(field).is_some() {
                        unsupported(field, &at, out);
                    }
                }
            }
            "Choice" => {
                if state.get("End").is_some() {
                    unsupported("End", &at, out);
                }
            }
            _ => {
                out.push(Diagnostic::error(SCHEMA,
                    "The field 'Type' should have one of these values: [Task, Wait, Pass, Succeed, Fail, Choice, Parallel, Map]",
                    location(&at, "Type")));
                continue;
            }
        }

        for field in ["Retry", "Catch", "Retries"] {
            if state.get(field).is_some()
                && (field == "Retries" || !matches!(ty, "Task" | "Map" | "Parallel"))
            {
                unsupported(field, &at, out);
            }
        }
        match ty {
            "Task" => {
                required(state, &["Resource"], &at, out);
                if let Some(resource) = state["Resource"].as_str()
                    && resource.starts_with("arn:aws:states:::aws-sdk:")
                    && !asl::known_resource(resource)
                {
                    out.push(Diagnostic::error(SCHEMA,
                        format!("The resource provided {resource} is not recognized. The value is not a valid resource ARN, or the resource is not available in this region."),
                        location(&at, "Resource")));
                }
                for (fixed, dynamic) in [
                    ("TimeoutSeconds", "TimeoutSecondsPath"),
                    ("HeartbeatSeconds", "HeartbeatSecondsPath"),
                ] {
                    exclusive(state, &[fixed, dynamic], false, &at, out);
                    integer_bounds(state, fixed, &at, 1, 99_999_999, out);
                }
            }
            "Choice" => {
                required(state, &["Choices"], &at, out);
                nonempty(state, "Choices", &at, out);
                if let Some(rules) = state["Choices"].as_array() {
                    for (i, rule) in rules.iter().enumerate() {
                        let path = format!("{at}/Choices[{i}]");
                        required(rule, &["Next"], &path, out);
                        if rule.get("Next").is_none() {
                            graph.push(Diagnostic::error(
                                TRANSITION,
                                "Missing transition pointer",
                                format!("{path}/Next"),
                            ));
                        }
                        target(states, &rule["Next"], format!("{path}/Next"), &mut graph);
                    }
                }
                target(
                    states,
                    &state["Default"],
                    location(&at, "Default"),
                    &mut graph,
                );
            }
            "Wait" => {
                exclusive(
                    state,
                    &["SecondsPath", "Seconds", "TimestampPath", "Timestamp"],
                    true,
                    &at,
                    out,
                );
                integer_bounds(state, "Seconds", &at, 0, 99_999_999, out);
                if let Some(ts) = state["Timestamp"].as_str()
                    && !query::is_expression(&state["Timestamp"])
                    && chrono::DateTime::parse_from_rfc3339(ts).is_err()
                {
                    out.push(Diagnostic::error(
                        SCHEMA,
                        "String does not match RFC3339 timestamp",
                        location(&at, "Timestamp"),
                    ));
                }
            }
            "Parallel" => {
                required(state, &["Branches"], &at, out);
                nonempty(state, "Branches", &at, out);
                if let Some(branches) = state["Branches"].as_array() {
                    for (i, branch) in branches.iter().enumerate() {
                        document(branch, &format!("{at}/Branches[{i}]"), names, out);
                    }
                }
            }
            "Map" => {
                exclusive(state, &["ItemProcessor", "Iterator"], true, &at, out);
                if let Some(n) = state["ToleratedFailurePercentage"].as_f64() {
                    let message = if n < 0.0 {
                        Some("Minimum value is 0.0")
                    } else if n > 100.0 {
                        Some("Maximum value is 100.0")
                    } else {
                        None
                    };
                    if let Some(message) = message {
                        out.push(Diagnostic::error(
                            SCHEMA,
                            message,
                            location(&at, "ToleratedFailurePercentage"),
                        ));
                    }
                }
                if let Some((type_, nested)) = ["ItemProcessor", "Iterator"]
                    .into_iter()
                    .find_map(|field| state.get(field).map(|nested| (field, nested)))
                {
                    document(nested, &location(&at, type_), names, out);
                }
            }
            "Fail" => {
                exclusive(state, &["Error", "ErrorPath"], false, &at, out);
                exclusive(state, &["Cause", "CausePath"], false, &at, out);
            }
            _ => {}
        }
        if matches!(ty, "Task" | "Map" | "Parallel") {
            handlers(state, &at, out);
        }
        if let Some(rules) = state["Catch"].as_array() {
            for (i, rule) in rules.iter().enumerate() {
                target(
                    states,
                    &rule["Next"],
                    format!("{at}/Catch[{i}]/Next"),
                    &mut graph,
                );
            }
        }
        target(states, &state["Next"], location(&at, "Next"), &mut graph);
    }
    target(
        states,
        &doc["StartAt"],
        location(parent, "StartAt"),
        &mut graph,
    );

    let mut reachable = BTreeSet::new();
    let mut queue = doc["StartAt"].as_str().into_iter().collect::<Vec<_>>();
    while let Some(name) = queue.pop() {
        if let Some(state) = states.get(name)
            && reachable.insert(name)
        {
            queue.extend(state["Next"].as_str());
            queue.extend(state["Default"].as_str());
            for field in ["Choices", "Catch"] {
                queue.extend(
                    state[field]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|r| r["Next"].as_str()),
                );
            }
        }
    }
    if out.is_empty()
        || states.values().any(|state| {
            matches!(
                state["Type"].as_str(),
                Some("Task" | "Wait" | "Pass" | "Parallel" | "Map")
            ) && state.get("Next").is_none()
                && state.get("End").is_none()
        })
    {
        for name in states.keys().filter(|n| !reachable.contains(n.as_str())) {
            graph.push(Diagnostic::error(
                TRANSITION,
                format!("State \"{name}\" is not reachable."),
                location(&prefix, name),
            ));
        }
    }
    out.extend(graph);
    if !terminal {
        out.push(Diagnostic {
            code: "MISSING_END_STATE",
            message: "Workflow has no terminal state".into(),
            severity: "ERROR",
            location: None,
        });
    }
}

pub fn json_error(raw: &str, error: &serde_json::Error) -> String {
    let detail = error.to_string();
    if detail.starts_with("key must be a string")
        && let Some(character) = raw
            .lines()
            .nth(error.line().saturating_sub(1))
            .and_then(|line| line.get(error.column().saturating_sub(1)..))
            .and_then(|text| text.chars().next())
    {
        return format!(
            "Unexpected character ('{character}' (code {})): was expecting double-quote to start field name",
            character as u32
        );
    }
    let token: String = raw
        .trim_start()
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .take(64)
        .collect();
    if !token.is_empty() && !matches!(token.as_str(), "true" | "false" | "null") {
        return format!(
            "Unrecognized token '{token}': was expecting (JSON String, Number, Array, Object or token 'null', 'true' or 'false')"
        );
    }
    detail
}

pub fn diagnose(raw: &str, warnings: bool) -> Vec<Diagnostic> {
    let doc = match serde_json::from_str::<Value>(raw) {
        Ok(doc) => doc,
        Err(error) => {
            let source: String = raw.chars().take(256).collect();
            let loc = format!(
                r#"[Source: (String)"{source}"; line: {}, column: {}]"#,
                error.line(),
                error.column()
            );
            return vec![Diagnostic::error(
                "INVALID_JSON_DESCRIPTION",
                format!("{}\n at {loc}", json_error(raw, &error)),
                loc,
            )];
        }
    };
    let mut out = Vec::new();
    document(&doc, "", &mut BTreeSet::new(), &mut out);
    if out.is_empty()
        && let Err(error) = asl::validate_format(&doc)
    {
        out.push(Diagnostic::error(SCHEMA, error.to_string(), "/"));
    }
    if warnings && let Some(states) = doc["States"].as_object() {
        let variables: BTreeSet<_> = states
            .values()
            .filter_map(|state| state["Assign"].as_object())
            .flat_map(|map| map.keys().map(String::as_str))
            .collect();
        for (name, state) in states {
            if let Some(variable) = state["Output"]
                .as_str()
                .and_then(|text| text.strip_prefix("{%"))
                .and_then(|text| text.strip_suffix("%}"))
                .and_then(|text| text.trim().strip_prefix('$'))
                .filter(|name| {
                    !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_')
                })
                .filter(|name| *name != "states" && !variables.contains(name))
            {
                out.push(Diagnostic {
                    code: "POSSIBLY_UNDEFINED_VARIABLE",
                    message: format!("Variable '{variable}' is possibly not defined."),
                    severity: "WARNING",
                    location: Some(location(&location("/States", name), "Output")),
                });
            }
        }
    }
    out
}
