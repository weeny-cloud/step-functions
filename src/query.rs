use crate::{
    asl,
    store::{Run, new_id, now},
};
use anyhow::{Result, bail, ensure};
use jlens_core::{Bindings, Expression, HostCall, HostFunction, Options};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

const MAX_EXPRESSIONS: usize = 64;
const MAX_EXPRESSION_BYTES: usize = 16 * 1024;
const DATA_LIMIT: usize = 256 * 1024;

pub fn jsonata(value: &Value) -> bool {
    value["QueryLanguage"] == "JSONata"
}

pub fn inherit(document: &mut Value, inherited: bool) {
    let language = document
        .get("QueryLanguage")
        .map_or(inherited, |_| jsonata(document));
    if let Some(states) = document.get_mut("States").and_then(Value::as_object_mut) {
        for state in states.values_mut() {
            let state_language = state
                .get("QueryLanguage")
                .map_or(language, |_| jsonata(state));
            if state_language && state.get("QueryLanguage").is_none() {
                state["QueryLanguage"] = json!("JSONata");
            }
            if let Some(branches) = state.get_mut("Branches").and_then(Value::as_array_mut) {
                for branch in branches {
                    inherit(branch, language);
                }
            }
            for field in ["ItemProcessor", "Iterator"] {
                if let Some(processor) = state.get_mut(field) {
                    inherit(processor, language);
                }
            }
        }
    }
}

fn source(text: &str) -> Option<&str> {
    text.strip_prefix("{%")
        .and_then(|s| s.strip_suffix("%}"))
        .map(str::trim)
}

pub fn variable_references(document: &Value) -> Map<String, Value> {
    fn expressions(value: &Value, names: &mut std::collections::BTreeSet<String>) {
        match value {
            Value::String(text) => {
                if let Some(source) = source(text)
                    && let Ok(expression) = Expression::compile(source)
                {
                    names.extend(
                        expression
                            .reads()
                            .bindings()
                            .keys()
                            .filter(|name| *name != "states")
                            .cloned(),
                    );
                }
            }
            Value::Object(map) => map.values().for_each(|value| expressions(value, names)),
            Value::Array(array) => array.iter().for_each(|value| expressions(value, names)),
            _ => {}
        }
    }
    fn scopes(document: &Value, output: &mut Map<String, Value>) {
        let Some(states) = document["States"].as_object() else {
            return;
        };
        for (name, state) in states {
            if jsonata(state) {
                let mut names = std::collections::BTreeSet::new();
                for key in [
                    "Assign",
                    "Output",
                    "Arguments",
                    "Items",
                    "ItemSelector",
                    "Choices",
                    "Catch",
                    "Error",
                    "Cause",
                    "Seconds",
                    "Timestamp",
                    "TimeoutSeconds",
                    "HeartbeatSeconds",
                    "MaxConcurrency",
                ] {
                    if let Some(value) = state.get(key) {
                        expressions(value, &mut names);
                    }
                }
                if !names.is_empty() {
                    output.insert(name.to_owned(), json!(names));
                }
            }
            if let Some(branches) = state["Branches"].as_array() {
                for branch in branches {
                    scopes(branch, output);
                }
            }
            if let Some(processor) = state.get("ItemProcessor").or_else(|| state.get("Iterator")) {
                scopes(processor, output);
            }
        }
    }
    let mut document = document.clone();
    inherit(&mut document, false);
    let mut output = Map::new();
    scopes(&document, &mut output);
    output
}

pub fn is_expression(value: &Value) -> bool {
    value.as_str().and_then(source).is_some()
}

pub fn validate(value: &Value, budget: &mut usize) -> Result<()> {
    match value {
        Value::String(text) if text.starts_with("{%") || text.ends_with("%}") => {
            let Some(expression) = source(text) else {
                bail!("JSONata expression must use matching delimiters")
            };
            ensure!(
                *budget > 0,
                "state exceeds the JSONata expression count limit"
            );
            *budget -= 1;
            ensure!(
                expression.len() <= MAX_EXPRESSION_BYTES,
                "JSONata expression exceeds the local byte limit"
            );
            Expression::compile(expression)?;
        }
        Value::Object(map) => {
            for value in map.values() {
                validate(value, budget)?;
            }
        }
        Value::Array(array) => {
            for value in array {
                validate(value, budget)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub fn validate_fields(state: &Value, fields: &[&str]) -> Result<()> {
    let mut remaining = MAX_EXPRESSIONS;
    for &key in fields {
        if let Some(value) = state.get(key) {
            validate(value, &mut remaining)?;
        }
    }
    if let Some(assign) = state.get("Assign") {
        let Some(map) = assign.as_object() else {
            bail!("Assign must be an object")
        };
        for name in map.keys() {
            let mut chars = name.chars();
            ensure!(
                name != "states"
                    && chars.next().is_some_and(|c| c == '_' || c.is_alphabetic())
                    && chars.all(|c| c == '_' || c.is_alphanumeric()),
                "invalid workflow variable {name}"
            );
        }
    }
    Ok(())
}

#[derive(Debug)]
pub struct QueryError {
    pub location: String,
    message: String,
}
impl std::fmt::Display for QueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for QueryError {}

pub fn error(field: &str, description: impl std::fmt::Display) -> anyhow::Error {
    QueryError {
        location: field.to_owned(),
        message: format!("JSONata evaluation failed for '{field}': {description}"),
    }
    .into()
}

fn expression_error(
    field: &str,
    source: &str,
    detail: Option<&jlens_core::Error>,
) -> anyhow::Error {
    let reason = detail.map_or_else(
        || "returned nothing (undefined)".into(),
        |err| {
            format!(
                "threw an error during evaluation. {}: {}",
                err.code(),
                err.message()
            )
        },
    );
    QueryError {
        location: field.to_owned(),
        message: format!(
            "The JSONata expression '{source}' specified for the field '{field}' {reason}"
        ),
    }
    .into()
}

fn signature_failure(name: &str, index: usize) -> jlens_core::Error {
    jlens_core::Error::new("T0410")
        .with("token", name)
        .with("index", index as u64)
}

fn host(
    name: &'static str,
    arity: usize,
    f: impl Fn(&[Option<Value>], &HostCall<'_>) -> Result<Option<Value>> + Send + Sync + 'static,
) -> HostFunction {
    HostFunction::new(arity, move |args, call| {
        if args.len() != arity {
            return Err(signature_failure(
                name,
                if args.len() > arity {
                    arity + 1
                } else {
                    args.len() + 1
                },
            ));
        }
        f(args, call).map_err(|_| signature_failure(name, 1))
    })
    .without_input()
}

fn functions(bindings: Bindings) -> Bindings {
    bindings
        .function(
            "uuid",
            host("uuid", 0, |_, _| Ok(Some(json!(new_id().to_string())))),
        )
        .function(
            "parse",
            host("parse", 1, |args, _| {
                let text = args[0]
                    .as_ref()
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("expected string"))?;
                Ok(Some(serde_json::from_str(text)?))
            }),
        )
        .function(
            "hash",
            host("hash", 2, |args, _| {
                let arg = |i: usize| {
                    args[i]
                        .as_ref()
                        .and_then(Value::as_str)
                        .ok_or_else(|| anyhow::anyhow!("expected string"))
                };
                Ok(Some(json!(crate::intrinsic::digest(arg(0)?, arg(1)?)?)))
            }),
        )
        .function(
            "partition",
            host("partition", 2, |args, _| {
                let list = args[0]
                    .as_ref()
                    .and_then(Value::as_array)
                    .ok_or_else(|| anyhow::anyhow!("expected array"))?;
                let size = args[1]
                    .as_ref()
                    .and_then(Value::as_f64)
                    .map(|n| n.trunc() as usize)
                    .filter(|n| *n > 0)
                    .ok_or_else(|| anyhow::anyhow!("expected positive partition size"))?;
                Ok(Some(json!(list.chunks(size).collect::<Vec<_>>())))
            }),
        )
        .function(
            "range",
            host("range", 3, |args, _| {
                let int = |i: usize| {
                    args[i]
                        .as_ref()
                        .and_then(Value::as_f64)
                        .map(|n| n.trunc() as i64)
                        .ok_or_else(|| anyhow::anyhow!("expected number"))
                };
                Ok(Some(json!(crate::intrinsic::range(
                    int(0)?,
                    int(1)?,
                    int(2)?
                )?)))
            }),
        )
        .function(
            "type",
            host("type", 1, |args, call| {
                let kind = match &args[0] {
                    None if call.function(0).is_some() => "function",
                    None => "undefined",
                    Some(Value::Null) => "null",
                    Some(Value::Bool(_)) => "boolean",
                    Some(Value::Number(_)) => "number",
                    Some(Value::String(_)) => "string",
                    Some(Value::Array(_)) => "array",
                    Some(Value::Object(_)) => "object",
                };
                Ok(Some(json!(kind)))
            }),
        )
        .function(
            "random",
            HostFunction::new(1, |args, _| {
                let entropy = match args {
                    [] => (new_id().as_u128() >> 64) as u64,
                    [Some(value)] if value.is_number() => {
                        let digest = Sha256::digest(value.to_string());
                        u64::from_be_bytes(digest[..8].try_into().unwrap())
                    }
                    _ => return Err(signature_failure("random", 1)),
                };
                Ok(Some(json!((entropy >> 11) as f64 / (1u64 << 53) as f64)))
            })
            .without_input(),
        )
}

pub struct Eval {
    bindings: Bindings,
    options: Options,
}

impl Eval {
    pub fn new(
        vars: &Map<String, Value>,
        context: Value,
        input: &Value,
        result: Option<&Value>,
        failure: Option<&Value>,
    ) -> Self {
        let mut states = json!({"input": input, "context": context});
        if let Some(value) = result {
            states["result"] = value.clone();
        }
        if let Some(value) = failure {
            states["errorOutput"] = value.clone();
        }
        let bindings = vars
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<Bindings>()
            .var("states", states);
        let seed = (new_id().as_u128() >> 64) as u64;
        Self {
            bindings: functions(bindings),
            options: Options::new()
                .now(now())
                .seed(seed)
                .max_depth(100)
                .max_steps(40_000)
                .max_string_length(DATA_LIMIT)
                .max_array_length(16_384)
                .max_result_size(DATA_LIMIT),
        }
    }

    fn value(
        &self,
        value: &Value,
        field: &str,
        remaining: &mut usize,
        bytes: &mut usize,
    ) -> Result<Value> {
        fn charge(bytes: &mut usize, size: usize) -> Result<()> {
            *bytes = bytes.checked_sub(size).ok_or(asl::PayloadLimit)?;
            Ok(())
        }
        match value {
            Value::Object(map) => {
                charge(bytes, 2 + map.len().saturating_sub(1))?;
                let output = map
                    .iter()
                    .map(|(name, value)| {
                        charge(bytes, serde_json::to_string(name)?.len() + 1)?;
                        Ok((
                            name.clone(),
                            self.value(value, &format!("{field}/{name}"), remaining, bytes)?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                Ok(Value::Object(output))
            }
            Value::Array(array) => {
                charge(bytes, 2 + array.len().saturating_sub(1))?;
                Ok(Value::Array(
                    array
                        .iter()
                        .enumerate()
                        .map(|(index, value)| {
                            self.value(value, &format!("{field}[{index}]"), remaining, bytes)
                        })
                        .collect::<Result<_>>()?,
                ))
            }
            value => {
                let rendered = if let Some(expression) = value.as_str().and_then(source) {
                    ensure!(
                        *remaining > 0,
                        "state exceeds the JSONata expression count limit"
                    );
                    *remaining -= 1;
                    ensure!(
                        expression.len() <= MAX_EXPRESSION_BYTES,
                        "JSONata expression exceeds the local byte limit"
                    );
                    let expression = Expression::compile(expression)?;
                    match expression.evaluate_with(None, &self.bindings, &self.options) {
                        Ok(Some(value)) => value,
                        Ok(None) => return Err(expression_error(field, expression.source(), None)),
                        Err(error) if error.code() == "U1001" => {
                            return Err(asl::PayloadLimit.into());
                        }
                        Err(error) => {
                            return Err(expression_error(field, expression.source(), Some(&error)));
                        }
                    }
                } else {
                    value.clone()
                };
                charge(bytes, serde_json::to_string(&rendered)?.len())?;
                Ok(rendered)
            }
        }
    }

    pub fn field(&self, options: &Value, name: &str) -> Result<Option<Value>> {
        self.field_at(options, name, name)
    }

    pub fn string_field(&self, options: &Value, name: &str) -> Result<Option<String>> {
        self.field(options, name)?
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| error(name, "expected a string"))
            })
            .transpose()
    }

    pub fn field_at(&self, options: &Value, name: &str, location: &str) -> Result<Option<Value>> {
        options
            .get(name)
            .map(|value| {
                let mut remaining = MAX_EXPRESSIONS;
                let mut bytes = DATA_LIMIT;
                let rendered = self
                    .value(value, location, &mut remaining, &mut bytes)
                    .map_err(|e| {
                        if e.is::<QueryError>() || e.is::<asl::PayloadLimit>() {
                            e
                        } else {
                            error(location, e)
                        }
                    })?;
                asl::encoded(&rendered)?;
                Ok(rendered)
            })
            .transpose()
    }
}

pub fn transition(
    eval: &Eval,
    run: &mut Run,
    state: &Value,
    selection: Option<&Value>,
    default: Value,
) -> Result<Value> {
    let selected = selection.unwrap_or(state);
    let output = eval.field(selected, "Output")?.unwrap_or(default);
    let assigned = eval.field(selected, "Assign")?;
    asl::encoded(&output)?;
    if let Some(Value::Object(assigned)) = assigned {
        let mut variables = run.variables.clone();
        variables.extend(assigned);
        // Variables are stored inside the Run JSON object, unlike input and output strings.
        asl::encoded_at_depth(&Value::Object(variables.clone()), 1)?;
        run.variables = variables;
    }
    Ok(output)
}
