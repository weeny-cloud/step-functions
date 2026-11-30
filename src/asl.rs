//! Deliberately bounded JSONPath dialect. The validator and interpreter share the path grammar.
use anyhow::{Result, anyhow, bail, ensure};
use serde_json::{Value, json};
pub const SQS_CALLBACK: &str = "arn:aws:states:::sqs:sendMessage.waitForTaskToken";
pub const SQS: &str = "arn:aws:states:::sqs:sendMessage";
pub const EVENTS: &str = "arn:aws:states:::events:putEvents";
pub fn string<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str().ok_or_else(|| anyhow!("expected string {k}"))
}
fn fields(v: &Value, allowed: &[&str]) -> Result<()> {
    for k in v
        .as_object()
        .ok_or_else(|| anyhow!("expected object"))?
        .keys()
    {
        ensure!(allowed.contains(&k.as_str()), "unsupported field {k}");
    }
    Ok(())
}
#[derive(Debug)]
enum Part<'a> {
    Key(&'a str),
    Index(usize),
}
fn parts(path: &str) -> Result<Vec<Part<'_>>> {
    let mut s = path
        .strip_prefix('$')
        .ok_or_else(|| anyhow!("expected root path"))?;
    let mut out = Vec::new();
    while !s.is_empty() {
        ensure!(out.len() < 120, "path exceeds nesting limit");
        if let Some(rest) = s.strip_prefix('.') {
            let end = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(rest.len());
            ensure!(end > 0, "unsupported path {path}");
            out.push(Part::Key(&rest[..end]));
            s = &rest[end..];
        } else if let Some(rest) = s.strip_prefix('[') {
            let (item, tail) = rest
                .split_once(']')
                .ok_or_else(|| anyhow!("unclosed path index"))?;
            if let Some(key) = item.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
                ensure!(!key.contains(['\u{5c}', '\'']), "escaped keys unsupported");
                out.push(Part::Key(key));
            } else {
                ensure!(item.bytes().all(|b| b.is_ascii_digit()), "invalid index");
                out.push(Part::Index(item.parse()?));
            }
            s = tail;
        } else {
            bail!("unsupported path {path}");
        }
    }
    Ok(out)
}
fn lookup<'a>(input: &'a Value, path: &str) -> Result<Option<&'a Value>> {
    let mut v = input;
    for p in parts(path)? {
        let Some(next) = (match p {
            Part::Key(k) => v.get(k),
            Part::Index(i) => v.get(i),
        }) else {
            return Ok(None);
        };
        v = next;
    }
    Ok(Some(v))
}
pub fn select(input: &Value, path: Option<&Value>) -> Result<Value> {
    match path {
        None => Ok(input.clone()),
        Some(Value::Null) => Ok(json!({})),
        Some(v) => {
            let p = v.as_str().ok_or_else(|| anyhow!("expected path"))?;
            lookup(input, p)?
                .cloned()
                .ok_or_else(|| anyhow!("path {p} missing"))
        }
    }
}
#[derive(Debug)]
pub struct ResultPathConflict(&'static str);
impl std::fmt::Display for ResultPathConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for ResultPathConflict {}
pub fn merge(mut raw: Value, result: Value, path: Option<&Value>) -> Result<Value> {
    let Some(v) = path else { return Ok(result) };
    if v.is_null() {
        return Ok(raw);
    }
    let mut slot = &mut raw;
    for p in parts(v.as_str().ok_or_else(|| anyhow!("expected path"))?)? {
        slot = match p {
            Part::Key(k) => slot
                .as_object_mut()
                .ok_or(ResultPathConflict("ResultPath requires an object"))?
                .entry(k)
                .or_insert_with(|| json!({})),
            Part::Index(i) => slot
                .get_mut(i)
                .ok_or(ResultPathConflict("ResultPath index missing"))?,
        };
    }
    *slot = result;
    Ok(raw)
}
#[derive(Debug)]
pub struct PayloadLimit;
impl std::fmt::Display for PayloadLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("state payload exceeds 256 KiB")
    }
}
impl std::error::Error for PayloadLimit {}

/// Charge each encoded JSON fragment before copying it into the template.
fn charge(remaining: &mut usize, n: usize) -> Result<()> {
    *remaining = remaining.checked_sub(n).ok_or(PayloadLimit)?;
    Ok(())
}
fn expand(v: &Value, input: Option<&Value>, ctx: &Value, remaining: &mut usize) -> Result<Value> {
    match v {
        Value::Object(map) => {
            charge(remaining, 2 + map.len().saturating_sub(1))?;
            let mut out = json!({});
            for (k, val) in map {
                let key = k.strip_suffix(".$").unwrap_or(k);
                charge(remaining, serde_json::to_string(key)?.len() + 1)?;
                if key == k {
                    out[k] = expand(val, input, ctx, remaining)?;
                    continue;
                }
                ensure!(!map.contains_key(key), "duplicate template key {key}");
                let expression = val
                    .as_str()
                    .ok_or_else(|| anyhow!("template path must be a string"))?;
                let (path, source) = if expression.starts_with("$$") {
                    (&expression[1..], ctx)
                } else {
                    (expression, input.unwrap_or(ctx))
                };
                if input.is_some() {
                    let selected =
                        lookup(source, path)?.ok_or_else(|| anyhow!("missing {expression}"))?;
                    charge(remaining, selected.to_string().len())?;
                    out[key] = selected.clone();
                } else {
                    parts(path)?;
                }
            }
            Ok(out)
        }
        Value::Array(array) => {
            charge(remaining, 2 + array.len().saturating_sub(1))?;
            Ok(Value::Array(
                array
                    .iter()
                    .map(|v| expand(v, input, ctx, remaining))
                    .collect::<Result<_>>()?,
            ))
        }
        _ => {
            charge(remaining, v.to_string().len())?;
            Ok(v.clone())
        }
    }
}
fn template(v: &Value, input: Option<&Value>, ctx: &Value) -> Result<Value> {
    let mut remaining = if input.is_none() { usize::MAX } else { 262144 };
    expand(v, input, ctx, &mut remaining)
}
/// Every committed payload must be readable by our JSON decoder after restart.
pub fn encoded(v: &Value) -> Result<String> {
    let text = serde_json::to_string(v)?;
    if text.len() > 262144 {
        return Err(PayloadLimit.into());
    }
    fn depth(v: &Value, level: usize) -> bool {
        match v {
            Value::Array(a) => level < 127 && a.iter().all(|v| depth(v, level + 1)),
            Value::Object(o) => level < 127 && o.values().all(|v| depth(v, level + 1)),
            _ => true,
        }
    }
    ensure!(depth(v, 0), "state data exceeds JSON nesting limit");
    Ok(text)
}
pub fn parameters(state: &Value, input: &Value, ctx: &Value, key: &str) -> Result<Value> {
    match state.get(key) {
        Some(v) => template(v, Some(input), ctx),
        None => Ok(input.clone()),
    }
}
const OPS: &[&str] = &[
    "StringEquals",
    "BooleanEquals",
    "NumericEquals",
    "NumericGreaterThan",
    "NumericLessThan",
    "IsPresent",
    "IsNull",
];
fn rule(r: &Value, input: Option<&Value>, top: bool) -> Result<bool> {
    let obj = r
        .as_object()
        .ok_or_else(|| anyhow!("expected Choice rule"))?;
    let operators: Vec<_> = obj
        .keys()
        .filter(|k| k.as_str() != "Next" && k.as_str() != "Variable")
        .collect();
    ensure!(
        operators.len() == 1 && (top == obj.contains_key("Next")),
        "invalid Choice rule"
    );
    let op = operators[0].as_str();
    let cmp = &r[op];
    if matches!(op, "And" | "Or" | "Not") {
        ensure!(!obj.contains_key("Variable"), "unexpected Variable");
        if op == "Not" {
            return Ok(!rule(cmp, input, false)?);
        }
        let rules = cmp
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| anyhow!("empty compound choice"))?;
        for child in rules {
            let yes = rule(child, input, false)?;
            if input.is_some() && yes == (op == "Or") {
                return Ok(yes);
            }
        }
        return Ok(op == "And");
    }
    ensure!(OPS.contains(&op), "unsupported Choice operator {op}");
    let path = string(r, "Variable")?;
    parts(path)?;
    ensure!(
        match op {
            "StringEquals" => cmp.is_string(),
            "BooleanEquals" | "IsPresent" | "IsNull" => cmp.is_boolean(),
            _ => cmp.is_number(),
        },
        "invalid {op} operand"
    );
    let Some(input) = input else { return Ok(false) };
    let val = lookup(input, path)?;
    if op == "IsPresent" {
        return Ok(val.is_some() == cmp.as_bool().unwrap());
    }
    let val = val.ok_or_else(|| anyhow!("missing choice variable {path}"))?;
    Ok(match op {
        "IsNull" => val.is_null() == cmp.as_bool().unwrap(),
        "StringEquals" | "BooleanEquals" => val == cmp,
        _ => val.as_f64().is_some_and(|v| match op {
            "NumericLessThan" => v < cmp.as_f64().unwrap(),
            "NumericGreaterThan" => v > cmp.as_f64().unwrap(),
            _ => v == cmp.as_f64().unwrap(),
        }),
    })
}
pub fn choice<'a>(s: &'a Value, data: &Value) -> Result<Option<&'a str>> {
    for r in s["Choices"].as_array().unwrap() {
        if rule(r, Some(data), true)? {
            return Ok(r["Next"].as_str());
        }
    }
    Ok(s["Default"].as_str())
}
fn validate_handlers(s: &Value, k: &str, states: &serde_json::Map<String, Value>) -> Result<()> {
    let Some(v) = s.get(k) else { return Ok(()) };
    let a = v.as_array().ok_or_else(|| anyhow!("invalid {k}"))?;
    for (i, h) in a.iter().enumerate() {
        fields(
            h,
            if k == "Retry" {
                &[
                    "ErrorEquals",
                    "IntervalSeconds",
                    "MaxAttempts",
                    "BackoffRate",
                    "MaxDelaySeconds",
                    "JitterStrategy",
                ]
            } else {
                &["ErrorEquals", "Next", "ResultPath"]
            },
        )?;
        let errors = h["ErrorEquals"]
            .as_array()
            .filter(|e| !e.is_empty())
            .ok_or_else(|| anyhow!("empty ErrorEquals"))?;
        ensure!(
            errors
                .iter()
                .all(|e| e.as_str().is_some_and(|v| !v.is_empty())),
            "invalid error name"
        );
        ensure!(
            !errors.iter().any(|e| e == "States.ALL") || (errors.len() == 1 && i + 1 == a.len()),
            "States.ALL must be alone and last"
        );
        if k == "Catch" {
            ensure!(
                states.contains_key(string(h, "Next")?),
                "unknown Catch target"
            );
            validate_path(h, "ResultPath")?;
        } else {
            for (key, min) in [
                ("IntervalSeconds", 1),
                ("MaxAttempts", 0),
                ("MaxDelaySeconds", 1),
            ] {
                if let Some(v) = h.get(key) {
                    ensure!(
                        v.as_u64().is_some_and(|n| (min..=99999999).contains(&n)),
                        "invalid {key}"
                    );
                }
            }
            if let Some(v) = h.get("JitterStrategy") {
                ensure!(
                    matches!(v.as_str(), Some("FULL" | "NONE")),
                    "invalid JitterStrategy"
                );
            }
            if let Some(v) = h.get("BackoffRate") {
                ensure!(v.as_f64().is_some_and(|n| n >= 1.0), "invalid BackoffRate")
            }
        }
    }
    Ok(())
}
pub(crate) fn validate_path(s: &Value, k: &str) -> Result<()> {
    if let Some(v) = s.get(k).filter(|v| !v.is_null()) {
        parts(v.as_str().ok_or_else(|| anyhow!("invalid {k}"))?)?;
    }
    Ok(())
}
pub fn validate(d: &Value) -> Result<()> {
    fields(
        d,
        &[
            "Comment",
            "Version",
            "QueryLanguage",
            "StartAt",
            "States",
            "TimeoutSeconds",
        ],
    )?;
    ensure!(
        d.get("QueryLanguage").is_none_or(|v| v == "JSONPath")
            && d.get("Version").is_none_or(|v| v == "1.0"),
        "requires ASL 1.0 JSONPath"
    );
    if let Some(timeout) = d.get("TimeoutSeconds") {
        ensure!(
            timeout
                .as_u64()
                .is_some_and(|value| (1..=31_536_000).contains(&value)),
            "invalid workflow TimeoutSeconds"
        );
    }
    let states = d["States"]
        .as_object()
        .ok_or_else(|| anyhow!("expected States"))?;
    ensure!(
        states.contains_key(string(d, "StartAt")?),
        "unknown StartAt"
    );
    let mut terminal = false;
    for (name, s) in states {
        ensure!(
            !name.is_empty() && name.chars().count() <= 80,
            "invalid state name"
        );
        let ty = string(s, "Type")?;
        let mut keys = vec!["Type", "Comment"];
        if ty != "Fail" {
            keys.extend(["InputPath", "OutputPath"]);
        }
        if matches!(ty, "Task" | "Pass" | "Wait" | "Parallel" | "Map") {
            keys.extend(["Next", "End"]);
            ensure!(
                s.get("End").is_none_or(|v| v == true)
                    && (s.get("Next").is_some() != (s["End"] == true)),
                "expected Next or End"
            );
        }
        if let Some(v) = s.get("Next") {
            ensure!(
                v.as_str().is_some_and(|n| states.contains_key(n)),
                "unknown Next"
            );
        }
        terminal |= matches!(ty, "Fail" | "Succeed") || s["End"] == true;
        match ty {
            "Task" => {
                keys.extend([
                    "Resource",
                    "Parameters",
                    "ResultSelector",
                    "ResultPath",
                    "Retry",
                    "Catch",
                    "TimeoutSeconds",
                    "TimeoutSecondsPath",
                    "HeartbeatSeconds",
                    "HeartbeatSecondsPath",
                ]);
                ensure!(
                    matches!(string(s, "Resource")?, SQS | SQS_CALLBACK | EVENTS)
                        || crate::activity::resource(string(s, "Resource")?),
                    "unsupported Task resource"
                );
                for (fixed, path) in [
                    ("TimeoutSeconds", "TimeoutSecondsPath"),
                    ("HeartbeatSeconds", "HeartbeatSecondsPath"),
                ] {
                    ensure!(
                        !(s.get(fixed).is_some() && s.get(path).is_some()),
                        "conflicting {fixed} fields"
                    );
                    if let Some(v) = s.get(fixed) {
                        ensure!(
                            v.as_u64().is_some_and(|n| (1..=31_536_000).contains(&n)),
                            "invalid {fixed}"
                        );
                    }
                    if s.get(path).is_some() {
                        parts(string(s, path)?)?;
                    }
                }
                if s.get("HeartbeatSeconds").is_some() || s.get("HeartbeatSecondsPath").is_some() {
                    ensure!(
                        s["Resource"] == SQS_CALLBACK
                            || crate::activity::resource(string(s, "Resource")?),
                        "heartbeats require a callback task"
                    );
                }
                if let (Some(heartbeat), Some(timeout)) =
                    (s["HeartbeatSeconds"].as_u64(), s["TimeoutSeconds"].as_u64())
                {
                    ensure!(
                        heartbeat < timeout,
                        "HeartbeatSeconds must be less than TimeoutSeconds"
                    );
                }
                for k in ["Retry", "Catch"] {
                    validate_handlers(s, k, states)?;
                }
            }
            "Parallel" | "Map" => {
                keys.extend(["ResultSelector", "ResultPath", "Retry", "Catch"]);
                for k in ["Retry", "Catch"] {
                    validate_handlers(s, k, states)?;
                }
                if ty == "Parallel" {
                    keys.extend(["Branches", "Parameters"]);
                    let branches = s["Branches"]
                        .as_array()
                        .filter(|a| (1..=40).contains(&a.len()))
                        .ok_or_else(|| anyhow!("requires 1 to 40 branches"))?;
                    for branch in branches {
                        validate(branch)?;
                    }
                } else {
                    keys.extend([
                        "ItemProcessor",
                        "Iterator",
                        "ItemsPath",
                        "ItemSelector",
                        "Parameters",
                        "MaxConcurrency",
                    ]);
                    ensure!(
                        s.get("ItemProcessor").is_some() != s.get("Iterator").is_some(),
                        "requires one ItemProcessor or Iterator"
                    );
                    ensure!(
                        !(s.get("ItemSelector").is_some() && s.get("Parameters").is_some()),
                        "ItemSelector and Parameters conflict"
                    );
                    let mut processor = s.get("ItemProcessor").unwrap_or(&s["Iterator"]).clone();
                    let object = processor
                        .as_object_mut()
                        .ok_or_else(|| anyhow!("invalid Map processor"))?;
                    let distributed = crate::map_run::distributed(s);
                    if let Some(config) = object.remove("ProcessorConfig") {
                        if distributed {
                            fields(&config, &["Mode", "ExecutionType"])?;
                            ensure!(
                                config["ExecutionType"] == "STANDARD",
                                "requires Standard Map children"
                            );
                        } else {
                            fields(&config, &["Mode"])?;
                            ensure!(config["Mode"] == "INLINE", "invalid Map mode");
                        }
                    }
                    if distributed {
                        keys.extend([
                            "Label",
                            "MaxConcurrencyPath",
                            "ToleratedFailureCount",
                            "ToleratedFailureCountPath",
                            "ToleratedFailurePercentage",
                            "ToleratedFailurePercentagePath",
                        ]);
                        crate::map_run::validate(s)?;
                    }
                    validate(&processor)?;
                    if s.get("ItemsPath").is_some() {
                        parts(string(s, "ItemsPath")?)?;
                    }
                    if !distributed && let Some(v) = s.get("MaxConcurrency") {
                        ensure!(
                            v.as_u64().is_some_and(|n| n <= 40),
                            "MaxConcurrency must be between 0 and 40"
                        );
                    }
                }
            }
            "Pass" => {
                keys.extend(["Result", "Parameters", "ResultPath"]);
                ensure!(
                    !(s.get("Result").is_some() && s.get("Parameters").is_some()),
                    "Result and Parameters conflict"
                );
            }
            "Wait" => {
                let modes = ["Seconds", "SecondsPath", "Timestamp", "TimestampPath"];
                keys.extend(modes);
                ensure!(
                    modes.iter().filter(|k| s.get(**k).is_some()).count() == 1,
                    "expected one Wait duration"
                );
                if let Some(v) = s.get("Seconds") {
                    ensure!(v.as_u64().is_some_and(|n| n <= 99999999), "invalid Seconds");
                }
                if let Some(v) = s.get("Timestamp") {
                    chrono::DateTime::parse_from_rfc3339(
                        v.as_str().ok_or_else(|| anyhow!("invalid Timestamp"))?,
                    )?;
                }
                for k in ["SecondsPath", "TimestampPath"] {
                    if s.get(k).is_some() {
                        parts(string(s, k)?)?;
                    }
                }
            }
            "Choice" => {
                keys.extend(["Choices", "Default"]);
                let choices = s["Choices"]
                    .as_array()
                    .filter(|a| !a.is_empty())
                    .ok_or_else(|| anyhow!("expected Choices"))?;
                for r in choices {
                    rule(r, None, true)?;
                    ensure!(
                        states.contains_key(string(r, "Next")?),
                        "unknown Choice target"
                    );
                }
                if s.get("Default").is_some() {
                    ensure!(
                        states.contains_key(string(s, "Default")?),
                        "unknown Default"
                    );
                }
            }
            "Fail" => {
                keys.extend(["Error", "Cause"]);
                for k in ["Error", "Cause"] {
                    if s.get(k).is_some() {
                        string(s, k)?;
                    }
                }
            }
            "Succeed" => {}
            _ => bail!("unsupported state {ty}"),
        }
        fields(s, &keys)?;
        for k in ["InputPath", "OutputPath", "ResultPath"] {
            validate_path(s, k)?;
        }
        for k in ["Parameters", "ResultSelector", "ItemSelector"] {
            if let Some(v) = s.get(k) {
                ensure!(v.is_object(), "expected object {k}");
                template(v, None, &Value::Null)?;
            }
        }
    }
    ensure!(terminal, "no terminal state");
    Ok(())
}
pub fn deadline(s: &Value, input: &Value, now: i64) -> Result<i64> {
    if s.get("Seconds").is_some() || s.get("SecondsPath").is_some() {
        let value = if let Some(p) = s.get("SecondsPath") {
            select(input, Some(p))?
        } else {
            s["Seconds"].clone()
        };
        let n = value
            .as_i64()
            .filter(|v| (0..=99999999).contains(v))
            .ok_or_else(|| anyhow!("invalid wait seconds"))?;
        Ok(now + 1000 * n)
    } else {
        let v = if let Some(p) = s.get("TimestampPath") {
            select(input, Some(p))?
        } else {
            s["Timestamp"].clone()
        };
        Ok(chrono::DateTime::parse_from_rfc3339(
            v.as_str().ok_or_else(|| anyhow!("invalid timestamp"))?,
        )?
        .timestamp()
            * 1000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn result_path_merges_into_raw_input_and_retains_siblings() {
        let raw = json!({"items":[{"id":7}],"other":true});
        let result = merge(
            raw.clone(),
            json!(3),
            Some(&json!("$.items[0]['new key'].score")),
        )
        .unwrap();
        assert_eq!(
            result,
            json!({"items":[{"id":7,"new key":{"score":3}}],"other":true})
        );
        assert_eq!(
            merge(raw.clone(), json!(3), Some(&Value::Null)).unwrap(),
            raw
        );
    }

    #[test]
    fn encoded_payload_boundary_is_inclusive() {
        assert_eq!(encoded(&json!("a".repeat(262142))).unwrap().len(), 262144);
        assert!(
            encoded(&json!("a".repeat(262143)))
                .unwrap_err()
                .is::<PayloadLimit>()
        );
    }

    #[test]
    fn accepted_depth_round_trips_through_store_decoder() {
        let mut value = Value::Null;
        for _ in 0..129 {
            value = json!([value]);
            assert_eq!(
                encoded(&value).is_ok(),
                serde_json::from_str::<Value>(&value.to_string()).is_ok()
            );
        }
    }
}
