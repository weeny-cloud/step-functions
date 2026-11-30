//! Deliberately bounded JSONPath dialect. The validator and interpreter share the path grammar.
use crate::query;
use anyhow::{Result, anyhow, bail, ensure};
use serde_json::{Value, json};
use std::borrow::Cow;
pub const SQS_CALLBACK: &str = "arn:aws:states:::sqs:sendMessage.waitForTaskToken";
pub const SQS: &str = "arn:aws:states:::sqs:sendMessage";
pub const EVENTS: &str = "arn:aws:states:::events:putEvents";
pub const SQS_SDK: &str = "arn:aws:states:::aws-sdk:sqs:sendMessage";
pub const EVENTS_SDK: &str = "arn:aws:states:::aws-sdk:eventbridge:putEvents";

pub fn known_resource(resource: &str) -> bool {
    matches!(resource,
        SQS | SQS_CALLBACK | SQS_SDK | EVENTS | EVENTS_SDK
        | "arn:aws:states:::lambda:invoke"
        | "arn:aws:states:::lambda:invoke.waitForTaskToken"
        | "arn:aws:states:::glue:startJobRun.sync"
        | "arn:aws:states:::dynamodb:getItem"
        | "arn:aws:states:::dynamodb:putItem"
        | "arn:aws:states:::dynamodb:updateItem"
        | "arn:aws:states:::dynamodb:deleteItem"
        | "arn:aws:states:::aws-sdk:dynamodb:getItem"
        | "arn:aws:states:::aws-sdk:dynamodb:putItem"
        | "arn:aws:states:::aws-sdk:dynamodb:updateItem"
        | "arn:aws:states:::aws-sdk:dynamodb:deleteItem")
        || crate::activity::resource(resource)
        || resource.strip_prefix("arn:aws:lambda:").is_some_and(|v| {
            let mut parts = v.split(':');
            matches!((parts.next(), parts.next(), parts.next(), parts.next()),
                (Some(region), Some(account), Some("function"), Some(name))
                if !region.is_empty() && account.len()==12 && account.bytes().all(|b| b.is_ascii_digit()) && !name.is_empty())
        })
}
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
    Key(Cow<'a, str>),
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
                .find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '-')))
                .unwrap_or(rest.len());
            ensure!(end > 0, "unsupported path {path}");
            out.push(Part::Key(Cow::Borrowed(&rest[..end])));
            s = &rest[end..];
        } else if let Some(rest) = s.strip_prefix('[') {
            if let Some(quote @ ('\'' | '"')) = rest.chars().next() {
                let mut escaped = false;
                let mut end = None;
                for (i, c) in rest.char_indices().skip(1) {
                    if escaped {
                        escaped = false;
                    } else if c == '\\' {
                        escaped = true;
                    } else if c == quote {
                        end = Some(i);
                        break;
                    }
                }
                let end = end.ok_or_else(|| anyhow!("unclosed path member"))?;
                let raw = &rest[1..end];
                let key = if !raw.contains('\\') {
                    Cow::Borrowed(raw)
                } else if quote == '"' {
                    Cow::Owned(serde_json::from_str(&rest[..=end])?)
                } else {
                    let mut key = String::new();
                    let mut chars = raw.chars();
                    while let Some(c) = chars.next() {
                        if c == '\\' {
                            let next = chars
                                .next()
                                .ok_or_else(|| anyhow!("invalid quoted path member"))?;
                            ensure!(matches!(next, '\'' | '\\'), "invalid path escape");
                            key.push(next);
                        } else {
                            key.push(c);
                        }
                    }
                    Cow::Owned(key)
                };
                s = rest[end + 1..]
                    .strip_prefix(']')
                    .ok_or_else(|| anyhow!("unclosed path member"))?;
                out.push(Part::Key(key));
            } else {
                let (item, tail) = rest
                    .split_once(']')
                    .ok_or_else(|| anyhow!("unclosed path index"))?;
                ensure!(
                    !item.is_empty() && item.bytes().all(|b| b.is_ascii_digit()),
                    "invalid index"
                );
                out.push(Part::Index(item.parse()?));
                s = tail;
            }
        } else {
            bail!("unsupported path {path}");
        }
    }
    Ok(out)
}
fn lookup<'a>(input: &'a Value, path: &str) -> Result<Option<&'a Value>> {
    Ok(traverse(input, parts(path)?))
}

fn traverse<'a>(input: &'a Value, parts: Vec<Part<'_>>) -> Option<&'a Value> {
    let mut v = input;
    for p in parts {
        v = match p {
            Part::Key(k) => v.get(k.as_ref()),
            Part::Index(i) => v.get(i),
        }?;
    }
    Some(v)
}
fn query_path(path: &str) -> Result<(serde_json_path::JsonPath, bool)> {
    ensure!(
        path.len() <= 4096,
        "JSONPath exceeds the local length limit"
    );
    // Limit overlapping node selections before the library builds a node list.
    let mut quoted = None;
    let mut escaped = false;
    let mut recursive = 0;
    let mut previous = ' ';
    let mut unions = 0;
    let mut brackets = 0;
    let mut nesting = 0;
    let mut plural = false;
    for c in path.chars() {
        if let Some(quote) = quoted {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == quote {
                quoted = None;
            }
            continue;
        }
        match c {
            '\'' | '"' => quoted = Some(c),
            '.' if previous == '.' => {
                recursive += 1;
                plural = true;
            }
            ',' => {
                unions += 1;
                plural = true;
            }
            ':' | '*' | '?' => plural = true,
            '[' => brackets += 1,
            '(' => nesting += 1,
            _ => {}
        }
        previous = c;
    }
    ensure!(
        recursive <= 1
            && unions <= 16
            && brackets <= 40
            && nesting <= 20
            && (unions == 0 || recursive == 0),
        "JSONPath exceeds the local selector budget"
    );
    // More than one union group multiplies matches before the final payload limit applies.
    ensure!(
        unions == 0
            || path
                .split(']')
                .filter(|segment| segment.contains(','))
                .count()
                <= 1,
        "JSONPath supports one union segment per expression"
    );
    Ok((
        serde_json_path::JsonPath::parse(path).map_err(|e| anyhow!("{e}"))?,
        plural,
    ))
}

pub(crate) fn validate_read_path(path: &str) -> Result<()> {
    if parts(path).is_ok() {
        Ok(())
    } else {
        query_path(path).map(|_| ())
    }
}

fn read(input: &Value, path: &str) -> Result<Option<Value>> {
    match parts(path) {
        Ok(steps) => Ok(traverse(input, steps).cloned()),
        Err(_) => {
            let (expression, plural) = query_path(path)?;
            let results = expression.query(input).all();
            if !plural {
                return Ok(results.first().map(|v| (*v).clone()));
            }
            if results.len() > 16_384 {
                return Err(PayloadLimit.into());
            }
            let mut remaining = 262144usize.saturating_sub(2 + results.len().saturating_sub(1));
            let mut output = Vec::with_capacity(results.len());
            for node in results {
                charge(&mut remaining, node.to_string().len())?;
                output.push(node.clone());
            }
            Ok(Some(Value::Array(output)))
        }
    }
}

pub(crate) fn dynamic_path(input: &Value, ctx: &Value, expression: &str) -> Result<Value> {
    let (source, path) = if expression.starts_with("$$") {
        (ctx, &expression[1..])
    } else {
        (input, expression)
    };
    read(source, path)?.ok_or_else(|| anyhow!("missing {expression}"))
}

pub fn select(input: &Value, path: Option<&Value>) -> Result<Value> {
    match path {
        None => Ok(input.clone()),
        Some(Value::Null) => Ok(json!({})),
        Some(v) => {
            let p = v.as_str().ok_or_else(|| anyhow!("expected path"))?;
            read(input, p)?.ok_or_else(|| anyhow!("path {p} missing"))
        }
    }
}
#[derive(Debug)]
pub struct ResultPathConflict(String);
impl std::fmt::Display for ResultPathConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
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
            Part::Key(key) => {
                if !slot.is_object() {
                    return Err(ResultPathConflict(format!(
                        r#"Unable to apply step "{key}" to input {slot}"#
                    ))
                    .into());
                }
                slot.as_object_mut()
                    .unwrap()
                    .entry(key.into_owned())
                    .or_insert_with(|| json!({}))
            }
            Part::Index(index) => {
                if slot.get(index).is_none() {
                    return Err(ResultPathConflict(format!(
                        r#"Unable to apply step "{index}" to input {slot}"#
                    ))
                    .into());
                }
                slot.get_mut(index).unwrap()
            }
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
                if expression.starts_with("States.") {
                    let selected = crate::intrinsic::expression(expression, input, ctx)?;
                    if input.is_some() {
                        charge(remaining, selected.to_string().len())?;
                        out[key] = selected;
                    }
                } else if let Some(input) = input {
                    let selected = dynamic_path(input, ctx, expression).map_err(|e| {
                        if e.to_string().starts_with("missing ") {
                            anyhow!("The JSONPath '{expression}' specified for the field '{k}' could not be found in the input '{}'", describe_input(input))
                        } else {
                            e
                        }
                    })?;
                    charge(remaining, selected.to_string().len())?;
                    out[key] = selected;
                } else {
                    let path = if expression.starts_with("$$") {
                        &expression[1..]
                    } else {
                        expression
                    };
                    validate_read_path(path)?;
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
    encoded_at_depth(v, 0)
}

pub(crate) fn encoded_at_depth(v: &Value, initial_depth: usize) -> Result<String> {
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
    ensure!(
        depth(v, initial_depth),
        "state data exceeds JSON nesting limit"
    );
    Ok(text)
}
pub fn parameters(state: &Value, input: &Value, ctx: &Value, key: &str) -> Result<Value> {
    match state.get(key) {
        Some(v) => template(v, Some(input), ctx),
        None => Ok(input.clone()),
    }
}
fn timestamp(value: &Value) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(value.as_str()?).ok()
}

fn choice_reference<'a>(data: &'a Value, ctx: &'a Value, path: &str) -> Result<Option<&'a Value>> {
    if path.starts_with("$$") {
        return lookup(ctx, &path[1..]);
    }
    lookup(data, path)
}

fn order(op: &str, cmp: std::cmp::Ordering) -> bool {
    match op {
        "Equals" => cmp.is_eq(),
        "LessThan" => cmp.is_lt(),
        "LessThanEquals" => !cmp.is_gt(),
        "GreaterThan" => cmp.is_gt(),
        "GreaterThanEquals" => !cmp.is_lt(),
        _ => false,
    }
}

fn wildcard(pattern: &str, value: &str) -> Result<bool> {
    let mut tokens = Vec::new();
    let mut pattern = pattern.chars();
    while let Some(c) = pattern.next() {
        if c == '*' {
            tokens.push(None);
        } else if c == '\\' {
            let next = pattern
                .next()
                .ok_or_else(|| anyhow!("unfinished StringMatches escape"))?;
            ensure!(matches!(next, '*' | '\\'), "invalid StringMatches escape");
            tokens.push(Some(next));
        } else {
            tokens.push(Some(c));
        }
    }
    let mut at = 0;
    let mut index = 0;
    let mut fallback = None;
    let mut operations = 0;
    while let Some(c) = value[index..].chars().next() {
        operations += 1;
        ensure!(
            operations <= 2_000_000,
            "StringMatches evaluation budget exceeded"
        );
        match tokens.get(at) {
            Some(None) => {
                fallback = Some((at, index));
                at += 1;
            }
            Some(Some(expected)) if c == *expected => {
                at += 1;
                index += c.len_utf8();
            }
            _ => {
                let Some((previous, start)) = fallback else {
                    return Ok(false);
                };
                let start = start + value[start..].chars().next().unwrap().len_utf8();
                fallback = Some((previous, start));
                index = start;
                at = previous + 1;
            }
        }
    }
    Ok(tokens[at..].iter().all(Option::is_none))
}

fn rule(r: &Value, input: Option<(&Value, &Value)>, top: bool) -> Result<bool> {
    let obj = r
        .as_object()
        .ok_or_else(|| anyhow!("expected Choice rule"))?;
    let mut operators = obj
        .keys()
        .filter(|k| k.as_str() != "Next" && k.as_str() != "Variable");
    let op = operators
        .next()
        .ok_or_else(|| anyhow!("invalid Choice rule"))?
        .as_str();
    ensure!(
        operators.next().is_none() && (top == obj.contains_key("Next")),
        "invalid Choice rule"
    );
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
    let path = string(r, "Variable")?;
    parts(path.strip_prefix("$$").map_or(path, |_| &path[1..]))?;
    let (comparison, compare_path) = op
        .strip_suffix("Path")
        .map_or((op, false), |base| (base, true));
    let (kind, predicate) = ["String", "Numeric", "Boolean", "Timestamp"]
        .into_iter()
        .find_map(|k| comparison.strip_prefix(k).map(|rest| (k, rest)))
        .unwrap_or(("", ""));
    if matches!(
        op,
        "IsPresent" | "IsNull" | "IsNumeric" | "IsString" | "IsBoolean" | "IsTimestamp"
    ) {
        ensure!(cmp.is_boolean(), "invalid {op} operand");
    } else if op == "StringMatches" {
        wildcard(
            cmp.as_str()
                .ok_or_else(|| anyhow!("invalid StringMatches operand"))?,
            "",
        )?;
    } else {
        ensure!(
            matches!(
                predicate,
                "Equals" | "LessThan" | "LessThanEquals" | "GreaterThan" | "GreaterThanEquals"
            ) && (kind != "Boolean" || predicate == "Equals"),
            "unsupported Choice operator {op}"
        );
        if compare_path {
            let target = cmp
                .as_str()
                .ok_or_else(|| anyhow!("invalid {op} operand"))?;
            parts(target.strip_prefix("$$").map_or(target, |_| &target[1..]))?;
        } else {
            ensure!(
                match kind {
                    "String" => cmp.is_string(),
                    "Numeric" => cmp.is_number(),
                    "Boolean" => cmp.is_boolean(),
                    _ => timestamp(cmp).is_some(),
                },
                "invalid {op} operand"
            );
        }
    }

    let Some((input, ctx)) = input else {
        return Ok(false);
    };
    let value = choice_reference(input, ctx, path)?;
    if op == "IsPresent" {
        return Ok(value.is_some() == cmp.as_bool().unwrap());
    }
    if op.starts_with("Is") {
        let matched = value.is_some_and(|v| match op {
            "IsNull" => v.is_null(),
            "IsNumeric" => v.is_number(),
            "IsString" => v.is_string(),
            "IsBoolean" => v.is_boolean(),
            _ => timestamp(v).is_some(),
        });
        return Ok(matched == cmp.as_bool().unwrap());
    }
    let value = value.ok_or_else(|| {
        anyhow!(
            "Invalid path '{path}': The choice state's condition path references an invalid value."
        )
    })?;
    if op == "StringMatches" {
        return value
            .as_str()
            .map_or(Ok(false), |s| wildcard(cmp.as_str().unwrap(), s));
    }
    let cmp = if compare_path {
        let target = cmp.as_str().unwrap();
        choice_reference(input, ctx, target)?.ok_or_else(|| anyhow!("Invalid path '{target}': The choice state's condition path references an invalid value."))?
    } else {
        cmp
    };
    let ordering = match kind {
        "String" => value.as_str().zip(cmp.as_str()).map(|(a, b)| a.cmp(b)),
        "Numeric" => value
            .as_f64()
            .zip(cmp.as_f64())
            .and_then(|(a, b)| a.partial_cmp(&b)),
        "Boolean" => value.as_bool().zip(cmp.as_bool()).map(|(a, b)| a.cmp(&b)),
        _ => timestamp(value).zip(timestamp(cmp)).map(|(a, b)| a.cmp(&b)),
    };
    Ok(ordering.is_some_and(|cmp| order(predicate, cmp)))
}

pub fn choice<'a>(s: &'a Value, data: &Value, context: &Value) -> Result<Option<&'a str>> {
    for r in s["Choices"].as_array().unwrap() {
        if rule(r, Some((data, context)), true)? {
            return Ok(r["Next"].as_str());
        }
    }
    Ok(s["Default"].as_str())
}

fn describe_input(input: &Value) -> String {
    struct Spaced;
    impl serde_json::ser::Formatter for Spaced {
        fn begin_object_value<W: ?Sized + std::io::Write>(
            &mut self,
            writer: &mut W,
        ) -> std::io::Result<()> {
            writer.write_all(b": ")
        }
        fn begin_object_key<W: ?Sized + std::io::Write>(
            &mut self,
            writer: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if first {
                Ok(())
            } else {
                writer.write_all(b", ")
            }
        }
        fn begin_array_value<W: ?Sized + std::io::Write>(
            &mut self,
            writer: &mut W,
            first: bool,
        ) -> std::io::Result<()> {
            if first {
                Ok(())
            } else {
                writer.write_all(b", ")
            }
        }
    }
    let mut bytes = Vec::new();
    if serde::Serialize::serialize(
        input,
        &mut serde_json::Serializer::with_formatter(&mut bytes, Spaced),
    )
    .is_ok()
        && let Ok(input) = String::from_utf8(bytes)
    {
        return input;
    }
    input.to_string()
}

pub fn fail_value(
    state: &Value,
    data: &Value,
    context: &Value,
    field: &str,
    path: &str,
) -> Result<Option<String>> {
    if let Some(value) = state[field].as_str() {
        return Ok(Some(value.to_owned()));
    }
    let Some(expr) = state[path].as_str() else {
        return Ok(None);
    };
    let value = if expr.starts_with("States.") {
        crate::intrinsic::expression(expr, Some(data), context)?
    } else {
        dynamic_path(data, context, expr).map_err(|e| {
            if e.to_string().starts_with("missing ") {
                anyhow!("The JSONPath '{expr}' specified for the field '{path}' could not be found in the input '{}'", describe_input(data))
            } else {
                e
            }
        })?
    };
    Ok(Some(
        value
            .as_str()
            .ok_or_else(|| anyhow!("{path} must resolve to a string"))?
            .to_owned(),
    ))
}

fn validate_handlers(
    s: &Value,
    k: &str,
    states: &serde_json::Map<String, Value>,
    jsonata: bool,
) -> Result<()> {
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
            } else if jsonata {
                &["ErrorEquals", "Next", "Assign", "Output"]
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
            if jsonata {
                query::validate_fields(h, &["Assign", "Output"])?;
            } else {
                validate_path(h, "ResultPath")?;
            }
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
        let path = v.as_str().ok_or_else(|| anyhow!("invalid {k}"))?;
        if k == "ResultPath" {
            parts(path)?;
        } else {
            validate_read_path(path.strip_prefix("$$").map_or(path, |_| &path[1..]))?;
        }
    }
    Ok(())
}
pub fn validate(d: &Value) -> Result<()> {
    validate_scope(d, false, true)
}
pub(crate) fn validate_format(d: &Value) -> Result<()> {
    validate_scope(d, false, false)
}
fn validate_scope(d: &Value, inherited: bool, local: bool) -> Result<()> {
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
        d.get("QueryLanguage")
            .is_none_or(|v| v == "JSONata" || (!inherited && v == "JSONPath"))
            && d.get("Version").is_none_or(|v| v == "1.0"),
        "requires ASL 1.0 with a valid QueryLanguage"
    );
    let default_jsonata = inherited || query::jsonata(d);
    if let Some(timeout) = d.get("TimeoutSeconds") {
        ensure!(
            timeout.as_u64().is_some_and(|value| value <= 31_536_000),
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
        ensure!(
            s.get("QueryLanguage")
                .is_none_or(|v| v == "JSONata" || (!default_jsonata && v == "JSONPath")),
            "invalid state QueryLanguage"
        );
        let jsonata = default_jsonata || query::jsonata(s);
        let mut keys = vec!["Type", "Comment", "QueryLanguage"];
        if ty != "Fail" {
            if jsonata {
                keys.extend(["Assign", "Output"]);
            } else {
                keys.extend(["InputPath", "OutputPath"]);
            }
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
                if jsonata {
                    keys.push("Arguments");
                }
                let resource = string(s, "Resource")?;
                ensure!(
                    known_resource(resource)
                        || (!local
                            && (resource.starts_with("arn:aws:states:::")
                                || resource.contains(":lambda:"))),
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
                            v.as_u64().is_some_and(|n| (1..=99_999_999).contains(&n))
                                || (jsonata && query::is_expression(v)),
                            "invalid {fixed}"
                        );
                    }
                    if s.get(path).is_some() {
                        parts(string(s, path)?)?;
                    }
                }
                if s.get("HeartbeatSeconds").is_some() || s.get("HeartbeatSecondsPath").is_some() {
                    ensure!(
                        resource.ends_with(".waitForTaskToken")
                            || crate::activity::resource(resource),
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
                    validate_handlers(s, k, states, jsonata)?;
                }
            }
            "Parallel" | "Map" => {
                keys.extend(["ResultSelector", "ResultPath", "Retry", "Catch"]);
                for k in ["Retry", "Catch"] {
                    validate_handlers(s, k, states, jsonata)?;
                }
                if ty == "Parallel" {
                    keys.extend(["Branches", "Parameters"]);
                    if jsonata {
                        keys.push("Arguments");
                    }
                    let branches = s["Branches"]
                        .as_array()
                        .filter(|a| (1..=40).contains(&a.len()))
                        .ok_or_else(|| anyhow!("requires 1 to 40 branches"))?;
                    for branch in branches {
                        validate_scope(branch, default_jsonata, local)?;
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
                    if jsonata {
                        keys.push("Items");
                    }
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
                    if distributed || !local {
                        keys.extend([
                            "Label",
                            "MaxConcurrencyPath",
                            "ToleratedFailureCount",
                            "ToleratedFailureCountPath",
                            "ToleratedFailurePercentage",
                            "ToleratedFailurePercentagePath",
                        ]);
                        if distributed {
                            crate::map_run::validate(s)?;
                        }
                    }
                    validate_scope(&processor, default_jsonata, local)?;
                    if s.get("ItemsPath").is_some() {
                        validate_path(s, "ItemsPath")?;
                    }
                    if !distributed && let Some(v) = s.get("MaxConcurrency") {
                        ensure!(
                            v.as_u64().is_some_and(|n| n <= 40)
                                || (jsonata && query::is_expression(v)),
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
                    ensure!(
                        v.as_u64().is_some_and(|n| n <= 99999999)
                            || (jsonata && query::is_expression(v)),
                        "invalid Seconds"
                    );
                }
                if let Some(v) = s.get("Timestamp")
                    && !(jsonata && query::is_expression(v))
                {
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
                    if jsonata {
                        fields(r, &["Condition", "Assign", "Output", "Next"])?;
                        ensure!(
                            r["Condition"].is_boolean() || query::is_expression(&r["Condition"]),
                            "Condition must be a boolean or a JSONata expression"
                        );
                        query::validate_fields(r, &["Condition", "Assign", "Output"])?;
                    } else {
                        rule(r, None, true)?;
                    }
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
                keys.extend(["Error", "Cause", "ErrorPath", "CausePath"]);
                for (field, path) in [("Error", "ErrorPath"), ("Cause", "CausePath")] {
                    ensure!(
                        !(s.get(field).is_some() && s.get(path).is_some()),
                        "conflicting {field} fields"
                    );
                    if s.get(field).is_some() {
                        string(s, field)?;
                    }
                    if let Some(expr) = s.get(path) {
                        let expr = expr.as_str().ok_or_else(|| anyhow!("invalid {path}"))?;
                        if expr.starts_with("States.") {
                            crate::intrinsic::expression(expr, None, &Value::Null)?;
                        } else {
                            validate_read_path(
                                expr.strip_prefix("$$").map_or(expr, |_| &expr[1..]),
                            )?;
                        }
                    }
                }
            }
            "Succeed" => {}
            _ => bail!("unsupported state {ty}"),
        }
        fields(s, &keys)?;
        if jsonata {
            for field in [
                "InputPath",
                "OutputPath",
                "ResultPath",
                "ResultSelector",
                "Parameters",
                "ItemsPath",
                "Result",
                "TimeoutSecondsPath",
                "HeartbeatSecondsPath",
                "SecondsPath",
                "TimestampPath",
                "ErrorPath",
                "CausePath",
            ] {
                ensure!(
                    s.get(field).is_none(),
                    "Field '{field}' is not supported in JSONata states"
                );
            }
            query::validate_fields(
                s,
                &[
                    "Assign",
                    "Output",
                    "Arguments",
                    "Items",
                    "ItemSelector",
                    "Error",
                    "Cause",
                    "TimeoutSeconds",
                    "HeartbeatSeconds",
                    "MaxConcurrency",
                    "Seconds",
                    "Timestamp",
                ],
            )?;
        } else {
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
            let variables = json!({"example":value});
            let stored = json!({"variables":variables}).to_string();
            assert_eq!(
                encoded_at_depth(&variables, 1).is_ok(),
                serde_json::from_str::<Value>(&stored).is_ok()
            );
        }
    }
}
