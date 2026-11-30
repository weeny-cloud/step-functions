use anyhow::{Result, anyhow, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256, Sha384, Sha512};

enum Expr<'a> {
    Literal(Value),
    Path(&'a str),
    Call(&'a str, Vec<Self>),
}

const FUNCTIONS: &[&str] = &[
    "Array",
    "ArrayContains",
    "ArrayGetItem",
    "ArrayLength",
    "ArrayPartition",
    "ArrayRange",
    "ArrayUnique",
    "Base64Decode",
    "Base64Encode",
    "Format",
    "Hash",
    "JsonMerge",
    "JsonToString",
    "MathAdd",
    "MathRandom",
    "StringSplit",
    "StringToJson",
    "UUID",
];

struct Parser<'a>(&'a str);

impl<'a> Parser<'a> {
    fn consume(&mut self, pattern: &str) -> bool {
        self.0 = self.0.trim_start();
        if let Some(rest) = self.0.strip_prefix(pattern) {
            self.0 = rest;
            true
        } else {
            false
        }
    }

    fn expr(&mut self, depth: usize) -> Result<Expr<'a>> {
        self.0 = self.0.trim_start();
        if self.consume("States.") {
            ensure!(depth <= 10, "maximum intrinsic nesting depth is 10");
            let end = self
                .0
                .find(|c: char| !c.is_ascii_alphanumeric())
                .unwrap_or(self.0.len());
            let (name, rest) = self.0.split_at(end);
            ensure!(FUNCTIONS.contains(&name), "unknown intrinsic States.{name}");
            self.0 = rest;
            ensure!(self.consume("("), "expected '(' after States.{name}");
            let mut args = Vec::new();
            if !self.consume(")") {
                loop {
                    ensure!(args.len() < 1024, "too many intrinsic arguments");
                    args.push(self.expr(depth + 1)?);
                    if self.consume(")") {
                        break;
                    }
                    ensure!(self.consume(","), "expected ',' in States.{name}");
                }
            }
            return Ok(Expr::Call(name, args));
        }
        if self.consume("'") {
            let mut value = String::new();
            let mut escaped = false;
            for (i, c) in self.0.char_indices() {
                if escaped {
                    // Preserve escaped format braces until the format string is interpreted.
                    if matches!(c, '{' | '}' | '\\') {
                        value.push('\\');
                    }
                    value.push(c);
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '\'' {
                    self.0 = &self.0[i + 1..];
                    return Ok(Expr::Literal(json!(value)));
                } else {
                    value.push(c);
                }
            }
            bail!("unterminated intrinsic string");
        }
        let mut quote = None;
        let mut escaped = false;
        let mut brackets = 0usize;
        let end = self
            .0
            .char_indices()
            .find_map(|(i, c)| {
                if let Some(open) = quote {
                    if escaped {
                        escaped = false;
                    } else if c == '\\' {
                        escaped = true;
                    } else if c == open {
                        quote = None;
                    }
                } else if matches!(c, '\'' | '"') {
                    quote = Some(c);
                } else if c == '[' {
                    brackets += 1;
                } else if c == ']' {
                    brackets = brackets.saturating_sub(1);
                } else if brackets == 0 && matches!(c, ',' | ')') {
                    return Some(i);
                }
                None
            })
            .unwrap_or(self.0.len());
        let (token, rest) = self.0.split_at(end);
        self.0 = rest;
        let token = token.trim();
        if let Some(path) = token.strip_prefix('$') {
            crate::asl::validate_read_path(if path.starts_with('$') { path } else { token })?;
            return Ok(Expr::Path(token));
        }
        let value: Value = serde_json::from_str(token)?;
        ensure!(
            !value.is_array() && !value.is_object(),
            "intrinsic argument must be a scalar literal"
        );
        Ok(Expr::Literal(value))
    }
}

#[derive(Debug)]
pub struct IntrinsicFailure(pub String);
impl std::fmt::Display for IntrinsicFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for IntrinsicFailure {}

pub fn expression(expression: &str, input: Option<&Value>, context: &Value) -> Result<Value> {
    let mut parser = Parser(expression);
    let parsed = parser.expr(1)?;
    ensure!(parser.0.trim().is_empty(), "trailing intrinsic input");
    let Some(input) = input else {
        return Ok(Value::Null);
    };
    eval(parsed, input, context, &mut (2 * 1024 * 1024)).map_err(|error| {
        if error.is::<crate::asl::PayloadLimit>() {
            error
        } else {
            let cause = error.to_string();
            let detail = if let Some(path) = cause.strip_prefix("missing ") {
                format!("The function '{expression}' had the following error: The JsonPath argument for the field '{path}' could not be found in the input '{input}'")
            } else {
                format!("There was an error while evaluating the intrinsic function: {expression}. {cause}")
            };
            IntrinsicFailure(detail).into()
        }
    })
}

fn eval(expr: Expr<'_>, input: &Value, context: &Value, budget: &mut usize) -> Result<Value> {
    let value = match expr {
        Expr::Literal(value) => value,
        Expr::Path(path) => crate::asl::dynamic_path(input, context, path)?,
        Expr::Call(name, args) => {
            let values = args
                .into_iter()
                .map(|arg| eval(arg, input, context, budget))
                .collect::<Result<Vec<_>>>()?;
            call(name, values).map_err(|error| {
                if error.is::<crate::asl::PayloadLimit>() { return error; }
                if name == "StringToJson"
                    && let Some(parse) = error.downcast_ref::<serde_json::Error>()
                {
                    return anyhow!("Cannot convert String to Json in States.StringToJson, caused by: {parse}");
                }
                if name == "Format" {
                    anyhow!("Invalid arguments in States.Format: number of arguments do not match the occurrences of {{}}.")
                } else if name == "JsonToString" {
                    anyhow!("Invalid arguments in States.JsonToString: only a single argument is allowed.")
                } else {
                    anyhow!("Invalid arguments in States.{name}")
                }
            })?
        }
    };
    let size = crate::asl::encoded(&value)?.len();
    *budget = budget.checked_sub(size).ok_or(crate::asl::PayloadLimit)?;
    Ok(value)
}

fn string(value: &Value) -> Result<&str> {
    value.as_str().ok_or_else(|| anyhow!("expected a string"))
}

fn array(value: &Value) -> Result<&Vec<Value>> {
    value.as_array().ok_or_else(|| anyhow!("expected an array"))
}

fn integer(value: &Value) -> Result<i32> {
    bounded_integer(value, |n| (n + 0.5).floor())
}

fn bounded_integer(value: &Value, round: impl FnOnce(f64) -> f64) -> Result<i32> {
    value
        .as_f64()
        .map(round)
        .filter(|n| (*n >= i32::MIN as f64) && (*n <= i32::MAX as f64))
        .map(|n| n as i32)
        .ok_or_else(|| anyhow!("expected an integer between {} and {}", i32::MIN, i32::MAX))
}

fn format_string(template: &str, args: &[Value]) -> Result<String> {
    let mut chars = template.chars().peekable();
    let mut values = args.iter();
    let mut result = String::new();
    while let Some(c) = chars.next() {
        match c {
            '\\' => result.push(
                chars
                    .next()
                    .ok_or_else(|| anyhow!("unclosed format escape"))?,
            ),
            '{' if chars.next_if_eq(&'}').is_some() => {
                let value = values.next().ok_or_else(|| {
                    anyhow!("format placeholder count does not match the number of arguments")
                })?;
                if let Some(s) = value.as_str() {
                    result.push_str(s);
                } else {
                    result.push_str(&value.to_string());
                }
            }
            '{' | '}' => bail!("unescaped format brace"),
            c => result.push(c),
        }
        if result.len() > 262144 {
            bail!(crate::asl::PayloadLimit);
        }
    }
    ensure!(
        values.next().is_none(),
        "format placeholder count does not match the number of arguments"
    );
    Ok(result)
}

pub fn digest(text: &str, algorithm: &str) -> Result<String> {
    ensure!(
        text.chars().count() <= 10_000,
        "hash input exceeds 10000 characters"
    );
    Ok(match algorithm {
        "MD5" => hex::encode(md5::Md5::digest(text)),
        "SHA-1" => hex::encode(sha1::Sha1::digest(text)),
        "SHA-256" => hex::encode(Sha256::digest(text)),
        "SHA-384" => hex::encode(Sha384::digest(text)),
        "SHA-512" => hex::encode(Sha512::digest(text)),
        _ => bail!("unsupported hash algorithm"),
    })
}

pub fn range(start: i64, end: i64, step: i64) -> Result<Vec<i64>> {
    ensure!(step != 0, "range step cannot be zero");
    let mut output = Vec::new();
    let mut current = start;
    while if step > 0 {
        current <= end
    } else {
        current >= end
    } {
        ensure!(
            output.len() < 1000,
            "range cannot contain more than 1000 elements"
        );
        output.push(current);
        let Some(next) = current.checked_add(step) else {
            break;
        };
        current = next;
    }
    Ok(output)
}

fn call(name: &str, mut args: Vec<Value>) -> Result<Value> {
    let count = args.len();
    let expected = match name {
        "Array" => return Ok(json!(args)),
        "Format" => {
            ensure!(count > 0, "States.Format expects at least 1 argument");
            return Ok(json!(format_string(string(&args[0])?, &args[1..])?));
        }
        "UUID" => return Ok(json!(crate::store::new_id().to_string())),
        "ArrayLength" | "ArrayUnique" | "Base64Decode" | "Base64Encode" | "JsonToString"
        | "StringToJson" => 1,
        "ArrayContains" | "ArrayGetItem" | "ArrayPartition" | "Hash" | "MathAdd"
        | "StringSplit" => 2,
        "MathRandom" if count == 2 => 2,
        _ => 3,
    };
    ensure!(
        count == expected,
        "States.{name} expects {expected} arguments, but received {count}"
    );
    let args = args.as_mut_slice();
    Ok(match name {
        "ArrayContains" => json!(array(&args[0])?.contains(&args[1])),
        "ArrayGetItem" => {
            let i = usize::try_from(integer(&args[1])?)
                .map_err(|_| anyhow!("array index out of bounds"))?;
            array(&args[0])?
                .get(i)
                .cloned()
                .ok_or_else(|| anyhow!("array index out of bounds"))?
        }
        "ArrayLength" => json!(array(&args[0])?.len()),
        "ArrayPartition" => {
            let n = usize::try_from(bounded_integer(&args[1], f64::trunc)?)
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| anyhow!("array partition size must be positive"))?;
            json!(array(&args[0])?.chunks(n).collect::<Vec<_>>())
        }
        "ArrayRange" => {
            let (start, end, step) = (
                bounded_integer(&args[0], f64::trunc)? as i64,
                bounded_integer(&args[1], f64::trunc)? as i64,
                bounded_integer(&args[2], f64::trunc)? as i64,
            );
            json!(range(start, end, step)?)
        }
        "ArrayUnique" => {
            let mut seen = std::collections::HashSet::new();
            Value::Array(
                array(&args[0])?
                    .iter()
                    .filter(|v| seen.insert(*v))
                    .cloned()
                    .collect(),
            )
        }
        "Base64Decode" => {
            let value = string(&args[0])?;
            ensure!(
                value.chars().count() <= 10000,
                "base64 input exceeds 10000 characters"
            );
            json!(String::from_utf8(STANDARD.decode(value)?)?)
        }
        "Base64Encode" => {
            let value = string(&args[0])?;
            ensure!(
                value.chars().count() <= 10000,
                "base64 input exceeds 10000 characters"
            );
            json!(STANDARD.encode(value))
        }
        "Hash" => {
            let text = match &args[0] {
                Value::String(text) => std::borrow::Cow::Borrowed(text.as_str()),
                value if value.is_number() || value.is_boolean() => {
                    std::borrow::Cow::Owned(value.to_string())
                }
                _ => bail!("expected a string, number, or boolean"),
            };
            json!(digest(&text, string(&args[1])?)?)
        }
        "JsonMerge" => {
            ensure!(
                args[2] == false,
                "States.JsonMerge supports only shallow merging"
            );
            let mut merged = args[0]
                .as_object()
                .ok_or_else(|| anyhow!("expected a JSON object"))?
                .clone();
            merged.extend(
                args[1]
                    .as_object()
                    .ok_or_else(|| anyhow!("expected a JSON object"))?
                    .clone(),
            );
            Value::Object(merged)
        }
        "JsonToString" => json!(args[0].to_string()),
        "MathAdd" => json!(
            integer(&args[0])?
                .checked_add(integer(&args[1])?)
                .ok_or_else(|| anyhow!("integer overflow"))?
        ),
        "MathRandom" => {
            let (start, end) = (integer(&args[0])? as i64, integer(&args[1])? as i64);
            ensure!(end > start, "random end must be greater than start");
            let random = if let Some(seed) = args.get(2) {
                let digest = Sha256::digest(integer(seed)?.to_be_bytes());
                u64::from_be_bytes(digest[..8].try_into().unwrap())
            } else {
                (crate::store::new_id().as_u128() >> 64) as u64
            };
            json!(start + (random % (end - start) as u64) as i64)
        }
        "StringSplit" => {
            let value = string(&args[0])?;
            let delimiters = string(&args[1])?;
            ensure!(!delimiters.is_empty(), "split delimiter must not be empty");
            json!(
                value
                    .split(|c| delimiters.contains(c))
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
            )
        }
        "StringToJson" => {
            let value = string(&args[0])?;
            if value.trim().is_empty() {
                Value::Null
            } else {
                serde_json::from_str(value)?
            }
        }

        _ => unreachable!("validated intrinsic name"),
    })
}
