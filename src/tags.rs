use crate::{
    Config, activity,
    api::{arn, err, fields, invalid, machine, string},
};
use anyhow::{Result, bail};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

const MAX_TAGS: i64 = 50;

fn text(value: &str, key: &str, index: usize, min: usize, max: usize) -> Result<()> {
    let len = value.chars().count();
    if !(min..=max).contains(&len) {
        let bound = if len < min {
            format!("greater than or equal to {min}")
        } else {
            format!("less than or equal to {max}")
        };
        bail!(invalid(&format!(
            "1 validation error detected: Value '{value}' at 'tags.{index}.member.{key}' failed to satisfy constraint: Member must have length {bound}"
        )));
    }
    if !value
        .chars()
        .all(|c| c.is_alphanumeric() || c.is_whitespace() || "_ .:/=+-@".contains(c))
    {
        bail!(invalid("tag contains an unsupported character"));
    }
    Ok(())
}

fn validate(tags: &Value) -> Result<Vec<(&str, &str)>> {
    let tags = tags
        .as_array()
        .ok_or_else(|| invalid("expected tags array"))?;
    if tags.len() > MAX_TAGS as usize {
        bail!(err("TooManyTags", "Too many tags provided."));
    }
    let mut parsed = Vec::with_capacity(tags.len());
    for (i, tag) in tags.iter().enumerate() {
        fields(tag, &["key", "value"])?;
        let key = string(tag, "key")?;
        let value = string(tag, "value")?;
        text(key, "key", i + 1, 1, 128)?;
        text(value, "value", i + 1, 0, 256)?;
        if key.to_ascii_lowercase().starts_with("aws:") {
            bail!(invalid("tag key prefix aws: is reserved"));
        }
        parsed.push((key, value));
    }
    Ok(parsed)
}

fn put(db: &Connection, arn: &str, tags: Vec<(&str, &str)>) -> Result<()> {
    for (key, value) in tags {
        db.execute(
            "INSERT INTO resource_tags VALUES(?,?,?) ON CONFLICT(arn,key) DO UPDATE SET value=excluded.value",
            params![arn, key, value],
        )?;
    }
    let count = db.query_row(
        "SELECT count(*) FROM resource_tags WHERE arn=?",
        [arn],
        |r| r.get::<_, i64>(0),
    )?;
    if count > MAX_TAGS {
        bail!(err("TooManyTags", "Too many tags provided."));
    }
    Ok(())
}

pub fn create(db: &Connection, arn: &str, tags: Option<&Value>, existed: bool) -> Result<()> {
    if let Some(tags) = tags {
        let parsed = validate(tags)?;
        if !existed {
            put(db, arn, parsed)?;
        }
    }
    Ok(())
}

pub fn delete(db: &Connection, arn: &str) -> Result<()> {
    db.execute("DELETE FROM resource_tags WHERE arn=?", [arn])?;
    Ok(())
}

pub fn apply(cfg: &Config, db: &Connection, op: &str, p: &Value) -> Result<Value> {
    let key = "resourceArn";
    let a = string(p, key)?;
    let kind = a.split(':').nth(5).unwrap_or("stateMachine");
    if !matches!(kind, "stateMachine" | "activity") {
        bail!(err("InvalidArn", format!("Invalid Arn: '{a}'")));
    }
    let a = arn(cfg, p, key, kind)?;
    match op {
        "ListTagsForResource" => {
            fields(p, &[key])?;
            let tags = db
                .prepare("SELECT key,value FROM resource_tags WHERE arn=? ORDER BY key")?
                .query_map([a], |r| {
                    Ok(json!({"key":r.get::<_, String>(0)?,"value":r.get::<_, String>(1)?}))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(json!({"tags":tags}))
        }
        "TagResource" => {
            fields(p, &[key, "tags"])?;
            let tags = validate(&p["tags"])?;
            let exists = if kind == "activity" {
                activity::exists(db, a)?
            } else {
                match machine(db, a) {
                    Ok(_) => true,
                    Err(e)
                        if e.downcast_ref::<crate::api::ApiError>()
                            .is_some_and(|e| e.0 == "StateMachineDoesNotExist") =>
                    {
                        false
                    }
                    Err(e) => return Err(e),
                }
            };
            if !exists {
                bail!(err(
                    "ResourceNotFound",
                    format!("Resource not found: '{a}'")
                ));
            }
            put(db, a, tags)?;
            Ok(json!({}))
        }
        _ => {
            fields(p, &[key, "tagKeys"])?;
            let keys = p["tagKeys"]
                .as_array()
                .ok_or_else(|| invalid("expected tagKeys array"))?;
            for k in keys {
                let k = k
                    .as_str()
                    .ok_or_else(|| invalid("expected string tag key"))?;
                db.execute(
                    "DELETE FROM resource_tags WHERE arn=? AND key=?",
                    params![a, k],
                )?;
            }
            Ok(json!({}))
        }
    }
}
