use crate::api::{err, fields, invalid, string};
use anyhow::{Result, bail};
use serde_json::Value;

pub fn options(p: &Value) -> Result<()> {
    encryption(p)?;
    if let Some(v) = p.get("loggingConfiguration") {
        fields(v, &["level", "includeExecutionData", "destinations"])?;
        let level = v
            .get("level")
            .map(|_| string(v, "level"))
            .transpose()?
            .unwrap_or("OFF");
        if !matches!(level, "ALL" | "ERROR" | "FATAL" | "OFF") {
            bail!(invalid(&format!(
                "1 validation error detected: Value '{level}' at 'loggingConfiguration.level' failed to satisfy constraint: Member must satisfy enum value set: [ALL, FATAL, ERROR, OFF]"
            )));
        }
        if v.get("includeExecutionData")
            .is_some_and(|v| !v.is_boolean())
        {
            bail!(invalid("includeExecutionData must be boolean"));
        }
        if level != "OFF" {
            let message = if v["destinations"].as_array().is_some_and(|a| a.len() == 1) {
                "CloudWatch Logs destinations are unavailable"
            } else {
                "Must specify exactly one Log Destination."
            };
            bail!(err(
                "InvalidLoggingConfiguration",
                format!("Invalid Logging Configuration: {message}")
            ));
        }
        if v.get("destinations")
            .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
        {
            bail!(err(
                "InvalidLoggingConfiguration",
                "Invalid Logging Configuration: OFF does not accept destinations."
            ));
        }
        if v["includeExecutionData"] == true {
            bail!(err(
                "InvalidLoggingConfiguration",
                "Invalid Logging Configuration: includeExecutionData requires a log destination."
            ));
        }
    }
    if let Some(v) = p.get("tracingConfiguration") {
        fields(v, &["enabled"])?;
        if let Some(enabled) = v.get("enabled") {
            if !enabled.is_boolean() {
                bail!(invalid("tracingConfiguration.enabled must be boolean"));
            }
            if enabled == true {
                bail!(invalid("X-Ray tracing is unavailable"));
            }
        }
    }
    Ok(())
}

pub fn encryption(p: &Value) -> Result<()> {
    if let Some(v) = p.get("encryptionConfiguration") {
        fields(v, &["type", "kmsKeyId", "kmsDataKeyReusePeriodSeconds"])?;
        let invalid_encryption = |reason| {
            err(
                "InvalidEncryptionConfiguration",
                format!("Invalid Encryption Configuration: {reason}"),
            )
        };
        match string(v, "type")? {
            "AWS_OWNED_KEY" if v.get("kmsKeyId").is_some() => bail!(invalid_encryption(
                "Custom kmsKeyId is not allowed when selecting AWS_OWNED_KEY."
            )),
            "AWS_OWNED_KEY" if v.get("kmsDataKeyReusePeriodSeconds").is_none() => (),
            "CUSTOMER_MANAGED_KMS_KEY"
                if !v["kmsKeyId"].as_str().is_some_and(|id| !id.is_empty()) =>
            {
                bail!(invalid_encryption("Must set a valid kmsKeyId."))
            }
            _ => bail!(invalid_encryption(
                "Customer-managed KMS encryption is unavailable."
            )),
        }
    }
    Ok(())
}

pub fn trace(p: &Value) -> Result<Option<&str>> {
    let Some(_) = p.get("traceHeader") else {
        return Ok(None);
    };
    let value = string(p, "traceHeader")?;
    let bound = if value.chars().count() > 256 {
        Some("Member must have length less than or equal to 256")
    } else if !value.is_ascii() {
        Some(r"Member must satisfy regular expression pattern: \p{ASCII}*")
    } else {
        None
    };
    if let Some(bound) = bound {
        bail!(invalid(&format!(
            "1 validation error detected: Value '{value}' at 'traceHeader' failed to satisfy constraint: {bound}"
        )));
    }
    Ok(Some(value))
}

pub fn metadata_only(p: &Value) -> Result<bool> {
    match p.get("includedData") {
        None => Ok(false),
        Some(v) if v == "ALL_DATA" => Ok(false),
        Some(v) if v == "METADATA_ONLY" => Ok(true),
        Some(v) => bail!(invalid(&format!(
            "1 validation error detected: Value '{}' at 'includedData' failed to satisfy constraint: Member must satisfy enum value set: [ALL_DATA, METADATA_ONLY]",
            v.as_str().unwrap_or_default()
        ))),
    }
}
