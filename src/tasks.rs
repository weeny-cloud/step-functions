use crate::{App, Binding, asl, auth};
use anyhow::{Result, anyhow, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Call {
    pub execution: String,
    pub claim: i64,
    pub resource: String,
    pub parameters: Value,
    pub machine: String,
    pub execution_id: String,
    pub started: i64,
    pub timeout_ms: Option<u64>,
}
pub type Outcome = Result<Value, (String, String)>;
fn prepare<'a>(
    app: &'a App,
    call: &Call,
) -> Result<(&'a Binding, &'static str, &'static str, Value)> {
    let mut p = call.parameters.clone();
    if matches!(call.resource.as_str(), asl::SQS | asl::SQS_CALLBACK) {
        let queue = asl::string(&p, "QueueUrl")?;
        let b = app
            .cfg
            .queues
            .get(queue)
            .ok_or_else(|| anyhow!("QueueUrl has no operator binding"))?;
        ensure!(p.get("MessageBody").is_some(), "missing MessageBody");
        if !p["MessageBody"].is_string() {
            p["MessageBody"] = json!(p["MessageBody"].to_string())
        }
        Ok((b, "sqs", "AmazonSQS.SendMessage", p))
    } else {
        let entries = p
            .get_mut("Entries")
            .and_then(Value::as_array_mut)
            .filter(|v| (1..=10).contains(&v.len()))
            .ok_or_else(|| anyhow!("expected 1..10 entries"))?;
        let mut binding = None;
        for e in entries {
            ensure!(e.is_object(), "expected event entry");
            let bus = match e.get("EventBusName") {
                None => "default",
                Some(v) => v.as_str().ok_or_else(|| anyhow!("invalid EventBusName"))?,
            };
            let b = app
                .cfg
                .buses
                .get(bus)
                .ok_or_else(|| anyhow!("EventBusName has no operator binding"))?;
            ensure!(
                binding.is_none_or(|old| old == b),
                "entries must share an endpoint and credentials"
            );
            binding = Some(b);
            if let Some(v) = e.get_mut("Detail").filter(|v| !v.is_string()) {
                *v = json!(v.to_string());
            }
            let r = e
                .as_object_mut()
                .unwrap()
                .entry("Resources")
                .or_insert(json!([]))
                .as_array_mut()
                .ok_or_else(|| anyhow!("invalid Resources"))?;
            r.extend([json!(call.execution_id), json!(call.machine)]);
        }
        Ok((binding.unwrap(), "events", "AWSEvents.PutEvents", p))
    }
}
pub async fn send(app: &App, call: &Call) -> Outcome {
    let error = |code: &str, msg: &str| (code.to_owned(), msg.to_owned());
    let (b, service, target, p) =
        prepare(app, call).map_err(|e| error("Weeny.BindingError", &e.to_string()))?;
    let url = reqwest::Url::parse(&b.endpoint)
        .map_err(|_| error("Weeny.BindingError", "invalid endpoint"))?;
    let body = p.to_string();
    let headers = auth::sign_task(&url, b, &app.cfg.region, service, target, body.as_bytes())
        .map_err(|_| error("Weeny.BindingError", "cannot sign task"))?;
    let ambiguous = || {
        error(
            "Weeny.AmbiguousTask",
            "destination may have accepted this attempt",
        )
    };
    let mut request = app.http.post(url).headers(headers).body(body);
    if let Some(timeout) = call.timeout_ms {
        request = request.timeout(std::time::Duration::from_millis(timeout.min(8000)));
    }
    let mut resp = request.send().await.map_err(|e| {
        if e.is_connect() {
            error("Weeny.ConnectionError", "connection failed")
        } else {
            ambiguous()
        }
    })?;
    let status = resp.status();
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|_| ambiguous())? {
        if buf.len() + chunk.len() > 1024 * 1024 {
            return Err(ambiguous());
        }
        buf.extend_from_slice(&chunk);
    }
    if status.is_server_error() {
        return Err(ambiguous());
    }
    if !status.is_success() {
        return Err(error(
            if service == "sqs" {
                "SQS.ServiceException"
            } else {
                "EventBridge.ServiceException"
            },
            &format!("destination returned HTTP {status}"),
        ));
    }
    let result: Value = serde_json::from_slice(&buf).map_err(|_| ambiguous())?;
    if service == "events" {
        match result["FailedEntryCount"].as_u64() {
            Some(0)
                if result["Entries"].as_array().is_some_and(|v| {
                    v.len() == p["Entries"].as_array().unwrap().len()
                        && v.iter().all(|e| e["EventId"].is_string())
                }) => {}
            Some(n) if n > 0 => {
                return Err(error(
                    "EventBridge.FailedEntry",
                    "at least one event failed; retry resends the batch",
                ));
            }
            _ => return Err(ambiguous()),
        }
    } else if !result["MessageId"].is_string() {
        return Err(ambiguous());
    }
    Ok(result)
}
