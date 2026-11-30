use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
pub fn seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
}

pub fn init(db: &Connection) -> Result<()> {
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA fullfsync=ON;
      PRAGMA foreign_keys=ON;
      CREATE TABLE IF NOT EXISTS machines(arn TEXT PRIMARY KEY, definition TEXT NOT NULL, created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS runs(arn TEXT PRIMARY KEY, phase TEXT NOT NULL, due INTEGER NOT NULL, snapshot TEXT NOT NULL);
      CREATE INDEX IF NOT EXISTS runnable ON runs(phase,due);
      CREATE TABLE IF NOT EXISTS history(arn TEXT REFERENCES runs ON DELETE CASCADE,id INTEGER,event TEXT NOT NULL,PRIMARY KEY(arn,id));")?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub struct Run {
    pub arn: String,
    pub machine: String,
    pub name: String,
    pub input: String,
    pub state: String,
    pub data: String,
    pub status: String,
    pub start: i64,
    pub stop: Option<i64>,
    pub error: Option<String>,
    pub cause: Option<String>,
    pub phase: String,
    pub due: i64,
    pub retries: Vec<u64>,
    pub last: i64,
}
#[derive(Debug)]
pub struct HistoryLimit;
impl std::fmt::Display for HistoryLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("25,000 event history limit reached")
    }
}
impl std::error::Error for HistoryLimit {}
impl Run {
    pub fn deadline(&self) -> i64 {
        self.start.saturating_add(365 * 86_400_000i64)
    }
    pub fn expired(&mut self, db: &Connection) -> Result<bool> {
        if now() < self.deadline() {
            return Ok(false);
        }
        self.close(
            db,
            "TIMED_OUT",
            Some("States.Timeout".into()),
            Some("Standard execution reached one year".into()),
        )?;
        Ok(true)
    }
    pub fn save(&self, db: &Connection) -> Result<()> {
        db.execute("INSERT INTO runs VALUES(?1,?2,?3,?4) ON CONFLICT(arn) DO UPDATE SET phase=excluded.phase,due=excluded.due,snapshot=excluded.snapshot",
        params![self.arn,self.phase,self.due.min(self.deadline()),serde_json::to_string(self)?])?;
        Ok(())
    }
    pub fn load(db: &Connection, arn: &str) -> Result<Option<Self>> {
        let raw: Option<String> = db
            .query_row("SELECT snapshot FROM runs WHERE arn=?", [arn], |r| r.get(0))
            .optional()?;
        Ok(raw.map(|v| serde_json::from_str(&v)).transpose()?)
    }
    pub fn event(&mut self, db: &Connection, kind: &str, detail: &str, body: Value) -> Result<()> {
        if self.last >= 24999 && !kind.starts_with("Execution") {
            return Err(HistoryLimit.into());
        }
        let prev = if self.last == 1 && kind.ends_with("StateEntered") {
            0
        } else {
            self.last
        };
        self.last += 1;
        let mut event =
            json!({"id":self.last,"previousEventId":prev,"type":kind,"timestamp":seconds(now())});
        if !detail.is_empty() {
            event[detail] = body;
        }
        db.execute(
            "INSERT INTO history VALUES(?,?,?)",
            params![self.arn, self.last, event.to_string()],
        )?;
        Ok(())
    }
    pub fn close(
        &mut self,
        db: &Connection,
        status: &str,
        error: Option<String>,
        cause: Option<String>,
    ) -> Result<()> {
        self.status = status.into();
        self.phase = "closed".into();
        self.stop = Some(now());
        self.error = error;
        self.cause = cause;
        let mut detail = json!({});
        if let Some(e) = &self.error {
            detail["error"] = json!(e);
        }
        if let Some(c) = &self.cause {
            detail["cause"] = json!(c);
        }
        let (kind, field) = match status {
            "SUCCEEDED" => {
                detail = io("output", &self.data);
                ("ExecutionSucceeded", "executionSucceededEventDetails")
            }
            "TIMED_OUT" => ("ExecutionTimedOut", "executionTimedOutEventDetails"),
            "ABORTED" => ("ExecutionAborted", "executionAbortedEventDetails"),
            _ => ("ExecutionFailed", "executionFailedEventDetails"),
        };
        self.event(db, kind, field, detail)
    }
}
pub fn io(key: &str, data: &str) -> Value {
    json!({(key):data,(format!("{key}Details")):{"truncated":false}})
}
