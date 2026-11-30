use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use uuid::Uuid;

thread_local! {
    static COMMAND_CLOCK: Cell<Option<(i64, Uuid, u64, bool)>> = const { Cell::new(None) };
}

pub fn with_command<T>(
    timestamp: i64,
    seed: Uuid,
    standard_runtime: bool,
    apply: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            COMMAND_CLOCK.set(None);
        }
    }
    assert!(
        COMMAND_CLOCK
            .replace(Some((timestamp, seed, 0, standard_runtime)))
            .is_none()
    );
    let _reset = Reset;
    apply()
}

pub fn standard_runtime() -> bool {
    COMMAND_CLOCK.get().is_none_or(|clock| clock.3)
}

pub fn new_task_token() -> String {
    format!("{}{}", new_id().simple(), new_id().simple())
}

pub fn token_digest(token: &str) -> String {
    hex::encode(Sha256::digest(token))
}

pub fn retire_task_token(
    db: &Connection,
    execution: &str,
    activity: Option<&str>,
    deleted: bool,
) -> Result<()> {
    let token = db
        .query_row(
            "SELECT token FROM task_tokens WHERE execution=?",
            [execution],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    if let Some(token) = token {
        db.execute(
            "INSERT INTO closed_task_tokens VALUES(?,?,?,?)",
            params![token_digest(&token), execution, activity, deleted],
        )?;
        db.execute("DELETE FROM task_tokens WHERE execution=?", [execution])?;
    }
    Ok(())
}

pub fn now() -> i64 {
    COMMAND_CLOCK
        .get()
        .map_or_else(|| chrono::Utc::now().timestamp_millis(), |clock| clock.0)
}

pub fn new_id() -> Uuid {
    let Some((time, seed, counter, standard_runtime)) = COMMAND_CLOCK.get() else {
        return Uuid::new_v4();
    };
    COMMAND_CLOCK.set(Some((time, seed, counter + 1, standard_runtime)));
    let hash = Sha256::new()
        .chain_update(seed.as_bytes())
        .chain_update(counter.to_be_bytes())
        .finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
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
      CREATE TABLE IF NOT EXISTS history(arn TEXT REFERENCES runs ON DELETE CASCADE,id INTEGER,event TEXT NOT NULL,PRIMARY KEY(arn,id));
      CREATE TABLE IF NOT EXISTS revisions(id TEXT PRIMARY KEY, machine TEXT NOT NULL, definition TEXT NOT NULL, updated INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS machine_heads(machine TEXT PRIMARY KEY, revision TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0, next_version INTEGER NOT NULL DEFAULT 1, created_override INTEGER);
      CREATE TABLE IF NOT EXISTS machine_versions(machine TEXT NOT NULL, version INTEGER NOT NULL, revision TEXT NOT NULL, created INTEGER NOT NULL, description TEXT, PRIMARY KEY(machine,version));
      CREATE TABLE IF NOT EXISTS machine_aliases(arn TEXT PRIMARY KEY, machine TEXT NOT NULL, routes TEXT NOT NULL, description TEXT, created INTEGER NOT NULL, updated INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS runs_by_machine ON runs(json_extract(snapshot,'$.machine'));
      CREATE INDEX IF NOT EXISTS closed_runs ON runs(json_extract(snapshot,'$.stop')) WHERE phase='closed';
      CREATE TABLE IF NOT EXISTS express_machines(machine TEXT PRIMARY KEY REFERENCES machines ON DELETE CASCADE);
      CREATE TABLE IF NOT EXISTS map_runs(arn TEXT PRIMARY KEY,parent TEXT NOT NULL REFERENCES runs ON DELETE CASCADE,frame TEXT NOT NULL,status TEXT NOT NULL,start INTEGER NOT NULL,stop INTEGER,settings TEXT NOT NULL,redrive_count INTEGER NOT NULL,redrive_date INTEGER);
      CREATE INDEX IF NOT EXISTS map_parent ON map_runs(parent,start);
      CREATE INDEX IF NOT EXISTS map_executions ON runs(json_extract(snapshot,'$.map_run'));
      CREATE TABLE IF NOT EXISTS resource_tags(arn TEXT NOT NULL,key TEXT NOT NULL,value TEXT NOT NULL,PRIMARY KEY(arn,key));
      CREATE TABLE IF NOT EXISTS activities(arn TEXT PRIMARY KEY,name TEXT NOT NULL,created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS activity_tasks(execution TEXT PRIMARY KEY REFERENCES runs ON DELETE CASCADE,activity TEXT NOT NULL,input TEXT NOT NULL,timeout INTEGER,heartbeat INTEGER,queued INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS pending_activities ON activity_tasks(activity,queued,execution);
      CREATE TABLE IF NOT EXISTS task_tokens(token TEXT PRIMARY KEY, execution TEXT NOT NULL UNIQUE REFERENCES runs ON DELETE CASCADE);
      CREATE TABLE IF NOT EXISTS closed_task_tokens(digest TEXT PRIMARY KEY,execution TEXT NOT NULL REFERENCES runs ON DELETE CASCADE,activity TEXT,deleted INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS closed_task_tokens_execution ON closed_task_tokens(execution);
      CREATE TABLE IF NOT EXISTS branches(child TEXT PRIMARY KEY REFERENCES runs ON DELETE CASCADE, parent TEXT NOT NULL REFERENCES runs ON DELETE CASCADE, idx INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS branch_parent ON branches(parent,idx);
      CREATE TABLE IF NOT EXISTS redrive_tokens(execution TEXT REFERENCES runs ON DELETE CASCADE, token TEXT NOT NULL, time INTEGER NOT NULL, PRIMARY KEY(execution,token));")?;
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub redrive_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redrive_date: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback: Option<Callback>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_deadline: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<Branch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fanout: Option<Fanout>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_header: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entered: Option<(i64, i64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine_created: Option<i64>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub variables: serde_json::Map<String, Value>,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Scope {
    pub state: String,
    pub parallel_index: Option<usize>,
}

#[derive(Serialize, Deserialize)]
pub struct Branch {
    pub parent: String,
    pub root: String,
    pub scope: Vec<Scope>,
    pub index: usize,
    pub label: String,
    pub map: bool,
    #[serde(default)]
    pub generation: i64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Fanout {
    pub concurrency: usize,
    pub map: bool,
    #[serde(default)]
    pub generation: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_run: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct Callback {
    pub deadline: i64,
    pub heartbeat_ms: Option<i64>,
    pub heartbeat_due: Option<i64>,
}

impl Callback {
    pub fn due(&self) -> i64 {
        self.heartbeat_due
            .unwrap_or(self.deadline)
            .min(self.deadline)
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(n: &u32) -> bool {
    *n == 0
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
    pub fn execution_id(&self) -> &str {
        self.branch
            .as_ref()
            .filter(|_| self.map_run.is_none())
            .map_or(&self.arn, |branch| &branch.root)
    }
    pub fn definition(&self, db: &Connection) -> Result<String> {
        if let Some(id) = &self.revision {
            Ok(
                db.query_row("SELECT definition FROM revisions WHERE id=?", [id], |row| {
                    row.get(0)
                })?,
            )
        } else {
            Ok(db.query_row(
                "SELECT definition FROM machines WHERE arn=?",
                [&self.machine],
                |row| row.get(0),
            )?)
        }
    }
    pub fn maximum_deadline(&self) -> i64 {
        self.start.saturating_add(365 * 86_400_000i64)
    }
    pub fn deadline(&self) -> i64 {
        let maximum = self.maximum_deadline();
        let deadline = self.deadline_ms.unwrap_or(maximum);
        if standard_runtime() {
            deadline.min(maximum)
        } else {
            deadline
        }
    }
    pub fn restart_deadline(&mut self, doc: &Value, time: i64, parent: Option<i64>) {
        self.deadline_ms = doc["TimeoutSeconds"]
            .as_i64()
            .map(|seconds| time.saturating_add(seconds.saturating_mul(1000)))
            .map(|due| parent.map_or(due, |parent| due.min(parent)))
            .or(parent);
    }
    pub fn expired(&mut self, db: &Connection) -> Result<bool> {
        if now() < self.deadline() {
            return Ok(false);
        }
        self.close(
            db,
            "TIMED_OUT",
            Some("States.Timeout".into()),
            Some(
                if self.ephemeral {
                    "Express execution exceeded its time limit"
                } else if self
                    .deadline_ms
                    .is_some_and(|due| !standard_runtime() || due < self.maximum_deadline())
                {
                    "Execution exceeded its configured time limit"
                } else {
                    "Standard execution reached one year"
                }
                .into(),
            ),
        )?;
        Ok(true)
    }
    pub fn save(&self, db: &Connection) -> Result<()> {
        db.execute("INSERT INTO runs VALUES(?1,?2,?3,?4) ON CONFLICT(arn) DO UPDATE SET phase=excluded.phase,due=excluded.due,snapshot=excluded.snapshot",
        params![self.arn,self.phase,self.due.min(self.deadline()),serde_json::to_string(self)?])?;
        if self.phase == "closed"
            && let Some(branch) = &self.branch
        {
            db.execute("UPDATE runs SET phase='join', due=?2, snapshot=json_set(snapshot,'$.phase','join','$.due',?2)
                WHERE arn=?1 AND phase='blocked'", params![branch.parent,now()])?;
        }
        Ok(())
    }
    pub fn load(db: &Connection, arn: &str) -> Result<Option<Self>> {
        let raw: Option<String> = db
            .query_row("SELECT snapshot FROM runs WHERE arn=?", [arn], |r| r.get(0))
            .optional()?;
        Ok(raw.map(|v| serde_json::from_str(&v)).transpose()?)
    }
    pub fn belongs_to_machine(&self, created: i64) -> bool {
        self.machine_created
            .map_or(self.start >= created, |original| original == created)
    }
    pub fn load_current(db: &Connection, arn: &str) -> Result<Option<Self>> {
        let Some(run) = Self::load(db, arn)? else {
            return Ok(None);
        };
        if !standard_runtime() {
            return Ok(Some(run));
        }
        let created = db
            .query_row(
                "SELECT coalesce(created_override,created) FROM machines
                 LEFT JOIN machine_heads ON machine=arn WHERE arn=?",
                [&run.machine],
                |r| r.get(0),
            )
            .optional()?;
        Ok(created
            .filter(|&created| run.belongs_to_machine(created))
            .map(|_| run))
    }
    pub fn clear_task(&mut self, db: &Connection) -> Result<()> {
        if self.callback.take().is_some() {
            let activity = db
                .query_row(
                    "SELECT activity FROM activity_tasks WHERE execution=?",
                    [&self.arn],
                    |r| r.get::<_, String>(0),
                )
                .optional()?;
            retire_task_token(db, &self.arn, activity.as_deref(), false)?;
        }
        if matches!(self.phase.as_str(), "activity" | "callback") {
            db.execute("DELETE FROM activity_tasks WHERE execution=?", [&self.arn])?;
        }
        self.task_deadline = None;
        Ok(())
    }
    pub fn event(&mut self, db: &Connection, kind: &str, detail: &str, body: Value) -> Result<()> {
        self.event_at(db, kind, detail, body, now())
    }
    pub fn event_at(
        &mut self,
        db: &Connection,
        kind: &str,
        detail: &str,
        body: Value,
        time: i64,
    ) -> Result<()> {
        if self.ephemeral {
            self.last += 1;
            return Ok(());
        }
        let tail = db
            .query_row(
                "SELECT coalesce(max(id),0) FROM history WHERE arn=?",
                [self.execution_id()],
                |r| r.get::<_, i64>(0),
            )?
            .max(self.last);
        if tail >= 24999 && !kind.starts_with("Execution") {
            return Err(HistoryLimit.into());
        }
        if tail >= 25000 {
            return Err(HistoryLimit.into());
        }
        let prev = if self.last == 1 && kind.ends_with("StateEntered") && self.branch.is_none() {
            0
        } else {
            self.last
        };
        self.last = tail + 1;
        let mut event =
            json!({"id":self.last,"previousEventId":prev,"type":kind,"timestamp":seconds(time)});
        if !detail.is_empty() {
            event[detail] = body;
        }
        db.execute(
            "INSERT INTO history VALUES(?,?,?)",
            params![self.execution_id(), self.last, event.to_string()],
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
        self.clear_task(db)?;
        crate::map_run::finish(
            db,
            self,
            if status == "ABORTED" {
                "ABORTED"
            } else {
                "FAILED"
            },
        )?;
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
        if let Some(branch) = &self.branch
            && self.map_run.is_none()
        {
            if branch.map {
                detail["index"] = json!(branch.index);
                detail["name"] = json!(branch.label);
                let (kind, field) = match status {
                    "SUCCEEDED" => ("MapIterationSucceeded", "mapIterationSucceededEventDetails"),
                    "ABORTED" => ("MapIterationAborted", "mapIterationAbortedEventDetails"),
                    _ => ("MapIterationFailed", "mapIterationFailedEventDetails"),
                };
                return self.event(db, kind, field, detail);
            }
            return Ok(());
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
