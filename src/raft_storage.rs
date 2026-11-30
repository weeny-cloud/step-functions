// Adapted from Weeny Scheduler (MIT), see NOTICE.
use crate::cluster::{Answer, Command, Database};
use anyhow::{Context, Result};
use openraft::{
    BasicNode, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, LogState, RaftLogReader,
    RaftSnapshotBuilder, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
    Vote,
    storage::{LogFlushed, RaftLogStorage, RaftStateMachine},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Seek},
    ops::{Bound, RangeBounds},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[path = "raft_snapshot.rs"]
mod snapshot;

openraft::declare_raft_types!(pub TypeConfig: D = Command, R = Answer, SnapshotData = tokio::fs::File);

pub type Raft = openraft::Raft<TypeConfig>;
type Membership = StoredMembership<u64, BasicNode>;
type Meta = SnapshotMeta<u64, BasicNode>;
type StoreResult<T> = Result<T, StorageError<u64>>;

fn storage_error(err: anyhow::Error) -> StorageError<u64> {
    StorageIOError::new(
        ErrorSubject::Store,
        ErrorVerb::Read,
        &std::io::Error::other(format!("{err:#}")),
    )
    .into()
}

#[derive(Clone)]
pub struct Storage(pub Database);

impl Storage {
    pub async fn open(db: Database) -> Result<Self> {
        db.run(|db, _| {
            let current = get::<Uuid>(db, "snapshot_file")?;
            for entry in fs::read_dir(snapshot_dir(db)?)? {
                let entry = entry?;
                let name = entry.file_name();
                let id = name
                    .to_str()
                    .and_then(|name| name.strip_prefix(SNAPSHOT_PREFIX))
                    .and_then(|suffix| Uuid::parse_str(suffix).ok());
                if id.is_some() && id != current {
                    fs::remove_file(entry.path())?;
                }
            }
            Ok(())
        })
        .await?;
        Ok(Self(db))
    }

    // The OpenRaft trait fixes the RPC and storage error types.
    #[allow(clippy::result_large_err)]
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection, &crate::Config) -> Result<T> + Send + 'static,
    ) -> StoreResult<T> {
        self.0.run(f).await.map_err(storage_error)
    }
}

fn get_bytes(db: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    Ok(db
        .query_row("SELECT value FROM raft_meta WHERE key=?1", [key], |r| {
            r.get(0)
        })
        .optional()?)
}
fn put_bytes(db: &Connection, key: &str, value: &[u8]) -> Result<()> {
    db.execute(
        "INSERT INTO raft_meta VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, value],
    )?;
    Ok(())
}
fn get<T: DeserializeOwned>(db: &Connection, key: &str) -> Result<Option<T>> {
    get_bytes(db, key)?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(Into::into))
        .transpose()
}
fn put<T: Serialize>(db: &Connection, key: &str, value: &T) -> Result<()> {
    put_bytes(db, key, &serde_json::to_vec(value)?)
}

impl RaftLogReader<TypeConfig> for Storage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> StoreResult<Vec<Entry<TypeConfig>>> {
        let start = match range.start_bound() {
            Bound::Included(x) => *x,
            Bound::Excluded(x) => x.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(x) => *x,
            Bound::Excluded(x) if *x == 0 => return Ok(Vec::new()),
            Bound::Excluded(x) => x - 1,
            Bound::Unbounded => i64::MAX as u64,
        };
        if start > i64::MAX as u64 || end < start {
            return Ok(Vec::new());
        }
        self.run(move |db, _| {
            let mut stmt = db.prepare_cached(
                "SELECT entry FROM raft_log WHERE idx BETWEEN ?1 AND ?2 ORDER BY idx",
            )?;
            let mut rows = stmt.query(params![start, end.min(i64::MAX as u64)])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(serde_json::from_slice(&row.get::<_, Vec<u8>>(0)?)?);
            }
            Ok(out)
        })
        .await
    }
}

impl RaftLogStorage<TypeConfig> for Storage {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> StoreResult<LogState<TypeConfig>> {
        self.run(|db, _| {
            let last_purged_log_id = get(db, "purged")?;
            let last = db
                .query_row(
                    "SELECT entry FROM raft_log ORDER BY idx DESC LIMIT 1",
                    [],
                    |r| r.get::<_, Vec<u8>>(0),
                )
                .optional()?;
            let last_log_id = match last {
                Some(raw) => Some(serde_json::from_slice::<Entry<TypeConfig>>(&raw)?.log_id),
                None => last_purged_log_id,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> StoreResult<()> {
        let vote = *vote;
        self.run(move |db, _| put(db, "vote", &vote)).await
    }
    async fn read_vote(&mut self) -> StoreResult<Option<Vote<u64>>> {
        self.run(|db, _| get(db, "vote")).await
    }

    async fn append<I>(&mut self, entries: I, callback: LogFlushed<TypeConfig>) -> StoreResult<()>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let result = self.run(move |db, _| {
            let tx = db.transaction()?;
            let mut stmt = tx.prepare_cached("INSERT INTO raft_log VALUES(?1,?2) ON CONFLICT(idx) DO UPDATE SET entry=excluded.entry")?;
            for entry in entries { stmt.execute(params![entry.log_id.index,serde_json::to_vec(&entry)?])?; }
            drop(stmt);
            tx.commit()?;
            Ok(())
        }).await;
        callback.log_io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|err| std::io::Error::other(err.to_string())),
        );
        result
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        self.run(move |db, _| {
            db.execute("DELETE FROM raft_log WHERE idx>=?1", [log_id.index])?;
            Ok(())
        })
        .await
    }
    async fn purge(&mut self, log_id: LogId<u64>) -> StoreResult<()> {
        self.run(move |db, _| {
            let tx = db.transaction()?;
            put(&tx, "purged", &log_id)?;
            tx.execute("DELETE FROM raft_log WHERE idx<=?1", [log_id.index])?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for Storage {
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> StoreResult<(Option<LogId<u64>>, Membership)> {
        self.run(|db, _| {
            Ok((
                get(db, "applied")?,
                get(db, "membership")?.unwrap_or_default(),
            ))
        })
        .await
    }

    async fn apply<I>(&mut self, entries: I) -> StoreResult<Vec<Answer>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        self.run(move |db, cfg| {
            let mut tx = db.transaction()?;
            let mut results = Vec::with_capacity(entries.len());
            if let Some(last) = entries.last() {
                put(&tx, "applied", &last.log_id)?;
            }
            for entry in entries {
                let answer = match entry.payload {
                    EntryPayload::Blank => Answer::Idle,
                    EntryPayload::Membership(m) => {
                        put(&tx, "membership", &Membership::new(Some(entry.log_id), m))?;
                        Answer::Idle
                    }
                    EntryPayload::Normal(command) => {
                        crate::cluster::apply(&mut tx, cfg, command, entry.log_id.leader_id.term)?
                    }
                };
                results.push(answer);
            }
            tx.commit()?;
            Ok(results)
        })
        .await
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn begin_receiving_snapshot(&mut self) -> StoreResult<Box<tokio::fs::File>> {
        let file = self.run(|db, _| temporary_snapshot(db)).await?;
        Ok(Box::new(tokio::fs::File::from_std(file)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        received: Box<tokio::fs::File>,
    ) -> StoreResult<()> {
        let meta = meta.clone();
        let mut received = received.into_std().await;
        self.run(move |db, _| {
            received.rewind()?;
            let tx = db.transaction()?;
            snapshot::read(BufReader::new(&mut received), &tx)?;
            if let Some(id) = meta.last_log_id {
                put(&tx, "applied", &id)?;
            } else {
                tx.execute("DELETE FROM raft_meta WHERE key='applied'", [])?;
            }
            put(&tx, "membership", &meta.last_membership)?;

            received.rewind()?;
            let (id, mut file) = new_snapshot(&tx)?;
            std::io::copy(&mut received, &mut file)?;
            save_snapshot(tx, &meta, id, &file)?;
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> StoreResult<Option<Snapshot<TypeConfig>>> {
        let result = self
            .run(|db, _| {
                let Some(meta) = get(db, "snapshot_meta")? else {
                    return Ok(None);
                };
                let id = get(db, "snapshot_file")?.context("snapshot file not set")?;
                let file = File::open(snapshot_path(db, id)?)?;
                Ok(Some((meta, file)))
            })
            .await?;
        Ok(result.map(|(meta, file)| Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(file)),
        }))
    }
}

const SNAPSHOT_PREFIX: &str = "raft.snapshot-";

fn snapshot_dir(db: &Connection) -> Result<&Path> {
    Path::new(
        db.path()
            .context("snapshot storage requires a database file")?,
    )
    .parent()
    .filter(|dir| !dir.as_os_str().is_empty())
    .context("snapshot database requires a data directory")
}

fn snapshot_path(db: &Connection, id: Uuid) -> Result<PathBuf> {
    Ok(snapshot_dir(db)?.join(format!("{SNAPSHOT_PREFIX}{id}")))
}

fn new_snapshot(db: &Connection) -> Result<(Uuid, File)> {
    let id = Uuid::new_v4();
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(snapshot_path(db, id)?)?;
    Ok((id, file))
}

fn temporary_snapshot(db: &Connection) -> Result<File> {
    let (id, file) = new_snapshot(db)?;
    fs::remove_file(snapshot_path(db, id)?)?;
    Ok(file)
}

fn save_snapshot(tx: rusqlite::Transaction<'_>, meta: &Meta, id: Uuid, file: &File) -> Result<()> {
    let old = get::<Uuid>(&tx, "snapshot_file")?
        .map(|id| snapshot_path(&tx, id))
        .transpose()?;
    // Make the new file durable before publishing its reference. Retain the old file
    // until commit so a crash leaves the database pointing to a complete snapshot.
    file.sync_all()?;
    File::open(snapshot_dir(&tx)?)?.sync_all()?;
    put(&tx, "snapshot_meta", meta)?;
    put(&tx, "snapshot_file", &id)?;
    tx.commit()?;
    if let Some(old) = old
        && let Err(error) = fs::remove_file(&old)
    {
        eprintln!(
            "Could not remove superseded snapshot {}: {error}",
            old.display()
        );
    }
    Ok(())
}

// Snapshot columns are versioned with the binary. Cast to text so the same codec serves
// both strings and SQLite integers, including millisecond timestamps.
const SNAPSHOT_TABLES: &[(&str, &str)] = &[
    ("machines", "arn,definition,created"),
    ("revisions", "id,machine,definition,updated"),
    (
        "machine_heads",
        "machine,revision,deleted,next_version,created_override",
    ),
    (
        "machine_versions",
        "machine,version,revision,created,description",
    ),
    (
        "machine_aliases",
        "arn,machine,routes,description,created,updated",
    ),
    ("runs", "arn,phase,due,snapshot"),
    ("history", "arn,id,event"),
    ("task_tokens", "token,execution"),
    ("closed_task_tokens", "digest,execution,activity,deleted"),
    ("redrive_tokens", "execution,token,time"),
    ("branches", "child,parent,idx"),
    ("dispatch_epoch", "id,term"),
    (
        "map_runs",
        "arn,parent,frame,status,start,stop,settings,redrive_count,redrive_date",
    ),
    ("express_machines", "machine"),
    ("activities", "arn,name,created"),
    ("resource_tags", "arn,key,value"),
    (
        "activity_tasks",
        "execution,activity,input,timeout,heartbeat,queued",
    ),
];

impl RaftSnapshotBuilder<TypeConfig> for Storage {
    async fn build_snapshot(&mut self) -> StoreResult<Snapshot<TypeConfig>> {
        let (meta, file) = self
            .run(|db, _| {
                let tx = db.transaction()?;
                let last_log_id = get::<LogId<u64>>(&tx, "applied")?;
                let meta = Meta {
                    last_log_id,
                    last_membership: get(&tx, "membership")?.unwrap_or_default(),
                    snapshot_id: format!(
                        "{}-{}",
                        last_log_id.map_or(0, |id| id.index),
                        Uuid::new_v4()
                    ),
                };
                let (id, mut file) = new_snapshot(&tx)?;
                snapshot::write(BufWriter::new(&mut file), &tx)?;
                save_snapshot(tx, &meta, id, &file)?;
                file.rewind()?;
                Ok((meta, file))
            })
            .await?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(tokio::fs::File::from_std(file)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::testing::{StoreBuilder, Suite};

    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    struct Builder;

    impl StoreBuilder<TypeConfig, Storage, Storage, Scratch> for Builder {
        async fn build(&self) -> StoreResult<(Scratch, Storage, Storage)> {
            let path = std::env::temp_dir().join(format!("workflow-raft-{}", Uuid::new_v4()));
            fs::create_dir(&path).map_err(|e| storage_error(e.into()))?;
            let guard = Scratch(path);
            let make = || -> Result<Storage> {
                let cfg = serde_json::from_value(serde_json::json!({
                    "listen":"127.0.0.1:8620","region":"us-east-1","account_id":"000000000000",
                    "role_arn":"arn:aws:iam::000000000000:role/workflow",
                    "access_key":"fixture","secret_key":"fixture"
                }))?;
                let db = Connection::open(guard.0.join("workflow.sqlite"))?;
                crate::store::init(&db)?;
                crate::cluster::migrate(&db)?;
                Ok(Storage(Database {
                    db: std::sync::Arc::new(std::sync::Mutex::new(db)),
                    cfg: std::sync::Arc::new(cfg),
                }))
            };
            let storage = make().map_err(storage_error)?;
            Ok((guard, storage.clone(), storage))
        }
    }

    #[test]
    fn openraft_storage_conformance() {
        Suite::test_all(Builder).unwrap();
    }

    #[tokio::test]
    async fn reads_previous_snapshot_without_new_feature_tables() {
        use tokio::io::AsyncWriteExt;

        let (_dir, mut store, _) = Builder.build().await.unwrap();
        let mut tables = serde_json::Map::new();
        for (name, _) in SNAPSHOT_TABLES
            .iter()
            .take_while(|(name, _)| *name != "map_runs")
        {
            tables.insert((*name).to_owned(), serde_json::json!([]));
        }
        tables.insert(
            "machines".into(),
            serde_json::json!([["legacy", "{}", "1"]]),
        );
        let mut old = store.begin_receiving_snapshot().await.unwrap();
        old.write_all(&serde_json::to_vec(&tables).unwrap())
            .await
            .unwrap();
        let meta = Meta {
            last_log_id: None,
            last_membership: Membership::default(),
            snapshot_id: "previous-version".into(),
        };
        store.install_snapshot(&meta, old).await.unwrap();
        store
            .run(|db, _| {
                let count: i64 = db.query_row(
                    "SELECT count(*) FROM machines WHERE arn='legacy'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(count, 1);
                for name in ["activity_tasks", "express_machines", "map_runs"] {
                    let count: i64 =
                        db.query_row(&format!("SELECT count(*) FROM {name}"), [], |row| {
                            row.get(0)
                        })?;
                    assert_eq!(count, 0);
                }
                Ok(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn malformed_snapshot_rolls_back_and_retains_current_snapshot() {
        use tokio::io::AsyncWriteExt;

        let (_dir, mut store, _) = Builder.build().await.unwrap();
        store
            .run(|db, _| {
                db.execute("INSERT INTO machines VALUES('machine','{}',1)", [])?;
                Ok(())
            })
            .await
            .unwrap();

        let snapshot = store.build_snapshot().await.unwrap();
        let mut malformed = store.begin_receiving_snapshot().await.unwrap();
        malformed.write_all(br#"{"machines":[]}"#).await.unwrap();
        assert!(
            store
                .install_snapshot(&snapshot.meta, malformed)
                .await
                .is_err()
        );
        let previous = store.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(previous.meta, snapshot.meta);
        let count: i64 = store
            .run(|db, _| Ok(db.query_row("SELECT count(*) FROM machines", [], |row| row.get(0))?))
            .await
            .unwrap();
        assert_eq!(count, 1);
    }
}
