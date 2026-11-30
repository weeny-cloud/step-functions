mod activity;
mod api;
mod asl;
mod auth;
mod catalog;
mod cluster;
mod diagnostics;
mod engine;
mod express;
mod fanout;
mod intrinsic;
mod lifecycle;
mod map_run;
mod metadata;
mod query;
mod raft_storage;
mod state_test;
mod store;
mod tags;
mod tasks;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::{get, post},
};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Binding {
    endpoint: String,
    access_key: String,
    secret_key: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: std::net::SocketAddr,
    region: String,
    account_id: String,
    role_arn: String,
    access_key: String,
    secret_key: String,
    #[serde(default)]
    queues: BTreeMap<String, Binding>,
    #[serde(default)]
    buses: BTreeMap<String, Binding>,
    cluster: Option<ClusterConfig>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClusterConfig {
    node_id: u64,
    peer_listen: std::net::SocketAddr,
    token: String,
    #[serde(default = "snapshot_interval")]
    snapshot_interval: u64,
}
fn snapshot_interval() -> u64 {
    1024
}

struct App {
    cfg: Arc<Config>,
    db: Arc<Mutex<Connection>>,
    cluster: Option<cluster::Cluster>,
    notify: Notify,
    http: reqwest::Client,
    draining: AtomicBool,
    requests: AtomicU64,
    request_errors: AtomicU64,
    dispatches: AtomicU64,
    express_slots: tokio::sync::Semaphore,
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.as_slice() == ["--version"] {
        println!("weeny-step-functions {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if args
        .first()
        .is_some_and(|arg| arg == "backup" || arg == "restore")
        && args.len() == 3
    {
        return backup_command(&args);
    }
    let args = if args.first().is_some_and(|a| a == "serve") {
        &args[1..]
    } else {
        &args[..]
    };
    ensure!(
        args.len() == 2,
        "usage: weeny-step-functions [serve] CONFIG.json DATA_DIRECTORY | backup DATA_DIRECTORY DESTINATION | restore BACKUP DATA_DIRECTORY"
    );
    let cfg: Config = serde_json::from_slice(&std::fs::read(&args[0])?)?;
    ensure!(
        !cfg.secret_key.is_empty()
            && !cfg.access_key.is_empty()
            && !cfg.region.is_empty()
            && cfg.account_id.len() == 12
            && cfg.account_id.bytes().all(|v| v.is_ascii_digit())
            && cfg
                .role_arn
                .starts_with(&format!("arn:aws:iam::{}:role/", cfg.account_id)),
        "invalid service identity"
    );
    for b in cfg.queues.values().chain(cfg.buses.values()) {
        let u = url::Url::parse(&b.endpoint)?;
        ensure!(
            matches!(u.scheme(), "http" | "https")
                && u.host().is_some()
                && u.username().is_empty()
                && u.password().is_none()
                && u.fragment().is_none()
                && !b.secret_key.is_empty()
                && !b.access_key.is_empty(),
            "invalid binding"
        );
    }
    let dir = PathBuf::from(&args[1]);
    std::fs::create_dir_all(&dir)?;
    let lock = std::fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("owner.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another process owns the data directory")?;
    let mut db = Connection::open(dir.join("workflow.sqlite"))?;
    store::init(&db)?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS identity(id INTEGER PRIMARY KEY,scope TEXT NOT NULL)",
    )?;
    let scope = format!("{}/{}/{}", cfg.region, cfg.account_id, cfg.role_arn);
    db.execute("INSERT OR IGNORE INTO identity VALUES(1,?)", [&scope])?;
    ensure!(
        db.query_row("SELECT scope FROM identity WHERE id=1", [], |row| row
            .get::<_, String>(0))?
            == scope,
        "data directory belongs to another identity"
    );
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS mode(id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
    )?;
    let cluster_settings = cfg.cluster.as_ref();
    let mode = cluster_settings.map_or_else(
        || "standalone".to_owned(),
        |c| format!("voter:{}", c.node_id),
    );
    let stored: Option<String> = db
        .query_row("SELECT value FROM mode WHERE id=1", [], |r| r.get(0))
        .optional()?;
    if let Some(old) = stored {
        ensure!(
            old == mode,
            "data directory belongs to a different mode or node ID"
        );
    } else {
        if cluster_settings.is_some() {
            let empty: bool = db.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM machines) AND NOT EXISTS(SELECT 1 FROM runs)",
                [],
                |r| r.get(0),
            )?;
            ensure!(empty, "bootstrap voters with empty data directories");
        }
        db.execute("INSERT INTO mode VALUES(1,?)", [&mode])?;
    }
    if cluster_settings.is_some() {
        cluster::migrate(&db)?;
    } else {
        let tx = db.transaction()?;
        engine::recover(&tx)?;
        tx.commit()?;
    }
    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    let cfg = Arc::new(cfg);
    let db = Arc::new(Mutex::new(db));
    let (cluster, peer) = if let Some(settings) = &cfg.cluster {
        ensure!(
            settings.snapshot_interval >= 8,
            "cluster snapshot interval must be at least 8"
        );
        let mut mac = Hmac::<Sha256>::new_from_slice(settings.token.as_bytes())?;
        let identity = (
            &scope,
            &cfg.access_key,
            &cfg.secret_key,
            &cfg.queues,
            &cfg.buses,
        );
        mac.update(&serde_json::to_vec(&identity)?);
        let dataset = hex::encode(mac.finalize().into_bytes());
        let peer_listener = tokio::net::TcpListener::bind(settings.peer_listen).await?;
        let cluster = cluster::Cluster::open(
            settings.node_id,
            settings.token.clone(),
            cluster::Database {
                db: db.clone(),
                cfg: cfg.clone(),
            },
            dataset,
            settings.snapshot_interval,
        )
        .await?;
        let peer = tokio::spawn(axum::serve(peer_listener, cluster.clone().router()).into_future());
        (Some(cluster), Some(peer))
    } else {
        (None, None)
    };
    let app = Arc::new(App {
        cfg,
        db,
        cluster,
        draining: AtomicBool::new(false),
        requests: AtomicU64::new(0),
        request_errors: AtomicU64::new(0),
        dispatches: AtomicU64::new(0),
        express_slots: tokio::sync::Semaphore::new(64),
        notify: Notify::new(),
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(8))
            .build()?,
    });
    let (shutdown, stopping) = watch::channel(false);
    let mut worker = tokio::spawn(engine::worker(app.clone(), stopping.clone()));
    let router = Router::new()
        .route("/", post(api::request))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(app.clone());
    let peer = async {
        match peer {
            Some(handle) => handle.await?,
            None => std::future::pending().await,
        }
    };
    let api = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let mut stopping = stopping;
            let _ = stopping.wait_for(|stop| *stop).await;
        })
        .into_future();
    tokio::pin!(api);
    tokio::select! {
        result=&mut api=>result?,
        result=&mut worker=>result??,
        result=peer=>result?,
        result=wait_signal()=>{
            result?;
            app.draining.store(true,Ordering::Relaxed);
            shutdown.send(true)?;
            let grace = async { let (http,worker) = tokio::join!(&mut api,&mut worker); http?; worker??; Ok::<(),anyhow::Error>(()) };
            if let Ok(result) = tokio::time::timeout(Duration::from_secs(12),grace).await {
                result?;
            } else {
                eprintln!("shutdown deadline elapsed; unresolved tasks will be reconciled on recovery");
            }
        }
    }
    Ok(())
}

async fn ready(State(app): State<Arc<App>>) -> StatusCode {
    if app.draining.load(Ordering::Relaxed) {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    if let Some(cluster) = &app.cluster
        && !cluster.ready().await
    {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    }
}

async fn metrics(State(app): State<Arc<App>>) -> ([(&'static str, &'static str); 1], String) {
    let leader = app.cluster.as_ref().is_none_or(|c| c.term().is_some())
        && !app.draining.load(Ordering::Relaxed);
    (
        [("content-type", "text/plain; version=0.0.4")],
        format!(
            "# TYPE weeny_workflow_api_requests_total counter\nweeny_workflow_api_requests_total {}\n# TYPE weeny_workflow_api_errors_total counter\nweeny_workflow_api_errors_total {}\n# TYPE weeny_workflow_dispatches_total counter\nweeny_workflow_dispatches_total {}\n# TYPE weeny_workflow_dispatch_owner gauge\nweeny_workflow_dispatch_owner {}\n",
            app.requests.load(Ordering::Relaxed),
            app.request_errors.load(Ordering::Relaxed),
            app.dispatches.load(Ordering::Relaxed),
            u8::from(leader)
        ),
    )
}

async fn wait_signal() -> Result<()> {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! { result=tokio::signal::ctrl_c()=>result?, _=term.recv()=>{} }
    Ok(())
}

fn backup_command(args: &[std::ffi::OsString]) -> Result<()> {
    use std::fs::{self, File, OpenOptions};
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let (source, target) = (PathBuf::from(&args[1]), PathBuf::from(&args[2]));
    if args[0] == "backup" {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(source.join("owner.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)
            .context("stop the service before taking a backup")?;
        let db = Connection::open_with_flags(
            source.join("workflow.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let mode: Option<String> = db
            .query_row("SELECT value FROM mode WHERE id=1", [], |r| r.get(0))
            .optional()?;
        ensure!(
            mode.as_deref() == Some("standalone"),
            "backup command requires a standalone data directory"
        );
        let target_name = target.to_str().context("backup path must be UTF-8")?;
        let mut reservation = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&target)?;
        use std::io::Write;
        reservation.flush()?;
        if let Err(error) = db.execute("VACUUM INTO ?", [target_name]) {
            fs::remove_file(&target)?;
            return Err(error.into());
        }
        File::open(&target)?.sync_all()?;
        File::open(
            target
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new(".")),
        )?
        .sync_all()?;
    } else {
        let db = Connection::open_with_flags(&source, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let check: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        ensure!(check == "ok", "invalid SQLite backup");
        let mode: String = db.query_row("SELECT value FROM mode WHERE id=1", [], |r| r.get(0))?;
        ensure!(mode == "standalone", "restore requires a standalone backup");
        fs::create_dir(&target)?;
        fs::set_permissions(&target, fs::Permissions::from_mode(0o700))?;
        let mut out = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(target.join("workflow.sqlite"))?;
        std::io::copy(&mut File::open(source)?, &mut out)?;
        out.sync_all()?;
        File::open(target)?.sync_all()?;
    }
    Ok(())
}
