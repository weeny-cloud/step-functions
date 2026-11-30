mod api;
mod asl;
mod auth;
mod engine;
mod store;
mod tasks;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::DefaultBodyLimit,
    routing::{get, post},
};
use rusqlite::Connection;
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Deserialize, PartialEq)]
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
    queues: HashMap<String, Binding>,
    #[serde(default)]
    buses: HashMap<String, Binding>,
}
struct App {
    cfg: Config,
    db: Mutex<Connection>,
    notify: Notify,
    http: reqwest::Client,
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    ensure!(
        args.len() == 2,
        "usage: weeny-step-functions CONFIG.json DATA_DIRECTORY"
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
    engine::recover(&mut db)?;
    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    let app = Arc::new(App {
        cfg,
        db: Mutex::new(db),
        notify: Notify::new(),
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(8))
            .build()?,
    });
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..4 {
        workers.spawn(engine::worker(app.clone()));
    }
    let router = Router::new()
        .route("/", post(api::request))
        .route("/healthz", get(|| async { "ok" }))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
        .with_state(app);
    tokio::select! {result=axum::serve(listener,router).into_future()=>result?, worker=workers.join_next()=>{worker.context("workers stopped")???;}}
    Ok(())
}
