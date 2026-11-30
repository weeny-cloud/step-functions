// Raft transport adapted from Weeny Scheduler (MIT), see NOTICE.
use crate::{
    Config, api, engine,
    raft_storage::{Raft, Storage, TypeConfig},
    store,
    tasks::{Call, Outcome},
};
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, FromRequestParts, State},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use openraft::{
    BasicNode, RaftNetwork, RaftNetworkFactory, ServerState,
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;

#[derive(Clone)]
pub struct Cluster {
    pub id: u64,
    pub raft: Raft,
    token: Arc<str>,
    dataset: Arc<str>,
}

impl Cluster {
    pub async fn open(
        node_id: u64,
        token: String,
        db: Database,
        dataset: String,
        snapshot_interval: u64,
    ) -> Result<Self> {
        ensure!(node_id > 0, "cluster node ID must be positive");
        ensure!(
            token.len() >= 32 && token.bytes().all(|b| b.is_ascii_graphic()),
            "cluster token must contain at least 32 printable non-space bytes"
        );
        let token: Arc<str> = token.into();
        let dataset: Arc<str> = dataset.into();
        let config = openraft::Config {
            cluster_name: "weeny-step-functions".into(),
            heartbeat_interval: 150,
            election_timeout_min: 650,
            election_timeout_max: 1300,
            install_snapshot_timeout: 15_000,
            max_payload_entries: 4,
            replication_lag_threshold: 0,
            snapshot_max_chunk_size: 128 * 1024,
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(snapshot_interval),
            max_in_snapshot_log_to_keep: 0,
            ..Default::default()
        }
        .validate()?;
        let network = Network {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()?,
            token: token.clone(),
            dataset: dataset.clone(),
        };
        let store = Storage::open(db).await?;
        let raft = Raft::new(node_id, Arc::new(config), network, store.clone(), store).await?;
        Ok(Self {
            id: node_id,
            raft,
            token,
            dataset,
        })
    }

    pub async fn ready(&self) -> bool {
        self.term().is_some()
            && matches!(
                tokio::time::timeout(Duration::from_secs(2), self.raft.ensure_linearizable()).await,
                Ok(Ok(_))
            )
    }
    pub fn term(&self) -> Option<u64> {
        let watch = self.raft.metrics();
        let metrics = watch.borrow();
        (metrics.state == ServerState::Leader).then_some(metrics.current_term)
    }
    pub async fn submit(&self, action: Action) -> Result<Answer> {
        let command = Command {
            timestamp: store::now(),
            nonce: uuid::Uuid::new_v4(),
            standard_runtime: true,
            action,
        };
        Ok(self.raft.client_write(command).await?.data)
    }
    pub fn router(self) -> Router {
        Router::new()
            .route("/raft/append", post(append))
            .route("/raft/vote", post(vote))
            .route("/raft/snapshot", post(snapshot))
            .route("/cluster/status", get(status))
            .route("/cluster/initialize", post(initialize))
            .route("/cluster/replace", post(replace))
            .layer(DefaultBodyLimit::max(80 * 1024 * 1024))
            .with_state(self)
    }
}

struct Internal;

impl FromRequestParts<Cluster> for Internal {
    type Rejection = StatusCode;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &Cluster,
    ) -> Result<Self, Self::Rejection> {
        let supplied = parts
            .headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.strip_prefix("Bearer "))
            .unwrap_or_default();
        if !bool::from(supplied.as_bytes().ct_eq(state.token.as_bytes())) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if parts.uri.path().starts_with("/raft/") {
            let target = parts
                .headers
                .get("x-weeny-node-id")
                .and_then(|h| h.to_str().ok())
                .and_then(|h| h.parse().ok());
            let dataset = parts
                .headers
                .get("x-weeny-dataset")
                .and_then(|h| h.to_str().ok());
            if dataset != Some(state.dataset.as_ref()) {
                return Err(StatusCode::CONFLICT);
            }
            if target != Some(state.id) {
                return Err(StatusCode::NOT_FOUND);
            }
        }
        Ok(Self)
    }
}

async fn append(
    _: Internal,
    State(c): State<Cluster>,
    Json(rpc): Json<AppendEntriesRequest<TypeConfig>>,
) -> impl IntoResponse {
    Json(c.raft.append_entries(rpc).await)
}
async fn vote(
    _: Internal,
    State(c): State<Cluster>,
    Json(rpc): Json<VoteRequest<u64>>,
) -> impl IntoResponse {
    Json(c.raft.vote(rpc).await)
}
async fn snapshot(
    _: Internal,
    State(c): State<Cluster>,
    Json(rpc): Json<InstallSnapshotRequest<TypeConfig>>,
) -> impl IntoResponse {
    Json(c.raft.install_snapshot(rpc).await)
}
async fn status(_: Internal, State(c): State<Cluster>) -> impl IntoResponse {
    Json(c.raft.metrics().borrow().clone())
}

fn nodes(input: BTreeMap<u64, String>) -> Result<BTreeMap<u64, BasicNode>> {
    let unique: BTreeSet<_> = input.values().collect();
    ensure!(unique.len() == input.len(), "node URLs must be unique");
    input
        .into_iter()
        .map(|(id, addr)| {
            ensure!(id > 0, "node IDs must be positive");
            let url = reqwest::Url::parse(&addr)?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.path() == "/"
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "node address must be an HTTP(S) origin"
            );
            Ok((id, BasicNode::new(url.as_str().trim_end_matches('/'))))
        })
        .collect()
}

async fn initialize(
    _: Internal,
    State(c): State<Cluster>,
    Json(input): Json<BTreeMap<u64, String>>,
) -> Response {
    let valid = nodes(input).and_then(|n| {
        ensure!(
            n.len() == 3 && n.contains_key(&c.id),
            "initialize with three voters including this node"
        );
        Ok(n)
    });
    let nodes = match valid {
        Ok(n) => n,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    match c.raft.initialize(nodes).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => (StatusCode::CONFLICT, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct Replacement {
    failed: u64,
    new_id: u64,
    address: String,
}

async fn replace(
    _: Internal,
    State(c): State<Cluster>,
    Json(input): Json<Replacement>,
) -> Response {
    if !matches!(
        tokio::time::timeout(Duration::from_secs(3), c.raft.ensure_linearizable()).await,
        Ok(Ok(_))
    ) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let current = c.raft.metrics().borrow().membership_config.clone();
    let mut voters: BTreeSet<u64> = current.voter_ids().collect();
    if !voters.contains(&input.failed)
        && voters.contains(&input.new_id)
        && current.nodes().any(|(id, node)| {
            *id == input.new_id && node.addr == input.address.trim_end_matches('/')
        })
    {
        return StatusCode::NO_CONTENT.into_response();
    }
    if voters.len() != 3
        || !voters.remove(&input.failed)
        || input.failed == c.id
        || voters.contains(&input.new_id)
    {
        return (
            StatusCode::BAD_REQUEST,
            "Choose a failed follower and an unused replacement ID",
        )
            .into_response();
    }
    let node = match nodes(BTreeMap::from([(input.new_id, input.address)])) {
        Ok(n) => n[&input.new_id].clone(),
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    if current.nodes().any(|(id, n)| {
        (*id == input.new_id && n.addr != node.addr) || (voters.contains(id) && n.addr == node.addr)
    }) {
        return (
            StatusCode::CONFLICT,
            "Replacement node identity or URL is already in use",
        )
            .into_response();
    }
    let result = tokio::time::timeout(Duration::from_secs(20), async {
        // Once the learner catches up, OpenRaft commits a joint configuration and
        // then switches to the three replacement voters.
        c.raft.add_learner(input.new_id, node, true).await?;
        voters.insert(input.new_id);
        c.raft.change_membership(voters, false).await?;
        Ok::<_, anyhow::Error>(())
    })
    .await;
    match result {
        Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(Err(e)) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "Replacement is waiting for catch-up or quorum",
        )
            .into_response(),
    }
}

#[derive(Clone)]
struct Network {
    client: reqwest::Client,
    token: Arc<str>,
    dataset: Arc<str>,
}

struct Peer {
    network: Network,
    id: u64,
    node: BasicNode,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Peer;
    async fn new_client(&mut self, id: u64, node: &BasicNode) -> Self::Network {
        Peer {
            network: self.clone(),
            id,
            node: node.clone(),
        }
    }
}

impl Peer {
    // The OpenRaft trait fixes the RPC and storage error types.
    #[allow(clippy::result_large_err)]
    async fn rpc<A: Serialize, R: DeserializeOwned, E: std::error::Error + DeserializeOwned>(
        &self,
        action: &str,
        rpc: A,
        options: RPCOption,
    ) -> Result<R, RPCError<u64, BasicNode, RaftError<u64, E>>> {
        let result = async {
            self.network
                .client
                .post(format!("{}/raft/{action}", self.node.addr))
                .bearer_auth(self.network.token.as_ref())
                .header("x-weeny-node-id", self.id.to_string())
                .header("x-weeny-dataset", self.network.dataset.as_ref())
                .timeout(options.hard_ttl())
                .json(&rpc)
                .send()
                .await?
                .error_for_status()?
                .json::<Result<R, RaftError<u64, E>>>()
                .await
        }
        .await;
        match result {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(err)) => Err(RPCError::RemoteError(RemoteError::new_with_node(
                self.id,
                self.node.clone(),
                err,
            ))),
            Err(err) => Err(RPCError::Unreachable(Unreachable::new(&err))),
        }
    }
}

impl RaftNetwork<TypeConfig> for Peer {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        options: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.rpc("append", rpc, options).await
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        options: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.rpc("vote", rpc, options).await
    }
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        options: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        self.rpc("snapshot", rpc, options).await
    }
}

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Clone)]
pub struct Database {
    pub db: Arc<Mutex<Connection>>,
    pub cfg: Arc<Config>,
}
impl Database {
    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection, &Config) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let state = self.clone();
        tokio::task::spawn_blocking(move || f(&mut state.db.lock().unwrap(), &state.cfg)).await?
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Command {
    timestamp: i64,
    nonce: Uuid,
    // Commands committed by v0.3.0 retain their original runtime semantics on replay.
    #[serde(default)]
    standard_runtime: bool,
    action: Action,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Action {
    Api {
        operation: String,
        payload: Value,
    },
    Round {
        term: u64,
        finished: Vec<(Call, Outcome)>,
        slots: usize,
        prune: bool,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Answer {
    Api(Value),
    Rejected(String, String, Option<String>),
    Round(Vec<Call>, bool),
    Idle,
}

pub fn apply(
    db: &mut rusqlite::Transaction<'_>,
    cfg: &Config,
    command: Command,
    term: u64,
) -> Result<Answer> {
    let Command {
        timestamp,
        nonce,
        standard_runtime,
        action,
    } = command;
    store::with_command(timestamp, nonce, standard_runtime, || match action {
        Action::Api { operation, payload } => {
            let save = db.savepoint()?;
            match api::apply(cfg, &save, &operation, &payload) {
                Ok(reply) => {
                    save.commit()?;
                    Ok(Answer::Api(reply))
                }
                Err(e) => match e.downcast_ref::<api::ApiError>() {
                    Some(api::ApiError(code, message, reason)) => Ok(Answer::Rejected(
                        code.clone(),
                        message.clone(),
                        reason.clone(),
                    )),
                    None => Err(e),
                },
            }
        }
        Action::Round {
            term: requested,
            finished,
            slots,
            prune,
        } => {
            if term != requested {
                return Ok(Answer::Idle);
            }
            let old: Option<u64> = db
                .query_row("SELECT term FROM dispatch_epoch WHERE id=1", [], |r| {
                    r.get(0)
                })
                .optional()?;
            if old != Some(term) {
                engine::recover(db)?;
                db.execute("INSERT INTO dispatch_epoch VALUES(1,?) ON CONFLICT(id) DO UPDATE SET term=excluded.term", params![term])?;
            }
            let (calls, progressed) = engine::apply_round(db, &cfg.region, finished, slots, prune)?;
            Ok(Answer::Round(calls, progressed))
        }
    })
}

pub fn migrate(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS raft_meta(key TEXT PRIMARY KEY,value BLOB NOT NULL);
         CREATE TABLE IF NOT EXISTS raft_log(idx INTEGER PRIMARY KEY,entry BLOB NOT NULL);
         CREATE TABLE IF NOT EXISTS dispatch_epoch(id INTEGER PRIMARY KEY,term INTEGER NOT NULL);",
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Run;
    use serde_json::json;

    #[test]
    fn a_recreated_machine_can_reuse_a_name_in_the_same_clock_tick() -> Result<()> {
        let cfg: Config = serde_json::from_value(json!({
            "listen":"127.0.0.1:8620", "region":"us-east-1", "account_id":"000000000000",
            "role_arn":"arn:aws:iam::000000000000:role/workflow",
            "access_key":"fixture", "secret_key":"fixture"
        }))?;
        let mut db = Connection::open_in_memory()?;
        store::init(&db)?;
        let machine = "arn:aws:states:us-east-1:000000000000:stateMachine:reused";
        let execution = "arn:aws:states:us-east-1:000000000000:execution:reused:same";
        let create = json!({"name":"reused", "roleArn":cfg.role_arn,
            "definition":json!({"StartAt":"Done","States":{"Done":{"Type":"Succeed"}}}).to_string()});
        let start = json!({"stateMachineArn":machine, "name":"same"});
        let mut tx = db.transaction()?;
        let mut command = |op, payload: Value, current| -> Result<Value> {
            let mut wire = json!({"timestamp":1000, "nonce":Uuid::new_v4(),
                "action":{"Api":{"operation":op, "payload":payload}}});
            if current {
                wire["standard_runtime"] = json!(true);
            }
            let answer = apply(&mut tx, &cfg, serde_json::from_value(wire)?, 1)?;
            match answer {
                Answer::Api(result) => Ok(result),
                Answer::Rejected(code, message, _) => anyhow::bail!("{code}: {message}"),
                _ => anyhow::bail!("expected an API result"),
            }
        };
        command("CreateStateMachine", create.clone(), false)?;
        command("StartExecution", start.clone(), false)?;
        command("StopExecution", json!({"executionArn":execution}), false)?;
        command(
            "DeleteStateMachine",
            json!({"stateMachineArn":machine}),
            false,
        )?;
        command("CreateStateMachine", create, true)?;
        assert!(Run::load_current(&tx, execution)?.is_none());
        assert!(
            Run::load(&tx, execution)?
                .unwrap()
                .machine_created
                .is_none()
        );

        let mut wire = json!({"timestamp":1000, "nonce":Uuid::new_v4(),
            "action":{"Api":{"operation":"StartExecution", "payload":start}}});
        let historical = apply(&mut tx, &cfg, serde_json::from_value(wire.clone())?, 1)?;
        assert!(
            matches!(historical, Answer::Rejected(code, _, _) if code == "ExecutionAlreadyExists")
        );
        wire["standard_runtime"] = json!(true);
        let answer = apply(&mut tx, &cfg, serde_json::from_value(wire)?, 1)?;
        assert!(matches!(answer, Answer::Api(_)));
        let run = Run::load_current(&tx, execution)?.unwrap();
        assert_eq!(
            (run.start, run.machine_created, run.last),
            (1000, Some(1001), 1)
        );
        Ok(())
    }
}
