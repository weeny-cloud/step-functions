# Operations

Weeny Step Functions runs on Linux as a standalone SQLite service or as three voting members. Use the systemd unit and configuration in the release archive. Each process needs its own writable directory on local persistent storage. AWS CLI and SDK clients sign requests for the configured region and role. Make the API available through a TLS proxy when clients connect remotely.

## Install on Linux

Verify the SHA-256 file next to the archive, then extract it. The archive includes the executable, systemd unit, sample configs, tests and dependency licenses. Create a dedicated system account with group `weeny-step-functions`. Install the executable to `/usr/local/bin`, the unit to `/etc/systemd/system`, and a private config to `/etc/weeny-step-functions/config.json`. Give the service group read access to the config and use mode 0640. systemd creates the state directory with mode 0700.

```sh
sha256sum -c weeny-step-functions-linux-arm64.tar.gz.sha256
tar -xzf weeny-step-functions-linux-arm64.tar.gz
./weeny-step-functions --version
sudo systemctl daemon-reload
sudo systemctl enable --now weeny-step-functions
```

`/healthz` reports process liveness. In cluster mode, route signed SDK traffic to the member whose `/readyz` returns HTTP 200. Readiness checks leadership and quorum. Preserve the signed Host header at the proxy. Followers and leaders without quorum return HTTP 503 to signed requests. SDK calls that time out can have an unknown outcome. Use stable names for starts and stable client tokens for redrive. Treat a terminal execution with the same known name and input as an accepted start when reconciling an ambiguous acknowledgement.

`/metrics` exposes per-process Prometheus counters for API requests, API errors and dispatched HTTP attempts, plus the process's view of dispatch ownership. A process can know its own leadership before it detects quorum loss. Use `/readyz` for routing. Restrict metrics and peer ports at the network boundary. SIGTERM withdraws readiness and allows up to 12 seconds for in-flight HTTP requests and task results to settle.

## Three voters

Run voter 1, voter 2 and voter 3 on separate hosts and disks with synchronized clocks. Copy the [cluster config](../packaging/cluster.example.json), set a unique positive `node_id` per voter and set `peer_listen` to the private interface for Raft. Use the same API identity, operator bindings and random cluster token on each member. Generate a dedicated token with `openssl rand -hex 32`. Member RPCs verify the token, intended destination ID and shared configuration fingerprint. Keep the peer port off public interfaces. For networks without transport isolation, use authenticated TLS proxies and advertise their HTTPS origins.

Start each member with an empty voter-specific directory. Initialize once on voter 1. The body maps voter IDs to reachable peer origins, separate from the signed API origins.

```sh
curl --fail-with-body -X POST \
  -H "Authorization: Bearer $WORKFLOW_CLUSTER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"1":"https://voter1.internal","2":"https://voter2.internal","3":"https://voter3.internal"}' \
  https://voter1.internal/cluster/initialize
curl --fail-with-body -H "Authorization: Bearer $WORKFLOW_CLUSTER_TOKEN" \
  https://voter1.internal/cluster/status
```

A successful mutation has passed quorum and been applied locally before the client sees success. The leader commits task dispatch markers before calling destinations. After a change of term, the new leader sweeps unresolved attempts. A request-response task takes the `Weeny.AmbiguousTask` path. For an unresolved SQS callback dispatch, the persisted token stays valid until its deadline, so a worker that already received the message can still complete the task. Retrying or redriving an ambiguous request may cause a duplicate external effect. Use durable business keys and idempotent workers when that matters.

Two members can elect a leader after losing one. A lone voter cannot acknowledge API writes or claim new work. Bring back an original member with its original identity and directory when its disk is intact. If it lost the disk, start a replacement with a fresh ID, directory and peer address. Send the following to the current leader's peer endpoint. The leader catches the learner up, then changes voting membership.

```sh
curl --fail-with-body -X POST \
  -H "Authorization: Bearer $WORKFLOW_CLUSTER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"failed":2,"new_id":4,"address":"https://voter4.internal"}' \
  https://voter1.internal/cluster/replace
```

Persistent snapshots let new voters catch up after log compaction. Keep the Raft log and snapshot files in the same protected data directory. Upgrade all voters together while traffic is drained. The initial release has no mixed-binary upgrade contract. A standalone directory stays standalone. To back up a whole cluster for disaster recovery, quiesce ingress, stop all three voters and preserve each complete directory, including snapshot files, alongside its config. Restore each to the same voter ID and advertised origin. The automated cluster test covers replacement from a live majority. A full-cluster cold restore requires an operator drill.

## Standalone backup and capacity

The backup command takes a consistent SQLite copy after the service stops. Restore to a fresh data directory and start with the same configured identity and bindings. The backup contains workflow inputs, outputs, and potentially live callback tokens. Keep backup files private and encrypted as needed.

```sh
weeny-step-functions backup ./data ./workflow-backup.sqlite
weeny-step-functions restore ./workflow-backup.sqlite ./restored-data
weeny-step-functions serve ./workflow.json ./restored-data
```

The service expires closed execution history after 90 days in bounded batches. Active executions and recent histories remain queryable. SQLite can reuse allocated pages after deletion. Monitor filesystem free space, WAL growth and oldest running execution age. Use fresh disks for additional voters, and retain enough space for concurrent logs and snapshots. A destination might act before Weeny learns the outcome. Use the recorded task attempt and callback history when deciding whether to retry.
