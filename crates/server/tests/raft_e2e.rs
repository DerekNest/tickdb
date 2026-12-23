/// End-to-end 3-node Raft cluster test, over real TCP sockets on
/// 127.0.0.1 — not the deterministic simulator (`crates/sim`), an actual
/// `tokio::net::TcpListener`/`TcpStream` pair per connection, three
/// independent storage engines on three independent temp directories, and
/// wall-clock timing.
///
/// This is the test that answers "does the real transport + runtime
/// actually work," as opposed to "is the Raft algorithm correct" (which
/// `crates/sim`'s 1,000-seed campaign already covers exhaustively under a
/// virtual clock). Wall-clock timing means these tests are slower and have
/// a little real scheduling jitter, but they're exercising genuinely
/// different code (`raft_transport`, `raft_runtime`, `snapshot_bundle`)
/// that the simulator never touches.
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use format::types::{Decimal64, Side, Trade};
use raft::Role;
use server::raft_runtime::{self, ClusterConfig, RaftHandle, ReplicatedWrite};
use storage::{Engine, FsyncPolicy};

static DIR_CTR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let n = DIR_CTR.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!("tickdb_raft_e2e_{n}"));
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Grabs an OS-assigned free port by binding then immediately dropping the
/// listener — the same trick used elsewhere in this codebase's tests to
/// avoid hardcoded ports colliding across parallel test runs.
async fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

struct TestNode {
    handle: RaftHandle,
    engine: Arc<AsyncMutex<Engine>>,
    _data_dir: TempDir,
    _raft_dir: TempDir,
}

/// Spins up a real `n`-node cluster: each node gets its own temp data dir,
/// its own TCP listener on a free port, and its own `raft_runtime::spawn`
/// task talking to the others over real sockets.
async fn spawn_cluster(n: usize) -> Vec<TestNode> {
    let mut addrs = Vec::with_capacity(n);
    for _ in 0..n {
        addrs.push(free_addr().await);
    }

    let mut nodes = Vec::with_capacity(n);
    for i in 0..n {
        let node_id = i as u32;
        let mut peer_addrs = HashMap::new();
        for (j, &addr) in addrs.iter().enumerate() {
            if j != i {
                peer_addrs.insert(j as u32, addr.to_string());
            }
        }

        let data_dir = TempDir::new();
        let raft_dir = TempDir::new();
        let engine = Arc::new(AsyncMutex::new(
            Engine::open(data_dir.path(), FsyncPolicy::Never).unwrap(),
        ));

        let config = ClusterConfig {
            node_id,
            bind_addr: addrs[i],
            peer_addrs,
            raft_dir: raft_dir.path().to_path_buf(),
        };

        let handle = raft_runtime::spawn(config, engine.clone()).await.unwrap();
        nodes.push(TestNode {
            handle,
            engine,
            _data_dir: data_dir,
            _raft_dir: raft_dir,
        });
    }

    nodes
}

/// How long a test waits for something that normally takes under a second.
const PATIENCE: Duration = Duration::from_secs(20);

/// Polls every node's `RaftHandle` until exactly one reports `Role::Leader`,
/// or panics when `PATIENCE` runs out.
///
/// The leader can lose its place at any time after that. On a busy machine a
/// heartbeat comes late now and then, so no test may count on a leader staying.
async fn wait_for_leader(nodes: &[TestNode]) -> usize {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let is_leader = |&i: &usize| nodes[i].handle.role() == Role::Leader;
        let leaders: Vec<usize> = (0..nodes.len()).filter(is_leader).collect();
        if leaders.len() == 1 {
            return leaders[0];
        }
        assert!(Instant::now() < deadline, "leaders: {leaders:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Sends a write to the leader, and to the next one if that one lost its
/// place in the meantime, as a client is told to. Returns the log index.
async fn propose(nodes: &[TestNode], write: &ReplicatedWrite) -> u64 {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let leader = wait_for_leader(nodes).await;
        match nodes[leader].handle.propose(write.clone()).await {
            Ok(index) => return index,
            Err(_) => assert!(Instant::now() < deadline, "no leader took the write"),
        }
    }
}

/// Waits until every node has `want` trades of BTCUSDT.
async fn wait_for_trades(nodes: &[TestNode], want: usize) {
    let deadline = Instant::now() + PATIENCE;
    for (i, node) in nodes.iter().enumerate() {
        loop {
            let engine = node.engine.lock().await;
            let count: usize = match engine.intern_symbol_ro("BTCUSDT") {
                Some(id) => engine
                    .scan(id, i64::MIN, i64::MAX)
                    .map(|b| b.unwrap().ts.len())
                    .sum(),
                None => 0,
            };
            drop(engine);
            if count == want {
                break;
            }
            assert!(
                count < want && Instant::now() < deadline,
                "node {i} has {count} trades, not {want}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn sample_trades(n: usize) -> Vec<Trade> {
    (0..n)
        .map(|i| Trade {
            symbol: 0, // overwritten by apply_committed via intern_symbol
            ts: 1_700_000_000_000_000_000 + i as i64 * 1_000_000,
            price: Decimal64 {
                mantissa: 5_000_000 + i as i64,
                exponent: -2,
            },
            size: 100,
            side: Side::Buy,
            trade_id: i as u64,
        })
        .collect()
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn three_real_nodes_elect_a_leader_over_tcp() {
    let nodes = spawn_cluster(3).await;
    wait_for_leader(&nodes).await;
}

#[tokio::test]
async fn proposed_write_replicates_and_lands_in_every_engine() {
    let nodes = spawn_cluster(3).await;
    let write = ReplicatedWrite {
        symbol: "BTCUSDT".to_string(),
        trades: sample_trades(10),
    };
    assert!(propose(&nodes, &write).await >= 1);
    wait_for_trades(&nodes, 10).await;
}

#[tokio::test]
async fn write_to_a_follower_gets_rejected_with_leader_hint() {
    let nodes = spawn_cluster(3).await;
    let write = ReplicatedWrite {
        symbol: "ETHUSDT".to_string(),
        trades: sample_trades(1),
    };
    let deadline = Instant::now() + PATIENCE;
    loop {
        let leader = wait_for_leader(&nodes).await;
        let result = nodes[(leader + 1) % 3].handle.propose(write.clone()).await;
        if result == Err(Some(leader as u32)) {
            break;
        }
        // Fine only if the leader changed just then, so try again.
        assert!(
            Instant::now() < deadline,
            "leader is {leader}, got {result:?}"
        );
    }
}

#[tokio::test]
async fn multiple_writes_all_land_correctly() {
    let nodes = spawn_cluster(3).await;
    for batch in sample_trades(20).chunks(4) {
        let write = ReplicatedWrite {
            symbol: "BTCUSDT".to_string(),
            trades: batch.to_vec(),
        };
        propose(&nodes, &write).await;
    }
    wait_for_trades(&nodes, 20).await;
}

#[tokio::test]
async fn snapshot_bundle_pack_unpack_matches_real_engine_state() {
    // Not a full InstallSnapshot-over-the-wire test (that needs a node to
    // fall behind the leader's compacted log, which — for the real raft
    // runtime — requires either a long-running crash or explicit
    // compaction wiring in the HTTP admin layer, neither of which exists
    // yet). What *is* fully exercised here: a real `Engine` writes real
    // segment files via `flush()`, `snapshot_bundle::pack` bundles exactly
    // what the manifest references, and `unpack` reproduces byte-identical
    // files that a freshly `Engine::open`'d instance can read back
    // correctly — the actual mechanism `install_snapshot` relies on.
    let src_dir = TempDir::new();
    let mut engine = Engine::open(src_dir.path(), FsyncPolicy::Never).unwrap();
    let symbol_id = engine.intern_symbol("BTCUSDT").unwrap();
    let trades: Vec<Trade> = sample_trades(50)
        .into_iter()
        .map(|mut t| {
            t.symbol = symbol_id;
            t
        })
        .collect();
    engine.ingest(&trades).unwrap();
    engine.flush().unwrap();
    drop(engine);

    let bundle = server::snapshot_bundle::pack(src_dir.path()).unwrap();
    assert!(!bundle.is_empty());

    let dst_dir = TempDir::new();
    server::snapshot_bundle::unpack(&bundle, dst_dir.path()).unwrap();

    let reopened = Engine::open(dst_dir.path(), FsyncPolicy::Never).unwrap();
    let reopened_symbol = reopened.intern_symbol_ro("BTCUSDT").unwrap();
    let count: usize = reopened
        .scan(reopened_symbol, i64::MIN, i64::MAX)
        .map(|b| b.unwrap().ts.len())
        .sum();
    assert_eq!(
        count, 50,
        "unpacked snapshot should reproduce every flushed trade"
    );
}

// ── HTTP-layer test: POST /ingest through the real axum router ──────────────
//
// Everything above talks to `RaftHandle` directly. This test goes through
// `server::build_router` + `server::state::AppState` exactly as a real
// deployment would — the only difference from production is using
// `tower::ServiceExt::oneshot` instead of a bound TCP listener for the HTTP
// side (the Raft side is still real TCP, same as every other test in this
// file). This is what actually proves `routes::ingest`'s raft-routing
// logic — not just `RaftHandle::propose` — works end to end.

#[tokio::test]
async fn http_ingest_routes_through_raft_consensus() {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use serde_json::json;
    use tower::ServiceExt;

    use server::build_router;
    use server::state::AppState;

    // Wrap each node's already-running RaftHandle + engine in a real
    // AppState + router, exactly as `main.rs` does in multi-node mode.
    let nodes = spawn_cluster(3).await;
    let post = |node: usize| {
        let node = &nodes[node];
        let state = AppState::with_raft(node.engine.clone(), node.handle.clone());
        let body = json!({
            "symbol": "BTCUSDT",
            "trades": [{
                "ts": 1_700_000_000_000_000_000i64,
                "price_mantissa": 5_000_000,
                "price_exponent": -2,
                "size": 10,
                "side": 0,
                "trade_id": 1,
            }]
        });
        let request = Request::builder()
            .method("POST")
            .uri("/ingest")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        async move {
            let response = build_router(Arc::new(state))
                .oneshot(request)
                .await
                .unwrap();
            let status = response.status();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            (status, body)
        }
    };

    // A follower answers 409 and names the leader. The leader answers 200 and
    // gives the log index. If the leader changed in between, try again.
    let deadline = Instant::now() + PATIENCE;
    loop {
        let leader = wait_for_leader(&nodes).await;
        let from_follower = post((leader + 1) % 3).await;
        let from_leader = post(leader).await;
        if from_follower.0 == StatusCode::CONFLICT
            && from_follower.1["leader_hint"] == leader as u32
            && from_leader.0 == StatusCode::OK
        {
            assert_eq!(from_leader.1["ingested"], 1);
            assert!(from_leader.1["committed_index"].is_number());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "leader is {leader}, got {from_follower:?} and {from_leader:?}"
        );
    }

    // The write went through consensus and not only into the leader's engine.
    wait_for_trades(&nodes, 1).await;
}

// ── What a client is told when leadership changes under its write ────────────

/// Speaks the transport's wire format (4-byte big-endian length, JSON) for a
/// peer the test plays by hand.
struct FakePeer {
    to_node: tokio::net::TcpStream,
    from_node: tokio::net::TcpStream,
}

impl FakePeer {
    async fn connect(listener: &TcpListener, node: SocketAddr) -> Self {
        let (from_node, _) = listener.accept().await.unwrap();
        let to_node = loop {
            // The node's own listener may not be bound yet.
            match tokio::net::TcpStream::connect(node).await {
                Ok(s) => break s,
                Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        };
        FakePeer { to_node, from_node }
    }

    async fn send(&mut self, msg: &raft::Message) {
        use tokio::io::AsyncWriteExt;
        let bytes = serde_json::to_vec(&serde_json::json!({ "RaftMessage": msg })).unwrap();
        let len = (bytes.len() as u32).to_be_bytes();
        self.to_node.write_all(&len).await.unwrap();
        self.to_node.write_all(&bytes).await.unwrap();
    }

    async fn recv(&mut self) -> raft::Message {
        use tokio::io::AsyncReadExt;
        let len = self.from_node.read_u32().await.unwrap() as usize;
        let mut buf = vec![0u8; len];
        self.from_node.read_exact(&mut buf).await.unwrap();
        let mut frame: serde_json::Value = serde_json::from_slice(&buf).unwrap();
        serde_json::from_value(frame["RaftMessage"].take()).unwrap()
    }
}

/// A leader accepts a write, then loses leadership before replicating it,
/// and the new leader commits something else at the same log index. The
/// client must not be told its write committed: it is gone.
#[tokio::test]
async fn write_overwritten_by_a_new_leader_is_not_reported_as_committed() {
    use raft::{Entry, Message};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_addr = free_addr().await;
    let dirs = (TempDir::new(), TempDir::new());
    let engine = Arc::new(AsyncMutex::new(
        Engine::open(dirs.0.path(), FsyncPolicy::Never).unwrap(),
    ));
    // Node 0 is real. Peer 1 is played by this test and peer 2 is down.
    let config = ClusterConfig {
        node_id: 0,
        bind_addr: node_addr,
        peer_addrs: HashMap::from([
            (1, listener.local_addr().unwrap().to_string()),
            (2, free_addr().await.to_string()),
        ]),
        raft_dir: dirs.1.path().to_path_buf(),
    };
    let handle = raft_runtime::spawn(config, engine.clone()).await.unwrap();
    let mut peer = FakePeer::connect(&listener, node_addr).await;

    // Vote for node 0 until it leads, and note the term and no-op it leads with.
    let (term, noop_index) = loop {
        match peer.recv().await {
            Message::RequestVote { term, .. } => {
                peer.send(&Message::RequestVoteResponse {
                    term,
                    vote_granted: true,
                    voter_id: 1,
                })
                .await;
            }
            Message::AppendEntries { term, entries, .. } => {
                break (term, entries.last().expect("the no-op").index);
            }
            _ => {}
        }
    };

    // The write is accepted at the next index, and nobody acknowledges it.
    let write = ReplicatedWrite {
        symbol: "BTCUSDT".to_string(),
        trades: sample_trades(10),
    };
    let pending = tokio::spawn(async move { handle.propose(write).await });
    loop {
        if let Message::AppendEntries { entries, .. } = peer.recv().await {
            if entries.last().is_some_and(|e| !e.payload.is_empty()) {
                break;
            }
        }
    }

    // Peer 1 now leads a later term and has committed its own two entries at
    // the indexes of node 0's no-op and of the write.
    let entry = |index| Entry {
        term: term + 1,
        index,
        payload: Vec::new(),
    };
    peer.send(&Message::AppendEntries {
        term: term + 1,
        leader_id: 1,
        prev_log_index: noop_index - 1,
        prev_log_term: 0,
        entries: vec![entry(noop_index), entry(noop_index + 1)],
        leader_commit: noop_index + 1,
    })
    .await;

    let answer = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .expect("the client must get an answer once its write is known to be lost")
        .unwrap();
    assert_eq!(answer, Err(Some(1)), "the write was overwritten");
    assert!(engine.lock().await.intern_symbol_ro("BTCUSDT").is_none());
}
