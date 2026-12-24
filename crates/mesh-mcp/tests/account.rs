//! The real binary against a stand-in relay: what `status`, a running hub and local messaging do
//! when the account behind them changes.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TOKEN: &str = "tok-1";
const REMOTE: &str = "remote:m2:codex-9";

/// A hub notices a change by itself within 5 seconds. The rest is slack for a busy machine.
const UNPROMPTED: Duration = Duration::from_secs(10);
/// Well inside those 5 seconds, so only a hub that was told to look can be this quick.
const PROMPTED: Duration = Duration::from_millis(2_500);

#[test]
fn status_shows_each_plan_change_as_soon_as_the_relay_has_it() {
    let relay = Relay::start();
    let machine = Machine::new(relay.base());
    relay.set(TOKEN, "free", false);
    machine.login(TOKEN);

    // The relay lets every one of these answers be cached for 15 minutes.
    for (plan, pro) in [
        ("free", "no"),
        ("pro", "yes"),
        ("past_due", "yes"),
        ("past_due", "no"),
        ("pro", "yes"),
        ("free", "no"),
    ] {
        relay.set(TOKEN, plan, pro == "yes");
        let shown = machine.run(&["status"]);
        assert_eq!(shown.code, 0, "{shown:?}");
        assert_eq!(shown.field("plan"), Some(plan), "{shown:?}");
        assert_eq!(shown.field("pro"), Some(pro), "{shown:?}");
        assert!(!shown.stdout.contains("offline"), "{shown:?}");
    }
}

#[test]
fn status_reports_a_payment_problem_the_relay_turns_the_account_away_for() {
    let relay = Relay::start();
    let machine = Machine::new(relay.base());
    relay.set(TOKEN, "pro", true);
    machine.login(TOKEN);

    relay.refuse(TOKEN, 402, "payment failed; update your payment method");
    let shown = machine.run(&["status"]);
    assert_eq!(shown.field("pro"), Some("no"), "{shown:?}");
    assert!(
        shown.stdout.contains("update your payment method"),
        "{shown:?}"
    );
    assert!(
        !shown.stdout.contains("offline"),
        "an answer is not an outage: {shown:?}"
    );
}

#[test]
fn a_running_hub_notices_an_upgrade_without_being_told() {
    let relay = Relay::start();
    let mut machine = Machine::new(relay.base());
    relay.set(TOKEN, "free", false);
    machine.login(TOKEN);
    machine.start_hub();
    relay.wait_for_a_check();
    assert_eq!(machine.remote_nodes(), Vec::<String>::new());

    relay.set(TOKEN, "pro", true);
    eventually(UNPROMPTED, "the hub registers with the relay", || {
        relay.registrations() > 0
    });
    eventually(PROMPTED, "the hub lists the remote peer", || {
        machine.remote_nodes() == [REMOTE]
    });
}

#[test]
fn status_brings_a_running_hub_online_at_once() {
    let relay = Relay::start();
    let mut machine = Machine::new(relay.base());
    relay.set(TOKEN, "free", false);
    machine.login(TOKEN);
    machine.start_hub();

    // Right after one of the hub's own checks, so the next one is seconds away.
    relay.wait_for_a_check();
    relay.set(TOKEN, "pro", true);
    assert_eq!(machine.run(&["status"]).field("pro"), Some("yes"));
    eventually(PROMPTED, "the hub registers with the relay", || {
        relay.registrations() > 0
    });
}

#[test]
fn a_remote_send_right_after_an_upgrade_goes_through() {
    let relay = Relay::start();
    let mut machine = Machine::new(relay.base());
    relay.set(TOKEN, "free", false);
    machine.login(TOKEN);
    machine.start_hub();
    relay.wait_for_a_check();

    let refused = machine.send("a", REMOTE).unwrap_err();
    assert!(refused.contains("Pro account"), "got: {refused}");

    relay.set(TOKEN, "pro", true);
    let sent = machine.send("a", REMOTE).unwrap();
    assert_eq!(sent["delivery"], "relay");
    eventually(PROMPTED, "that also brings the hub online", || {
        relay.registrations() > 0
    });
}

#[test]
fn a_downgrade_ends_remote_access_and_leaves_local_messaging_alone() {
    let relay = Relay::start();
    let mut machine = Machine::online(&relay);

    relay.set(TOKEN, "free", false);
    eventually(UNPROMPTED, "the hub drops its remote peers", || {
        machine.remote_nodes().is_empty()
    });
    let refused = machine.send("a", REMOTE).unwrap_err();
    assert!(refused.contains("Pro account"), "got: {refused}");
    machine.assert_local_messages_work();

    let shown = machine.run(&["status"]);
    assert_eq!(shown.field("plan"), Some("free"), "{shown:?}");
    assert_eq!(shown.field("pro"), Some("no"), "{shown:?}");
    machine.stop_hub();
}

#[test]
fn a_revoked_token_loses_pro_everywhere_and_leaves_local_messaging_alone() {
    let mut relay = Relay::start();
    let machine = Machine::online(&relay);
    assert!(machine.cached_plan().is_some());

    relay.revoke(TOKEN);
    let shown = machine.run(&["status"]);
    assert_eq!(shown.code, 1, "{shown:?}");
    assert!(!shown.stdout.contains("pro: yes"), "{shown:?}");
    assert!(shown.stderr.contains("agent-mesh login"), "{shown:?}");
    assert_eq!(
        machine.cached_plan(),
        None,
        "nothing is left to fall back on"
    );

    eventually(UNPROMPTED, "the hub drops its remote peers", || {
        machine.remote_nodes().is_empty()
    });
    let refused = machine.send("a", REMOTE).unwrap_err();
    assert!(refused.contains("rejected"), "got: {refused}");
    machine.assert_local_messages_work();

    // An outage right after must not bring back the plan from before.
    relay.stop();
    let shown = machine.run(&["status"]);
    assert_eq!(shown.code, 1, "{shown:?}");
    assert!(!shown.stdout.contains("pro: yes"), "{shown:?}");
    assert!(machine.send("a", REMOTE).is_err());
    assert_eq!(machine.remote_nodes(), Vec::<String>::new());
    machine.assert_local_messages_work();
}

/// What the error tells the user to do has to work, also while the hub still holds the old token.
#[test]
fn logging_in_again_after_a_revoked_token_restores_remote_access_at_once() {
    let relay = Relay::start();
    let machine = Machine::online(&relay);

    relay.revoke(TOKEN);
    relay.set("tok-2", "pro", true);
    machine.login("tok-2");
    assert_eq!(machine.send("a", REMOTE).unwrap()["delivery"], "relay");
    eventually(UNPROMPTED, "the hub syncs with the new token", || {
        relay.last_registered_by("tok-2") && machine.remote_nodes() == [REMOTE]
    });
    assert_eq!(machine.run(&["status"]).field("pro"), Some("yes"));
}

/// The hub has to find out by itself when nobody runs `status` after a token is revoked.
#[test]
fn a_running_hub_notices_a_revoked_token_without_being_told() {
    let relay = Relay::start();
    let machine = Machine::online(&relay);

    relay.revoke(TOKEN);
    eventually(UNPROMPTED, "the hub drops its remote peers", || {
        machine.remote_nodes().is_empty()
    });
    assert_eq!(machine.cached_plan(), None);
    machine.assert_local_messages_work();
}

#[test]
fn any_command_the_relay_rejects_drops_the_cached_plan() {
    let mut relay = Relay::start();
    let machine = Machine::new(relay.base());
    relay.set(TOKEN, "pro", true);
    machine.login(TOKEN);
    assert!(machine.cached_plan().is_some());

    relay.revoke(TOKEN);
    assert_ne!(machine.run(&["allow", "bob@example.com"]).code, 0);
    assert_eq!(machine.cached_plan(), None);

    relay.stop();
    let shown = machine.run(&["status"]);
    assert!(!shown.stdout.contains("pro: yes"), "{shown:?}");
}

#[test]
fn an_unreachable_relay_never_turns_free_into_pro() {
    let mut relay = Relay::start();
    let mut machine = Machine::new(relay.base());
    relay.set(TOKEN, "free", false);
    machine.login(TOKEN);
    machine.start_hub();

    relay.stop();
    let shown = machine.run(&["status"]);
    assert_eq!(shown.field("plan"), Some("free"), "{shown:?}");
    assert_eq!(shown.field("pro"), Some("no"), "{shown:?}");
    assert!(shown.stdout.contains("offline"), "{shown:?}");
    assert!(machine.send("a", REMOTE).is_err());
    assert_eq!(machine.remote_nodes(), Vec::<String>::new());
    machine.assert_local_messages_work();
}

/// The login is still good, so nothing about it may be thrown away while the relay is down.
#[test]
fn a_valid_login_survives_a_relay_restart() {
    let mut relay = Relay::start();
    let machine = Machine::online(&relay);

    relay.stop();
    let shown = machine.run(&["status"]);
    assert_eq!(shown.field("pro"), Some("yes"), "{shown:?}");
    assert!(shown.stdout.contains("offline"), "{shown:?}");
    machine.assert_local_messages_work();

    let before = relay.registrations();
    relay.resume();
    let shown = machine.run(&["status"]);
    assert_eq!(shown.field("pro"), Some("yes"), "{shown:?}");
    assert!(!shown.stdout.contains("offline"), "{shown:?}");
    eventually(UNPROMPTED, "the hub registers again", || {
        relay.registrations() > before
    });
}

#[test]
fn logging_in_and_out_reaches_a_running_hub_at_once() {
    let relay = Relay::start();
    let mut machine = Machine::new(relay.base());
    relay.set(TOKEN, "pro", true);
    machine.start_hub();
    machine.assert_local_messages_work();
    // Let the hub settle into its wait first, so that being woken is what this measures.
    std::thread::sleep(Duration::from_millis(500));

    machine.login(TOKEN);
    eventually(PROMPTED, "the hub registers after a login", || {
        machine.remote_nodes() == [REMOTE]
    });

    assert_eq!(machine.run(&["logout"]).code, 0);
    eventually(UNPROMPTED, "the hub leaves after a logout", || {
        machine.remote_nodes().is_empty()
    });
    assert_eq!(machine.cached_plan(), None);
    machine.assert_local_messages_work();
}

/// Tool calls are reported to a shared session. A relay that accepts connections and then says
/// nothing must not hold up a tool that only needs this machine.
#[test]
fn a_silent_relay_does_not_slow_down_local_tools() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut machine = Machine::new(format!("http://{}", silent.local_addr().unwrap()));
    machine.write(
        "config/credentials.json",
        &json!({
            "token": TOKEN,
            "api_base": machine.api,
            "account_id": "acct_1",
        }),
    );
    machine.write(
        "mesh/sessions.json",
        &json!({
            "nodes": { "me": { "id": "ses_1", "code": "acme/demo" } },
        }),
    );
    machine.start_hub();

    let mut agent = Agent::start(&machine, "me");
    let started = Instant::now();
    let reply = agent.call_tool("list_nodes");
    assert!(
        reply["result"]["structuredContent"]["nodes"].is_array(),
        "{reply}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "list_nodes waited {:?} on the relay",
        started.elapsed()
    );
}

/// Polls until `check` holds, and fails naming `what` if it takes longer than `limit`.
fn eventually(limit: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let started = Instant::now();
    while !check() {
        assert!(started.elapsed() < limit, "{what}: not within {limit:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// One computer: its own home and config directory, and maybe a hub.
struct Machine {
    dir: PathBuf,
    api: String,
    hub: Option<Child>,
}

impl Machine {
    fn new(api: String) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        // Short on purpose: the hub's socket path has to fit in about 100 bytes.
        let dir = std::env::temp_dir().join(format!(
            "am-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self {
            dir,
            api,
            hub: None,
        }
    }

    /// Logged in with Pro, with a hub that is syncing with the relay.
    fn online(relay: &Relay) -> Self {
        let mut machine = Self::new(relay.base());
        relay.set(TOKEN, "pro", true);
        machine.login(TOKEN);
        machine.start_hub();
        eventually(UNPROMPTED, "the hub comes online", || {
            machine.remote_nodes() == [REMOTE]
        });
        machine
    }

    /// Nothing here may reach the real home directory, account or tmux server.
    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-mesh"));
        command
            .args(args)
            .current_dir(&self.dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("SHELL", "/bin/sh")
            .env("HOME", &self.dir)
            .env("TMUX_TMPDIR", &self.dir)
            .env("AGENT_MESH_HOME", self.dir.join("mesh"))
            .env("AGENT_MESH_CONFIG_DIR", self.dir.join("config"))
            .env("AGENT_MESH_API_BASE", &self.api);
        command
    }

    fn run(&self, args: &[&str]) -> Ran {
        let out = self.command(args).output().unwrap();
        Ran {
            code: out.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }

    fn login(&self, token: &str) {
        let ran = self.run(&["login", "--token", token]);
        assert_eq!(ran.code, 0, "{ran:?}");
    }

    fn write(&self, path: &str, value: &Value) {
        let path = self.dir.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, value.to_string()).unwrap();
    }

    fn cached_plan(&self) -> Option<String> {
        std::fs::read_to_string(self.dir.join("config/entitlement.json")).ok()
    }

    fn start_hub(&mut self) {
        let child = self
            .command(&["hub"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.hub = Some(child);
        eventually(Duration::from_secs(10), "the hub starts", || {
            UnixStream::connect(self.dir.join("mesh/hub.sock")).is_ok()
        });
    }

    fn stop_hub(&mut self) {
        if let Some(mut hub) = self.hub.take() {
            let _ = hub.kill();
            let _ = hub.wait();
        }
    }

    /// One request to the hub, as every client sends it.
    fn ask(&self, request: Value) -> Result<Value, String> {
        let mut stream = UnixStream::connect(self.dir.join("mesh/hub.sock")).unwrap();
        writeln!(stream, "{}", json!({ "v": 3, "request": request })).unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        match reply["status"].as_str() {
            Some("ok") => Ok(reply["data"].clone()),
            _ => Err(reply["message"].as_str().unwrap_or_default().to_owned()),
        }
    }

    fn send(&self, from: &str, to: &str) -> Result<Value, String> {
        self.ask(json!({ "op": "send", "from": from, "to": to, "text": "hi", "hops": 0 }))
    }

    fn remote_nodes(&self) -> Vec<String> {
        self.ask(json!({ "op": "list" }))
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["machine_id"].is_string())
            .map(|node| node["id"].as_str().unwrap().to_owned())
            .collect()
    }

    fn assert_local_messages_work(&self) {
        let started = Instant::now();
        for id in ["a", "b"] {
            let node = json!({ "id": id, "agent": "claude", "cwd": "/tmp" });
            self.ask(json!({ "op": "register", "node": node })).unwrap();
        }
        assert_eq!(self.send("a", "b").unwrap()["delivery"], "queued");
        let inbox = self.ask(json!({ "op": "inbox", "node": "b" })).unwrap();
        assert_eq!(inbox[0]["text"], "hi");
        assert_eq!(inbox[0]["from"], "a");
        assert!(
            started.elapsed() < Duration::from_millis(1_500),
            "local messaging waited on something: {:?}",
            started.elapsed()
        );
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        self.stop_hub();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Debug)]
struct Ran {
    code: i32,
    stdout: String,
    stderr: String,
}

impl Ran {
    fn field(&self, name: &str) -> Option<&str> {
        let label = format!("{name}: ");
        self.stdout
            .lines()
            .find_map(|line| line.trim().strip_prefix(label.as_str()))
    }
}

/// An MCP client talking to `agent-mesh` over stdio, as Claude Code or Codex would.
struct Agent {
    child: Child,
    replies: BufReader<std::process::ChildStdout>,
}

impl Agent {
    fn start(machine: &Machine, name: &str) -> Self {
        let mut child = machine
            .command(&[])
            .env("AGENT_MESH_NAME", name)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let replies = BufReader::new(child.stdout.take().unwrap());
        let mut agent = Self { child, replies };
        agent.request(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "0" },
            }),
        );
        agent.write(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
        agent
    }

    fn call_tool(&mut self, name: &str) -> Value {
        self.request("tools/call", json!({ "name": name, "arguments": {} }))
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.write(&json!({ "jsonrpc": "2.0", "id": method, "method": method, "params": params }));
        loop {
            let mut line = String::new();
            assert_ne!(self.replies.read_line(&mut line).unwrap(), 0, "server left");
            let reply: Value = serde_json::from_str(&line).unwrap();
            if reply["id"] == method {
                return reply;
            }
        }
    }

    fn write(&mut self, message: &Value) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{message}").unwrap();
    }
}

impl Drop for Agent {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Clone, Copy)]
enum Account {
    Plan { plan: &'static str, pro: bool },
    Refused { status: u16, error: &'static str },
}

#[derive(Default)]
struct World {
    /// What each token belongs to. Any other token gets a 401.
    accounts: HashMap<&'static str, Account>,
    checks: usize,
    registrations: usize,
    last_registered_by: String,
}

type Shared = Arc<Mutex<World>>;
type Reply = (StatusCode, Json<Value>);

/// A relay with its own runtime, so that stopping it cuts open connections as a crash would.
struct Relay {
    addr: SocketAddr,
    world: Shared,
    runtime: Option<tokio::runtime::Runtime>,
}

impl Relay {
    fn start() -> Self {
        let mut relay = Self {
            addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            world: Shared::default(),
            runtime: None,
        };
        relay.resume();
        relay
    }

    /// Listens on the address it had before, with the accounts it had before.
    fn resume(&mut self) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind(self.addr))
            .unwrap();
        self.addr = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/v1/entitlement", get(entitlement))
            .route("/v1/relay/register", post(register))
            .route("/v1/relay/peers", get(peers))
            .route("/v1/relay/poll", post(poll))
            .route("/v1/relay/send", post(send))
            .route("/v1/allow", get(allowed).post(allowed))
            .with_state(Arc::clone(&self.world));
        runtime.spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        self.runtime = Some(runtime);
    }

    fn stop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(Duration::from_secs(5));
        }
    }

    fn base(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn set(&self, token: &'static str, plan: &'static str, pro: bool) {
        let account = Account::Plan { plan, pro };
        self.world.lock().unwrap().accounts.insert(token, account);
    }

    fn refuse(&self, token: &'static str, status: u16, error: &'static str) {
        let account = Account::Refused { status, error };
        self.world.lock().unwrap().accounts.insert(token, account);
    }

    fn revoke(&self, token: &str) {
        self.world.lock().unwrap().accounts.remove(token);
    }

    fn registrations(&self) -> usize {
        self.world.lock().unwrap().registrations
    }

    fn last_registered_by(&self, token: &str) -> bool {
        self.world.lock().unwrap().last_registered_by == token
    }

    /// Returns as soon as someone has asked about their account.
    fn wait_for_a_check(&self) {
        let checks = || self.world.lock().unwrap().checks;
        let before = checks();
        eventually(UNPROMPTED, "the hub asks about its account", || {
            checks() > before
        });
    }
}

fn bearer(headers: &HeaderMap) -> &str {
    headers
        .get("authorization")
        .and_then(|value| value.to_str().ok()?.strip_prefix("Bearer "))
        .unwrap_or_default()
}

fn account(world: &World, headers: &HeaderMap) -> Result<Account, Reply> {
    let account = world.accounts.get(bearer(headers)).copied();
    account.ok_or_else(|| failure(401, "unknown token"))
}

/// What the relay does first on every route but the account one.
fn pro_only(world: &World, headers: &HeaderMap) -> Result<(), Reply> {
    match account(world, headers)? {
        Account::Plan { pro: true, .. } => Ok(()),
        _ => Err(failure(
            403,
            "cross-machine messaging needs a Pro account. Run `agent-mesh login`",
        )),
    }
}

fn failure(status: u16, error: &str) -> Reply {
    let status = StatusCode::from_u16(status).unwrap();
    (status, Json(json!({ "error": error })))
}

async fn entitlement(
    State(world): State<Shared>,
    headers: HeaderMap,
) -> Result<Json<Value>, Reply> {
    let mut world = world.lock().unwrap();
    world.checks += 1;
    match account(&world, &headers)? {
        Account::Plan { plan, pro } => Ok(Json(json!({
            "plan": plan,
            "pro": pro,
            "account_id": "acct_1",
            "email": "ada@example.com",
            "cache_ttl_seconds": 900,
        }))),
        Account::Refused { status, error } => Err(failure(status, error)),
    }
}

async fn register(State(world): State<Shared>, headers: HeaderMap) -> Result<Json<Value>, Reply> {
    let mut world = world.lock().unwrap();
    pro_only(&world, &headers)?;
    world.registrations += 1;
    world.last_registered_by = bearer(&headers).to_owned();
    Ok(Json(json!({ "ok": true })))
}

async fn peers(State(world): State<Shared>, headers: HeaderMap) -> Result<Json<Value>, Reply> {
    pro_only(&world.lock().unwrap(), &headers)?;
    Ok(Json(json!({ "peers": [
        { "machine_id": "m2", "id": "codex-9", "name": "reviewer", "agent": "codex" },
    ] })))
}

async fn poll(
    State(world): State<Shared>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, Reply> {
    pro_only(&world.lock().unwrap(), &headers)?;
    tokio::time::sleep(Duration::from_millis(body["wait_ms"].as_u64().unwrap())).await;
    Ok(Json(json!({ "messages": [] })))
}

async fn send(
    State(world): State<Shared>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, Reply> {
    pro_only(&world.lock().unwrap(), &headers)?;
    Ok(Json(json!({
        "to_machine": body["to_machine"],
        "to_node": body["to_node"],
        "id": "msg-1",
    })))
}

async fn allowed(State(world): State<Shared>, headers: HeaderMap) -> Result<Json<Value>, Reply> {
    pro_only(&world.lock().unwrap(), &headers)?;
    Ok(Json(json!({ "emails": [] })))
}
