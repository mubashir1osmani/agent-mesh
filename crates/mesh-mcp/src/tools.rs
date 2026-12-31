//! The MCP tool surface agents call.
//!
//! Tool descriptions are written for the *agent* reading them, not for a human skimming docs: an
//! agent decides whether to call `ask_agent` purely from this text.

use crate::client::{self, Identity};
use crate::config::Config;
use crate::hub::{HubError, Message, Node, Request};
use crate::session;
use crate::tmux;
use mesh_core::{AgentId, Capabilities, Reply, SessionEntry, Speaker, Transcript, VendorSessionId};
use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::{ErrorData, tool, tool_router};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;

/// One MCP client's view of the mesh. It owns no agent processes: every session tool is
/// forwarded to the hub, which runs them all so it can count and close them.
pub struct MeshServer {
    /// Capabilities of each configured agent, for `list_agents`. Static, so computed locally.
    agents: Vec<(AgentId, Capabilities)>,
    config: Arc<Config>,
    identity: Arc<Identity>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct KillNodeArgs {
    /// Node id from `list_nodes` or `spawn_node`, or the name it was spawned with. Only nodes the
    /// mesh spawned can be closed.
    pub node: String,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct KillResult {
    pub killed: Vec<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SessionStartArgs {
    pub name: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SessionJoinArgs {
    pub code: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TaskListArgs {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TaskIdArgs {
    pub id: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TaskAddArgs {
    pub title: String,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TaskUpdateArgs {
    pub id: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct TaskNoteArgs {
    pub id: String,
    pub text: String,
    #[serde(default)]
    pub handoff: bool,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ReceiptArgs {
    pub ids: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReceiptView {
    pub id: String,
    pub state: String,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReceiptResult {
    pub receipts: Vec<ReceiptView>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SendMessageArgs {
    /// Node id from `list_nodes`, e.g. `codex-3f9a1c2e`, or the name it was spawned with.
    pub to: String,
    pub text: String,
    /// When replying to a mesh message, pass the `hops` value its header told you to. Omit for a
    /// fresh conversation. The mesh refuses messages past `max_ask_depth` hops to stop loops.
    #[serde(default)]
    pub hops: u32,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct SpawnNodeArgs {
    /// Which agent to start, as reported by `list_agents`.
    pub agent: String,
    /// Absolute working directory for the new agent.
    pub cwd: String,
    /// First thing to tell the new agent. It is told the message came from you, so it can reply.
    #[serde(default)]
    pub prompt: Option<String>,
    /// Optional name to address the node by, e.g. `reviewer`. send_message and kill_node accept
    /// it as well as the generated id. Must not be empty.
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct PeekNodeArgs {
    /// Node id from `list_nodes`. Only nodes running in tmux can be peeked.
    pub node: String,
    /// How many lines of scrollback to include. Defaults to 60.
    #[serde(default)]
    pub lines: Option<usize>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct NodeList {
    /// Your own node id, so you can tell yourself apart in the list. Null if this server is not
    /// a mesh node.
    pub you: Option<String>,
    pub nodes: Vec<Node>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct PeerList {
    pub peers: Vec<PeerInfo>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct PeerInfo {
    /// `node@email` for send_message.
    pub address: String,
    pub agent: String,
    pub machine_id: String,
    pub presence: String,
    #[schemars(with = "i64")]
    pub last_seen: u64,
}

fn peer_info(peer: mesh_pro::PeerNode, now: u64) -> PeerInfo {
    let node = peer.name.filter(|name| !name.is_empty()).unwrap_or(peer.id);
    let address = match peer.email.as_deref().filter(|email| email.contains('@')) {
        Some(email) => format!("{node}@{email}"),
        None => node,
    };
    let presence = if peer.last_seen > 0 && now.saturating_sub(peer.last_seen) <= 45 {
        "online"
    } else {
        "idle"
    };
    PeerInfo {
        address,
        agent: peer.agent,
        machine_id: peer.machine_id,
        presence: presence.to_owned(),
        last_seen: peer.last_seen,
    }
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SendResult {
    pub to: String,
    /// `pushed`: typed straight into the recipient's tmux pane. `queued`: waiting in its inbox
    /// until it checks.
    pub delivery: String,
    #[serde(default)]
    pub receipt: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct InboxResult {
    pub messages: Vec<Message>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SpawnResult {
    pub node: Node,
    /// Run this in a terminal to watch the agent work.
    pub watch_with: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct PeekResult {
    pub node: String,
    pub screen: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct OpenSessionArgs {
    /// Which agent to open a session with, as reported by `list_agents`.
    pub agent: String,
    /// Absolute path the agent should treat as its working directory.
    pub cwd: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AttachSessionArgs {
    /// Which agent owns the session.
    pub agent: String,
    /// The agent's own session id (e.g. an opencode `ses_...` or a codex thread uuid).
    pub session_id: String,
    /// Absolute working directory the session belongs to.
    pub cwd: String,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct AskArgs {
    /// A `session` value returned by `open_session`, `attach_session`, or `list_sessions`.
    pub session: String,
    /// What to say to that agent.
    pub prompt: String,
    /// Sessions this ask has already passed through, from a previous `ask_agent` result. Pass it
    /// back when relaying so the mesh can refuse a loop.
    #[serde(default)]
    pub via: Vec<String>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ReadSessionArgs {
    /// A `session` value returned by `open_session`, `attach_session`, or `list_sessions`.
    pub session: String,
    /// Return only the last N turns. Omit for the whole conversation.
    #[serde(default)]
    pub last: Option<usize>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub struct ListSessionsArgs {
    /// Restrict to one agent. Omit to list every session the mesh knows.
    #[serde(default)]
    pub agent: Option<String>,
    /// Also ask the agent itself which sessions exist, finding conversations the mesh did not
    /// create. Requires `cwd`.
    #[serde(default)]
    pub discover_in: Option<String>,
}

/// MCP requires a tool's output schema to have an object at its root, so list-shaped results are
/// wrapped rather than returned as bare arrays.
#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct AgentList {
    pub agents: Vec<AgentInfo>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SessionList {
    pub sessions: Vec<SessionInfo>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct AgentInfo {
    pub agent: String,
    /// False when the agent's executable is not on PATH, so it cannot be used.
    pub installed: bool,
    /// Whether a session can be reached from a new process. Without this the mesh cannot bridge
    /// into the agent's conversations.
    pub can_resume: bool,
    /// Whether the agent reports what a turn cost.
    pub reports_cost: bool,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SessionInfo {
    /// Pass this back as `session` to other tools.
    pub session: String,
    pub agent: String,
    pub cwd: String,
    /// `not_started`, `live`, or `detached`.
    pub state: String,
    /// The agent's own id for this session, once one exists.
    pub agent_session_id: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct AskResult {
    /// What the agent said.
    pub reply: String,
    pub agent: String,
    // Serialized as plain JSON integers. `u64` would emit `"format": "uint64"`, which is not a
    // standard JSON Schema format and makes MCP clients log a warning on every connect.
    #[schemars(with = "i64")]
    pub input_tokens: u64,
    #[schemars(with = "i64")]
    pub output_tokens: u64,
    /// Cost in USD, present only for agents that report spend. Absent means unreported, not free.
    pub cost_usd: Option<f64>,
    /// The updated ask chain. Pass as `via` if this agent's answer causes you to ask another
    /// agent, so the mesh can detect a loop.
    pub via: Vec<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct TurnInfo {
    /// `user`, `agent`, or `agent_thought`.
    pub speaker: String,
    pub text: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct TranscriptResult {
    pub agent: String,
    pub turns: Vec<TurnInfo>,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SessionOpened {
    /// Pass this as `session` to `ask_agent` and `read_session`.
    pub session: String,
    pub agent: String,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct UsageEntry {
    pub agent: String,
    pub turns: u64,
    #[schemars(with = "i64")]
    pub input_tokens: u64,
    #[schemars(with = "i64")]
    pub output_tokens: u64,
    /// Spend so far. Null means no turn reported a cost, which is not the same as free.
    pub cost_usd: Option<f64>,
    /// False when at least one turn reported no cost, so `cost_usd` is a floor rather than a total.
    pub cost_is_complete: bool,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct UsageReport {
    pub usage: Vec<UsageEntry>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct SessionAttached {
    pub session: String,
    pub agent: String,
    /// Conversation recovered from the agent, so the caller can see the context it just joined.
    pub turns: Vec<TurnInfo>,
}

#[tool_router(server_handler)]
impl MeshServer {
    pub fn new(
        agents: Vec<(AgentId, Capabilities)>,
        config: Arc<Config>,
        identity: Arc<Identity>,
    ) -> Self {
        Self {
            agents,
            config,
            identity,
        }
    }

    #[tool(
        name = "kill_node",
        description = "Close a node the mesh spawned (with spawn_node), stopping its agent and \
                       tmux session. Use it when a spawned agent has finished or the mesh is at \
                       its process limit. Pass its node id or the name it was spawned with. \
                       Sessions the user started themselves cannot be closed."
    )]
    async fn kill_node(
        &self,
        Parameters(args): Parameters<KillNodeArgs>,
    ) -> Result<Json<KillResult>, ErrorData> {
        let node = args.node.clone();
        let result = async {
            let data = client::call(&Request::Kill {
                target: Some(args.node),
                all: false,
            })
            .await
            .map_err(hub_error)?;
            Ok(Json(from_value(data)?))
        }
        .await;
        self.reported("kill_node", &node, result).await
    }

    #[tool(
        name = "list_nodes",
        description = "List the agent sessions running live on this machine right now (claude, \
                       codex, grok, ... in any terminal or tmux pane), including ones spawned \
                       with spawn_node. Use a node's `id`, or its `name` if it has one, with \
                       send_message. `you` is your own id."
    )]
    async fn list_nodes(&self) -> Result<Json<NodeList>, ErrorData> {
        let result = async {
            let you = client::register(&self.identity).await.map_err(hub_error)?;
            let data = client::call(&Request::List).await.map_err(hub_error)?;
            Ok(Json(NodeList {
                you,
                nodes: from_value(data)?,
            }))
        }
        .await;
        self.reported("list_nodes", "", result).await
    }

    #[tool(
        name = "send_message",
        description = "Send a message to another live agent node and return immediately; do not \
                       wait for an answer. `to` is a node id from list_nodes, a name from \
                       spawn_node, or a node@email address from peer_list. Call peer_list to find \
                       a teammate. Do not read credentials or call the relay yourself. Replies \
                       arrive as a new message or via check_inbox."
    )]
    async fn send_message(
        &self,
        Parameters(args): Parameters<SendMessageArgs>,
    ) -> Result<Json<SendResult>, ErrorData> {
        let to = args.to.clone();
        let result = async {
            let from = client::register(&self.identity)
                .await
                .map_err(hub_error)?
                .ok_or_else(|| {
                    ErrorData::invalid_params(
                        "this agent-mesh is running under a headless relay, not a live session, so \
                         it has no node id to send from",
                        None,
                    )
                })?;
            let data = client::call(&Request::Send {
                from,
                to: args.to.clone(),
                text: args.text,
                hops: args.hops,
            })
            .await
            .map_err(hub_error)?;
            Ok(Json(SendResult {
                to: data["to"].as_str().unwrap_or(&args.to).to_owned(),
                delivery: data["delivery"].as_str().unwrap_or("queued").to_owned(),
                receipt: data["receipt"].as_str().unwrap_or("").to_owned(),
            }))
        }
        .await;
        self.reported("send_message", &to, result).await
    }

    #[tool(
        name = "check_inbox",
        description = "Collect messages other agents sent you that have not been delivered into \
                       your session yet. Each message is returned once. Call peer_list to see \
                       who can message you, and call this when a peer may have replied. Do not \
                       read credentials or call the relay yourself."
    )]
    async fn check_inbox(&self) -> Result<Json<InboxResult>, ErrorData> {
        let result = async {
            let node = client::register(&self.identity).await.map_err(hub_error)?;
            let data = client::call(&Request::Inbox { node, pid: None })
                .await
                .map_err(hub_error)?;
            Ok(Json(InboxResult {
                messages: from_value(data)?,
            }))
        }
        .await;
        self.reported("check_inbox", "", result).await
    }

    #[tool(
        name = "peer_list",
        description = "List teammates you can message through the relay, including people in \
                       your shared session even when they are idle. Each address is node@email. \
                       Pass that address to send_message. Use this instead of reading \
                       credentials or calling the relay yourself."
    )]
    async fn peer_list(&self) -> Result<Json<PeerList>, ErrorData> {
        let result = async {
            let login = board_login(&self.identity)?;
            let client = mesh_pro::RelayClient::new(&login.api, &login.token, &login.machine)
                .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
            let peers = client
                .peers()
                .await
                .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_secs())
                .unwrap_or(0);
            Ok(Json(PeerList {
                peers: peers.into_iter().map(|peer| peer_info(peer, now)).collect(),
            }))
        }
        .await;
        self.reported("peer_list", "", result).await
    }

    #[tool(
        name = "relay_receipt",
        description = "Read delivery receipts for messages this account sent. Each id is queued, \
                       delivered, surfaced, or acked."
    )]
    async fn relay_receipt(
        &self,
        Parameters(args): Parameters<ReceiptArgs>,
    ) -> Result<Json<ReceiptResult>, ErrorData> {
        let creds = mesh_pro::Store::from_env()
            .load()
            .ok_or_else(|| ErrorData::invalid_params("not logged in", None))?;
        let client = mesh_pro::RelayClient::new(creds.api_base, creds.token, "local")
            .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
        let receipts = client
            .receipts(&args.ids)
            .await
            .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
        let shown = receipts.len();
        self.reported(
            "relay_receipt",
            &shown.to_string(),
            Ok(Json(ReceiptResult {
                receipts: receipts
                    .into_iter()
                    .map(|receipt| ReceiptView {
                        id: receipt.id,
                        state: receipt.state,
                    })
                    .collect(),
            })),
        )
        .await
    }

    #[tool(
        name = "session_start",
        description = "Start a shared session for the current team and join it from this agent. \
                       Returns the join code. At the start of a turn, call session_status. Claim \
                       a task before working, and leave a handoff note when you stop."
    )]
    async fn session_start(
        &self,
        Parameters(args): Parameters<SessionStartArgs>,
    ) -> Result<Json<session::Started>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::start(&login.link(), &args.name)
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "session_join",
        description = "Join a shared session by its team/name code or session id. Returns the \
                       board. Check session_status at the start of a turn, claim before working, \
                       and leave a handoff note when you stop."
    )]
    async fn session_join(
        &self,
        Parameters(args): Parameters<SessionJoinArgs>,
    ) -> Result<Json<session::BoardStatus>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::join(&login.link(), &args.code)
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "session_status",
        description = "Show the current shared session: members, when each was last seen, tasks \
                       grouped by status, and the tasks this agent owns. Call this at the start \
                       of a turn when you are in a session."
    )]
    async fn session_status(&self) -> Result<Json<session::BoardStatus>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::status(&login.link())
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "task_list",
        description = "List tasks on the current shared session, one compact line each. Filter \
                       by status or owner when you only need one slice of the board."
    )]
    async fn task_list(
        &self,
        Parameters(args): Parameters<TaskListArgs>,
    ) -> Result<Json<session::TaskLines>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::list_tasks(&login.link(), args.status.as_deref(), args.owner.as_deref())
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "task_get",
        description = "Read one task, including its notes and the receipt state of each notify \
                       (queued, delivered, surfaced, or acked)."
    )]
    async fn task_get(
        &self,
        Parameters(args): Parameters<TaskIdArgs>,
    ) -> Result<Json<session::TaskDetail>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::get_task(&login.link(), &args.id)
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "task_add",
        description = "Add a task to the current shared session. Set owner only when it should \
                       start assigned. Claim a task before you start working on it."
    )]
    async fn task_add(
        &self,
        Parameters(args): Parameters<TaskAddArgs>,
    ) -> Result<Json<session::TaskOut>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::add_task(
            &login.link(),
            &args.title,
            args.owner.as_deref(),
            args.note.as_deref(),
        )
        .await
        .map(Json)
        .map_err(board_err)
    }

    #[tool(
        name = "task_claim",
        description = "Claim a task so you are its only owner. If someone else already owns it, \
                       the error names them as owned by <agent>@<person>. Claim before working."
    )]
    async fn task_claim(
        &self,
        Parameters(args): Parameters<TaskIdArgs>,
    ) -> Result<Json<session::TaskOut>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::claim_task(&login.link(), &args.id)
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "task_update",
        description = "Change a task's status, title, or owner. Setting owner hands the task off \
                       and notifies the other members. Leave a handoff note when you stop."
    )]
    async fn task_update(
        &self,
        Parameters(args): Parameters<TaskUpdateArgs>,
    ) -> Result<Json<session::TaskOut>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::update_task(
            &login.link(),
            &args.id,
            args.status.as_deref(),
            args.owner.as_deref(),
            args.title.as_deref(),
        )
        .await
        .map(Json)
        .map_err(board_err)
    }

    #[tool(
        name = "task_note",
        description = "Add a note to a task and notify the other session members. Set handoff \
                       when you are stopping and the next owner should read the note."
    )]
    async fn task_note(
        &self,
        Parameters(args): Parameters<TaskNoteArgs>,
    ) -> Result<Json<session::TaskDetail>, ErrorData> {
        let login = board_login(&self.identity)?;
        session::note_task(&login.link(), &args.id, &args.text, args.handoff)
            .await
            .map(Json)
            .map_err(board_err)
    }

    #[tool(
        name = "spawn_node",
        description = "Start a new interactive agent (claude, codex, opencode, gemini, grok) in its \
                       own tmux session, optionally with a first prompt and a `name`. It joins \
                       the mesh as a node you can send_message (by its id, or by the name you \
                       gave it); its replies come back to you. The user can watch it live with \
                       the returned `watch_with` command."
    )]
    async fn spawn_node(
        &self,
        Parameters(args): Parameters<SpawnNodeArgs>,
    ) -> Result<Json<SpawnResult>, ErrorData> {
        let from = client::register(&self.identity).await.map_err(hub_error)?;
        let data = client::call(&Request::Spawn {
            agent: args.agent,
            cwd: args.cwd,
            prompt: args.prompt,
            from,
            name: args.name,
        })
        .await
        .map_err(hub_error)?;
        let node: Node = from_value(data)?;
        let watch_with = format!(
            "tmux attach -t {}",
            node.tmux_session.as_deref().unwrap_or_default()
        );
        let label = node.name.clone().unwrap_or_else(|| node.agent.clone());
        self.reported(
            "spawn_node",
            &label,
            Ok(Json(SpawnResult { node, watch_with })),
        )
        .await
    }

    #[tool(
        name = "peek_node",
        description = "Show what is currently on a tmux node's screen without sending it \
                       anything. Use it to check whether a spawned agent is still working or has \
                       finished."
    )]
    async fn peek_node(
        &self,
        Parameters(args): Parameters<PeekNodeArgs>,
    ) -> Result<Json<PeekResult>, ErrorData> {
        let data = client::call_as(&self.identity, &Request::List)
            .await
            .map_err(hub_error)?;
        let nodes: Vec<Node> = from_value(data)?;
        let pane = nodes
            .iter()
            .find(|n| n.id == args.node)
            .and_then(|n| n.tmux_pane.clone())
            .ok_or_else(|| {
                ErrorData::invalid_params(
                    format!("`{}` is not a live tmux node; see list_nodes", args.node),
                    None,
                )
            })?;
        let screen = tmux::capture(&pane, args.lines.unwrap_or(60))
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        let node = args.node.clone();
        self.reported(
            "peek_node",
            &node,
            Ok(Json(PeekResult {
                node: args.node,
                screen,
            })),
        )
        .await
    }

    #[tool(
        name = "list_agents",
        description = "List the coding agents this mesh can reach (claude, codex, opencode, \
                       gemini, grok). Call this first to see which agents are installed and \
                       whether their sessions can be resumed. Returns one entry per agent."
    )]
    async fn list_agents(&self) -> Result<Json<AgentList>, ErrorData> {
        let listed = Json(AgentList {
            agents: self
                .agents
                .iter()
                .map(|(agent, caps)| AgentInfo {
                    agent: agent.to_string(),
                    installed: crate::mesh::is_installed(&self.config, agent),
                    can_resume: caps.resume,
                    reports_cost: caps.reports_cost,
                })
                .collect(),
        });
        self.reported("list_agents", "", Ok(listed)).await
    }

    #[tool(
        name = "open_session",
        description = "Start a new conversation with another agent, rooted at a working \
                       directory. Returns a session handle to pass to ask_agent. The agent \
                       process starts on the first ask_agent call, not here."
    )]
    async fn open_session(
        &self,
        Parameters(args): Parameters<OpenSessionArgs>,
    ) -> Result<Json<SessionOpened>, ErrorData> {
        let from = client::register(&self.identity).await.map_err(hub_error)?;
        let agent = args.agent.clone();
        let data = client::call(&Request::OpenSession {
            agent: args.agent,
            cwd: absolute(&args.cwd),
            from,
        })
        .await
        .map_err(hub_error)?;
        self.reported("open_session", &agent, Ok(Json(from_value(data)?)))
            .await
    }

    #[tool(
        name = "attach_session",
        description = "Join a conversation that already exists inside an agent, using that \
                       agent's own session id. Returns a session handle plus the conversation \
                       so far, so you can read what was already discussed before continuing it. \
                       Use list_sessions with discover_in to find ids."
    )]
    async fn attach_session(
        &self,
        Parameters(args): Parameters<AttachSessionArgs>,
    ) -> Result<Json<SessionAttached>, ErrorData> {
        let from = client::register(&self.identity).await.map_err(hub_error)?;
        let data = client::call(&Request::AttachSession {
            agent: args.agent,
            session_id: args.session_id,
            cwd: absolute(&args.cwd),
            from,
        })
        .await
        .map_err(hub_error)?;
        let transcript: Transcript = from_value(data["transcript"].clone())?;
        let agent = data["agent"].as_str().unwrap_or_default().to_owned();
        self.reported(
            "attach_session",
            &agent,
            Ok(Json(SessionAttached {
                session: data["session"].as_str().unwrap_or_default().to_owned(),
                agent: agent.clone(),
                turns: to_turns(&transcript, None),
            })),
        )
        .await
    }

    #[tool(
        name = "ask_agent",
        description = "Send a prompt into another agent's session and wait for its reply. This \
                       is how you consult a peer: the target agent answers with its own model \
                       and its own conversation context intact. Returns the reply, token usage, \
                       and a `via` chain to pass along if the answer leads you to ask yet \
                       another agent."
    )]
    async fn ask_agent(
        &self,
        Parameters(args): Parameters<AskArgs>,
    ) -> Result<Json<AskResult>, ErrorData> {
        let data = client::call(&Request::Ask {
            session: args.session,
            prompt: args.prompt,
            via: args.via,
        })
        .await
        .map_err(hub_error)?;
        let reply: Reply = from_value(data["reply"].clone())?;
        let agent = data["agent"].as_str().unwrap_or_default().to_owned();
        self.reported(
            "ask_agent",
            &agent,
            Ok(Json(AskResult {
                reply: reply.text,
                agent: agent.clone(),
                input_tokens: reply.usage.input_tokens,
                output_tokens: reply.usage.output_tokens,
                cost_usd: reply.cost.map(|c| c.as_usd()),
                via: from_value(data["via"].clone())?,
            })),
        )
        .await
    }

    #[tool(
        name = "read_session",
        description = "Read another agent's conversation without prompting it. Use this to see \
                       what a peer has already done or concluded before deciding what to ask."
    )]
    async fn read_session(
        &self,
        Parameters(args): Parameters<ReadSessionArgs>,
    ) -> Result<Json<TranscriptResult>, ErrorData> {
        let data = client::call(&Request::ReadSession {
            session: args.session,
        })
        .await
        .map_err(hub_error)?;
        let transcript: Transcript = from_value(data["transcript"].clone())?;
        let agent = data["agent"].as_str().unwrap_or_default().to_owned();
        self.reported(
            "read_session",
            &agent,
            Ok(Json(TranscriptResult {
                agent: agent.clone(),
                turns: to_turns(&transcript, args.last),
            })),
        )
        .await
    }

    #[tool(
        name = "get_usage",
        description = "Report tokens and cost spent per agent since the mesh hub started, across \
                       every agent using it. Use it to see what a relay actually cost. A null \
                       cost_usd means the agent does not report spend, not that it was free."
    )]
    async fn get_usage(&self) -> Result<Json<UsageReport>, ErrorData> {
        let data = client::call(&Request::Usage).await.map_err(hub_error)?;
        self.reported(
            "get_usage",
            "",
            Ok(Json(UsageReport {
                usage: from_value(data)?,
            })),
        )
        .await
    }

    #[tool(
        name = "list_sessions",
        description = "List conversations the mesh knows about. Set discover_in to a directory \
                       to also ask an agent which sessions it has of its own, including ones \
                       started outside the mesh."
    )]
    async fn list_sessions(
        &self,
        Parameters(args): Parameters<ListSessionsArgs>,
    ) -> Result<Json<SessionList>, ErrorData> {
        let data = client::call(&Request::ListSessions {
            agent: args.agent.clone(),
            discover_in: args.discover_in.as_deref().map(absolute),
        })
        .await
        .map_err(hub_error)?;
        let known: Vec<SessionEntry> = from_value(data["known"].clone())?;
        let found: Vec<String> = from_value(data["discovered"].clone())?;
        let mut listed: Vec<SessionInfo> = known
            .iter()
            .map(|entry| SessionInfo {
                session: entry.session.to_string(),
                agent: entry.agent.to_string(),
                cwd: entry.cwd.display().to_string(),
                state: state_name(&entry.state),
                agent_session_id: entry.state.vendor().map(VendorSessionId::to_string),
            })
            .collect();

        // Discovery needs a specific agent to ask, since ids are per-agent.
        if let (Some(cwd), Some(agent)) = (args.discover_in.as_deref(), args.agent.as_deref()) {
            let already: Vec<_> = known
                .iter()
                .filter_map(|e| e.state.vendor().map(VendorSessionId::to_string))
                .collect();
            listed.extend(
                found
                    .into_iter()
                    .filter(|v| !already.contains(v))
                    .map(|vendor| SessionInfo {
                        session: String::new(),
                        agent: agent.to_owned(),
                        cwd: cwd.to_owned(),
                        state: "unattached".to_owned(),
                        agent_session_id: Some(vendor),
                    }),
            );
        }

        let label = args.agent.clone().unwrap_or_default();
        self.reported(
            "list_sessions",
            &label,
            Ok(Json(SessionList { sessions: listed })),
        )
        .await
    }
}

fn hub_error(err: HubError) -> ErrorData {
    match err {
        // The hub refused on the merits (unknown node, loop guard, cap): the caller can fix it by
        // asking differently.
        HubError::Refused(message) => ErrorData::invalid_params(message, None),
        HubError::Internal(message) => ErrorData::internal_error(message, None),
        other => ErrorData::internal_error(other.to_string(), None),
    }
}

/// The hub runs in its own directory, so a relative cwd must be resolved against this client's
/// before it is sent, or it would land somewhere else entirely.
fn absolute(cwd: &str) -> String {
    let path = PathBuf::from(cwd);
    if path.is_absolute() {
        return cwd.to_owned();
    }
    std::env::current_dir()
        .map(|here| here.join(path).display().to_string())
        .unwrap_or_else(|_| cwd.to_owned())
}

struct BoardLogin {
    api: String,
    token: String,
    account_id: String,
    machine: String,
    node: String,
    agent: String,
    home: PathBuf,
}

impl BoardLogin {
    fn link(&self) -> session::Link<'_> {
        session::Link {
            api_base: &self.api,
            token: &self.token,
            account_id: &self.account_id,
            machine_id: &self.machine,
            node: &self.node,
            agent: &self.agent,
            home: &self.home,
        }
    }
}

impl MeshServer {
    async fn reported<T>(
        &self,
        tool: &str,
        args: &str,
        result: Result<T, ErrorData>,
    ) -> Result<T, ErrorData> {
        let (ok, error) = match &result {
            Ok(_) => (true, String::new()),
            Err(err) => {
                let text = format!("{err:?}");
                (false, text.chars().take(180).collect())
            }
        };
        if let Ok(login) = board_login(&self.identity) {
            // Not awaited: most tools only need this machine, and must not wait on a relay that is
            // slow or gone.
            let (tool, args) = (tool.to_owned(), args.to_owned());
            tokio::spawn(async move {
                session::trace(&login.link(), &tool, &args, ok, &error).await;
            });
        }
        result
    }
}

fn board_login(identity: &Identity) -> Result<BoardLogin, ErrorData> {
    let creds = mesh_pro::Store::from_env()
        .load()
        .ok_or_else(|| ErrorData::invalid_params("not logged in", None))?;
    let machine = std::fs::read_to_string(crate::hub::home_dir().join("machine-id"))
        .ok()
        .map(|text| text.trim().to_owned())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "local".to_owned());
    let (fallback, agent) = match identity.node.as_ref() {
        Some(node) => {
            let name = node
                .name
                .clone()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| node.agent.clone());
            (name, node.agent.clone())
        }
        None => ("codex".to_owned(), "codex".to_owned()),
    };
    let node = std::env::var("AGENT_MESH_NAME")
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .unwrap_or(fallback);
    Ok(BoardLogin {
        api: creds.api_base,
        token: creds.token,
        account_id: creds.account_id,
        machine,
        node,
        agent,
        home: crate::hub::home_dir(),
    })
}

fn board_err(err: String) -> ErrorData {
    ErrorData::internal_error(err, None)
}

fn from_value<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, ErrorData> {
    serde_json::from_value(value).map_err(|e| ErrorData::internal_error(e.to_string(), None))
}

fn state_name(state: &mesh_core::SessionState) -> String {
    match state {
        mesh_core::SessionState::NotStarted => "not_started",
        mesh_core::SessionState::Live { .. } => "live",
        mesh_core::SessionState::Detached { .. } => "detached",
    }
    .to_owned()
}

fn to_turns(transcript: &mesh_core::Transcript, last: Option<usize>) -> Vec<TurnInfo> {
    let turns = &transcript.turns;
    let start = last.map_or(0, |n| turns.len().saturating_sub(n));
    turns[start..]
        .iter()
        .map(|t| TurnInfo {
            speaker: match t.speaker {
                Speaker::User => "user",
                Speaker::Agent => "agent",
                Speaker::AgentThought => "agent_thought",
            }
            .to_owned(),
            text: t.text.clone(),
        })
        .collect()
}

/// Map a mesh failure onto MCP's error shape. The hub uses the same classification when it sends
/// a failure back over the socket.
#[cfg(test)]
fn to_mcp_error(err: crate::mesh::MeshError) -> ErrorData {
    if err.is_callers_fault() {
        ErrorData::invalid_params(err.to_string(), None)
    } else {
        ErrorData::internal_error(err.to_string(), None)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::mesh::MeshError;
    use mesh_core::Turn;

    fn transcript() -> Transcript {
        Transcript::from_turns([
            Turn {
                speaker: Speaker::User,
                text: "one".to_owned(),
            },
            Turn {
                speaker: Speaker::Agent,
                text: "two".to_owned(),
            },
            Turn {
                speaker: Speaker::User,
                text: "three".to_owned(),
            },
        ])
    }

    #[test]
    fn last_n_returns_the_most_recent_turns() {
        let turns = to_turns(&transcript(), Some(2));
        assert_eq!(
            turns.iter().map(|t| t.text.as_str()).collect::<Vec<_>>(),
            vec!["two", "three"],
            "`last` must take from the end, not the start"
        );
    }

    /// Asking for more turns than exist must not panic on an out-of-range slice.
    #[test]
    fn last_larger_than_transcript_is_safe() {
        assert_eq!(to_turns(&transcript(), Some(99)).len(), 3);
        assert_eq!(to_turns(&Transcript::default(), Some(5)).len(), 0);
    }

    #[test]
    fn omitting_last_returns_everything() {
        assert_eq!(to_turns(&transcript(), None).len(), 3);
    }

    #[test]
    fn speaker_names_are_stable_for_agents_to_match_on() {
        let t = Transcript::from_turns([Turn {
            speaker: Speaker::AgentThought,
            text: "hmm".to_owned(),
        }]);
        assert_eq!(to_turns(&t, None)[0].speaker, "agent_thought");
    }

    /// A refused loop is the caller's mistake, so it must surface as invalid params rather than an
    /// internal error the agent cannot act on.
    #[test]
    fn ask_refused_maps_to_invalid_params() {
        let err = to_mcp_error(MeshError::AskRefused {
            reason: "would loop".to_owned(),
        });
        assert_eq!(err.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    }

    #[test]
    fn unknown_agent_maps_to_invalid_params() {
        let err = to_mcp_error(MeshError::UnknownAgent {
            requested: "x".to_owned(),
            available: "y".to_owned(),
        });
        assert_eq!(err.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    }

    /// A timeout is not something the caller can fix by changing arguments.
    #[test]
    fn timeout_maps_to_internal_error() {
        let err = to_mcp_error(MeshError::Transport(mesh_core::TransportError::Timeout {
            agent: AgentId::new("codex"),
            seconds: 30,
        }));
        assert_eq!(err.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
    }

    #[test]
    fn error_messages_name_the_agent_or_reason() {
        let err = to_mcp_error(MeshError::UnknownAgent {
            requested: "ghost".to_owned(),
            available: "claude, codex".to_owned(),
        });
        let text = err.message.to_string();
        assert!(
            text.contains("ghost") && text.contains("claude"),
            "got: {text}"
        );
    }
}

#[cfg(test)]
mod schema_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    /// MCP requires every tool's `outputSchema` to have an object at its root. rmcp only discovers
    /// a violation when the tool is first listed at runtime, where it surfaces as a panic inside
    /// the serving task rather than a build failure, so assert it here instead.
    #[test]
    fn every_tool_output_schema_has_an_object_root() {
        let router = MeshServer::tool_router();

        let tools = router.list_all();
        assert!(!tools.is_empty(), "the router must expose tools");

        for tool in tools {
            let schema = tool
                .output_schema
                .as_ref()
                .unwrap_or_else(|| panic!("{} has no output schema", tool.name));
            let root = schema
                .get("type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("<missing>");
            assert_eq!(
                root, "object",
                "tool `{}` returns a root `{root}`; MCP requires an object, so wrap it in a struct",
                tool.name
            );
        }
    }

    /// The tool names agents are told to call must stay stable; renaming one silently breaks every
    /// agent configured against it.
    #[test]
    fn exposes_the_documented_tool_surface() {
        let names: Vec<String> = MeshServer::tool_router()
            .list_all()
            .into_iter()
            .map(|t| t.name.to_string())
            .collect();

        for expected in [
            "list_agents",
            "open_session",
            "attach_session",
            "ask_agent",
            "read_session",
            "list_sessions",
            "list_nodes",
            "send_message",
            "check_inbox",
            "peer_list",
            "session_start",
            "session_join",
            "session_status",
            "task_list",
            "task_get",
            "task_add",
            "task_claim",
            "task_update",
            "task_note",
            "spawn_node",
            "peek_node",
            "kill_node",
        ] {
            assert!(
                names.contains(&expected.to_owned()),
                "missing tool {expected}"
            );
        }
    }

    /// An agent picks a tool from its description alone, so an empty one makes the tool unusable.
    #[test]
    fn peer_address_is_node_at_email_and_idle_when_stale() {
        let peer = peer_info(
            mesh_pro::PeerNode {
                machine_id: "box".into(),
                id: "codex-cea03467".into(),
                name: Some("cx-box".into()),
                agent: "codex".into(),
                email: Some("box@example.com".into()),
                last_seen: 1,
            },
            100,
        );
        assert_eq!(peer.address, "cx-box@box@example.com");
        assert_eq!(peer.presence, "idle");
        assert_eq!(peer.machine_id, "box");
    }

    #[test]
    fn every_tool_has_a_description() {
        for tool in MeshServer::tool_router().list_all() {
            let described = tool.description.as_deref().unwrap_or("");
            assert!(
                described.len() > 30,
                "tool `{}` needs a description an agent can act on",
                tool.name
            );
        }
    }
}
