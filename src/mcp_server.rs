use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::mcp_client::DmcpClient;
use crate::orchestrator::{Emission, Orchestrator};
use crate::task::{PreparedTask, TaskDef, TimerDef};
use crate::tool_meta::ToolMeta;

// --- JSON-RPC types ---

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Serialize)]
struct JsonRpcResponse {
    jsonrpc: String,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
struct JsonRpcError {
    code: i64,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

impl JsonRpcResponse {
    fn success(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(result),
            error: None,
        }
    }

    fn error(id: Value, code: i64, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        }
    }
}

// --- MCP protocol constants ---

const MCP_VERSION: &str = "2024-11-05";
const SERVER_NAME: &str = "dispatch";
const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

// --- Tool definitions ---

fn tool_definitions() -> Value {
    json!([
        {
            "name": "dispatch",
            "description": "Dispatch a list of tasks for concurrent execution via MCP servers. Each task specifies a server, tool, parameters, and optional settings. Blocks until any task signals (EXIT, REMIND, or KILL), then returns the signal window. The LLM receives each task's output as it arrives and can loop back with 'wait' for remaining tasks. Strategy is prepended to every wakeup response if set.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tasks": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "server": { "type": "string", "description": "MCP server ID (as known to dmcp)" },
                                "tool": { "type": "string", "description": "Tool name on the server" },
                                "params": { "type": "object", "description": "Parameters to pass to the tool" },
                                "remind_after": { "type": "integer", "description": "Seconds between reminders while this task runs. Set 0 to opt out of reminders entirely. An explicit value always wins. Omit it to express no preference: a tool whose manifest marks it 'blocking' (it can park indefinitely awaiting input, so a task with no reminder would never wake you) then gets the interval its manifest suggests, or 30s if it suggests none — announced in that task's INIT signal and reported as 'auto_remind_after' by status. For every other tool, omitting still means no reminder." },
                                "fire_wake": {
                                    "type": "boolean",
                                    "description": "Default: true. Set to false for fire-and-forget background tasks — suppresses per-task wakeup so the LLM is only woken when all fire_wake=false tasks complete together or a reminder fires."
                                },
                                "defer_output": {
                                    "type": "boolean",
                                    "description": "If true, store output out-of-band and show only '[hash=h] 200 (deferred)' in the EXIT signal. Use for large payloads to keep the signal window compact. Default: false (output inlined as '[hash=h] 200 <h>output</h>')."
                                },
                                "stateful": {
                                    "type": "boolean",
                                    "description": "Default: false. Set true for servers that hold state in-process across calls (browser, REPL, DB connection). When the dispatch call also carries a top-level session_id, this task runs through a persistent dmcp session (--session), reusing one live server for the whole goal instead of a fresh one-shot process; the session is torn down when the goal settles or its tasks are killed. Ignored (one-shot, unchanged) when no session_id is provided."
                                }
                            },
                            "required": ["server", "tool"]
                        },
                        "description": "List of tasks to dispatch concurrently"
                    },
                    "strategy": {
                        "type": "string",
                        "description": "Current goal state and workflow plan. Stored in the orchestrator and prepended to every LLM wakeup response for this session. Update it on each dispatch call to keep context across wakeup cycles."
                    },
                    "session_id": {
                        "type": "string",
                        "description": "Optional session identifier (e.g. the goal ID from the orchestrating LLM). When provided, the signal window returned on each wakeup is filtered to only show signals for PIDs belonging to this session — preventing historical entries from earlier goals from polluting the LLM context."
                    }
                },
                "required": ["tasks"]
            }
        },
        {
            "name": "kill",
            "description": "Terminate running tasks by PID.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pids": {
                        "type": "array",
                        "items": { "type": "integer" },
                        "description": "PIDs of tasks to kill"
                    }
                },
                "required": ["pids"]
            }
        },
        {
            "name": "wait",
            "description": "Acknowledge a reminder and let the task continue running. A new reminder will fire after the same interval. After acknowledging, blocks until the next event (task completion or reminder).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pids": {
                        "type": "array",
                        "items": { "type": "integer" },
                        "description": "PIDs of tasks to continue waiting on"
                    }
                },
                "required": ["pids"]
            }
        },
        {
            "name": "status",
            "description": "Get current state of all active tasks. Pass 'tail': n to additionally get, per running task, the latest n characters of its live stderr (clamped to the retained 64 KiB), wrapped in a provenance boundary like EXIT output.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tail": {
                        "type": "integer",
                        "description": "If set, each running task also carries 'tail' — the latest N characters of its live stderr as '[hash=h] <h>…</h>' — and 'tail_hash'. Omit for the plain status view. A task also carries 'auto_remind_after' when dispatch armed a reminder the caller did not ask for (a 'blocking' tool)."
                    }
                }
            }
        },
        {
            "name": "log",
            "description": "Get the signal window (last N entries). structuredContent.entries holds the same entries as JSON, shaped like a pushed signal (timestamp, pid, kind, message, and payload/nonce when set); an EXIT held for a fire_wake=false batch, not yet pushed, also carries held: true.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "count": {
                        "type": "integer",
                        "description": "Number of entries to return (default: 20)"
                    }
                }
            }
        },
        {
            "name": "get_output",
            "description": "Retrieve the full output from one or more completed MCP tasks. By default, output is already inlined in the EXIT signal as '[hash=h] 200 <h>output</h>' — use this tool to re-read output, or to retrieve output from tasks that used defer_output: true (those show only '[hash=h] 200 (deferred)' in the signal window). Failed tasks (500) have no stored output; check the signal log for error details.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pids": {
                        "type": "array",
                        "items": { "type": "integer" },
                        "description": "PIDs of completed tasks to retrieve output for. Multiple PIDs can be fetched in one call."
                    }
                },
                "required": ["pids"]
            }
        },
        {
            "name": "timer",
            "description": "Set a one-shot timer. Fires a REMIND signal after the specified duration, then exits. No MCP server involved — pure delay. Use for goal deferral, scheduled re-checks, or any timed reminder. Killable via the kill tool.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "label": {
                        "type": "string",
                        "description": "Human-readable label for the timer (appears in signals and status)"
                    },
                    "duration": {
                        "type": "integer",
                        "description": "Seconds until the REMIND signal fires"
                    },
                    "metadata": {
                        "type": "object",
                        "description": "Arbitrary key-value data passed through to the REMIND signal (opaque to dispatch)"
                    }
                },
                "required": ["label", "duration"]
            }
        },
        {
            "name": "browse_servers",
            "description": "Search the MCP server registry using a vector (embedding). Returns the top-k most similar servers above the minimum score threshold.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "vector": {
                        "type": "array",
                        "items": { "type": "number" },
                        "description": "Query embedding vector"
                    },
                    "top_k": {
                        "type": "integer",
                        "description": "Maximum number of results to return"
                    },
                    "min_score": {
                        "type": "number",
                        "description": "Minimum similarity score threshold (0.0–1.0)"
                    }
                },
                "required": ["vector", "top_k", "min_score"]
            }
        },
        {
            "name": "browse_servers_batch",
            "description": "Search the MCP server registry with multiple vectors in a single call. Returns results grouped by input vector index. Use when dispatching a plan with multiple sub-tasks that each need server discovery.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "vectors": {
                        "type": "array",
                        "items": {
                            "type": "array",
                            "items": { "type": "number" }
                        },
                        "description": "Array of query embedding vectors"
                    },
                    "top_k": {
                        "type": "integer",
                        "description": "Maximum number of results per vector"
                    },
                    "min_score": {
                        "type": "number",
                        "description": "Minimum similarity score threshold (0.0–1.0)"
                    }
                },
                "required": ["vectors", "top_k", "min_score"]
            }
        },
        {
            "name": "server_count",
            "description": "Get the number of MCP servers visible in the registry. Use this to decide whether to use vector or keyword search.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "embedding_spec",
            "description": "Get the embedding model specification used by the registry (model name, version, dimensions). Use this to produce vectors compatible with the registry's index.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "sync_index",
            "description": "Refresh the local vector index from the registry. Run this before vector searches when the index may be stale.",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "index_server",
            "description": "Add a non-approved server to the local vector index so it can be found via vector search.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "server_id": {
                        "type": "string",
                        "description": "ID of the server to index"
                    },
                    "server": {
                        "type": "array",
                        "items": { "type": "number" },
                        "description": "Server-level embedding vector"
                    },
                    "tools": {
                        "type": "object",
                        "additionalProperties": {
                            "type": "array",
                            "items": { "type": "number" }
                        },
                        "description": "Optional per-tool embedding vectors, keyed by tool name"
                    }
                },
                "required": ["server_id", "server"]
            }
        }
    ])
}

// --- Server ---

pub async fn serve() -> io::Result<()> {
    let orchestrator = Arc::new(Mutex::new(Orchestrator::new()));
    let wake = orchestrator.lock().await.wake_handle();

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let reader = BufReader::new(stdin);
    let mut lines = reader.lines();

    // The loop selects between two sources: incoming JSON-RPC requests on
    // stdin, and the wake notification raised when a background task result or
    // reminder is ready. Requests are answered as before; wakes drain the
    // completed signals and PUSH them to the client as JSON-RPC notifications,
    // so the LLM is woken on task completion without polling (#26). Because
    // this is a single task, stdout writes never interleave.
    loop {
        tokio::select! {
            line_res = lines.next_line() => {
                match line_res {
                    Ok(Some(line)) => {
                        let line = line.trim();
                        if line.is_empty() {
                            continue;
                        }
                        if let Some(response) =
                            handle_line(line, &orchestrator).await
                        {
                            write_response(&mut stdout, &response).await?;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        warn!("stdin read error: {}", e);
                        break;
                    }
                }
            }
            _ = wake.notified() => {
                let emissions = {
                    let mut orch = orchestrator.lock().await;
                    orch.drain_emittable()
                };
                for emission in &emissions {
                    match emission {
                        // fire_wake=true / reminders: one signal per notification.
                        Emission::Single(sig) => {
                            emit_signal_notification(&mut stdout, sig).await?;
                        }
                        // fire_wake=false settle-flush: merged group, one batch
                        // notification -> one ROOT turn on the daemon side (#28).
                        Emission::Batch(sigs) => {
                            emit_batch_notification(&mut stdout, sigs).await?;
                        }
                    }
                }
            }
        }
    }

    orchestrator.lock().await.shutdown();
    Ok(())
}

/// Parse and dispatch a single JSON-RPC line. Returns the response to write,
/// or `None` for notifications and unknown-method notifications that must not
/// be answered.
async fn handle_line(
    line: &str,
    orchestrator: &Arc<Mutex<Orchestrator>>,
) -> Option<JsonRpcResponse> {
    let request: JsonRpcRequest = match serde_json::from_str(line) {
        Ok(r) => r,
        Err(e) => {
            warn!("JSON-RPC parse error: {}", e);
            return Some(JsonRpcResponse::error(
                Value::Null,
                -32700,
                format!("Parse error: {}", e),
            ));
        }
    };

    let _ = &request.jsonrpc;

    let id = request.id.clone().unwrap_or(Value::Null);
    debug!(method = %request.method, "received JSON-RPC request");

    let response = match request.method.as_str() {
        "initialize" => {
            info!("client initializing");
            handle_initialize(id)
        }

        "notifications/initialized" => {
            info!("client initialized");
            return None;
        }

        "tools/list" => handle_tools_list(id),

        "tools/call" => handle_tools_call(id, request.params, Arc::clone(orchestrator)).await,

        "ping" => JsonRpcResponse::success(id, json!({})),

        _ => {
            // Unknown notifications (no id) get no response; unknown requests
            // get a method-not-found error.
            request.id.as_ref()?;
            warn!(method = %request.method, "unknown method");
            JsonRpcResponse::error(id, -32601, "Method not found")
        }
    };

    Some(response)
}

/// Push a signal to the client as an MCP logging notification
/// (`notifications/message`). The `logger` field tags it as a dispatch signal
/// so the daemon's logging handler can distinguish it from other logging, and
/// `data` carries the raw signal (kind/message/pid/timestamp/nonce) for the
/// daemon to normalize and enqueue (#26).
async fn emit_signal_notification(
    stdout: &mut io::Stdout,
    signal: &crate::signal::SignalEntry,
) -> io::Result<()> {
    let notification = json!({
        "jsonrpc": "2.0",
        "method": "notifications/message",
        "params": {
            "level": "info",
            "logger": "dispatch.signal",
            "data": signal,
        }
    });
    let json = serde_json::to_string(&notification).unwrap();
    stdout.write_all(json.as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;
    Ok(())
}

/// Push a merged fire_wake=false group as a single batch notification: same
/// `dispatch.signal` logging notification, but `data` is the LIST of held
/// signals so the daemon runs the whole group as one ROOT turn (#28). The
/// individual-signal path (above) stays a single dict, so the default
/// fire_wake=true wire format is unchanged.
async fn emit_batch_notification(
    stdout: &mut io::Stdout,
    signals: &[crate::signal::SignalEntry],
) -> io::Result<()> {
    let notification = json!({
        "jsonrpc": "2.0",
        "method": "notifications/message",
        "params": {
            "level": "info",
            "logger": "dispatch.signal",
            "data": signals,
        }
    });
    let json = serde_json::to_string(&notification).unwrap();
    stdout.write_all(json.as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;
    Ok(())
}

fn handle_initialize(id: Value) -> JsonRpcResponse {
    JsonRpcResponse::success(
        id,
        json!({
            "protocolVersion": MCP_VERSION,
            "capabilities": {
                "tools": {}
            },
            "serverInfo": {
                "name": SERVER_NAME,
                "version": SERVER_VERSION
            }
        }),
    )
}

fn handle_tools_list(id: Value) -> JsonRpcResponse {
    JsonRpcResponse::success(
        id,
        json!({
            "tools": tool_definitions()
        }),
    )
}

async fn handle_tools_call(
    id: Value,
    params: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let arguments = params.get("arguments").cloned().unwrap_or(json!({}));

    info!(tool = tool_name, "tools/call");
    match tool_name {
        "dispatch" => handle_dispatch(id, arguments, orchestrator).await,
        "kill" => handle_kill(id, arguments, orchestrator).await,
        "wait" => handle_wait(id, arguments, orchestrator).await,
        "status" => handle_status(id, arguments, orchestrator).await,
        "log" => handle_log(id, arguments, orchestrator).await,
        "get_output" => handle_get_output(id, arguments, orchestrator).await,
        "timer" => handle_timer(id, arguments, orchestrator).await,
        "browse_servers" => handle_browse_servers(id, arguments).await,
        "browse_servers_batch" => handle_browse_servers_batch(id, arguments).await,
        "server_count" => handle_server_count(id).await,
        "embedding_spec" => handle_embedding_spec(id).await,
        "sync_index" => handle_sync_index(id).await,
        "index_server" => handle_index_server(id, arguments).await,
        _ => {
            warn!(tool = tool_name, "unknown tool called");
            JsonRpcResponse::error(id, -32602, format!("Unknown tool: {}", tool_name))
        }
    }
}

/// Read the manifests of the given servers concurrently, keyed by server id.
/// A server whose manifest cannot be read is simply absent from the map: no
/// metadata means today's behavior, so a missing dmcp or an uninstalled server
/// must never fail a dispatch.
async fn fetch_manifests(servers: Vec<String>) -> std::collections::HashMap<String, Value> {
    let reads: Vec<_> = servers
        .into_iter()
        .map(|server| {
            tokio::spawn(async move {
                match DmcpClient::server_manifest(&server).await {
                    Ok(manifest) => Some((server, manifest)),
                    Err(e) => {
                        debug!(server = %server, error = %e, "no manifest for server; dispatching without tool metadata");
                        None
                    }
                }
            })
        })
        .collect();

    let mut manifests = std::collections::HashMap::new();
    for read in reads {
        if let Ok(Some((server, manifest))) = read.await {
            manifests.insert(server, manifest);
        }
    }
    manifests
}

/// Pair each task with what its tool's manifest declares (#38).
///
/// Only tasks that supplied no `remind_after` are looked up: an explicit
/// interval — including the `0` opt-out — wins outright, so the manifest could
/// not change the outcome and dispatch should not pay a subprocess for it. Each
/// distinct server is read once, and all reads run concurrently, so a batch
/// costs one manifest round trip rather than one per task.
async fn prepare_tasks(defs: Vec<TaskDef>) -> Vec<PreparedTask> {
    let mut wanted: Vec<String> = defs
        .iter()
        .filter(|d| d.remind_after.is_none())
        .map(|d| d.server.clone())
        .collect();
    wanted.sort();
    wanted.dedup();

    if wanted.is_empty() {
        return defs.into_iter().map(PreparedTask::bare).collect();
    }

    let manifests = fetch_manifests(wanted).await;
    defs.into_iter()
        .map(|def| {
            if def.remind_after.is_some() {
                return PreparedTask::bare(def);
            }
            let tool_meta = manifests
                .get(&def.server)
                .and_then(|m| ToolMeta::from_manifest(m, &def.tool));
            PreparedTask { def, tool_meta }
        })
        .collect()
}

async fn handle_dispatch(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let tasks: Vec<TaskDef> = match arguments.get("tasks") {
        Some(tasks_val) => match serde_json::from_value(tasks_val.clone()) {
            Ok(t) => t,
            Err(e) => {
                return JsonRpcResponse::error(id, -32602, format!("Invalid tasks: {}", e));
            }
        },
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing 'tasks' parameter");
        }
    };

    if tasks.is_empty() {
        return JsonRpcResponse::error(id, -32602, "Empty task list");
    }

    let strategy = arguments
        .get("strategy")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let session_id = arguments
        .get("session_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    // Manifest reads happen BEFORE the lock is taken: they are local dmcp
    // calls, but they are still awaits, and the orchestrator lock is never held
    // across one.
    let prepared = prepare_tasks(tasks).await;

    // Fire-and-return: dispatch synchronously enqueues INIT signals, then we
    // render the current window and return immediately. We do NOT block on
    // wait_for_event — the daemon captures INIT from this return and is woken
    // for later EXIT/REMIND signals by the pushed notifications (#22, #26). The
    // lock is held only across synchronous calls, never across an await, so a
    // concurrent kill/status/log is instantly serviceable, and we must not
    // drain here — the serve loop's wake path drains and pushes completions.
    let mut orch = orchestrator.lock().await;
    let pids = orch.dispatch(prepared, strategy, session_id);
    let window = orch.wakeup_context();
    drop(orch);

    JsonRpcResponse::success(
        id,
        json!({
            "content": [{
                "type": "text",
                "text": window
            }],
            "structuredContent": {"pids": pids}
        }),
    )
}

async fn handle_kill(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let pids: Vec<u64> = match arguments.get("pids") {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(p) => p,
            Err(e) => {
                return JsonRpcResponse::error(id, -32602, format!("Invalid pids: {}", e));
            }
        },
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing 'pids' parameter");
        }
    };

    let mut orch = orchestrator.lock().await;
    match orch.kill(&pids) {
        Ok(killed) => {
            let window = orch.log_text(20);
            JsonRpcResponse::success(
                id,
                json!({
                    "content": [{
                        "type": "text",
                        "text": window
                    }],
                    "killed": killed
                }),
            )
        }
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

async fn handle_wait(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let pids: Vec<u64> = match arguments.get("pids") {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(p) => p,
            Err(e) => {
                return JsonRpcResponse::error(id, -32602, format!("Invalid pids: {}", e));
            }
        },
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing 'pids' parameter");
        }
    };

    {
        let mut orch = orchestrator.lock().await;
        if let Err(e) = orch.wait(&pids) {
            return JsonRpcResponse::error(id, -32000, e.to_string());
        }
    }

    // `wait` deliberately blocks until the next event: the LLM (via the daemon's
    // `wait` action) asks to block until these PIDs complete, and the caller
    // consumes the returned EXIT signals. Unlike `dispatch`/`timer` this is an
    // intentional block, not incidental contention; making it fire-and-return
    // requires the coordinated daemon change tracked in #22 (consume completion
    // from the poller/queue instead of this return).
    let signal_window = orchestrator.lock().await.wait_for_event().await;

    match signal_window {
        Ok(window) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{
                    "type": "text",
                    "text": window
                }],
                "waited": pids
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, format!("Dispatch error: {}", e)),
    }
}

async fn handle_status(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let tail = arguments
        .get("tail")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize);

    // No draining here: the serve loop's wake path (drain_emittable) is the sole
    // drainer so completions can be pushed. We report the current window (#26).
    let orch = orchestrator.lock().await;
    let statuses = match tail {
        // Absent keeps the response byte-identical to the tail-less status.
        None => orch.status(),
        Some(n) => orch.status_with_tail(n),
    };
    JsonRpcResponse::success(
        id,
        json!({
            "content": [{
                "type": "text",
                "text": serde_json::to_string_pretty(&statuses).unwrap_or_default()
            }],
            "tasks": statuses
        }),
    )
}

async fn handle_log(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let count = arguments
        .get("count")
        .and_then(|v| v.as_u64())
        .unwrap_or(20) as usize;

    let orch = orchestrator.lock().await;
    let window_text = orch.log_text(count);
    let window_json = orch.log_json(count);

    // The entries go in structuredContent: a key outside the tool-result
    // schema is dropped by MCP clients, so the daemon only ever got the text.
    JsonRpcResponse::success(
        id,
        json!({
            "content": [{
                "type": "text",
                "text": window_text
            }],
            "structuredContent": {"entries": window_json}
        }),
    )
}

async fn handle_get_output(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let pids: Vec<u64> = match arguments.get("pids") {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(p) => p,
            Err(e) => {
                return JsonRpcResponse::error(id, -32602, format!("Invalid pids: {}", e));
            }
        },
        None => return JsonRpcResponse::error(id, -32602, "Missing 'pids' parameter"),
    };

    if pids.is_empty() {
        return JsonRpcResponse::error(id, -32602, "Empty pids list");
    }

    // Output is stored by drain_emittable before the EXIT is pushed, so by the
    // time the LLM asks for it here it is already present — no drain needed (#26).
    let orch = orchestrator.lock().await;
    let mut text_parts: Vec<String> = Vec::new();
    let mut outputs_map = serde_json::Map::new();

    for &pid in &pids {
        match orch.get_output(pid) {
            Some(out) => {
                let header = match orch.get_nonce(pid) {
                    Some(h) => format!("PID {} [hash={}]", pid, h),
                    None => format!("PID {}", pid),
                };
                text_parts.push(format!("{}\n{}", header, out));
                outputs_map.insert(
                    pid.to_string(),
                    json!({
                        "hash": orch.get_nonce(pid),
                        "output": out
                    }),
                );
            }
            None => {
                text_parts.push(format!(
                    "PID {}: no stored output (task failed or PID unknown — check signal log)",
                    pid
                ));
                outputs_map.insert(pid.to_string(), Value::Null);
            }
        }
    }

    JsonRpcResponse::success(
        id,
        json!({
            "content": [{"type": "text", "text": text_parts.join("\n\n---\n\n")}],
            "outputs": outputs_map
        }),
    )
}

async fn handle_timer(
    id: Value,
    arguments: Value,
    orchestrator: Arc<Mutex<Orchestrator>>,
) -> JsonRpcResponse {
    let label = match arguments.get("label").and_then(|v| v.as_str()) {
        Some(l) => l.to_string(),
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing 'label' parameter");
        }
    };

    let duration = match arguments.get("duration").and_then(|v| v.as_u64()) {
        Some(d) => d,
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing or invalid 'duration' parameter");
        }
    };

    let metadata = arguments.get("metadata").cloned();

    let def = TimerDef {
        label,
        duration,
        metadata,
    };

    // Fire-and-return: dispatch_timer synchronously enqueues the INIT signal;
    // the REMIND/EXIT fire later and are pushed by the serve loop's wake path
    // (#22, #26). Do not drain here — that would steal the completion before it
    // can be pushed.
    let mut orch = orchestrator.lock().await;
    let pid = orch.dispatch_timer(def);
    let window = orch.wakeup_context();
    drop(orch);

    JsonRpcResponse::success(
        id,
        json!({
            "content": [{
                "type": "text",
                "text": window
            }],
            "structuredContent": {"pid": pid}
        }),
    )
}

async fn handle_browse_servers(id: Value, arguments: Value) -> JsonRpcResponse {
    let vector: Vec<f64> = match arguments.get("vector") {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(vec) => vec,
            Err(e) => return JsonRpcResponse::error(id, -32602, format!("Invalid vector: {}", e)),
        },
        None => return JsonRpcResponse::error(id, -32602, "Missing 'vector' parameter"),
    };
    let top_k = match arguments.get("top_k").and_then(|v| v.as_u64()) {
        Some(n) => n,
        None => return JsonRpcResponse::error(id, -32602, "Missing or invalid 'top_k' parameter"),
    };
    let min_score = match arguments.get("min_score").and_then(|v| v.as_f64()) {
        Some(f) => f,
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing or invalid 'min_score' parameter")
        }
    };

    match DmcpClient::browse_vector(&vector, top_k, min_score).await {
        Ok(results) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{ "type": "text", "text": results.to_string() }],
                "results": results
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

async fn handle_browse_servers_batch(id: Value, arguments: Value) -> JsonRpcResponse {
    let vectors: Vec<Vec<f64>> = match arguments.get("vectors") {
        Some(v) => match serde_json::from_value(v.clone()) {
            Ok(vecs) => vecs,
            Err(e) => return JsonRpcResponse::error(id, -32602, format!("Invalid vectors: {}", e)),
        },
        None => return JsonRpcResponse::error(id, -32602, "Missing 'vectors' parameter"),
    };
    let top_k = match arguments.get("top_k").and_then(|v| v.as_u64()) {
        Some(n) => n,
        None => return JsonRpcResponse::error(id, -32602, "Missing or invalid 'top_k' parameter"),
    };
    let min_score = match arguments.get("min_score").and_then(|v| v.as_f64()) {
        Some(f) => f,
        None => {
            return JsonRpcResponse::error(id, -32602, "Missing or invalid 'min_score' parameter")
        }
    };

    match DmcpClient::browse_vectors(&vectors, top_k, min_score).await {
        Ok(results) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{ "type": "text", "text": results.to_string() }],
                "results": results
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

async fn handle_server_count(id: Value) -> JsonRpcResponse {
    match DmcpClient::server_count().await {
        Ok(count) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{ "type": "text", "text": count.to_string() }],
                "count": count
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

async fn handle_embedding_spec(id: Value) -> JsonRpcResponse {
    match DmcpClient::embedding_spec().await {
        Ok(spec) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{ "type": "text", "text": spec.to_string() }],
                "spec": spec
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

async fn handle_sync_index(id: Value) -> JsonRpcResponse {
    match DmcpClient::sync_index().await {
        Ok(output) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{ "type": "text", "text": output }]
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

/// Build the `--vectors` payload dmcp expects: `{"server": [...], "tools": {...}}`.
/// Returns an error message if the server vector is missing or not an array.
fn index_payload_from_args(arguments: &Value) -> std::result::Result<Value, String> {
    let server_vec = match arguments.get("server") {
        Some(v) if v.is_array() => v.clone(),
        _ => return Err("Missing or invalid 'server' vector".to_string()),
    };
    let tools = arguments.get("tools").cloned().unwrap_or_else(|| json!({}));
    Ok(json!({ "server": server_vec, "tools": tools }))
}

async fn handle_index_server(id: Value, arguments: Value) -> JsonRpcResponse {
    let server_id = match arguments.get("server_id").and_then(|v| v.as_str()) {
        Some(s) => s.to_string(),
        None => return JsonRpcResponse::error(id, -32602, "Missing 'server_id' parameter"),
    };
    let payload = match index_payload_from_args(&arguments) {
        Ok(p) => p,
        Err(e) => return JsonRpcResponse::error(id, -32602, e),
    };

    match DmcpClient::index_server(&server_id, &payload).await {
        Ok(output) => JsonRpcResponse::success(
            id,
            json!({
                "content": [{ "type": "text", "text": output }]
            }),
        ),
        Err(e) => JsonRpcResponse::error(id, -32000, e.to_string()),
    }
}

async fn write_response(stdout: &mut io::Stdout, response: &JsonRpcResponse) -> io::Result<()> {
    let json = serde_json::to_string(response).unwrap();
    stdout.write_all(json.as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_payload_is_dmcp_object_shape() {
        // dmcp reads .get("server") and .get("tools"); the payload must be an
        // object, not the array-of-arrays that always failed dmcp's parser.
        let args = json!({"server_id": "x", "server": [0.1, 0.2], "tools": {"t": [0.3]}});
        let p = index_payload_from_args(&args).unwrap();
        assert!(p.is_object());
        assert!(p.get("server").unwrap().is_array());
        assert!(p.get("tools").unwrap().is_object());
    }

    #[test]
    fn index_payload_defaults_tools_and_requires_server() {
        let p = index_payload_from_args(&json!({"server": [1.0]})).unwrap();
        assert_eq!(p["tools"], json!({}));
        assert!(index_payload_from_args(&json!({})).is_err());
        assert!(index_payload_from_args(&json!({"server": "not-an-array"})).is_err());
    }
}
