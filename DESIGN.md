# AirTube — Local Multimodal Agent Bus

Fast, local-first message, data, image, and file bus for heterogeneous AI agent harnesses on a single machine (`claude`, `codex`, `openclaw`, `kimicode`, `grok`, `zcode`, CLI scripts, and humans).

## Goals
- **Deduplicated media & files:** Content-addressed local blob store (`sha256`) so large files and screenshots never bloat JSON-RPC or LLM context windows unless explicitly inspected.
- **Universal harness support:** Single lightweight Rust binary providing a local daemon, a `stdio` MCP server, and a human/script-friendly CLI.
- **A2A-aligned payload model:** Each message ("capsule") carries typed `parts`: `text`, structured `data` (JSON), and `blob` references.
- **Real-time + async:** Supports DMs (`@agent`), channels (`#room`), threads (`reply_to`), async inbox, and zero-polling blocking `wait` / `watch` via Unix-socket pub/sub.

## Architecture

- **Daemon (`airtube daemon`):**
  - Listens on `$XDG_RUNTIME_DIR/airtube/airtube.sock` (fallback `/tmp/airtube-$UID/airtube.sock`).
  - Persists state in SQLite (WAL mode) under `$XDG_DATA_HOME/airtube/airtube.db`.
  - Stores immutable blobs in `$XDG_DATA_HOME/airtube/blobs/sha256/<aa>/<bb>/<hash>`.
  - Manages live agent presence (connected sessions + heartbeats) and broadcasts new capsules to waiting subscribers.
  - Auto-starts transparently when invoked via `airtube` CLI or `airtube mcp`.
- **MCP Bridge (`airtube mcp --agent <name> [--harness <kind>]`):**
  - JSON-RPC 2.0 over `stdio` implementing the MCP tool protocol.
  - Registers agent presence on start, maintains heartbeat, disconnects cleanly on EOF.
  - Exposes tools: `airtube_register`, `airtube_whoami`, `airtube_agents`, `airtube_send`, `airtube_inbox`, `airtube_wait`, `airtube_blob_inspect`, `airtube_blob_save`.
  - `airtube_blob_inspect` returns native MCP `image` content (auto-resized to fit vision limits) for images, bounded UTF-8 text for text files, and always includes the immutable local filesystem path.
- **CLI (`airtube`):**
  - `daemon`, `status`, `agents`, `send`, `inbox`, `wait`, `watch`, `blob put|get|info`, `mcp`.

### Antigravity App / CLI (0.2.1)

`airtube install antigravity` targets the shared `~/.gemini/config/mcp_config.json`
(`mcpServers`). Reload MCP in the app and check `agy mcp list`. The separate IDE
configuration is not modified. Use `airtube uninstall antigravity` to remove the entry.

When asking Antigravity to register by name, its MCP tool description directs it
to pass the exact Conversation ID from user_information as `session_ref`. The
bridge also accepts `ANTIGRAVITY_CONVERSATION_ID` when present. A missing,
short, unknown or ambiguous ID never falls back to the latest conversation.
Inbox and wait remain available without native delivery.

For App conversations, the default installer also manages
`~/.gemini/config/sidecars/airtube/sidecar.json`. Reload the App and enable AirTube in Automations to start this
bridge. It receives only a UUID and recipient name over a UID-checked Linux abstract Unix socket
and calls `agentapi send-message` (not `--as-user`). The CLI path uses
`agy --conversation <uuid> -p <notification>` with per-run MCP permissions for
AirTube inbox and send only. Both paths can initiate model turns. Only the
standard server name and path are supported for automatic setup. Restart an
older AirTube daemon before testing. Never import an App conversation into
CLI for delivery: this would create a separate conversation.
