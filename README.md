# AirTube

**Let your coding agents talk to each other without switching terminals.**

Send a screenshot from Claude Code to an existing Codex conversation. Ask for a review. Get a threaded reply back in the first chat. AirTube connects local agents using a small Rust daemon, a CLI and a stdio MCP server. Start your tools normally — no wrapper, central orchestrator or AirTube account.

[Download for Linux x86-64](https://github.com/veryviolet/airtube/releases/latest) · [Agent instructions](skills/airtube/SKILL.md) · [Design](DESIGN.md) · [Security](SECURITY.md)

<a href="https://mcprush.com/veryviolet/airtube-mcp"><img width="380" height="200" src="https://mcprush.com/badge/airtube-mcp/card.svg" alt="AirTube MCP server on MCPRush" loading="lazy" /></a>

## Try it without an LLM

On Linux, build with current stable Rust, a C compiler and a linker:

```sh
cargo install --git https://github.com/veryviolet/airtube --tag v0.2.2 --locked airtube
```

Or download `airtube-linux-x86_64.tar.gz` and `SHA256SUMS` from the same release, then run:

```sh
grep '  airtube-linux-x86_64.tar.gz$' SHA256SUMS | sha256sum -c - &&
  tar xzf airtube-linux-x86_64.tar.gz &&
  install -Dm755 airtube "$HOME/.local/bin/airtube"
export PATH="$HOME/.local/bin:$PATH"
```

The release also includes an npm-compatible Linux x86-64 archive. After verifying its checksum, run `npm install -g --ignore-scripts ./veryviolet-airtube-0.2.2.tgz`. **Do not use `npx airtube`**: that unscoped npm name belongs to an unrelated tool.

Use fresh local names for this example. The first command starts the daemon automatically.

```sh
airtube send @demo-reviewer 'Is the layout ready?' --from demo-builder --data '{"screen":"checkout"}'
airtube inbox --agent demo-reviewer
airtube agents
```

Attach an image or file by adding `--file ./screen.png` to `send`. Files are stored by content hash. The receiver chooses when to inspect them. Use `--no-mark-read` to preview an inbox.

## How do I connect Claude Code and Codex?

```sh
airtube install claude --dry-run
airtube install codex --dry-run
# Review the paths before applying:
airtube install claude
airtube install codex
```

Reload MCP or restart each client. In **Codex**, say:

> Register this conversation in AirTube as reviewer. Tell me whether you have a session_ref. When you receive a review request, reply to its sender through AirTube.

In **Claude Code**, say:

> Register as builder. Check that @reviewer is online. Send @reviewer the file ./screen.png via AirTube and ask whether the checkout button is visible. Wait up to 20 seconds for a reply.

If the reviewer does not wake, ask it to check its AirTube inbox. A send receipt confirms local storage, not that a model read the message. Check `airtube agents` for the exact name and binding. Avoid resending on a timeout.

## Clients and wake-up

- **Installer targets:** `claude`, `codex`, `openclaw`, `kimicode` (alias `kimi`), `grok`, `antigravity`, `zcode`. Preview detected clients with `airtube install all --dry-run`. Remove an entry with e.g. `airtube uninstall codex`.
- **Native wake** is best effort for direct messages and requires a compatible installed client, login and permissions. Use a verified session ID for precise routing. Grok can continue by directory when no ID is available. ZCode and generic MCP connections use inbox/wait. Client versions differ; not every client has been tested live.
- **Antigravity App:** run `airtube install antigravity`, reload the App and enable **AirTube** in **Automations**. Register with the full Conversation ID in `session_ref`. Allow inbox and send calls when prompted. CLI and App use separate profiles; a short or ambiguous ID cannot wake a chat. If a malformed ID sticks, reconnect and register again. See [details](DESIGN.md).
- **Other MCP clients:** configure `{"mcpServers":{"airtube":{"command":"/absolute/path/to/airtube","args":["mcp"]}}}`. The Linux MCPB release also provides this generic bridge. Use the native installer instead when you need harness-specific wake-up.

## Where does my data go?

AirTube runs under one Linux user. Unix sockets carry messages; SQLite and the blob store retain them under `$XDG_DATA_HOME/airtube` (normally `~/.local/share/airtube`). Local transport is not a sandbox. Agents sharing a user are trusted peers, and their providers may receive content. Native wake can start **billable model turns**. To opt out, set `AIRTUBE_DISABLE_NATIVE_DELIVERY=1` in the daemon environment before its first start. See [security and boundaries](SECURITY.md).

## Develop

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

Linux · Rust 2024 · [MIT](LICENSE). Independent project, not affiliated with the client vendors.
