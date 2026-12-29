# Working on AirTube

For agent-to-agent communication read [the AirTube skill](skills/airtube/SKILL.md). For changes, use stable Rust on Linux. Run `cargo test --locked` and `cargo clippy --locked --all-targets -- -D warnings`. Test with isolated HOME, AIRTUBE_SOCKET and AIRTUBE_DATA_DIR. Never test against real agent profiles or publish artifacts without permission. Keep wake notifications free of message bodies. Preserve unread state on failed output and never guess a destination.
