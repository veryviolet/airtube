mod antigravity;
mod blobs;
mod cli;
mod client;
mod daemon;
mod delivery;
mod install;
mod mcp;
mod paths;
mod protocol;
mod store;
mod wake;

use clap::Parser;

#[tokio::main]
async fn main() {
    let parsed = cli::Cli::parse();
    if let Err(err) = cli::run(parsed).await {
        eprintln!("airtube error: {err:#}");
        std::process::exit(1);
    }
}
