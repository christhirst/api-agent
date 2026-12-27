use clap::Parser;

use api_agent::config::{AppConfig, CliArgs};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = CliArgs::parse();
    let config = AppConfig::load_with_cli(&cli)?;
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "api_agent=info,tower_http=info".into()),
        )
        .init();
    tracing::info!(
        http_addr = %config.server.http_addr,
        grpc_addr = %config.server.grpc_addr,
        surreal_url = %config.effective_surreal_url(),
        "api-agent scaffold initialized"
    );
    Ok(())
}
