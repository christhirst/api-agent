use std::sync::Arc;

use clap::Parser;
use tokio::sync::watch;

use api_agent::agent::{AgentOrchestrator, OpenAiCompatClient};
use api_agent::api::{grpc, http, mcp};
use api_agent::config::{AppConfig, CliArgs};
use api_agent::connectors::ConnectorRegistry;
use api_agent::db::SurrealRepository;
use api_agent::traits::{AgentService, AppServices, LlmClient, Repository, ToolDispatcher};

fn redact_url_credentials(raw: &str) -> String {
    if let Ok(mut parsed) = reqwest::Url::parse(raw) {
        if parsed.password().is_some() {
            let _ = parsed.set_password(Some("***"));
        }
        return parsed.to_string();
    }
    raw.to_string()
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => tracing::info!("received SIGINT, shutting down"),
        () = terminate => tracing::info!("received SIGTERM, shutting down"),
    }
}

async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    let _ = rx.changed().await;
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = CliArgs::parse();
    let config = AppConfig::load_with_cli(&cli)?;

    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "info,api_agent=debug".into());

    if config.server.mcp_stdio {
        // Keep stdout strictly reserved for MCP JSON-RPC frames in stdio mode.
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(env_filter).init();
    }

    let effective_surreal_url = config.effective_surreal_url();
    tracing::info!(
        surreal_url = %redact_url_credentials(&effective_surreal_url),
        surreal_ns = %config.surreal.namespace,
        surreal_db = %config.surreal.database,
        llm_base_url = %config.llm.base_url,
        llm_model = %config.llm.model,
        mcp_stdio = config.server.mcp_stdio,
        "starting api-agent"
    );

    let config = Arc::new(config);
    let surreal_repo = Arc::new(SurrealRepository::connect(&config).await?);
    let repo: Arc<dyn Repository> = surreal_repo.clone();
    let dispatcher: Arc<dyn ToolDispatcher> = Arc::new(ConnectorRegistry::new());
    let llm: Arc<dyn LlmClient> = Arc::new(OpenAiCompatClient::from_config(&config)?);
    let agent: Arc<dyn AgentService> = Arc::new(AgentOrchestrator::new(
        repo.clone(),
        dispatcher,
        llm,
        config.clone(),
    ));

    let services = AppServices {
        agent,
        repo,
        config: config.clone(),
    };

    let run_result: anyhow::Result<()> = if config.server.mcp_stdio {
        tracing::info!("serving MCP over stdio");
        mcp::serve_mcp_stdio(services).await.map_err(Into::into)
    } else {
        let http_addr = config.server.http_addr;
        let grpc_addr = config.server.grpc_addr;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let signal_tx = shutdown_tx.clone();
        let signal_task = tokio::spawn(async move {
            shutdown_signal().await;
            let _ = signal_tx.send(true);
        });

        let http_services = services.clone();
        let http_rx = shutdown_rx.clone();
        let mut http_task = tokio::spawn(async move {
            http::serve_http(http_addr, http_services, wait_for_shutdown(http_rx)).await
        });

        let grpc_services = services.clone();
        let grpc_rx = shutdown_rx.clone();
        let mut grpc_task = tokio::spawn(async move {
            grpc::serve_grpc(grpc_addr, grpc_services, wait_for_shutdown(grpc_rx)).await
        });

        let res = tokio::select! {
            http_res = &mut http_task => {
                let _ = shutdown_tx.send(true);
                let _ = grpc_task.await;
                http_res.map_err(anyhow::Error::from).and_then(|r| r.map_err(Into::into))
            }
            grpc_res = &mut grpc_task => {
                let _ = shutdown_tx.send(true);
                let _ = http_task.await;
                grpc_res.map_err(anyhow::Error::from).and_then(|r| r.map_err(Into::into))
            }
        };

        signal_task.abort();
        res
    };

    if let Err(err) = surreal_repo.shutdown().await {
        tracing::warn!(error = %err, "error while shutting down SurrealDB");
    }

    run_result
}
