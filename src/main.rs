use std::sync::Arc;

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tracing::{error, info};

use ordo::config::Config;
use ordo::services::build_app;
use ordo::state::AppState;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "ordo=info,tower_http=info".into()),
        )
        .init();

    let config = Config::from_env().map_err(|e| format!("config error: {e}"))?;
    let bind_addr = config.bind_addr;
    let state = Arc::new(AppState::initialize(config)?);
    ordo::reaper::spawn_background_reaper(Arc::clone(&state), std::time::Duration::from_secs(10));
    let app = build_app(state);

    let listener = TcpListener::bind(bind_addr).await?;
    info!(%bind_addr, "ordo control plane listening (HTTP/1.1 + HTTP/2 h2c)");

    loop {
        let (stream, peer) = listener.accept().await?;
        let svc = TowerToHyperService::new(app.clone());
        tokio::spawn(async move {
            let io = TokioIo::new(stream);
            if let Err(err) = AutoConnBuilder::new(TokioExecutor::new())
                .serve_connection(io, svc)
                .await
            {
                error!(%peer, %err, "connection error");
            }
        });
    }
}
