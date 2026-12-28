use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    http::{StatusCode, header},
    routing::get,
};
use server::{Node, Settings, env_num};
use std::time::Duration;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let node = Node::open(Settings::from_env()?)?;
    let grpc = TcpListener::bind(("0.0.0.0", env_num("ENGINE_GRPC_PORT", 9000u16)?)).await?;
    let mgmt = TcpListener::bind(("0.0.0.0", env_num("ENGINE_MGMT_PORT", 9001u16)?)).await?;
    let tick = interval("RAFT_TICK_INTERVAL", Duration::from_millis(50))?;
    let scan = interval("LEASE_SCAN_INTERVAL", Duration::from_secs(1))?;
    let snapshot = interval("RAFT_SNAPSHOT_INTERVAL", Duration::from_secs(30))?;
    let live = node.clone();
    let ready = node.clone();
    let health = Router::new()
        .route(
            "/q/health/live",
            get(move || async move { reply(live.live()) }),
        )
        .route(
            "/q/health/ready",
            get(move || async move { reply(ready.ready()) }),
        );

    let ticks = node.clone();
    tokio::spawn(async move { ticks.run_ticks(tick).await });
    let expiry = node.clone();
    tokio::spawn(async move { expiry.run_expiry(scan).await });
    let snapshots = node.clone();
    tokio::spawn(async move {
        let mut period = tokio::time::interval(snapshot);
        period.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while snapshots.live() {
            period.tick().await;
            snapshots.snapshot(1_000).await;
        }
    });

    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let mut health_stop = shutdown.clone();
    let mut grpc_stop = shutdown;
    let serving = node.serve(grpc, async move {
        let _ = grpc_stop.changed().await;
    });
    let checking = axum::serve(mgmt, health).with_graceful_shutdown(async move {
        let _ = health_stop.changed().await;
    });
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::spawn(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        let _ = stop.send(true);
    });
    tokio::try_join!(serving, async { Ok(checking.await?) })?;
    Ok(())
}

fn interval(name: &str, default: Duration) -> Result<Duration> {
    let duration = match std::env::var(name) {
        Ok(text) => humantime::parse_duration(&text).with_context(|| format!("invalid {name}"))?,
        Err(std::env::VarError::NotPresent) => default,
        Err(err) => return Err(err.into()),
    };
    ensure!(!duration.is_zero(), "{name} must be positive");
    Ok(duration)
}

fn reply(healthy: bool) -> impl axum::response::IntoResponse {
    let (status, body) = if healthy {
        (StatusCode::OK, r#"{"status":"UP"}"#)
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, r#"{"status":"DOWN"}"#)
    };
    (status, [(header::CONTENT_TYPE, "application/json")], body)
}
