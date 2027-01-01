pub mod grpc;
pub mod rest;
pub mod validator;

use std::future::{Future, IntoFuture};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::auth::AuthManager;
use crate::feed::FeedCoordinator;
use grpc::{GrpcOracleService, OracleServiceServer};

/// How long in-flight requests and streams get to finish after a shutdown signal.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Serves until a server fails or `shutdown` resolves. On shutdown, both servers
/// stop accepting connections and get [`DRAIN_TIMEOUT`] to finish the open ones.
pub async fn run_servers(
    feed: FeedCoordinator,
    auth: AuthManager,
    http_addr: SocketAddr,
    grpc_addr: SocketAddr,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rest_app = rest::create_rest_router(feed.clone(), auth.clone());
    let grpc_service = GrpcOracleService::new(feed, auth);

    info!("Starting Axum REST Gateway on http://{}", http_addr);
    info!("Starting Tonic gRPC Server on {}", grpc_addr);

    let rest_listener = tokio::net::TcpListener::bind(http_addr).await?;
    let (stop_tx, stop_rx) = watch::channel(false);
    let stopped = |mut rx: watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|stop| *stop).await;
    };

    let rest_server = axum::serve(rest_listener, rest_app)
        .with_graceful_shutdown(stopped(stop_rx.clone()))
        .into_future();

    let grpc_server = tonic::transport::Server::builder()
        .accept_http1(true)
        .add_service(tonic_web::enable(OracleServiceServer::new(grpc_service)))
        .serve_with_shutdown(grpc_addr, stopped(stop_rx));

    tokio::pin!(rest_server, grpc_server);
    let rest_done = |res: std::io::Result<()>| {
        if let Err(e) = res {
            error!("REST server error: {}", e);
        }
    };
    let grpc_done = |res: Result<(), tonic::transport::Error>| {
        if let Err(e) = res {
            error!("gRPC server error: {}", e);
        }
    };

    tokio::select! {
        res = &mut rest_server => rest_done(res),
        res = &mut grpc_server => grpc_done(res),
        _ = shutdown => {
            let _ = stop_tx.send(true);
            let drain = async {
                let (rest, grpc) = tokio::join!(&mut rest_server, &mut grpc_server);
                rest_done(rest);
                grpc_done(grpc);
            };
            if tokio::time::timeout(DRAIN_TIMEOUT, drain).await.is_err() {
                warn!("Connections still open after {:?}; closing them", DRAIN_TIMEOUT);
            }
        }
    }

    Ok(())
}
