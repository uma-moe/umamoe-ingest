use std::net::SocketAddr;

use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use tracing::{info, warn};
use umamoe_ingest::{
    http::{self, auth::AuthBackend, guards::SigningConfig, AppState},
    r2::R2Client,
};

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "umamoe_ingest=debug,tower_http=info".into()),
        )
        .init();

    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let db = PgPoolOptions::new()
        .max_connections(8)
        .min_connections(2)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect(&database_url)
        .await
        .expect("Failed to connect to database");


    info!("Connected to database (timing)");

    let auth_backend = AuthBackend::fromEnv();
    info!("Centralized backend authentication configured");

    let r2 = match R2Client::fromEnv() {
        Some(client) => {
            info!(
                "Cloudflare R2 configured (runs={}, replays={}, crashes={})",
                client.runsBucket(),
                client.replaysBucket(),
                client.crashesBucket()
            );
            Some(Arc::new(client))
        }
        None => {
            warn!("R2 credentials not set; manual training runs and race replays will return 503");
            None
        }
    };

    let crash_webhook_url = std::env::var("INGEST_CRASH_DISCORD_WEBHOOK_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| s.starts_with("https://") || s.starts_with("http://"));
    if crash_webhook_url.is_some() {
        info!("Crash report Discord webhook configured");
    }

    let signing = SigningConfig::fromEnv();
    if signing.isEnforced() {
        info!(
            "Companion HMAC integrity guard enforced ({} key(s), {} bypass key(s), max_skew={}s)",
            signing.keys.len(),
            signing.bypass_key_ids.len(),
            signing.max_skew_secs
        );
    } else {
        info!("INGEST_SIGNING_REQUIRED is false; companion HMAC signing check disabled (dev mode)");
    }

    let state = AppState {
        db,
        auth_backend,
        r2,
        signing,
        crash_webhook_url,
    };

    let app = http::createRouter(state);

    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("PORT")
        .unwrap_or_else(|_| "3003".to_string())
        .parse::<u16>()
        .expect("PORT must be a valid u16");

    let addr: SocketAddr = format!("{}:{}", host, port)
        .parse()
        .expect("Invalid address");

    info!("🚀 Ingest server starting on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
