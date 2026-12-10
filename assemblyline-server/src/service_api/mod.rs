use std::sync::Arc;

use anyhow::{Context, Result};
use base64::Engine;
use helpers::tasking::TaskingClient;
use jsonwebtoken::DecodingKey;
use poem::middleware::NormalizePath;
use poem::{Endpoint, EndpointExt, Route, Server};

use crate::logging::LoggerMiddleware;
use crate::Core;
use crate::service_api::helpers::auth::{ApiKeyLoader, ServiceAuth};
use crate::service_api::helpers::token_auth::TokenAuth;

pub mod helpers;
pub mod health;
pub mod v1;
pub mod v2;
#[cfg(test)]
pub (crate) mod tests;

const SECRET_NAME: &str = "AL_SERVICE_API_SECRET";

pub async fn api(core: Arc<Core>) -> Result<impl Endpoint> {
    // setup backend for handling task logic, shared between v1 and 2
    let tasking_client = Arc::new(TaskingClient::new(&core).await?);

    // Setup v1 authentication middleware
    let keys = ApiKeyLoader::new(core.redis_persistant.clone());
    let auth = ServiceAuth::new(core.clone(), keys);

    // Setup v2 authentication middleware
    let signing_secret = match std::env::var(SECRET_NAME) {
        Ok(key) => base64::prelude::BASE64_STANDARD.decode(key).context("secret key was not base64 encoded")?,
        Err(std::env::VarError::NotPresent) => anyhow::bail!("Could not find {SECRET_NAME} environment variable"),
        Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!("Could not parse {SECRET_NAME} environment variable")
    };
    let signing_key = Arc::new(DecodingKey::from_secret(&signing_secret)?);
    let token = TokenAuth::new(core.clone(), signing_key);

    // Build the api layout
    Ok(
        Route::new()
        .nest("/api/v1/badlist", v1::badlist::api(core.clone(), auth.clone()))
        .nest("/api/v1/file", v1::file::api(auth.clone()))
        .nest("/api/v1/service", v1::service::api(auth.clone()))
        .nest("/api/v1/task", v1::task::api(auth.clone()))
        .nest("/api/v1/safelist", v1::safelist::api(core.clone(), auth))
        .nest("/api/v2/badlist", v2::badlist::api(core.clone(), token.clone()))
        .nest("/api/v2/file", v2::file::api(token.clone()))
        .nest("/api/v2/service", v2::service::api(token.clone()))
        .nest("/api/v2/task", v2::task::api(token.clone()))
        .nest("/api/v2/token", v2::token::api(token.clone()))
        .nest("/api/v2/safelist", v2::safelist::api(core.clone(), token))
        .nest("/healthz", health::api(core.clone()))
        .data(tasking_client)
        .with(LoggerMiddleware)
        .with(NormalizePath::new(poem::middleware::TrailingSlash::Trim))
    )
}

pub async fn main(core: Core, allow_http_mode: bool) -> Result<()> {
    // Build the interface
    let running = core.running.clone();
    let core = Arc::new(core);
    let app = api(core).await?;

    // Figure out what address to bind
    let bind_address = crate::config::load_bind_address()?;
    let tls_config = crate::config::TLSConfig::load().await?;

    if allow_http_mode && tls_config.is_none() {
        // launch the interface on bare http
        Server::new(poem::listener::TcpListener::bind(bind_address))
            .run_with_graceful_shutdown(app, running.wait_for(false), None)
            .await?;
    } else {
        // Bind a TLS socket
        let acceptor = crate::http::create_tls_binding(bind_address, tls_config).await?;

        // launch the https interface
        Server::new_with_acceptor(acceptor)
            .run_with_graceful_shutdown(app, running.wait_for(false), None)
            .await?;
    };

    Ok(())
}


macro_rules! require_header {
    ($headers:ident, $name:expr) => {{
        use crate::service_api::helpers::make_empty_api_error;
        match $headers.get($name) {
            Some(value) => match value.to_str() {
                Ok(value) => value,
                Err(_) => return Err(make_empty_api_error(StatusCode::BAD_REQUEST, &format!("Could not parse value of header: {}", $name)))
            },
            None => return Err(make_empty_api_error(StatusCode::BAD_REQUEST, &format!("Missing required header: {}", $name)))
        }
    }};

    ($headers:ident, $name:expr, $default:expr) => {{
        use crate::service_api::helpers::make_empty_api_error;
        match $headers.get($name) {
            Some(value) => match value.to_str() {
                Ok(value) => value,
                Err(_) => return Err(make_empty_api_error(StatusCode::BAD_REQUEST, &format!("Could not parse value of header: {}", $name)))
            },
            None => $default
        }
    }}
}

pub (crate) use require_header;

