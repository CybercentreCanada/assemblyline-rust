use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use assemblyline_models::messages::{ContainerDescription, ScalerCommands};
use itertools::Itertools;
use jsonwebtoken::{Algorithm, DecodingKey};
use log::{debug, warn};
use poem::http::HeaderName;
use poem::{Error, IntoResponse};
use poem::{Endpoint, Middleware, Request, Response, Result, http::StatusCode};

use crate::Core;
use crate::service_api::helpers::client_info::{ClientInfo, RequestInfo};
use crate::service_api::helpers::make_empty_api_error;
use crate::service_api::helpers::tokens::{Claim, ClaimAction};

pub const SCALER_COMMAND_QUEUE: &str = "scaler-timeout-queue";

// struct


#[derive(Clone)]
pub struct TokenAuth {
    core: Arc<Core>,
    /// Queue for sending commands to the scaler
    scaler_command_queue: redis_objects::Queue<ScalerCommands>,
    /// The shared secret for token signing
    secret: Arc<DecodingKey>,
}

impl TokenAuth {
    pub fn new(core: Arc<Core>, secret: Arc<DecodingKey>) -> Self {
        // HS256 wants a shared secret
    //    let secret = Arc::new(DecodingKey::from_secret(secret)?);

        Self {
            scaler_command_queue: core.redis_persistant.queue(SCALER_COMMAND_QUEUE.to_owned(), None),
            core,
            secret
        }
    }
}

impl<E: Endpoint> Middleware<E> for TokenAuth {
    type Output = TokenAuthImpl<E>;

    fn transform(&self, ep: E) -> Self::Output {
        TokenAuthImpl{
            core: self.core.clone(),
            secret: self.secret.clone(),
            scaler_command_queue: self.scaler_command_queue.clone(),
            endpoint: ep
        }
    }
}

pub struct TokenAuthImpl<E> {
    core: Arc<Core>,
    secret: Arc<DecodingKey>,
    scaler_command_queue: redis_objects::Queue<ScalerCommands>,
    endpoint: E,
}

impl<E: Endpoint> Endpoint for TokenAuthImpl<E> {
    type Output = Response;

    async fn call(&self, mut req: Request) -> Result<Self::Output> {
        // normalize headers, they are already case insensitive, but lets also normalize _
        let mut new_headers = vec![];
        for (name, value) in req.headers() {
            if name.as_str().contains("_") {
                new_headers.push((name.as_str().replace("_", "-"), value.clone()));
            }
        }
        for (name, value) in new_headers {
            let name = match HeaderName::from_str(&name) {
                Ok(name) => name,
                _ => continue,
            };
            req.headers_mut().insert(name, value);
        }

        // Read the token header or bail out with an error
        let token = req.header("Authorization")
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| Error::from_string("Bearer Token must be set in Authorization header", StatusCode::UNAUTHORIZED))?;

        // validate and unpack the token (expiry validated here as well)
        let mut validation = jsonwebtoken::Validation::new(Algorithm::HS256);
        validation.validate_exp = true;
        let claim: Claim = match jsonwebtoken::decode(token.as_bytes(), &self.secret, &validation) {
            Ok(token) => token.claims,
            Err(_) => {
                warn!("Token failed decoding");
                return Err(Error::from_status(StatusCode::UNAUTHORIZED))
            }
        };

        // read the client ip address
        // TODO may need to check for proxy depending on how the kubernetes service is configured
        let client_ip = match req.remote_addr().as_socket_addr() {
            Some(addr) => addr.ip(),
            None => {
                warn!("Unexpected connection type");
                return Err(Error::from_status(StatusCode::UNAUTHORIZED))
            },
        };

        // verify the ip address of the requestor
        match claim.ip {
            Some(expected_ip) => {
                // In the case of a token being used by an unexpected client
                // try to kill the client and let this task hang forever.
                // This task should be canceled when the socket is dropped by the client.
                if expected_ip != client_ip {
                    _ = self.scaler_command_queue.push(&ScalerCommands::KillContainerByIp { address: client_ip }).await;
                    std::future::pending::<()>().await;
                }
            },
            None => {
                // Ask the scaler for information about the container
                let response_queue_name = format!("rq-{}", rand::random::<u128>());
                if self.scaler_command_queue.push(&ScalerCommands::DescribeContainerByIp { address: client_ip, response: response_queue_name.clone() }).await.is_err() {
                    return Err(Error::from_status(StatusCode::INTERNAL_SERVER_ERROR))
                }

                // wait for the scaler to get back with the information we want
                let response_queue = self.core.redis_volatile.queue(response_queue_name, None);
                let info: ContainerDescription = match response_queue.pop_timeout(Duration::from_secs(60)).await {
                    Ok(Some(info)) => info,
                    _ => return Err(Error::from_status(StatusCode::INTERNAL_SERVER_ERROR)),
                };

                // make sure the token matches the info
                let name_okay = info.service_name.as_ref().is_some_and(|n| n == &claim.service_name);
                let version_okay = info.service_version.is_none_or(|n| n == claim.service_version);
                if !name_okay || !version_okay {
                    _ = self.scaler_command_queue.push(&ScalerCommands::KillContainerByIp { address: client_ip }).await;
                    std::future::pending::<()>().await;
                }
            },
        }

        let client_info = match RequestInfo::new(&req, claim, client_ip) {
            Ok(info) => info,
            Err(key) => {
                let client_id = req.header("CONTAINER-ID").unwrap_or("Unknown Client");
                let header_dump = req.headers().iter().map(|(k, v)| format!("{k}={v:?}")).join("; ");
                debug!("Client [{client_id}] missing required header [{key}] headers: {header_dump}");
                return Err(make_empty_api_error(StatusCode::BAD_REQUEST, &format!("missing required key {key}")))
            },
        };
        req.extensions_mut().insert(client_info);
        req.extensions_mut().insert(self.core.clone());

        // if config.core.metrics.apm_server.server_url is not None {
        //     elasticapm.set_user_context(username=client_info['service_name'])
        // }

        Ok(self.endpoint.call(req).await?.into_response())
    }
}

#[derive(Clone)]
pub struct TestClaim {
    filter: fn(&Claim) -> bool
}

impl TestClaim {
    pub fn new(filter: fn(&Claim) -> bool) -> Self {
        Self { filter }
    }
}

impl<E: Endpoint> Middleware<E> for TestClaim {
    type Output = TestClaimImpl<E>;

    fn transform(&self, ep: E) -> Self::Output {
        TestClaimImpl{
            filter: self.filter,
            endpoint: ep
        }
    }
}

pub struct TestClaimImpl<E> {
    filter: fn(&Claim) -> bool,
    endpoint: E,
}

impl<E: Endpoint> Endpoint for TestClaimImpl<E> {
    type Output = Response;

    async fn call(&self, req: Request) -> Result<Self::Output> {
        let session: &RequestInfo = match req.extensions().get() {
            Some(claim) => claim,
            None => return Err(Error::from_status(StatusCode::UNAUTHORIZED))
        };

        if !(self.filter)(&session.claim) {
            return Err(Error::from_status(StatusCode::UNAUTHORIZED))
        }

        Ok(self.endpoint.call(req).await?.into_response())
    }
}

