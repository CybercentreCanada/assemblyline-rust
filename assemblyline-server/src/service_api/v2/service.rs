use std::sync::Arc;

use assemblyline_markings::config::ClassificationConfig;
use assemblyline_models::datastore::Service;
use assemblyline_models::types::JsonMap;
use jsonwebtoken::EncodingKey;
use poem::http::StatusCode;
use poem::web::{Data, Json};
use poem::{Endpoint, EndpointExt, Error, Response, Result, Route, handler, put};
use serde::{Deserialize, Serialize};

use crate::Core;
use crate::service_api::helpers::client_info::RequestInfo;
use crate::service_api::helpers::token_auth::TokenAuth;
use crate::service_api::helpers::tokens::{Claim, ClaimAction, new_token};
use crate::service_api::helpers::{make_api_response, make_empty_api_error};
use crate::service_api::helpers::tasking::TaskingClient;
use crate::service_api::v2::SESSION_TOKEN_SPAN;


/// Create api module for service registration and update endpoints
pub fn api(auth: TokenAuth) -> impl Endpoint {
    Route::new()
    .at("/register", put(register_instance).post(register_instance))
    .at("/update", put(new_manifest).post(new_manifest))
    .with(auth)
}


/// Endpoint to register an instance.
/// Gets a bound token for further API access and configurations for the service and system.
///
/// Result example:
/// {
///     'keep_alive': true,
///     'new_heuristics': [],
///     'service_config': < APPLIED SERVICE CONFIG >,
///     'classification': < CLASSIFICATION ENGINE CONFIG >
/// }
#[handler]
async fn register_instance(
    tasking: Data<&Arc<TaskingClient>>,
    Data(core): Data<&Core>,
    Data(info): Data<&RequestInfo>,
    Data(encoding_key): Data<&EncodingKey>,
) -> Result<Response> {
    if !info.claim.has_action(&ClaimAction::Register) {
        return Err(make_empty_api_error(StatusCode::UNAUTHORIZED, "Not authorized"))
    }

    let log_prefix = format!("{} - ", info.client.client_id);
    let outcome = tasking.register_instance_v2(&info.client, &log_prefix).await;

    match outcome {
        Ok(service_config) => {
            let actions = vec![
                ClaimAction::Renew(SESSION_TOKEN_SPAN.as_secs()),
                ClaimAction::RequestWork,
                ClaimAction::DownloadToolUpdates
            ];

            let claim = Claim {
                service_name: info.claim.service_name,
                service_version: info.claim.service_version,
                exp: (chrono::Utc::now() + SESSION_TOKEN_SPAN).timestamp() as usize,
                ip: Some(info.client_address),
                actions
            };

            let token = match new_token(claim, encoding_key) {
                Ok(token) => token,
                Err(err) => return Err(make_empty_api_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string())),
            };

            let output = RegisterResponse {
                token,
                token_seconds: SESSION_TOKEN_SPAN.as_secs(),
                service_config,
                classification: core.classification_parser.original_definition.clone(),
            };
            Ok(make_api_response(output))
        },
        Err(err) if err.is_permission() => Err(make_empty_api_error(StatusCode::UNAUTHORIZED, &err.to_string())),
        Err(err) if err.is_input_error() => Err(make_empty_api_error(StatusCode::BAD_REQUEST, &err.to_string())),
        Err(err) => Err(make_empty_api_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()))
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RegisterResponse {
    pub token: String,
    pub token_seconds: u64,
    pub service_config: Service,
    pub classification: ClassificationConfig,
}


///
/// Data Block:
/// < SERVICE MANIFEST >
#[handler]
async fn new_manifest(
    tasking: Data<&Arc<TaskingClient>>,
    Json(body): Json<JsonMap>,
    request_info: Data<&RequestInfo>,
) -> Result<Response> {
    if !request_info.claim.has_action(&ClaimAction::RegisterManifest) {
        return Err(make_empty_api_error(StatusCode::UNAUTHORIZED, ""))
    }

    let client = &request_info.client;
    let outcome = tasking.register_new_manifest(client.service_name, body, &format!("{} - ", client.client_id)).await;

    match outcome {
        Ok(_) => Ok(make_api_response(())),
        Err(err) if err.is_permission() => Err(make_empty_api_error(StatusCode::UNAUTHORIZED, &err.to_string())),
        Err(err) if err.is_input_error() => Err(make_empty_api_error(StatusCode::BAD_REQUEST, &err.to_string())),
        Err(err) => Err(make_empty_api_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()))
    }
}

