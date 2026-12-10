// from flask import request
// from werkzeug.exceptions import BadRequest

// from assemblyline_service_server.api.base import api_login, make_subapi_blueprint
// from assemblyline_service_server.config import TASKING_CLIENT
// from assemblyline_service_server.helper.response import make_api_response

use std::sync::Arc;

use assemblyline_models::datastore::Service;
use assemblyline_models::types::JsonMap;
use poem::http::StatusCode;
use poem::web::{Data, Json};
use poem::{handler, put, Endpoint, EndpointExt, Result, Response, Route};
use serde::{Deserialize, Serialize};

use crate::constants::ServiceApiKeyConfig;
use crate::service_api::helpers::auth::ServiceAuth;
use crate::service_api::helpers::client_info::ClientInfo;
use crate::service_api::helpers::{make_api_response, make_empty_api_error};
use crate::service_api::helpers::tasking::TaskingClient;

// SUB_API = 'service'
// service_api = make_subapi_blueprint(SUB_API, api_version=1)
// service_api._doc = "Perform operations on service"
pub fn api(auth: ServiceAuth) -> impl Endpoint {
    Route::new()
    .at("/register", put(register_service).post(register_service))
    .with(auth)
}


/// Data Block:
/// < SERVICE MANIFEST >
///
/// Result example:
/// {
///     'keep_alive': true,
///     'new_heuristics': [],
///     'service_config': < APPLIED SERVICE CONFIG >
/// }
#[handler]
async fn register_service(
    tasking: Data<&Arc<TaskingClient>>,
    Json(body): Json<JsonMap>,
    client_info: Data<&ClientInfo>,
    Data(api_key): Data<&ServiceApiKeyConfig>,
) -> Result<Response> {
    let outcome = if api_key.allow_registry_writing {
        tasking.register_new_manifest(client_info.service_name, body, &format!("{} - ", client_info.client_id)).await
    } else {
        tasking.register_instance(&client_info, body, &format!("{} - ", client_info.client_id)).await
    };

    match outcome {
        Ok(output) => Ok(make_api_response(output)),
        Err(err) if err.is_permission() => Err(make_empty_api_error(StatusCode::UNAUTHORIZED, &err.to_string())),
        Err(err) if err.is_input_error() => Err(make_empty_api_error(StatusCode::BAD_REQUEST, &err.to_string())),
        Err(err) => Err(make_empty_api_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()))
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RegisterResponse {
    pub keep_alive: bool,
    pub new_heuristics: Vec<String>,
    pub service_config: Service
}