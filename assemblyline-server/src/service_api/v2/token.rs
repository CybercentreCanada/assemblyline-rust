use std::time::Duration;

use jsonwebtoken::EncodingKey;
use poem::web::Data;
use poem::http::StatusCode;
use poem::{Endpoint, EndpointExt, Error, Response, Result, Route, handler, put};

use crate::service_api::helpers::client_info::RequestInfo;
use crate::service_api::helpers::{make_api_error, make_api_response};
use crate::service_api::helpers::token_auth::TokenAuth;
use crate::service_api::helpers::tokens::new_token;


/// Api subsection for token manipulation
pub fn api(auth: TokenAuth) -> impl Endpoint {
    Route::new()
    .at("/renew", put(renew_token).post(renew_token))
    .with(auth)
}

/// Renew an api token
#[handler]
async fn renew_token(
    Data(info): Data<&RequestInfo>,
    Data(encoding_key): Data<&EncodingKey>,
) -> Result<Response> {
    // load the authority to renew, and the embedded renewal period
    let renew_seconds = match info.claim.get_renewal() {
        Some(seconds) => seconds,
        None => {
            return Err(Error::from_status(StatusCode::UNAUTHORIZED))
        },
    };

    // modify and resign the claim object
    let mut claim = info.claim.clone();
    claim.exp = (chrono::Utc::now() + Duration::from_secs(renew_seconds)).timestamp() as usize;
    match new_token(claim, encoding_key) {
        Ok(token) => Ok(make_api_response(token)),
        Err(err) => Err(make_api_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string(), ())),
    }
}
