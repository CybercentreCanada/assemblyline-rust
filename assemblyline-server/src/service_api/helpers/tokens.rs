//! The schemas used for generating and parsing claims embedded in signed tokens
//! given to service containers.
//!
//! Fields have compact aliases or names to reduce token size.

use assemblyline_models::types::strings::ServiceVersion;
use assemblyline_models::types::{ClassificationString, ServiceName, Sha256, Sid};
use base64::Engine;
use jsonwebtoken::{EncodingKey, Header};
use serde::{Deserialize, Serialize};
use anyhow::Result;

/// The claims attached to a jwt used to authenticate with the service server v2.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claim {
    /// Service name
    #[serde(rename="n")]
    pub service_name: ServiceName,
    /// Service version
    #[serde(rename="v")]
    pub service_version: ServiceVersion,
    /// Expiration time (as UTC timestamp)
    pub exp: usize,
    /// The IP address authorized for use of this token
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub ip: Option<std::net::IpAddr>,
    /// Actions this token is authorized for
    #[serde(rename="a")]
    pub actions: Vec<ClaimAction>,
}

impl Claim {
    pub fn has_action(&self, desired: &ClaimAction) -> bool {
        for action in &self.actions {
            if action == desired {
                return true
            }
        }
        return false
    }

    /// get if this token can be renewed, and if so by how many seconds
    pub fn get_renewal(&self) -> Option<u64> {
        let mut output: Option<u64> = None;
        for action in &self.actions {
            if let ClaimAction::Renew(expire) = action {
                output = match output {
                    Some(other_expire) => Some(*expire.max(&other_expire)),
                    None => Some(*expire),
                };
            }
        }
        return output
    }

    pub fn get_result_options(&self, task_id: &str) -> Option<&ResultParameters> {
        for action in &self.actions {
            if let ClaimAction::Results(params) = action {
                if params.task_id == task_id {
                    return Some(params)
                }
            }
        }
        return None
    }

    /// Test a file download against the actions approved by this claim
    pub fn can_download_file(&self, requested: &Sha256) -> bool {
        for action in &self.actions {
            if let ClaimAction::DownloadFile(approved) = action {
                if requested == approved {
                    return true
                }
            }
        }
        return false
    }
}


#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ClaimAction {
    /// Register a service container
    #[serde(rename="r")]
    Register,
    /// A token may upload a new manifest for this service (use in service updates)
    #[serde(rename="m")]
    RegisterManifest,
    /// Renew this token for the given number of seconds
    #[serde(rename="e")]
    Renew(u64),
    /// Request work for the service
    #[serde(rename="q")]
    RequestWork,
    /// Download tool updates for the service in question
    #[serde(rename="d")]
    DownloadToolUpdates,
    /// Upload tool updates for the service in question (used in signature/tool updaters)
    #[serde(rename="u")]
    UploadToolUpdates,
    /// Upload results, errors, and artifacts of analysis
    #[serde(rename="R")]
    Results(ResultParameters),
    /// Download a file indicated by the sha256 given as a string
    #[serde(rename="D")]
    DownloadFile(Sha256),
    /// Download files related to the submission being processed
    #[serde(rename="O")]
    DownloadRelated(Sid),
    /// query reputation services (about ANY file)
    #[serde(rename="Q")]
    QueryReputation,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ResultParameters {
    #[serde(rename="t")]
    pub task_id: String,
    #[serde(rename="c")]
    pub classification: ClassificationString,
    #[serde(rename="e")]
    pub expiry: usize,
    #[serde(rename="f")]
    pub file: Sha256,
}

// enum ContainerRoles {
//     Analysis,
//     Update,
//     Dependency,
// }


pub fn new_token(claim: Claim, key: &EncodingKey) -> Result<String> {
    // Default HS256 based token with a random nonce
    let mut header = Header::default();
    header.nonce = Some(base64::prelude::BASE64_URL_SAFE_NO_PAD.encode(rand::random::<u64>().to_le_bytes()));

    // package those up into a token
    Ok(jsonwebtoken::encode(&header, &claim, &key)?)
}