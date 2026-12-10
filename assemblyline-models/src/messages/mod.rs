use std::net::IpAddr;

use serde::{Deserialize, Serialize};

use crate::types::strings::ServiceVersion;
use crate::types::{ServiceName, Sid};

pub mod dispatching;
pub mod changes;
pub mod task;
pub mod submission;
pub mod ingest_heartbeat;
pub mod service_heartbeat;
pub mod dispatcher_heartbeat;


#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all="lowercase")]
pub enum ArchiveAction {
    Archive,
    Resubmit,
}

#[derive(Serialize, Deserialize)]
pub struct ArchivedMessage {
    pub action: ArchiveAction,
    pub sid: Option<Sid>,
}

impl ArchivedMessage {
    pub fn archive() -> Self {
        Self {action: ArchiveAction::Archive, sid: None}
    }
    pub fn resubmit(sid: Sid) -> Self {
        Self {action: ArchiveAction::Resubmit, sid: Some(sid)}
    }
}

#[derive(Serialize, Deserialize)]
pub struct KillContainerCommand {
    pub service: String,
    pub container: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag="command", rename_all="snake_case")]
pub enum ScalerCommands {
    KillContainer {
        service: ServiceName,
        container: String,
    },
    KillContainerByIp {
        address: IpAddr
    },
    DescribeContainerByIp {
        address: IpAddr,
        response: String,
    }
}

// #[derive(Serialize, Deserialize, PartialEq, Eq)]
// #[serde(rename_all="lowercase")]
// pub enum ContainerCategory {
//     Service,
//     Dependency,
//     Update,
//     Core,
//     Other,
// }

#[derive(Serialize, Deserialize)]
pub struct ContainerDescription {
    pub name: String,
    pub service_name: Option<ServiceName>,
    pub service_version: Option<ServiceVersion>,
    // pub category: ContainerCategory
}