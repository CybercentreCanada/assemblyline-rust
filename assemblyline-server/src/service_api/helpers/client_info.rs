use std::net::IpAddr;

use assemblyline_models::types::ServiceName;
use assemblyline_models::types::strings::ServiceVersion;
use poem::Request;

use crate::service_api::helpers::tokens::Claim;



#[derive(Debug, Clone)]
pub struct ClientInfo {
    pub client_id: String,
    pub service_name: ServiceName,
    pub service_version: ServiceVersion,
    pub service_tool_version: Option<String>,
}

impl ClientInfo {
    pub fn new(req: &Request) -> Result<Self, &'static str> {
        let service_tool_version = match req.header("SERVICE-TOOL-VERSION") {
            None | Some("") => None,
            Some(header) => Some(header.to_owned())
        };

        Ok(ClientInfo {
            client_id: read_required_header(req, "CONTAINER-ID")?.to_owned(),
            service_name: read_required_header(req, "SERVICE-NAME")?
                .parse().map_err(|_| "SERVICE-NAME")?,
            service_version: read_required_header(req, "SERVICE-VERSION")?
                .replace("stable", "")
                .parse().map_err(|_| "SERVICE-VERSION")?,
            service_tool_version,
        })
    }

    pub fn from_claim(req: &Request, claim: &Claim) -> Result<Self, &'static str> {
        let service_tool_version = match req.header("SERVICE-TOOL-VERSION") {
            None | Some("") => None,
            Some(header) => Some(header.to_owned())
        };

        Ok(ClientInfo {
            client_id: read_required_header(req, "CONTAINER-ID")?.to_owned(),
            service_name: claim.service_name,
            service_version: claim.service_version,
            service_tool_version,
        })
    }
}

fn read_required_header<'a>(req: &'a Request, name: &'static str) -> Result<&'a str, &'static str> {
    match req.header(name) {
        Some(header) => Ok(header),
        None => Err(name)
    }
}

#[derive(Debug, Clone)]
pub struct RequestInfo {
    pub client: ClientInfo,
    pub client_address: IpAddr,
    pub claim: Claim,
}

impl RequestInfo {
    pub fn new(req: &Request, claim: Claim, client_address: IpAddr) -> Result<Self, &'static str> {
        Ok(RequestInfo {
            client: ClientInfo::from_claim(req, &claim)?,
            client_address,
            claim,
        })
    }
}
