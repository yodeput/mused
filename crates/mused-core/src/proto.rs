//! Generated Muse protobuf messages, service IDs, and embedded route table.

use std::collections::HashMap;
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};

pub mod ingress_rev_proxy {
    include!(concat!(env!("OUT_DIR"), "/ingress_rev_proxy.rs"));
}

pub mod hatch_noise {
    include!(concat!(env!("OUT_DIR"), "/hatch.noise.rs"));
}

pub use hatch_noise::{
    service_frame, ApplicationRequest, ApplicationResponse, BodyChunk, Header, Reset, ServiceFrame,
    ServiceRequest, ServiceResponse, ServiceType,
};
pub use ingress_rev_proxy::NoiseTransportFrame;

/// Static mapping of Muse service names to their protobuf `ServiceType` integer IDs.
pub const SERVICE_IDS: &[(&str, i32)] =
    &[("daemon", 0), ("sentinel", 1), ("vault", 2), ("authd", 3)];

/// Look up the protobuf `ServiceType` integer ID for a route's service name.
pub fn service_id_for(service: Option<&str>) -> i32 {
    let name = service.unwrap_or("daemon");
    SERVICE_IDS
        .iter()
        .find_map(|(k, v)| if *k == name { Some(*v) } else { None })
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteDef {
    pub method: String,
    pub http: String,
    pub path: String,
    #[serde(default)]
    pub service: Option<String>,
    #[serde(rename = "requestBody", default)]
    pub request_body: Option<String>,
}

const ROUTES_JSON: &str = include_str!("../assets/routes.json");

static ROUTES_CACHE: OnceLock<HashMap<String, RouteDef>> = OnceLock::new();

/// Return the embedded map of Muse gateway route names to their definitions.
pub fn routes() -> &'static HashMap<String, RouteDef> {
    ROUTES_CACHE.get_or_init(|| {
        let list: Vec<RouteDef> =
            serde_json::from_str(ROUTES_JSON).expect("embedded routes.json must be valid JSON");
        list.into_iter().map(|r| (r.method.clone(), r)).collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn embedded_routes_and_proto_descriptors_roundtrip() {
        let map = routes();
        assert!(
            map.len() > 200,
            "expected >200 embedded routes, got {}",
            map.len()
        );
        assert!(map.contains_key("chat.history"));
        assert!(map.contains_key("chat.stream"));
        assert!(map.contains_key("session.start"));

        let frame = NoiseTransportFrame {
            chunk_id: Some(7),
            chunk_index: Some(0),
            total_chunks: Some(1),
            payload: Some(b"hello".to_vec()),
        };
        let encoded = frame.encode_to_vec();
        let decoded = NoiseTransportFrame::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded.chunk_id, Some(7));
        assert_eq!(decoded.payload.as_deref(), Some(b"hello".as_slice()));

        let req = ServiceRequest {
            service: ServiceType::ServiceDaemon as i32,
            payload: vec![1, 2, 3],
        };
        let decoded_req = ServiceRequest::decode(req.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded_req.service, 0);
    }
}
