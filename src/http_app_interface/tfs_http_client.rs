use std::thread;

/// Shared HTTP client for making requests to TFS HTTP nodes
///
/// This client can be used for both in-process nodes (via HttpAppInterface)
/// and external Docker nodes (via ExternalHttpAppInterface)

use super::http_endpoints::HttpEndpoints;
use reqwest::StatusCode;
use serde_json::Value;

// ===== OLD ASYNC VERSION (COMMENTED OUT) =====
// use reqwest::Client;
// use tokio::runtime::Handle;
//
// pub struct TfsHttpClient {
//     client: Client,
//     tokio_handle: Handle,
//     endpoints: HttpEndpoints,
//     default_headers: Vec<(String, String)>,
// }
//
// impl TfsHttpClient {
//     pub fn new(
//         tokio_handle: Handle,
//         endpoints: HttpEndpoints,
//         default_headers: Vec<(String, String)>,
//     ) -> Self {
//         let client = Client::new();
//
//         Self {
//             client,
//             tokio_handle,
//             endpoints,
//             default_headers,
//         }
//     }
//
//     pub fn endpoints(&self) -> &HttpEndpoints {
//         &self.endpoints
//     }
//
//     pub fn do_server_request(
//         &self,
//         method: &str,
//         path: &str,
//         body: Option<String>,
//     ) -> (StatusCode, Value) {
//         let thread_id = thread::current().id();
//         let in_runtime = Handle::try_current().is_ok();
//         println!("🧵 TfsHttpClient: {} {} (thread: {:?}, in_runtime: {})",
//                method, path, thread_id, in_runtime);
//
//         self.tokio_handle.block_on(async {
//             let mut request = Client::new()
//                 .request(method.parse().unwrap(), path)
//                 .header("Content-Type", "application/json");
//
//             // Add default headers
//             for (key, value) in &self.default_headers {
//                 request = request.header(key, value);
//             }
//
//             if let Some(body_content) = body {
//                 request = request.body(body_content);
//             }
//
//             let response = request.send().await.unwrap();
//             let status = response.status();
//             let bytes = response.bytes().await.unwrap();
//
//             match serde_json::from_slice(&bytes) {
//                 Ok(json) => (status, json),
//                 Err(_) => (
//                     status,
//                     Value::String(std::str::from_utf8(&bytes).unwrap().to_string()),
//                 ),
//             }
//         })
//     }
// }

// ===== NEW BLOCKING VERSION =====
pub struct TfsHttpClient {
    client: reqwest::blocking::Client,
    endpoints: HttpEndpoints,
    default_headers: Vec<(String, String)>,
}

impl TfsHttpClient {
    pub fn new(
        endpoints: HttpEndpoints,
        default_headers: Vec<(String, String)>,
    ) -> Self {
        let client = reqwest::blocking::Client::new();

        Self {
            client,
            endpoints,
            default_headers,
        }
    }

    pub fn endpoints(&self) -> &HttpEndpoints {
        &self.endpoints
    }

    pub fn do_server_request(
        &self,
        method: &str,
        path: &str,
        body: Option<String>,
    ) -> (StatusCode, Value) {
        let thread_id = thread::current().id();
        println!("🧵 TfsHttpClient (blocking): {} {} (thread: {:?})",
               method, path, thread_id);

        let mut request = self.client
            .request(method.parse().unwrap(), path)
            .header("Content-Type", "application/json");

        // Add default headers
        for (key, value) in &self.default_headers {
            request = request.header(key, value);
        }

        if let Some(body_content) = body {
            request = request.body(body_content);
        }

        let response = request.send().unwrap();
        let status = response.status();
        let bytes = response.bytes().unwrap();

        match serde_json::from_slice(&bytes) {
            Ok(json) => (status, json),
            Err(_) => (
                status,
                Value::String(std::str::from_utf8(&bytes).unwrap().to_string()),
            ),
        }
    }
}
