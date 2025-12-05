use std::sync::{Arc, Mutex};
use tfs::app_interface::AppInterface;
use tfs::tfs::node_id::NodeId;
use tfs_http::tfs_http_app_shell::TfsHttpWebServer;

use crate::http_app_interface::HttpEndpoints;

/// Represents a single HTTP node instance in a test cluster
///
/// Contains all the components needed for a running HTTP node:
/// - Web server (optional for external Docker nodes)
/// - App interface for interacting with the node
/// - Tokio runtime (optional for external Docker nodes)
/// - HTTP endpoints configuration
pub struct HttpNodeInstance {
    pub node_id: NodeId,
    pub web_server: Option<TfsHttpWebServer>, // Optional for external Docker nodes
    pub http_app_interface: Arc<Mutex<Box<dyn AppInterface + Send + Sync>>>,
    pub runtime: Option<tokio::runtime::Runtime>,
    pub endpoints: HttpEndpoints,
}

impl HttpNodeInstance {
    /// Get the full admin path for a node
    pub fn get_admin_path(&self, further_path: &str) -> String {
        format!("{}/{}", self.endpoints.admin_root_url(), further_path)
    }

    /// Get the full transactions path for a node
    pub fn get_transactions_path(&self, further_path: &str) -> String {
        format!("{}/{}", self.endpoints.transactions_root_url(), further_path)
    }

    /// Get the full node admin path for a node
    pub fn get_node_admin_path(&self, further_path: &str) -> String {
        format!("{}/{}", self.endpoints.admin_nodes_root_url(), further_path)
    }

    pub fn extend(&self) {
        // Placeholder for future extension functionality
    }
}
