use std::sync::Arc;
use tfs::tfs::node::Node;
use tfs_node_cluster::node_cluster::{AppGenerator, NodeGenerator};

use crate::http_cluster_state_trait::AMBHttpClusterState;


/// Lightweight lookup struct that integrates with tfs_node_cluster
///
/// Provides node and app generators that can be used with NodeCluster
/// to create tests that use HTTP-based nodes.
pub struct HttpClusterLookup {
    state: AMBHttpClusterState,
}

impl HttpClusterLookup {
    pub fn new(state: AMBHttpClusterState) -> Self {
        HttpClusterLookup { state }
    }

    /// Create a node generator function for use with NodeCluster
    pub fn create_node_generator(&self) -> NodeGenerator {
        let state = self.state.clone();
        Arc::new(move |index| {
            let state = state.lock().unwrap();
            state
                .get_instances()
                .get(&index)
                .map(|instance| Node::new_with_id(&instance.node_id))
                .expect("Node not found for index")
        })
    }

    /// Create an app generator function for use with NodeCluster
    pub fn create_app_generator(&self) -> AppGenerator {
        let state = self.state.clone();
        Arc::new(move |index: usize, _node: &Node| {
            let state = state.lock().unwrap();
            state
                .get_instances()
                .get(&index)
                .map(|instance| instance.http_app_interface.clone())
                .expect("App not found for index")
        })
    }
}
