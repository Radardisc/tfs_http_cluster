use std::{collections::HashMap, sync::{Arc, Mutex}};

use tfs::tfs::{node_id::NodeId, node_service::NodeStatus};

use crate::HttpNodeInstance;

/// Trait for managing HTTP cluster state (both in-memory and Docker)
pub trait HttpClusterStateTrait {
    fn get_instances(&self) -> &HashMap<usize, HttpNodeInstance>;
    fn get_instances_mut(&mut self) -> &mut HashMap<usize, HttpNodeInstance>;
    fn get_admin_path_for_node(&self, node_id: &NodeId, further_path: &str) -> Result<String, String>;
    fn get_transactions_path_for_node(&self, node_id: &NodeId, further_path: &str) -> Result<String, String>;
    fn get_list_nodes_path_for_node(&self, node_id: &NodeId, node_status: NodeStatus) -> Result<String, String>;
    fn shutdown(&mut self);
}



/// Arc-Mutex-Box type alias for HttpClusterStateTrait
pub type AMBHttpClusterState = Arc<Mutex<Box<dyn HttpClusterStateTrait + Send>>>;
