use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tfs::app::{App, ThreadPoolConfig};
use tfs::app_interface::AppInterface;
use tfs::tfs::node::Node;
use tfs::tfs::node_id::NodeId;
use tfs::tfs::node_service::NodeStatus;
use tfs::tfs_app_interface::TFSAppInterface;
use tfs::tfs_services::TfsServices;
use tfs_http::app_config::TransactionConfig;
use tfs_http::server_ports::ServerPorts;
use tfs_http::tfs_http_app_shell::middleware::middleware_config::MiddlewareFactoryConfig;
use tfs_http::tfs_http_app_shell::middleware::middleware_factory::MiddlewareFactory;
use tfs_http::tfs_http_app_shell::router_factory::RouterFactory;
use tfs_http::tfs_http_app_shell::static_config::StaticConfig;
use tfs_http::tfs_http_app_shell::TfsHttpWebServer;

use crate::http_cluster_state_trait::HttpClusterStateTrait;
use crate::http_node_instance::HttpNodeInstance;
use crate::http_app_interface::{HttpAppInterface, HttpEndpoints};
use crate::VALIDATOR_HEADER_KEY;


/// In-memory HTTP cluster state for testing
pub struct InMemoryHttpClusterState {
    pub base_port: u16,
    pub instances: HashMap<usize, HttpNodeInstance>,
}

impl InMemoryHttpClusterState {
    pub fn new(base_port: u16) -> Self {
        InMemoryHttpClusterState {
            instances: HashMap::new(),
            base_port,
        }
    }

    /// Setup a new HTTP node instance with the given configuration
    pub fn setup_node_instance(
        &self,
        index: usize,
        middleware_factory_config: MiddlewareFactoryConfig,
        admin_client_headers: Vec<(String, String)>,
        enabled_transactions: Vec<TransactionConfig>,
    ) -> Result<HttpNodeInstance, String> {
        let base_port = self.base_port + (index as u16 * 10); // Spread ports to avoid conflicts
        let thread_pool_config = ThreadPoolConfig::default();

        Self::create_http_node_instance(
            index,
            base_port,
            &thread_pool_config,
            true, // Use separate ports
            middleware_factory_config,
            admin_client_headers,
            enabled_transactions,
        )
    }

    /// Get the validator header key used for authentication
    pub fn get_validator_header_key() -> &'static str {
        VALIDATOR_HEADER_KEY
    }

    /// Create a new HTTP node instance
    pub fn create_http_node_instance(
        index: usize,
        base_port: u16,
        thread_pool_config: &ThreadPoolConfig,
        use_separate_ports: bool,
        middleware_factory_config: MiddlewareFactoryConfig,
        admin_client_headers: Vec<(String, String)>,
        enabled_transactions: Vec<TransactionConfig>,
    ) -> Result<HttpNodeInstance, String> {
        // Create ports configuration
        let port_config = if use_separate_ports {
            // Separate ports for each service
            ServerPorts {
                admin_port: base_port,
                app_port: base_port + 1,
                cluster_message_port: base_port + 2,
                extension_port: None,
            }
        } else {
            // All services on same port
            ServerPorts::all_with(base_port)
        };

        // Create the node ID with transaction endpoint address
        let node_id = NodeId {
            node_uuid: uuid::Uuid::new_v4(),
            name: format!("Node[{}]", index),
            address: format!(
                "http://127.0.0.1:{}/tfs/cluster",
                port_config.cluster_message_port
            ),
        };

        // Create a node for this instance
        let node = Node::new_with_id(&node_id);

        // Create TfsServices specific to this node
        let tfs_services = TfsServices::ephemeral(&node);

        // Create the app shell with its own services
        let app = App::new(tfs_services, &thread_pool_config);
        let app_amb = TFSAppInterface::new(Box::new(app));

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime");
        let tokio_handle = runtime.handle().clone();
        // Start the web server

        let web_server = tokio_handle.block_on(async {
            let app_shell = TfsHttpWebServer::create_shell(
                app_amb.clone(),
                &node_id,
                StaticConfig::default(),
            );

            let middleware_factory = MiddlewareFactory::new(middleware_factory_config);
            let router_factory = RouterFactory::with_config(enabled_transactions);
            let mut webserver = TfsHttpWebServer::setup_http_servers(
                app_shell.clone(),
                &port_config,
                &middleware_factory,
                &router_factory,
                None,
            )
            .expect("Failed to build webserver");

            webserver.start_servers().await;

            webserver
        });

        let endpoints = HttpEndpoints::new("http://127.0.0.1", &port_config, "/tfs");

        println!("Starting HttpAppInterface with endpoints: {}", endpoints);
        // Setup HTTP interface
        let http_app_interface = {
            let interface = HttpAppInterface::new(
                app_amb.clone(),
                tokio_handle,
                &endpoints,
                admin_client_headers,
            );

            Arc::new(Mutex::new(
                Box::new(interface) as Box<dyn AppInterface + Send + Sync>
            ))
        };

        Ok(HttpNodeInstance {
            node_id,
            web_server: Some(web_server), // Wrap in Some for in-process nodes
            http_app_interface,
            runtime: Some(runtime),
            endpoints,
        })
    }

    pub fn get_admin_path_for_node(
        &self,
        node_id: &NodeId,
        further_path: &str,
    ) -> Result<String, String> {
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);

        if let Some(instance) = instance {
            Ok(instance.get_admin_path(further_path))
        } else {
            Err("Node not found".to_string())
        }
    }

    pub fn get_transactions_path_for_node(
        &self,
        node_id: &NodeId,
        further_path: &str,
    ) -> Result<String, String> {
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);

        if let Some(instance) = instance {
            Ok(instance.get_transactions_path(further_path))
        } else {
            Err("Node not found".to_string())
        }
    }

    pub fn get_list_nodes_path_for_node(
        &self,
        node_id: &NodeId,
        node_status: NodeStatus,
    ) -> Result<String, String> {
        let status_type = serde_json::to_string(&node_status).unwrap();
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);

        if let Some(instance) = instance {
            Ok(instance.get_node_admin_path(&format!("list?{}", status_type)))
        } else {
            Err("Node not found".to_string())
        }
    }

    pub fn shutdown(&mut self) {
        for instance in self.instances.values_mut() {
            let rt = instance.runtime.take();
            if let Some(rt) = rt {
                rt.shutdown_background();
            }
        }
        self.instances.clear();
    }
}

impl Drop for InMemoryHttpClusterState {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// Implement the trait for InMemoryHttpClusterState
impl HttpClusterStateTrait for InMemoryHttpClusterState {
    fn get_instances(&self) -> &HashMap<usize, HttpNodeInstance> {
        &self.instances
    }

    fn get_instances_mut(&mut self) -> &mut HashMap<usize, HttpNodeInstance> {
        &mut self.instances
    }

    fn get_admin_path_for_node(
        &self,
        node_id: &NodeId,
        further_path: &str,
    ) -> Result<String, String> {
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);
        if let Some(instance) = instance {
            Ok(instance.get_admin_path(further_path))
        } else {
            Err("Node not found".to_string())
        }
    }

    fn get_transactions_path_for_node(
        &self,
        node_id: &NodeId,
        further_path: &str,
    ) -> Result<String, String> {
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);
        if let Some(instance) = instance {
            Ok(instance.get_transactions_path(further_path))
        } else {
            Err("Node not found".to_string())
        }
    }

    fn get_list_nodes_path_for_node(
        &self,
        node_id: &NodeId,
        node_status: NodeStatus,
    ) -> Result<String, String> {
        let status_type = serde_json::to_string(&node_status).unwrap();
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);
        if let Some(instance) = instance {
            Ok(instance.get_node_admin_path(&format!("list?{}", status_type)))
        } else {
            Err("Node not found".to_string())
        }
    }

    fn shutdown(&mut self) {
        InMemoryHttpClusterState::shutdown(self);
    }
}

