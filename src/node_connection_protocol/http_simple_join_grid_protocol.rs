use std::sync::{Arc, Mutex};

use http::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Client;
use tfs::{tfs::{node_id::NodeId, node_service::NodeStatus}, transactions::{node_status_distributor, select_nodes, simple_join_grid}};
use tfs_http::app_config::MessageDispatcherConfig;
use tfs_http::http_message_dispatcher::HttpMessageDispatcher;
use tfs_http::transactions::simple_join_grid::v0_1_0::{StartSimpleJoinGridRequestDto, StartSimpleJoinGridResponseDto};
use tfs_http::tfs_http_app_shell::{middleware::middleware_config::MiddlewareFactoryConfig, TfsHttpAppShell};
use tfs_http::api_response::ApiResponse;
use crate::{AMBHttpClusterState, HttpClusterLookup, InMemoryHttpClusterState};
use tfs_node_cluster::{cluster_assertion::*, message_buffer_state_machine, node_cluster::NodeCluster, node_connection_protocol::NodeConnectionProtocol};
use tokio::runtime::Runtime;
use uuid::Uuid;


pub struct HttpSimpleJoinGridProtocol {
    tokio_runtime: Arc<Runtime>,
    http_cluster_state: AMBHttpClusterState,
    http_client: Client,
    validator_header_key: String,
    admin_headers: HeaderMap
}

impl HttpSimpleJoinGridProtocol {
    pub fn new(http_cluster_state: AMBHttpClusterState) -> Self {
        let tokio_runtime = Arc::new(Runtime::new().unwrap());
        let http_client = Client::new();
        let validator_header_key = InMemoryHttpClusterState::get_validator_header_key();

        Self {
            tokio_runtime,
            http_cluster_state,
            http_client,
            validator_header_key: validator_header_key.to_string(),
            admin_headers: HeaderMap::new()
        }
    }

    pub fn new_with_admin_headers(http_cluster_state: AMBHttpClusterState, admin_headers: Vec<(String, String)>) -> Self {
        let tokio_runtime = Arc::new(Runtime::new().unwrap());
        let http_client = Client::new();
        let validator_header_key = InMemoryHttpClusterState::get_validator_header_key();

        let mut headers = HeaderMap::new();
        for (key, value) in admin_headers {
            headers.append(
                key.parse::<HeaderName>().unwrap(),
                value.parse::<HeaderValue>().unwrap()
            );
        }

        Self {
            tokio_runtime,
            http_cluster_state,
            http_client,
            validator_header_key: validator_header_key.to_string(),
            admin_headers: headers
        }
    }

    pub fn setup_node_cluster_state(base_port: u16, num_nodes: usize, middleware_factory_config: MiddlewareFactoryConfig, admin_client_headers: Vec<(String, String)>) -> AMBHttpClusterState {
        use tfs_http::app_config::TransactionConfig;

        let mut http_state = InMemoryHttpClusterState::new(base_port);

        // Enable both join_grid and simple_join_grid for this protocol
        let enabled_transactions = vec![
            TransactionConfig {
                name: "join_grid".to_string(),
                version: "0.1.0".to_string(),
            },
            TransactionConfig {
                name: "simple_join_grid".to_string(),
                version: "0.1.0".to_string(),
            }
        ];

        for i in 0..num_nodes {
            let node_instance = http_state.setup_node_instance(
                i,
                middleware_factory_config.clone(),
                admin_client_headers.clone(),
                enabled_transactions.clone()
            );

            if node_instance.is_err() {
                panic!("Failed to setup node instance: {}", node_instance.err().unwrap());
            }
            http_state.instances.insert(i, node_instance.unwrap());
        }

        Arc::new(Mutex::new(Box::new(http_state)))
    }

    pub fn setup_cluster_with_n_connected_nodes(base_port: u16, num_nodes: usize, middleware_factory_config: MiddlewareFactoryConfig, admin_client_headers: Vec<(String, String)>) -> (AMBHttpClusterState, NodeCluster) {
        TfsHttpAppShell::init_tracing();

        let http_cluster_state = Self::setup_node_cluster_state(base_port, num_nodes, middleware_factory_config, admin_client_headers.clone());

        assert!(http_cluster_state.lock().unwrap().get_instances().len() == num_nodes);

        let mut node_cluster = NodeCluster::new_with_visualizer();

        let lookup = HttpClusterLookup::new(http_cluster_state.clone());

        node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

        node_cluster.start_nodes(num_nodes);

        let http_simple_join_grid_protocol = HttpSimpleJoinGridProtocol::new_with_admin_headers(http_cluster_state.clone(), admin_client_headers);

        http_simple_join_grid_protocol.setup_cluster(&mut node_cluster);

        let icn_id = node_cluster.get_node_id(0);

        for i in 1..num_nodes {
            let can_node = node_cluster.get_node_id(i);
            http_simple_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);
        }

        assert!(node_cluster.all_nodes_connected());

        (http_cluster_state, node_cluster)
    }

    fn connect_simple_join_grid(&self, cluster: &mut NodeCluster, icn_id: &NodeId, can_node: &NodeId) {
        // Get the start endpoint path for the candidate node
        let start_url = self.get_start_simple_join_grid_url(can_node);

        // Start the simple join grid process
        let gt_res = self.tokio_runtime.block_on(async {
            self.start_simple_join_grid_process(&start_url, icn_id).await
        });

        assert!(gt_res.is_ok());

        // Wait for nodes to be connected (Active status)
        cluster.wait_until_true(
            "Candidate node is active on ICN",
            &NodeStatusAssertion {
                host_node: icn_id.clone(),
                target_node: can_node.clone(),
                expected_status: NodeStatus::Active,
            },
        );

        cluster.wait_until_true(
            "ICN is active on candidate node",
            &NodeStatusAssertion {
                host_node: can_node.clone(),
                target_node: icn_id.clone(),
                expected_status: NodeStatus::Active,
            },
        );
    }

    async fn start_simple_join_grid_process(
        &self,
        start_url: &str,
        target_node_id: &NodeId,
    ) -> Result<Uuid, String> {
        println!("Starting simple join grid process: {}", start_url);

        let resp = self
            .http_client
            .post(start_url)
            .headers(self.admin_headers.clone())
            .json(&StartSimpleJoinGridRequestDto {
                target_node_id: target_node_id.clone(),
            })
            .send()
            .await;

        assert!(resp.is_ok());
        let resp = resp.unwrap();
        assert_eq!(200, resp.status());
        let response: ApiResponse<StartSimpleJoinGridResponseDto> =
            resp.json().await.map_err(|e| format!("Failed to parse JSON: {}", e))?;

        if !response.success {
            println!("{:?}", response.error);
            return Err(response.error.unwrap_or_else(|| "Failed".to_string()));
        } else {
            return Ok(response.data.unwrap().transaction_uuid);
        }
    }

    fn get_start_simple_join_grid_url(&self, node_id: &NodeId) -> String {
        self.http_cluster_state
            .lock()
            .unwrap()
            .get_transactions_path_for_node(node_id, "simple_join_grid/v0_1_0/start")
            .map_err(|_| {
                panic!("Could not find simple join grid start path for node: {}", node_id)
            })
            .unwrap()
    }
}

impl NodeConnectionProtocol for HttpSimpleJoinGridProtocol {
    fn setup_cluster(&self, cluster: &mut NodeCluster) {
        cluster.add_state_machine_constructor_for_all_nodes(
            &simple_join_grid::v0_1_0::state_machine_type(),
            simple_join_grid::v0_1_0::get_constructor,
        );
        cluster.add_state_machine_constructor_for_all_nodes(
            &node_status_distributor::v0_1_0::state_machine_type(),
            node_status_distributor::v0_1_0::get_constructor,
        );
        cluster.add_state_machine_constructor_for_all_nodes(
            &select_nodes::v0_1_0::state_machine_type(),
            select_nodes::v0_1_0::get_constructor,
        );
        cluster.add_state_machine_constructor_for_all_nodes(
            &message_buffer_state_machine::state_machine_type(),
            message_buffer_state_machine::get_constructor,
        );

        let validator_header_key = self.validator_header_key.clone();
        cluster.add_message_dispatcher_to_cluster_for_all_nodes("http", &move || {
            let config = MessageDispatcherConfig {
                protocol: Some("http".to_owned()),
                validator_header_name: Some(validator_header_key.clone()),
            };
            Box::new(HttpMessageDispatcher::new_with_config(config))
        });
    }

    fn connect_node(&self, cluster: &mut NodeCluster, icn_id: &NodeId, new_node_id: &NodeId) {
        self.connect_simple_join_grid(cluster, icn_id, new_node_id)
    }

    fn connect_cluster(&self, node_cluster: &mut NodeCluster, num_nodes: usize) {
        let icn_id = node_cluster.get_node_id(0);

        for i in 1..num_nodes {
            let can_node = node_cluster.get_node_id(i);
            self.connect_node(node_cluster, &icn_id, &can_node);
        }
    }
}

