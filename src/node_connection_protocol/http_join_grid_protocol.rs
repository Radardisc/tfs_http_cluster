
use std::sync::{Arc, Mutex};

use http::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method};
use tfs::{tfs::{grid_transaction::GridTransactionId, node::NodeAdmin, node_id::NodeId, node_service::NodeStatus}, transactions::{join_grid::{self, v0_1_0::{candidate_node::CandidateNode, ApprovalResult}}, node_status_distributor, select_nodes}};
use tfs_http::app_config::MessageDispatcherConfig;
use tfs_http::http_message_dispatcher::HttpMessageDispatcher;
use tfs_http::transactions::join_grid::v0_1_0::{ApprovalResultRequestDto, JoinGridRequestStatusDto, NodeAdminDto, StartJoinGridProcessRequestDto, StartJoinGridProcessResponseDto};
use tfs_http::tfs_http_app_shell::{admin_node_routes::NodeIdListResponseDto, middleware::middleware_config::MiddlewareFactoryConfig, TfsHttpAppShell};
use tfs_http::api_response::ApiResponse;
use crate::{AMBHttpClusterState, HttpClusterLookup, InMemoryHttpClusterState};
use tfs_node_cluster::{cluster_assertion::*, message_buffer_state_machine, node_cluster::NodeCluster, node_connection_protocol::NodeConnectionProtocol};
use tokio::runtime::Runtime;
use uuid::Uuid;


pub struct HttpJoinGridProtocol {
    tokio_runtime: Arc<Runtime>,
    http_cluster_state: AMBHttpClusterState,
    http_client: Client,
    validator_header_key: String,
    admin_headers: HeaderMap,
    can_test_state_machine_state: bool
}

impl HttpJoinGridProtocol{
    pub fn new(http_cluster_state: AMBHttpClusterState) -> Self {
        let tokio_runtime = Arc::new(Runtime::new().unwrap());
        let http_client = Client::new();
        let validator_header_key = InMemoryHttpClusterState::get_validator_header_key();

        Self {
            tokio_runtime,
            http_cluster_state,
            http_client,
            validator_header_key: validator_header_key.to_string(),
            admin_headers: HeaderMap::new(),
            can_test_state_machine_state: true
        }
    }

    pub fn disable_state_machine_state_assertions(&mut self) {
        self.can_test_state_machine_state = false;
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
            admin_headers: headers,
            can_test_state_machine_state: true
        }
    }

    pub fn setup_node_cluster_state( base_port: u16, num_nodes: usize, middleware_factory_config: MiddlewareFactoryConfig, admin_client_headers: Vec<(String, String)>) -> AMBHttpClusterState {
        use tfs_http::app_config::TransactionConfig;

        // First create the HTTP cluster state with all nodes and servers
        let mut http_state = InMemoryHttpClusterState::new(base_port);

        // Enable only join_grid for this protocol
        let enabled_transactions = vec![
            TransactionConfig {
                name: "join_grid".to_string(),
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
        
        let http_join_grid_protocol = HttpJoinGridProtocol::new_with_admin_headers(http_cluster_state.clone(), admin_client_headers);
        
        http_join_grid_protocol.setup_cluster(&mut node_cluster);
        
        let icn_id = node_cluster.get_node_id(0);

        for i in 1..num_nodes {
            let can_node = node_cluster.get_node_id(i);
            http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);
        }

        assert!(node_cluster.all_nodes_connected());

        (http_cluster_state,node_cluster)


    }
}



impl HttpJoinGridProtocol{

    pub fn connect_node(&self, cluster: &mut NodeCluster, icn_id: &NodeId, can_node: &NodeId ){
        match cluster.num_confirmed_nodes(icn_id) {
            0 => {
                self.connect_via_icn_local_admin_only(cluster, icn_id, can_node)
            }
            1 => {
                self.connect_via_icn_and_san_nodes(cluster, icn_id, can_node)
            },
            2 => {
                self.connect_via_icn_and_san_nodes(cluster, icn_id, can_node)
            },
            _ => {
                self.connect_via_san_nodes(cluster, icn_id, can_node)
            }
        }
    }


    fn connect_via_icn_local_admin_only(&self, cluster: &mut NodeCluster, icn_id: &NodeId, can_node: &NodeId) {
        
        let node_admin = cluster.get_node_admin_for_node_id(can_node);

        let start_join_grid_process_url_on_local_node_path = self.get_start_join_grid_process_url_on_local_node_path_from_node(can_node);
        
        let gt_res = self.tokio_runtime.block_on( async {
            self.start_join_grid_process(&start_join_grid_process_url_on_local_node_path, &icn_id, node_admin).await
        });


        let grid_transaction_uuid = gt_res.unwrap();
        let grid_transaction_id = GridTransactionId{
            transaction_uuid: grid_transaction_uuid,
            state_machine_type: join_grid::v0_1_0::state_machine_type(),
            trace_label: None,
        };
        
        cluster.wait_until_true("Find transaction in both nodes", 
        &TransactionExistsForNodesAssertion{
            grid_transaction_id: grid_transaction_id.clone(),
            nodes: vec![icn_id.clone(), can_node.clone()],
        });

        if self.can_test_state_machine_state {
            cluster.wait_until_true("Candidate node join request has been accepted", 
            &StateMachineStateAssertion::<CandidateNode>{
                grid_transaction_id: grid_transaction_id.clone(),
                node_id: can_node.clone(),
                test_fun: |can_node: &CandidateNode|{
                    can_node.join_grid_request_accepted
                }
            });
        }

        cluster.wait_until_true("Ensure local admin confirmation expected on icn node", 
        &NodeStatusAssertion{
            host_node: icn_id.clone(), 
            target_node: can_node.clone(),
            expected_status: NodeStatus::CandidateNode
        });

        cluster.wait_until_true("Ensure icn node registered in the candidate node", 
        &NodeStatusAssertion{
            host_node: can_node.clone(), 
            target_node: icn_id.clone(),
            expected_status: NodeStatus::CandidateNode
        });

        self.ensure_pending_candidate_on_icn(icn_id, can_node);

        self.ensure_pending_join_grid_request_on_candidate(can_node, icn_id);

        self.send_approval_result(cluster, icn_id, can_node);
        
        if self.can_test_state_machine_state {
            cluster.wait_until_true("Candidate node is approved", 
            &StateMachineStateAssertion::<CandidateNode>{
                grid_transaction_id: grid_transaction_id.clone(),
                node_id: can_node.clone(),
                test_fun: |can_node: &CandidateNode|{
                    let res = &can_node.approval_result;
                    if res.is_some() {
                        let ar = res.clone().unwrap();
                        ar.approved
                    } else {
                        false
                    }
                }
            });
        }

        cluster.wait_until_true("Ensure node is confirmed in icn", 
        &NodeStatusAssertion{
            host_node: icn_id.clone(), 
            target_node: can_node.clone(),
            expected_status: NodeStatus::Active
        });

        cluster.wait_until_true("Ensure icn node is confirmed in candidate node", 
        &NodeStatusAssertion{
            host_node: can_node.clone(), 
            target_node: icn_id.clone(),
            expected_status: NodeStatus::Active
        });
    }

    async fn make_request<T, U>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&U>,
    ) -> Result<T, String>
    where
        T: serde::de::DeserializeOwned,
        U: serde::Serialize + ?Sized,
    {
        let request_builder = match method {
            reqwest::Method::GET => self.http_client.get(path),
            reqwest::Method::POST => self.http_client.post(path),
            reqwest::Method::PUT => self.http_client.put(path),
            reqwest::Method::DELETE => self.http_client.delete(path),
            reqwest::Method::PATCH => self.http_client.patch(path),
            _ => return Err(format!("Unsupported HTTP method: {}", method)),
        };
    
        // Add body if provided
        let request_builder = if let Some(body_data) = body {
            request_builder.json(body_data)
        } else {
            request_builder
        };

        let request_builder = request_builder.headers(self.admin_headers.clone());
    
        // Send request
        let resp = request_builder.send().await
            .map_err(|e| format!("Request failed: {}", e))?;
        
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("Request failed with status: {}", status));
        }
    
        // Parse response
        let response: ApiResponse<T> = resp.json().await
            .map_err(|e| format!("Failed to parse JSON: {}", e))?;
    
        if !response.success {
            Err(response.error.unwrap_or_else(|| "Failed".to_string()))
        } else {
            response.data.ok_or_else(|| "No data in response".to_string())
        }
    }
    
    // Helper method for blocking contexts
    fn request<T, U>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&U>,
    ) -> Result<T, String>
    where
        T: serde::de::DeserializeOwned,
        U: serde::Serialize + ?Sized,
    {
        self.tokio_runtime.block_on(self.make_request::<T, U>(method, path, body))
    }


    fn ensure_pending_candidate_on_icn(&self, icn_id: &NodeId, can_node: &NodeId){
        let list_candidate_nodes_path_on_icn = self.get_list_nodes_path_for_node(icn_id, NodeStatus::CandidateNode);

        let node_list_res:  Result<NodeIdListResponseDto, String> = self.request(Method::GET, &list_candidate_nodes_path_on_icn, None::<&str>);

        assert!(node_list_res.is_ok());

        let list = node_list_res.unwrap();

        assert!(list.nodes.iter().filter(|x| x.uuid == can_node.node_uuid ).count() ==1)

    }

    fn ensure_pending_join_grid_request_on_candidate(&self, can_node: &NodeId, icn_id: &NodeId) {
        let pending_join_grid_request_on_candidate = self.get_pending_join_grid_request_for_node(can_node);

        let res: Result<JoinGridRequestStatusDto, String> = self.request(Method::GET, &pending_join_grid_request_on_candidate, None::<&str>);

        assert!(res.is_ok());

        let pending_request_status = res.unwrap();

        assert!(pending_request_status.approval_result.is_none());

        assert!(pending_request_status.initial_contact_node.is_some());

        assert!(pending_request_status.initial_contact_node.unwrap().uuid == icn_id.node_uuid)
    }

    fn send_approval_result(&self, cluster: &NodeCluster, icn_id: &NodeId, can_node: &NodeId) {
        let approval_result_path: String = self.get_approval_result_path_for_node(icn_id);
        let node_admin = cluster.get_node_admin_for_node_id(icn_id);
    
        self.tokio_runtime.block_on( async {
            self.send_approval_result_to_node(&approval_result_path, &node_admin.admin_uuid, &can_node.node_uuid).await
        });
    }
    
    fn connect_via_icn_and_san_nodes(&self, cluster: &mut NodeCluster, icn_id: &NodeId, can_node: &NodeId) {
        
        let node_admin = cluster.get_node_admin_for_node_id(can_node);
        
        let start_join_grid_process_url_on_local_node = self.get_start_join_grid_process_url_on_local_node_path_from_node(can_node);

        let gt_res = self.tokio_runtime.block_on( async {
            self.start_join_grid_process(&start_join_grid_process_url_on_local_node, &icn_id, node_admin).await
        });

        let grid_transaction_uuid = gt_res.unwrap();
        let grid_transaction_id = GridTransactionId{
            transaction_uuid: grid_transaction_uuid,
            state_machine_type: join_grid::v0_1_0::state_machine_type(),
            trace_label: None,
        };

        let active_peer_nodes = cluster.get_active_node_ids(icn_id);

        let mut all_participating_nodes= vec![icn_id.clone(), can_node.clone()];
        
        all_participating_nodes.extend(active_peer_nodes.clone());
        
        cluster.wait_until_true("Find transaction in all nodes", 
        &TransactionExistsForNodesAssertion{
            grid_transaction_id: grid_transaction_id.clone(),
            nodes: all_participating_nodes,
        });

        cluster.wait_until_true("Ensure local admin confirmation expected on icn node", 
        &NodeStatusAssertion{
            host_node: icn_id.clone(), 
            target_node: can_node.clone(),
            expected_status: NodeStatus::CandidateNode
        });

        active_peer_nodes.iter().for_each(|node| {
            cluster.wait_until_true("Ensure local admin confirmation expected on san node", 
            &NodeStatusAssertion{
                host_node: node.clone(), 
                target_node: can_node.clone(),
                expected_status: NodeStatus::CandidateNode
            });
        });

        if self.can_test_state_machine_state {
            cluster.wait_until_true("Candidate node join request has been accepted", 
            &StateMachineStateAssertion::<CandidateNode>{
                grid_transaction_id: grid_transaction_id.clone(),
                node_id: can_node.clone(),
                test_fun: |can_node: &CandidateNode|{
                    can_node.join_grid_request_accepted
                }
            });
        }

        cluster.wait_until_true("Ensure icn node status on can node 2", 
        &NodeStatusAssertion{
            host_node: can_node.clone(), 
            target_node: icn_id.clone(),
            expected_status: NodeStatus::CandidateNode
        });

        let approval_result_path_for_node = self.get_approval_result_path_for_node(icn_id);
        let node_admin = cluster.get_node_admin_for_node_id(icn_id);
        self.tokio_runtime.block_on( async {
            self.send_approval_result_to_node(&approval_result_path_for_node, &node_admin.admin_uuid, &can_node.node_uuid).await
        });


        active_peer_nodes.iter().for_each(|node_id| {
            let approval_result_path_for_node = self.get_approval_result_path_for_node(node_id);
            let node_admin = cluster.get_node_admin_for_node_id(node_id);
            self.tokio_runtime.block_on( async {
                self.send_approval_result_to_node(&approval_result_path_for_node, &node_admin.admin_uuid, &can_node.node_uuid).await
            });
        });

        if self.can_test_state_machine_state {
            cluster.wait_until_true("Candidate node 2 is approved on candidate node 2", 
            &StateMachineStateAssertion::<CandidateNode>{
                grid_transaction_id: grid_transaction_id.clone(),
                node_id: can_node.clone(),
                test_fun: |can_node: &CandidateNode|{
                    let res = &can_node.approval_result;
                    if res.is_some() {
                        let ar = res.clone().unwrap();
                        ar.approved
                    } else {
                        false
                    }
                }
            });
        }

        cluster.wait_until_true("Ensure Active icn node status on can node 2", 
        &NodeStatusAssertion{
            host_node: can_node.clone(), 
            target_node: icn_id.clone(),
            expected_status: NodeStatus::Active
        });

        cluster.wait_until_true("Ensure Active can node 2 status on icn node ", 
        &NodeStatusAssertion{
            host_node: icn_id.clone(), 
            target_node: can_node.clone(),
            expected_status: NodeStatus::Active
        });

        active_peer_nodes.iter().for_each(|node| {
            cluster.wait_until_true("Ensure Active can node 2 status on can node 1", 
            &NodeStatusAssertion{
                host_node: node.clone(), 
                target_node: can_node.clone(),
                expected_status: NodeStatus::Active
            });

            cluster.wait_until_true("Ensure Active node status on can node 2 for can node 1 //TODO Gossip", 
            &NodeStatusAssertion{
                host_node: can_node.clone(), 
                target_node: node.clone(),
                expected_status: NodeStatus::Active
            });
        });
    
    }


    fn connect_via_san_nodes(&self, cluster: &mut NodeCluster, icn_id: &NodeId, can_node: &NodeId) {

        let node_admin = cluster.get_node_admin_for_node_id(can_node);
        
        let start_join_grid_process_url_on_local_node = self.get_start_join_grid_process_url_on_local_node_path_from_node(can_node);

        let gt_res = self.tokio_runtime.block_on( async {
            self.start_join_grid_process(&start_join_grid_process_url_on_local_node, &icn_id, node_admin).await
        });

        let grid_transaction_uuid = gt_res.unwrap();
        let grid_transaction_id = GridTransactionId{
            transaction_uuid: grid_transaction_uuid,
            state_machine_type: join_grid::v0_1_0::state_machine_type(),
            trace_label: None,
        };

        cluster.wait_until_true("Transaction appears in required quorum", 
        &TransactionExistsForXNodesAssertion{
            grid_transaction_id: grid_transaction_id.clone(),
            num_nodes: 1 + 1 + 3
        });

        let participating_nodes : Vec<NodeId> = cluster.get_participating_nodes(&grid_transaction_id);

        let san_nodes : Vec<NodeId> = participating_nodes.iter().filter(|node|{ *node != icn_id && *node != can_node}).cloned().collect();

        cluster.wait_until_true("Ensure local admin confirmation expected on san node", 
            &NodeStatusAssertion{
                host_node: icn_id.clone(), 
                target_node: can_node.clone(),
                expected_status: NodeStatus::CandidateNode
            });

        san_nodes.iter().for_each(|node| {
            cluster.wait_until_true("Ensure local admin confirmation expected on san node", 
            &NodeStatusAssertion{
                host_node: node.clone(), 
                target_node: can_node.clone(),
                expected_status: NodeStatus::CandidateNode
            });
        });

        san_nodes.iter().for_each(|san_node| {
            let approval_result_path_for_node = self.get_approval_result_path_for_node(san_node);
            let node_admin = cluster.get_node_admin_for_node_id(san_node);
            self.tokio_runtime.block_on( async {
                self.send_approval_result_to_node(&approval_result_path_for_node, &node_admin.admin_uuid, &can_node.node_uuid).await
            });
        });

        if self.can_test_state_machine_state {
            cluster.wait_until_true("Candidate node 2 is approved on candidate node 2", 
            &StateMachineStateAssertion::<CandidateNode>{
                grid_transaction_id: grid_transaction_id.clone(),
                node_id: can_node.clone(),
                test_fun: |can_node: &CandidateNode|{
                    let res = &can_node.approval_result;
                    if res.is_some() {
                        let ar = res.clone().unwrap();
                        ar.approved
                    } else {
                        false
                    }
                }
            });
        }

        san_nodes.iter().for_each(|san_node| {
            cluster.wait_until_true("Ensure Active can node 2 status on can node 1", 
            &NodeStatusAssertion{
                host_node: san_node.clone(), 
                target_node: can_node.clone(),
                expected_status: NodeStatus::Active
            });

            cluster.wait_until_true("Ensure Active node status on can node 2 for can node 1 //TODO Gossip", 
            &NodeStatusAssertion{
                host_node: can_node.clone(), 
                target_node: san_node.clone(),
                expected_status: NodeStatus::Active
            });
        });
    }



    async fn start_join_grid_process(
        &self, 
        start_join_grid_process_url_on_local_node_path: &str, 
        icn_id: &NodeId, 
        local_node_admin: NodeAdmin
    ) -> Result<Uuid, String> {

        println!("Starting join grid process: {}", start_join_grid_process_url_on_local_node_path);

        let resp = self.http_client.post(start_join_grid_process_url_on_local_node_path).headers(self.admin_headers.clone()).json(&StartJoinGridProcessRequestDto { 
            initial_contact_node: icn_id.clone(), 
            requesting_admin: Some(NodeAdminDto{
                admin_uuid: local_node_admin.admin_uuid,
                name: local_node_admin.name,
                contact_info: local_node_admin.contact_info,
            })
        }).send().await;

        assert!(resp.is_ok());
        let resp = resp.unwrap();
        assert_eq!( 200, resp.status());
        let response: ApiResponse<StartJoinGridProcessResponseDto> = resp.json().await.map_err(|e| format!("Failed to parse JSON: {}", e))?;

        if !response.success {
            println!("{:?}", response.error);
            return Err(response.error.unwrap_or_else(||{"Failed".to_string()}));
        } else {
            return Ok(response.data.unwrap().transaction_uuid);
        }
            
    }


    async fn send_approval_result_to_node(&self, approval_result_path: &str, admin_uuid: &Uuid,  node_to_approve_uuid: &Uuid) {

        println!("Approving join grid process: {}", approval_result_path);

        let resp = self.http_client.post(approval_result_path).headers(self.admin_headers.clone()).json(&ApprovalResultRequestDto {
            approval_result: ApprovalResult{
                approved: true,
                comment: "Approved".to_string()
            },
            node_admin: NodeAdminDto{
                admin_uuid: *admin_uuid, 
                name: "test_protocol".to_string(),
                contact_info: None
            },
            node_to_approve_uuid: *node_to_approve_uuid
        }).send().await;

        assert!(resp.is_ok());
        let resp = resp.unwrap();
        assert_eq!(resp.status(), 200);
        let response: ApiResponse<Uuid> = resp.json().await.map_err(|e| format!("Failed to parse JSON: {}", e)).unwrap();

        if !response.success {
            panic!("Failed to send approval result")
        }
    }
    
    fn get_approval_result_path_for_node(&self, node_id: &NodeId) -> String {
        self.http_cluster_state.lock().unwrap().get_transactions_path_for_node(node_id, "join_grid/v0_1_0/approval_result").map_err(|_| {
            panic!("Could not find approval result path for node: {}", node_id)
        }).unwrap()
    }
    
    fn get_start_join_grid_process_url_on_local_node_path_from_node(&self, node_id: &NodeId) ->  String {
        self.http_cluster_state.lock().unwrap().get_transactions_path_for_node(node_id, "join_grid/v0_1_0/start_join_grid_process").map_err(|_| {
            panic!("Could not find approval result path for node: {}", node_id)
        }).unwrap()
    }

    fn get_list_nodes_path_for_node(&self, node_id: &NodeId, node_status: NodeStatus) -> String {
        
        self.http_cluster_state.lock().unwrap().get_list_nodes_path_for_node(node_id, node_status).map_err(|_| {
            panic!("Could not find approval result path for node: {}", node_id)
        }).unwrap()
    }

    fn get_pending_join_grid_request_for_node(&self, node_id: &NodeId) -> String{
        self.http_cluster_state.lock().unwrap().get_transactions_path_for_node(node_id, "join_grid/v0_1_0/join_request_status").map_err(|_| {
            panic!("Could not find approval result path for node: {}", node_id)
        }).unwrap()
    }
}

impl NodeConnectionProtocol for HttpJoinGridProtocol {

    fn setup_cluster(&self, cluster: &mut NodeCluster) {
        cluster.add_state_machine_constructor_for_all_nodes( &tfs::transactions::join_grid::v0_1_0::state_machine_type(), join_grid::v0_1_0::get_constructor);
        cluster.add_state_machine_constructor_for_all_nodes( &node_status_distributor::v0_1_0::state_machine_type(), node_status_distributor::v0_1_0::get_constructor);
        cluster.add_state_machine_constructor_for_all_nodes( &select_nodes::v0_1_0::state_machine_type(), select_nodes::v0_1_0::get_constructor);
        cluster.add_state_machine_constructor_for_all_nodes( &message_buffer_state_machine::state_machine_type(), message_buffer_state_machine::get_constructor);

        let validator_header_key = self.validator_header_key.clone();
        cluster.add_message_dispatcher_to_cluster_for_all_nodes("http", &move|| {
            let config = MessageDispatcherConfig {
                validator_header_name: Some(validator_header_key.clone()),
                protocol: Some("http".to_owned()),
            };
            Box::new(HttpMessageDispatcher::new_with_config(config))
        });
    }

    fn connect_node(&self, cluster: &mut NodeCluster, icn_id: &NodeId, new_node_id: &NodeId) {
        self.connect_node(cluster, icn_id, new_node_id)
    }
    
    fn connect_cluster(&self, node_cluster: &mut NodeCluster, num_nodes: usize) {
        let icn_id = node_cluster.get_node_id(0);
    
        for i in 1..num_nodes {
            let can_node = node_cluster.get_node_id(i);
            self.connect_node(node_cluster, &icn_id, &can_node);
        }
    }


    
}


