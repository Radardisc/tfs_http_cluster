use reqwest::StatusCode;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::runtime::Handle;
use uuid::Uuid;

use tfs::app::{ApplicationError, IncomingMessage};
use tfs::app_interface::AppInterface;
use tfs::state_machine::state_machine_factory::StateMachineType;
use tfs::state_machine::{OutgoingSystemMessageFromTransactionFn, StateMachineConstructor};
use tfs::tfs::cluster_events::{ClusterEvent, EventFilter};
use tfs::tfs::grid_transaction::{GridTransaction, GridTransactionId, StartTransactionRequest};
use tfs::tfs::grid_transaction_chain::grid_transaction_chain_registry::ChainEventCallback;
use tfs::tfs::grid_transaction_chain::StartChainTransactionRequest;
use tfs::tfs::grid_transaction_service::{GridTransactionServiceQuery, GridTransactionStatus};
use tfs::tfs::message_processor::{MessageDispatcher, MessageProcessorError};
use tfs::tfs::node_id::NodeId;
use tfs::tfs::node_service::{
    CandidateNodeQuery, NodeServiceError, NodeServiceListNodesRequest, NodeStatus, QuorumRequest,
    QuorumRequestResult,
};
use tfs::tfs_app_interface::TFSAppInterface;
use tfs_http::api_response::ApiResponse;
use tfs_http::tfs_http_app_shell::admin_node_routes::{ListNodesQueryParams, NodeIdListResponseDto};
use tfs_http::tfs_http_app_shell::request_types::NewTransactionRequestDto;

use super::http_endpoints::HttpEndpoints;
use super::tfs_http_client::TfsHttpClient;

/// HTTP-based AppInterface for in-process nodes
///
/// This implementation of AppInterface uses HTTP requests to interact with
/// the node's web server. It's used for in-process nodes running within
/// the test process.
pub struct HttpAppInterface {
    app_arc: TFSAppInterface,
    http_client: TfsHttpClient,
    this_node_id: NodeId,
}

impl HttpAppInterface {
    pub fn new(
        app_arc: TFSAppInterface,
        _tokio_handle: Handle,
        http_endpoints: &HttpEndpoints,
        default_headers: Vec<(String, String)>,
    ) -> Self {
        let this_node_id = app_arc.get_this_node_id();
        let http_client = TfsHttpClient::new(http_endpoints.clone(), default_headers);

        HttpAppInterface {
            app_arc,
            http_client,
            this_node_id,
        }
    }

    fn do_server_request(
        &self,
        method: &str,
        path: &str,
        body: Option<String>,
    ) -> (StatusCode, Value) {
        self.http_client.do_server_request(method, path, body)
    }

    fn endpoints(&self) -> &HttpEndpoints {
        self.http_client.endpoints()
    }

    // Conversion functions
    pub fn convert_transaction_request_to_message(&self, request: &StartTransactionRequest) -> String {
        let req = NewTransactionRequestDto {
            state_machine_type: request.transaction_type.clone(),
            role: request.requested_role.clone(),
            initial_message: request.initial_request.clone(),
        };

        serde_json::to_string(&req).unwrap()
    }

    pub fn convert_response_to_grid_transaction_id(
        &self,
        state_machine_type: &StateMachineType,
        response: Value,
    ) -> Result<GridTransactionId, ApplicationError> {
        Ok(GridTransactionId {
            transaction_uuid: Uuid::parse_str(response["data"].as_str().unwrap()).unwrap(),
            state_machine_type: state_machine_type.clone(),
            trace_label: None,
        })
    }

    pub fn convert_response_to_transaction_list(
        &self,
        response: &Value,
    ) -> Result<Vec<GridTransaction>, ApplicationError> {
        Ok(serde_json::from_str(response["data"].as_str().unwrap()).unwrap())
    }

    pub fn convert_response_to_transaction_status(&self, response: Value) -> GridTransactionStatus {
        match &response["data"] {
            serde_json::Value::String(status_str) => {
                // Try to parse the string into our enum
                GridTransactionStatus::from(status_str)
            }
            // If data field is not a string or missing, return Unknown
            other => {
                println!("Got unexpected data response {:?}", other);
                GridTransactionStatus::Unknown
            }
        }
    }

    pub fn extract_node_ids(json_value: Value) -> Result<NodeIdListResponseDto, String> {
        // Convert serde_json::Error to String if deserialization fails
        let response: ApiResponse<NodeIdListResponseDto> = serde_json::from_value(json_value)
            .map_err(|e| format!("Deserialization error: {}", e))?;

        // extract_data already returns Result<T, String>
        response.extract_data()
    }

    pub fn convert_response_to_node_list(
        &self,
        response: Value,
    ) -> Result<Vec<NodeId>, NodeServiceError> {
        match Self::extract_node_ids(response) {
            Ok(node_ids) => Ok(node_ids.nodes.iter().map(|x| x.to_node_id()).collect()),
            Err(_) => Err(NodeServiceError::Failed),
        }
    }

    pub fn convert_response_to_confirmed_nodes(&self, response: &Value) -> i32 {
        println!("Response: {}", response);
        match response["data"].as_i64() {
            Some(num) => num as i32,
            _ => {
                // Handle error case - could log an error
                println!("Failed to extract data as integer from response");
                0 // Return default value
            }
        }
    }

    pub fn convert_response_to_node_status(&self, response: &Value) -> NodeStatus {
        match &response["data"] {
            serde_json::Value::String(status_str) => {
                // Try to parse the string into our enum
                NodeStatus::from(status_str)
            }
            // If data field is not a string or missing, return Unknown
            other => {
                println!("Got unexpected data response {:?}", other);
                NodeStatus::Unknown
            }
        }
    }

    pub fn convert_events_to_message(&self, events: &[ClusterEvent]) -> String {
        serde_json::to_string(events).unwrap()
    }

    pub fn convert_event_filter_to_message(&self, filter: &EventFilter) -> String {
        serde_json::to_string(filter).unwrap()
    }

    pub fn convert_response_to_events(&self, response: &Value) -> Vec<ClusterEvent> {
        serde_json::from_str(response["data"].as_str().unwrap()).unwrap()
    }
}

impl AppInterface for HttpAppInterface {
    fn handle_incoming_message(
        &self,
        _incoming_message: &IncomingMessage,
    ) -> Result<Uuid, ApplicationError> {
        panic!("Not available. Use real http api")
    }

    fn add_state_machine_constructor(
        &self,
        sm_type: &StateMachineType,
        constructor: Box<dyn StateMachineConstructor>,
    ) -> Result<StateMachineType, ApplicationError> {
        self.app_arc
            .add_state_machine_constructor(sm_type, constructor)
    }

    fn add_state_machine_to_this_node(&self, sm_type: &StateMachineType) {
        self.app_arc.add_state_machine_to_this_node(sm_type);
    }

    fn get_first_local_admin_uuid(&self) -> Uuid {
        self.app_arc.get_first_local_admin_uuid()
    }

    fn add_message_dispatcher(
        &mut self,
        protocol: &str,
        message_dispatcher: Box<dyn MessageDispatcher>,
    ) -> Result<bool, MessageProcessorError> {
        self.app_arc
            .add_message_dispatcher(protocol, message_dispatcher)
    }

    fn list_state_machines(&self) -> Vec<StateMachineType> {
        self.app_arc.list_state_machines()
    }

    fn start_transaction(
        &self,
        request: &StartTransactionRequest,
    ) -> Result<GridTransactionId, ApplicationError> {
        let message = self.convert_transaction_request_to_message(request);
        let (status, response) = self.do_server_request(
            "POST",
            &self.endpoints().transactions_path,
            Some(message),
        );

        match status {
            StatusCode::OK => {
                self.convert_response_to_grid_transaction_id(&request.transaction_type, response)
            }
            _ => Err(ApplicationError::new("Failed to start transaction")),
        }
    }

    fn start_transaction_chain(
        &self,
        chain_request: &StartChainTransactionRequest,
    ) -> Result<Uuid, ApplicationError> {
        self.app_arc.start_transaction_chain(chain_request)
    }

    fn get_transactions(
        &self,
        query: &GridTransactionServiceQuery,
    ) -> Result<Vec<GridTransaction>, ApplicationError> {
        let (status, response) = self.do_server_request(
            "GET",
            &self.endpoints().get_transactions_path(query),
            None,
        );

        match status {
            StatusCode::OK => self.convert_response_to_transaction_list(&response),
            _ => Err(ApplicationError::new("Failed call to webserver")),
        }
    }

    fn transaction_status(&self, grid_transaction_id: &GridTransactionId) -> GridTransactionStatus {
        let path = self.endpoints().transaction_status_path(&grid_transaction_id);
        let (status, response) = self.do_server_request("GET", &path, None);
        assert_eq!(status, StatusCode::OK);
        self.convert_response_to_transaction_status(response)
    }

    fn list_nodes(
        &self,
        node_type: &NodeServiceListNodesRequest,
    ) -> Result<Vec<NodeId>, NodeServiceError> {
        let query_param = ListNodesQueryParams::to_query_param(node_type);
        let (status, response) = self.do_server_request(
            "GET",
            &self.endpoints().list_nodes_path_with_query(query_param),
            None,
        );

        match status {
            StatusCode::OK => self.convert_response_to_node_list(response),
            _ => {
                print!("Listing nodes gave status {:?} : {:?}", status, response);
                Err(NodeServiceError::Failed)
            }
        }
    }

    fn num_confirmed_nodes(&self) -> i32 {
        let (status, response) = self.do_server_request(
            "GET",
            &self.endpoints().nodes_confirmed_count_path,
            None,
        );
        if status != StatusCode::OK {
            panic!(
                "Failed to get confirmed nodes count: {} -> {}",
                &self.endpoints().nodes_confirmed_count_path,
                status
            )
        }
        self.convert_response_to_confirmed_nodes(&response)
    }

    fn get_node_id(&self, node_uuid: &Uuid) -> Option<(NodeId, NodeStatus)> {
        self.app_arc.get_node_id(node_uuid)
    }

    fn node_status(&self, node_uuid: &Uuid) -> NodeStatus {
        let path = self.endpoints().node_status_path(node_uuid);
        let (status, response) = self.do_server_request("GET", &path, None);
        assert_eq!(status, StatusCode::OK);
        self.convert_response_to_node_status(&response)
    }

    fn get_state(&self, transaction_id: &GridTransactionId) -> Option<String> {
        self.app_arc.get_state(transaction_id)
    }

    fn store_events(&self, events: &[ClusterEvent]) {
        let message = self.convert_events_to_message(events);
        let (status, _) = self.do_server_request("POST", &self.endpoints().events_path, Some(message));
        assert_eq!(status, StatusCode::OK);
    }

    fn query_node_events(&self, event_filter: &EventFilter) -> Vec<ClusterEvent> {
        let message = self.convert_event_filter_to_message(event_filter);
        let (status, response) = self.do_server_request(
            "POST",
            &self.endpoints().events_query_path,
            Some(message),
        );
        assert_eq!(status, StatusCode::OK);
        self.convert_response_to_events(&response)
    }

    fn get_candidate_node(
        &self,
        candidate_node_query: &CandidateNodeQuery,
    ) -> Vec<tfs::tfs::node_service::CandidateNode> {
        self.app_arc.get_candidate_node(candidate_node_query)
    }

    fn add_transaction_event_handler(
        &mut self,
        handler: OutgoingSystemMessageFromTransactionFn,
    ) {
        self.app_arc.add_transaction_event_handler(handler);
    }

    fn add_chain_event_handler(&mut self, handler: ChainEventCallback) {
        self.app_arc.add_chain_event_handler(handler);
    }

    fn select_active_nodes(
        &self,
        node_quorum_request: &QuorumRequest,
    ) -> Result<QuorumRequestResult, NodeServiceError> {
        self.app_arc.select_active_nodes(node_quorum_request)
    }

    fn get_this_node_id(&self) -> NodeId {
        self.this_node_id.clone()
    }

    fn get_this_node_id_ref(&self) -> &NodeId {
        &self.this_node_id
    }
}
