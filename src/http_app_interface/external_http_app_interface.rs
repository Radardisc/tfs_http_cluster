/// AppInterface for external Docker nodes
///
/// These nodes are managed externally (running in Docker containers).
/// This interface uses HTTP client to interact with external nodes via HTTP endpoints.
/// Methods that don't make sense for external nodes (like add_state_machine_constructor)
/// return errors since we cannot directly control external node configuration.

use super::tfs_http_client::TfsHttpClient;
use super::http_endpoints::HttpEndpoints;
use tfs_http::tfs_http_app_shell::admin_node_routes::{ListNodesQueryParams, NodeIdListResponseDto};
use tfs_http::tfs_http_app_shell::request_types::NewTransactionRequestDto;
use tfs_http::api_response::ApiResponse;
use reqwest::StatusCode;
use serde_json::Value;
use tokio::runtime::Handle;
use tfs::{app::{ApplicationError, IncomingMessage}, tfs::{cluster_events::{ClusterEvent, EventFilter}}};
use tfs::tfs::node_service::{CandidateNode, CandidateNodeQuery, NodeServiceError, NodeServiceListNodesRequest, NodeStatus, QuorumRequest, QuorumRequestResult};
use tfs::tfs::node_id::NodeId;
use tfs::tfs::message_processor::{MessageDispatcher, MessageProcessorError};
use tfs::tfs::grid_transaction_service::{GridTransactionServiceQuery, GridTransactionStatus};
use tfs::tfs::grid_transaction_chain::{grid_transaction_chain_registry::ChainEventCallback, StartChainTransactionRequest};
use tfs::tfs::grid_transaction::{GridTransaction, GridTransactionId, StartTransactionRequest};
use tfs::state_machine::{state_machine_factory::StateMachineType, StateMachineConstructor, OutgoingSystemMessageFromTransactionFn};
use tfs::app_interface::AppInterface;
use uuid::Uuid;

pub struct ExternalHttpAppInterface {
    node_id: NodeId,
    http_client: TfsHttpClient,
}

impl ExternalHttpAppInterface {
    pub fn new(node_id: NodeId, _tokio_handle: Handle, http_endpoints: HttpEndpoints, default_headers: Vec<(String, String)>) -> Self {
        let http_client = TfsHttpClient::new(
            http_endpoints,
            default_headers
        );

        Self {
            node_id,
            http_client,
        }
    }

    fn do_server_request(
        &self,
        method: &str,
        path: &str,
        body: Option<String>
    ) -> (StatusCode, serde_json::Value) {
        self.http_client.do_server_request(method, path, body)
    }

    fn endpoints(&self) -> &HttpEndpoints {
        self.http_client.endpoints()
    }

    // Conversion helper methods
    fn convert_transaction_request_to_message(&self, request: &StartTransactionRequest) -> String {
        let req = NewTransactionRequestDto {
            state_machine_type: request.transaction_type.clone(),
            role: request.requested_role.clone(),
            initial_message: request.initial_request.clone()
        };
        serde_json::to_string(&req).unwrap()
    }

    fn convert_response_to_grid_transaction_id(&self, state_machine_type: &StateMachineType, response: Value) -> Result<GridTransactionId, ApplicationError> {
        Ok(GridTransactionId {
            transaction_uuid: Uuid::parse_str(response["data"].as_str().unwrap()).unwrap(),
            state_machine_type: state_machine_type.clone(),
            trace_label: None,
        })
    }

    fn convert_response_to_transaction_list(&self, response: &Value) -> Result<Vec<GridTransaction>, ApplicationError> {
        Ok(serde_json::from_str(response["data"].as_str().unwrap()).unwrap())
    }

    fn convert_response_to_transaction_status(&self, response: Value) -> GridTransactionStatus {
        match &response["data"] {
            Value::String(status_str) => GridTransactionStatus::from(status_str),
            other => {
                println!("Got unexpected data response {:?}", other);
                GridTransactionStatus::Unknown
            }
        }
    }

    fn convert_response_to_node_list(&self, response: Value) -> Result<Vec<NodeId>, NodeServiceError> {
        match Self::extract_node_ids(response) {
            Ok(node_ids) => Ok(node_ids.nodes.iter().map(|x| x.to_node_id()).collect()),
            Err(_) => Err(NodeServiceError::Failed)
        }
    }

    fn extract_node_ids(json_value: Value) -> Result<NodeIdListResponseDto, String> {
        let response: ApiResponse<NodeIdListResponseDto> = serde_json::from_value(json_value)
            .map_err(|e| format!("Deserialization error: {}", e))?;
        response.extract_data()
    }

    fn convert_response_to_confirmed_nodes(&self, response: &Value) -> i32 {
        match response["data"].as_i64() {
            Some(num) => num as i32,
            _ => {
                println!("Failed to extract data as integer from response");
                0
            }
        }
    }

    fn convert_response_to_node_status(&self, response: &Value) -> NodeStatus {
        match &response["data"] {
            Value::String(status_str) => NodeStatus::from(status_str),
            other => {
                println!("Got unexpected data response {:?}", other);
                NodeStatus::Unknown
            }
        }
    }

    fn convert_events_to_message(&self, events: &[ClusterEvent]) -> String {
        serde_json::to_string(events).unwrap()
    }

    fn convert_event_filter_to_message(&self, filter: &EventFilter) -> String {
        serde_json::to_string(filter).unwrap()
    }

    fn convert_response_to_events(&self, response: &Value) -> Vec<ClusterEvent> {
        serde_json::from_str(response["data"].as_str().unwrap()).unwrap()
    }
}

impl AppInterface for ExternalHttpAppInterface {
    fn get_this_node_id(&self) -> NodeId {
        self.node_id.clone()
    }

    fn get_this_node_id_ref(&self) -> &NodeId {
        &self.node_id
    }

    fn get_candidate_node(&self, _candidate_node_query: &CandidateNodeQuery) -> Vec<CandidateNode> {
        vec![] // Return empty for external nodes
    }

    fn add_transaction_event_handler(&mut self, _handler: OutgoingSystemMessageFromTransactionFn) {
        // No-op for external nodes
    }

    fn add_chain_event_handler(&mut self, _handler: ChainEventCallback) {
        // No-op for external nodes
    }

    fn add_state_machine_constructor(&self, _sm_type: &StateMachineType, _constructor: Box<dyn StateMachineConstructor>) ->
        Result<StateMachineType, ApplicationError> {
        Err(ApplicationError::new("Cannot add state machine constructors to external Docker nodes"))
    }

    fn add_state_machine_to_this_node(&self, _sm_type: &StateMachineType) {
        // No-op for external nodes
    }

    fn list_state_machines(&self) -> Vec<StateMachineType> {
        vec![]
    }

    fn start_transaction(&self, request: &StartTransactionRequest) -> Result<GridTransactionId, ApplicationError> {
        let message = self.convert_transaction_request_to_message(request);
        let (status, response) = self.do_server_request("POST", &self.endpoints().transactions_path, Some(message));

        match status {
            StatusCode::OK => self.convert_response_to_grid_transaction_id(&request.transaction_type, response),
            _ => Err(ApplicationError::new("Failed to start transaction"))
        }
    }

    fn start_transaction_chain(&self, _chain_request: &StartChainTransactionRequest) -> Result<Uuid, ApplicationError> {
        Err(ApplicationError::new("Cannot start transaction chains on external Docker nodes - use HTTP API instead"))
    }

    fn handle_incoming_message(&self, _incoming_message: &IncomingMessage) -> Result<Uuid, ApplicationError> {
        Err(ApplicationError::new("Cannot handle incoming messages on external Docker nodes"))
    }

    fn get_transactions(&self, query: &GridTransactionServiceQuery) -> Result<Vec<GridTransaction>, ApplicationError> {
        let (status, response) = self.do_server_request("GET", &self.endpoints().get_transactions_path(query), None);

        match status {
            StatusCode::OK => self.convert_response_to_transaction_list(&response),
            _ => Err(ApplicationError::new("Failed call to webserver"))
        }
    }

    fn transaction_status(&self, grid_transaction_id: &GridTransactionId) -> GridTransactionStatus {
        let path = self.endpoints().transaction_status_path(grid_transaction_id);
        let (status, response) = self.do_server_request("GET", &path, None);
        assert_eq!(status, StatusCode::OK);
        self.convert_response_to_transaction_status(response)
    }

    fn list_nodes(&self, node_type: &NodeServiceListNodesRequest) -> Result<Vec<NodeId>, NodeServiceError> {
        let query_param = ListNodesQueryParams::to_query_param(node_type);
        let (status, response) = self.do_server_request("GET", &self.endpoints().list_nodes_path_with_query(query_param), None);

        match status {
            StatusCode::OK => self.convert_response_to_node_list(response),
            _ => {
                print!("Listing nodes gave status {:?} : {:?}", status, response);
                Err(NodeServiceError::Failed)
            }
        }
    }

    fn num_confirmed_nodes(&self) -> i32 {
        let (status, response) = self.do_server_request("GET", &self.endpoints().nodes_confirmed_count_path, None);
        if status != StatusCode::OK {
            panic!("Failed to get confirmed nodes count: {} -> {}", &self.endpoints().nodes_confirmed_count_path, status)
        }
        self.convert_response_to_confirmed_nodes(&response)
    }

    fn get_first_local_admin_uuid(&self) -> Uuid {
        Uuid::nil()
    }

    fn add_message_dispatcher(&mut self, _protocol: &str, _message_dispatcher: Box<dyn MessageDispatcher>) -> Result<bool, MessageProcessorError> {
        Ok(false)
    }

    fn get_node_id(&self, _node_uuid: &Uuid) -> Option<(NodeId, NodeStatus)> {
        None
    }

    fn node_status(&self, node_uuid: &Uuid) -> NodeStatus {
        let path = self.endpoints().node_status_path(node_uuid);
        let (status, response) = self.do_server_request("GET", &path, None);
        assert_eq!(status, StatusCode::OK);
        self.convert_response_to_node_status(&response)
    }

    fn select_active_nodes(&self, _node_quorum_request: &QuorumRequest) -> Result<QuorumRequestResult, NodeServiceError> {
        Err(NodeServiceError::Failed)
    }

    fn get_state(&self, _transaction_id: &GridTransactionId) -> Option<String> {
        None
    }

    fn store_events(&self, events: &[ClusterEvent]) {
        let message = self.convert_events_to_message(events);
        let (status, _) = self.do_server_request("POST", &self.endpoints().events_path, Some(message));
        assert_eq!(status, StatusCode::OK);
    }

    fn query_node_events(&self, event_filter: &EventFilter) -> Vec<ClusterEvent> {
        let message = self.convert_event_filter_to_message(event_filter);
        let (status, response) = self.do_server_request("POST", &self.endpoints().events_query_path, Some(message));
        assert_eq!(status, StatusCode::OK);
        self.convert_response_to_events(&response)
    }
}
