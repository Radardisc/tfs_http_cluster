
use tfs::tfs::{grid_transaction::GridTransactionId, grid_transaction_service::GridTransactionServiceQuery};
use tfs_http::{server_ports::ServerPorts, tfs_http_app_shell::query_string_utils::{QueryStringConversion}};
use uuid::Uuid;

#[derive(Clone)]
pub struct HttpEndpoints {

    app_root: String,
    admin_nodes_root: String,
    admin_transactions_root: String,
    admin_root_url: String,
    transaction_root_url: String,
    
    // Static paths
    pub transactions_path: String,
    pub transactions_completed_path: String,
    pub list_nodes_path: String,
    pub nodes_confirmed_count_path: String,
    pub events_path: String,
    pub events_query_path: String,
}

impl std::fmt::Display for HttpEndpoints {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HttpEndpoints {{
            admin_nodes_root: {},
            admin_transactions_root: {},
            admin_root_url: {},
            transactions_path: {},
            transactions_completed_path: {},
            list_nodes_path: {},
            nodes_confirmed_count_path: {},
            app_root: {},
            events_path: {},
            events_query_path: {},
            transaction_root_url: {}
        }}", 
            
            self.admin_nodes_root,
            self.admin_transactions_root,
            self.admin_root_url,
            self.transactions_path,
            self.transactions_completed_path,
            self.list_nodes_path,
            self.nodes_confirmed_count_path,
            self.app_root,
            self.events_path,
            self.events_query_path,
            self.transaction_root_url,
        )
    }
}

impl HttpEndpoints {
    pub fn new(ip_str: &str, server_ports: &ServerPorts, root_path: &str) -> Self {
        let root = HttpEndpoints::ensure_starts_with_slash(&root_path.trim_end_matches('/').to_string());
        let app_root = format!("{}:{}{}/app", ip_str, server_ports.app_port, root);
        let admin_root_url = format!("{}:{}{}/admin", ip_str, server_ports.admin_port, root);
        let transaction_root_url = format!("{}:{}{}/transactions", ip_str, server_ports.admin_port, root);

        let admin_nodes_root = format!("{}/nodes", admin_root_url);
        let admin_transactions_root = format!("{}/transactions", admin_root_url);

        HttpEndpoints {
            // Store root for use in functions

            // Static paths
            //app
            events_path: format!("{}/events", app_root),
            events_query_path: format!("{}/events/query", app_root),

            //admin
            //admin//transactions
            transactions_path: format!("{}/list", admin_transactions_root),
            transactions_completed_path: format!("{}/list/completed", admin_transactions_root),


            //admin//nodes
            list_nodes_path: format!("{}/{}", admin_nodes_root, "list"),
            nodes_confirmed_count_path: format!("{}/{}", admin_nodes_root, "confirmed/count"),

            //transaction
            
            app_root,
            admin_root_url,
            transaction_root_url,
            admin_nodes_root,
            admin_transactions_root
            
        }
    }

    fn ensure_starts_with_slash(s: &str) -> String {
        if s.starts_with('/') {
            s.to_string()
        } else {
            format!("/{}", s)
        }
    }

    // Parameterized path functions
    pub fn transaction_status_path(&self, grid_transaction_id: &GridTransactionId) -> String {
        format!("{}/status/{}/{}", self.admin_transactions_root, grid_transaction_id.transaction_uuid, grid_transaction_id.state_machine_type.to_string())
    }

    pub fn node_status_path(&self, node_uuid: &Uuid) -> String {
        format!("{}/status/{}", self.admin_nodes_root, node_uuid)
    }

    pub fn list_nodes_path_with_query(&self, query: &str) -> String {
        format!("{}?{}", self.list_nodes_path, query)
    }
    
    pub fn admin_root_url(&self) -> &String {
        &self.admin_root_url
    }
    
    pub fn app_root_url(&self) -> &String {
        &self.app_root
    }
    
    pub fn transactions_root_url(&self) -> &String {
        &self.transaction_root_url
    }

    pub fn admin_nodes_root_url(&self) -> &String {
        &self.admin_nodes_root
    }
    
    pub(crate) fn get_transactions_path(&self, query: &GridTransactionServiceQuery) -> String {
        let root = format!("{}/list", self.admin_transactions_root);
        match query {
            GridTransactionServiceQuery::All => {
                root
            }
            GridTransactionServiceQuery::Filter(grid_transaction_filter) => {
                let qs = grid_transaction_filter.to_query_string().unwrap();
                format!("{}?{}", root, qs)
            }
        }
    }

}