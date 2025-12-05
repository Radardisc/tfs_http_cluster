#![allow(unused)]

//! HTTP cluster utilities for testing TFS HTTP nodes
//!
//! This crate provides utilities for setting up and managing HTTP-based
//! TFS node clusters for integration testing. It includes:
//!
//! - `HttpNodeInstance`: Represents a single HTTP node with web server and endpoints
//! - `HttpClusterStateTrait`: Trait for managing cluster state
//! - `InMemoryHttpClusterState`: In-memory cluster state implementation
//! - `HttpClusterLookup`: Integration with tfs_node_cluster
//! - HTTP app interfaces for both in-process and external (Docker) nodes

pub mod http_node_instance;
pub mod in_mem_http_cluster_state;
pub mod http_cluster_lookup;
pub mod http_app_interface;

pub mod http_cluster_state_trait;

// Re-export commonly used types
pub use http_node_instance::HttpNodeInstance;
pub use in_mem_http_cluster_state::{InMemoryHttpClusterState};
pub use http_cluster_lookup::HttpClusterLookup;
pub use http_app_interface::{HttpEndpoints, HttpAppInterface, ExternalHttpAppInterface, TfsHttpClient};
pub use http_cluster_state_trait::AMBHttpClusterState;

/// Validator header key used for node authentication in tests
pub const VALIDATOR_HEADER_KEY: &str = "X-Node-UUID";
pub mod node_connection_protocol;