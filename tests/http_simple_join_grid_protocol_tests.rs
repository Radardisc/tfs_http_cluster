use tfs_http::tfs_http_app_shell::TfsHttpAppShell;
use tfs_http_cluster::{HttpClusterLookup, node_connection_protocol::http_simple_join_grid_protocol};
use tfs_node_cluster::{node_cluster::NodeCluster, node_connection_protocol::NodeConnectionProtocol};



#[path = "./middleware_configs.rs"]
mod middleware_configs;

use http_simple_join_grid_protocol::HttpSimpleJoinGridProtocol;
use middleware_configs::get_no_auth_factory_config;
use tfs_node_cluster::cluster_assertion::*;

#[test]
fn test_setup_1_node() {
    let http_state = HttpSimpleJoinGridProtocol::setup_node_cluster_state(
        20000,
        1,
        get_no_auth_factory_config(),
        vec![],
    );

    assert!(http_state.lock().unwrap().get_instances().len() == 1);

    drop(http_state)
}

#[test]
fn setup_2_nodes_and_connect_simple_join_grid() {
    let (http_cluster_state, _node_cluster) =
        HttpSimpleJoinGridProtocol::setup_cluster_with_n_connected_nodes(
            21000,
            2,
            middleware_configs::get_no_auth_factory_config(),
            vec![],
        );

    drop(http_cluster_state)
}

#[test]
fn setup_3_nodes_and_connect_simple_join_grid() {
    TfsHttpAppShell::init_tracing();

    let http_cluster_state = HttpSimpleJoinGridProtocol::setup_node_cluster_state(
        22000,
        3,
        middleware_configs::get_no_auth_factory_config(),
        vec![],
    );

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == 3);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(3);

    let http_simple_join_grid_protocol =
        HttpSimpleJoinGridProtocol::new(http_cluster_state.clone());

    http_simple_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);

    for i in 1..3 {
        let can_node = node_cluster.get_node_id(i);
        http_simple_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);
    }

    node_cluster.wait_until_true(
        "Nodes did not all get connected",
        &AllNodesConnectedClusterAssertion{}
    );


    drop(http_cluster_state)
}

#[test]
fn test_simple_join_grid_with_8_nodes() {
    TfsHttpAppShell::init_tracing();

    let num_nodes = 8;

    let http_cluster_state = HttpSimpleJoinGridProtocol::setup_node_cluster_state(
        23000,
        num_nodes,
        middleware_configs::get_no_auth_factory_config(),
        vec![],
    );

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == num_nodes);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(num_nodes);

    let http_simple_join_grid_protocol =
        HttpSimpleJoinGridProtocol::new(http_cluster_state.clone());

    http_simple_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);

    // Connect nodes 1-8 to node 0
    for i in 1..num_nodes {
        let can_node = node_cluster.get_node_id(i);
        http_simple_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);
    }

    node_cluster.wait_until_true(
        "Nodes did not all get connected",
        &AllNodesConnectedClusterAssertion{}
    );

}

#[test]
fn test_simple_join_grid_with_20_nodes() {
    TfsHttpAppShell::init_tracing();

    let num_nodes = 20;

    let http_cluster_state = HttpSimpleJoinGridProtocol::setup_node_cluster_state(
        24000,
        num_nodes,
        middleware_configs::get_no_auth_factory_config(),
        vec![],
    );

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == num_nodes);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(num_nodes);

    let http_simple_join_grid_protocol =
        HttpSimpleJoinGridProtocol::new(http_cluster_state.clone());

    http_simple_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);

    // Connect all nodes to node 0
    for i in 1..num_nodes {
        let can_node = node_cluster.get_node_id(i);
        http_simple_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);
    }

    node_cluster.wait_until_true(
        "Nodes did not all get connected",
        &AllNodesConnectedClusterAssertion{}
    );

}