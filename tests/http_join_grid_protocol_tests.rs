use std::vec;

use tfs_http::tfs_http_app_shell::TfsHttpAppShell;
use tfs_http_cluster::{HttpClusterLookup, node_connection_protocol::http_join_grid_protocol};
use tfs_node_cluster::{node_cluster::NodeCluster, node_connection_protocol::NodeConnectionProtocol};



#[path = "./middleware_configs.rs"]
mod middleware_configs;

use http_join_grid_protocol::HttpJoinGridProtocol;
use middleware_configs::get_no_auth_factory_config;

#[test]
fn test_setup_1_node(){

    let http_state = HttpJoinGridProtocol::setup_node_cluster_state(10000, 1, get_no_auth_factory_config(), vec![]);

    assert!(http_state.lock().unwrap().get_instances().len() == 1);

    drop(http_state)

}


#[test]
fn setup_100_node(){
    let http_state = HttpJoinGridProtocol::setup_node_cluster_state( 11000, 100, middleware_configs::get_no_auth_factory_config(), vec![]);

    assert!(http_state.lock().unwrap().get_instances().len() == 100);

    drop(http_state)
}

#[test]
fn setup_2_nodes_and_connect_via_node_cluster(){

    let (http_cluster_state, _node_cluster) = HttpJoinGridProtocol::setup_cluster_with_n_connected_nodes(12000, 2, middleware_configs::get_no_auth_factory_config(), vec!());

    //thread::sleep(Duration::from_millis(1000*600));

    drop(http_cluster_state)
}

#[test]
fn setup_3_nodes_and_connect_via_node_cluster(){

    TfsHttpAppShell::init_tracing();

    let http_cluster_state = HttpJoinGridProtocol::setup_node_cluster_state(14000, 3, middleware_configs::get_no_auth_factory_config(), vec![]);

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == 3);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(3);

    let http_join_grid_protocol = HttpJoinGridProtocol::new(http_cluster_state.clone());

    http_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);
    let can_node = node_cluster.get_node_id(1);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);

    //thread::sleep(Duration::from_millis(1000*600));
    let can_node2 = node_cluster.get_node_id(2);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node2);

    drop(http_cluster_state)
}

#[test]
fn setup_4_nodes_and_connect_via_node_cluster(){

    TfsHttpAppShell::init_tracing();

    let num_nodes = 4 ;

    let http_cluster_state = HttpJoinGridProtocol::setup_node_cluster_state(15000, num_nodes, middleware_configs::get_no_auth_factory_config(), vec![]);

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == num_nodes);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(num_nodes);

    let http_join_grid_protocol = HttpJoinGridProtocol::new(http_cluster_state.clone());

    http_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);
    let can_node = node_cluster.get_node_id(1);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);

    //thread::sleep(Duration::from_millis(1000*600));
    let can_node2 = node_cluster.get_node_id(2);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node2);

    let can_node3 = node_cluster.get_node_id(3);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node3);

    drop(http_cluster_state)
}

#[test]
fn setup_5_nodes_and_connect_via_node_cluster(){

    TfsHttpAppShell::init_tracing();

    let num_nodes = 5 ;

    let http_cluster_state = HttpJoinGridProtocol::setup_node_cluster_state(16000, num_nodes, middleware_configs::get_no_auth_factory_config(), vec!());

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == num_nodes);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(num_nodes);

    let http_join_grid_protocol = HttpJoinGridProtocol::new(http_cluster_state.clone());

    http_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);
    let can_node = node_cluster.get_node_id(1);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);

    //thread::sleep(Duration::from_millis(1000*600));
    let can_node2 = node_cluster.get_node_id(2);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node2);

    let can_node3 = node_cluster.get_node_id(3);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node3);

    let can_node4 = node_cluster.get_node_id(4);

    http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node4);

    drop(http_cluster_state)
}

#[test]
fn test_join_grid_with_20_nodes() {
    TfsHttpAppShell::init_tracing();

    let num_nodes = 20;

    let http_cluster_state = HttpJoinGridProtocol::setup_node_cluster_state(17000, num_nodes, middleware_configs::get_no_auth_factory_config(), vec![]);

    assert!(http_cluster_state.lock().unwrap().get_instances().len() == num_nodes);

    let mut node_cluster = NodeCluster::new_with_visualizer();

    let lookup = HttpClusterLookup::new(http_cluster_state.clone());

    node_cluster.set_generators(lookup.create_node_generator(), lookup.create_app_generator());

    node_cluster.start_nodes(num_nodes);

    let http_join_grid_protocol = HttpJoinGridProtocol::new(http_cluster_state.clone());

    http_join_grid_protocol.setup_cluster(&mut node_cluster);

    let icn_id = node_cluster.get_node_id(0);

    for i in 1..num_nodes {
        let can_node = node_cluster.get_node_id(i);
        http_join_grid_protocol.connect_node(&mut node_cluster, &icn_id, &can_node);
    }

    assert!(node_cluster.all_nodes_connected());

}
