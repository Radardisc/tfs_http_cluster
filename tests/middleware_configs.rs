#![allow(unused)]
use tfs_http::tfs_http_app_shell::middleware::middleware_config::MiddlewareFactoryConfig;

pub fn get_standard_middleware_factory_config() -> MiddlewareFactoryConfig {
    let json_content = r#"
        {
        "middlewares": [
            {
            "name": "keycloak_auth",
            "middleware_type": "keycloak",
            "config": {
                "keycloak_url": "http://localhost:8080",
                "realm": "tfs_user",
                "client_id": "tfs_http_dev"
            }
            },
            {
            "name": "node_header_auth",
            "middleware_type": "bearer_node_id",
                "config": {
                    "header_name": "X-Node-UUID"
                }
            },
            {
            "name": "no_auth",
            "middleware_type": "empty",
            "config": {}
            }
        ],
        "endpoint_mappings": [
            {
            "endpoint_type": "admin",
            "middleware_name": "keycloak_auth"
            },
            {
            "endpoint_type": "transaction",
            "middleware_name": "node_header_auth"
            },
            {
            "endpoint_type": "application",
            "middleware_name": "no_auth"
            }
        ],
        "default_middleware": "no_auth"
        }"#;
    MiddlewareFactoryConfig::from_json(json_content).unwrap()
}

pub fn get_no_auth_factory_config() -> MiddlewareFactoryConfig {
    let json_content = r#"
        {
        "middlewares": [
            {
                "name": "no_auth",
                "middleware_type": "empty",
                "config": {}
            },
            {
                "name": "node_header_auth",
                "middleware_type": "bearer_node_id",
                "config": { "header_name": "X-Node-UUID" }
            }
        ],
        "endpoint_mappings": [
            {
            "endpoint_type": "admin",
            "middleware_name": "no_auth"
            },
            {
            "endpoint_type": "transaction",
            "middleware_name": "node_header_auth"
            },
            {
            "endpoint_type": "application",
            "middleware_name": "no_auth"
            }
        ],
        "default_middleware": "no_auth"
        }"#;
    MiddlewareFactoryConfig::from_json(json_content).unwrap()
}