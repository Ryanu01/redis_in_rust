use crate::parse_config_from;

#[test]
fn parse_config_defaults_to_port_6379_and_master_role() {
    let config = parse_config_from(Vec::<String>::new()).unwrap();

    assert_eq!(config.port, 6379);
    assert_eq!(config.replicaof, None);
}

#[test]
fn parse_config_reads_custom_port_and_quoted_replicaof() {
    let config = parse_config_from(vec![
        "--port".to_string(),
        "6380".to_string(),
        "--replicaof".to_string(),
        "localhost 6379".to_string(),
    ])
    .unwrap();

    assert_eq!(config.port, 6380);
    assert_eq!(config.replicaof, Some(("localhost".to_string(), 6379)));
}

#[test]
fn parse_config_reads_unquoted_replicaof() {
    let config = parse_config_from(vec![
        "--replicaof".to_string(),
        "127.0.0.1".to_string(),
        "6379".to_string(),
    ])
    .unwrap();

    assert_eq!(config.port, 6379);
    assert_eq!(config.replicaof, Some(("127.0.0.1".to_string(), 6379)));
}

#[test]
fn parse_config_rejects_invalid_arguments() {
    assert_eq!(
        parse_config_from(vec!["--port".to_string(), "abc".to_string()]),
        Err("Invalid port: abc".to_string())
    );
    assert_eq!(
        parse_config_from(vec!["--port".to_string()]),
        Err("--port requires a port number".to_string())
    );
    assert_eq!(
        parse_config_from(vec!["--replicaof".to_string(), "localhost".to_string()]),
        Err("--replicaof requires a port".to_string())
    );
    assert_eq!(
        parse_config_from(vec!["--unknown".to_string()]),
        Err("Unknown argument: --unknown".to_string())
    );
}
