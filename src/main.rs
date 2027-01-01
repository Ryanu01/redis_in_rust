#![allow(unreachable_patterns)]

mod command;
mod connection;
mod db;
mod rdb;
mod replication;
mod resp;
mod server;
#[cfg(test)]
mod tests;

#[derive(Debug, PartialEq, Eq)]
struct Config {
    port: u16,
    replicaof: Option<(String, u16)>,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = match parse_config() {
        Ok(config) => config,
        Err(message) => {
            eprintln!("{}", message);
            std::process::exit(1);
        }
    };

    let addr = format!("127.0.0.1:{}", config.port);
    server::run(&addr, config.port, config.replicaof).await
}

fn parse_config() -> Result<Config, String> {
    parse_config_from(std::env::args().skip(1))
}

fn parse_config_from<I>(args: I) -> Result<Config, String>
where
    I: IntoIterator<Item = String>,
{
    let mut args = args.into_iter();
    let mut config = Config {
        port: 6379,
        replicaof: None,
    };

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => {
                let value = args.next().ok_or("--port requires a port number")?;

                config.port = value
                    .parse::<u16>()
                    .map_err(|_| format!("Invalid port: {}", value))?;
            }

            "--replicaof" => {
                let value = args.next().ok_or("--replicaof requires a host and port")?;
                let mut parts = value.split_whitespace();
                let host = parts
                    .next()
                    .ok_or("--replicaof requires a host")?
                    .to_string();

                let port_text = match parts.next() {
                    Some(port) => port.to_string(),
                    None => args.next().ok_or("--replicaof requires a port")?,
                };

                if parts.next().is_some() {
                    return Err("--replicaof requires a host and port".into());
                }

                let master_port = port_text
                    .parse::<u16>()
                    .map_err(|_| format!("Invalid replica port: {}", port_text))?;

                config.replicaof = Some((host, master_port));
            }

            other => return Err(format!("Unknown argument: {}", other)),
        }
    }

    Ok(config)
}
