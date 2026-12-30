#![allow(unreachable_patterns)]

mod command;
mod connection;
mod db;
mod resp;
mod server;
#[cfg(test)]
mod tests;
#[tokio::main]
async fn main() -> std::io::Result<()> {
    let port = match parse_port() {
        Ok(port) => port,
        Err(message) => {
            eprintln!("{}", message);
            std::process::exit(1);
        }
    };
    let addr = format!("127.0.0.1:{}", port);
    server::run(&addr).await
}

fn parse_port() -> Result<u16, String> {
    let mut args = std::env::args().skip(1);
    let mut port = 6379;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => {
                let value = args.next().ok_or("--port requires a port number")?;

                port = value
                    .parse::<u16>()
                    .map_err(|_| format!("Invalid port: {}", value))?;
            }
            other => return Err(format!("Unknown argument: {}", other)),
        }
    }
    Ok(port)
}
