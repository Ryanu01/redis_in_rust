use tokio::net::TcpListener;

use crate::connection;

pub async fn run(addr: &str) -> std::io::Result<()> {
    let listner = TcpListener::bind(addr).await?;

    println!("Redis server listening on {}", addr);

    loop {
        let (stream, _) = listner.accept().await?;

        tokio::spawn(async move {
            if let Err(e) = connection::handle(stream).await {
                eprintln!("Connection error: {}", e);
            }
        });
    }
}
