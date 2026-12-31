use std::sync::Arc;

use tokio::net::TcpListener;

use crate::{connection, db::Db};

pub async fn run(addr: &str, is_replica: bool) -> std::io::Result<()> {
    let listner = TcpListener::bind(addr).await?;
    let db = Arc::new(Db::with_role(is_replica));
    println!("Redis server listening on {}", addr);

    loop {
        let (stream, _) = listner.accept().await?;

        let db = Arc::clone(&db);
        tokio::spawn(async move {
            if let Err(e) = connection::handle(stream, db).await {
                eprintln!("Connection error: {}", e);
            }
        });
    }
}
