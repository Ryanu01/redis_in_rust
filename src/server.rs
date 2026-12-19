use std::{collections::HashMap, sync::Arc};

use tokio::{net::TcpListener, sync::Mutex};

use crate::connection;

pub async fn run(addr: &str) -> std::io::Result<()> {
    let listner = TcpListener::bind(addr).await?;
    let db = Arc::new(Mutex::new(HashMap::<String, String>::new()));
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
