use std::sync::Arc;

use tokio::net::TcpListener;

use crate::{connection, db::Db, replication};

pub async fn run(
    addr: &str,
    port: u16,
    replicaof: Option<(String, u16)>,
    dir: String,
    dbfilename: String,
) -> std::io::Result<()> {
    let listner = TcpListener::bind(addr).await?;
    let is_replica = replicaof.is_some();
    let db = Arc::new(Db::with_config(is_replica, dir, dbfilename));

    if let Some((host, master_port)) = replicaof {
        let replica_db = Arc::clone(&db);
        tokio::spawn(async move {
            if let Err(e) = replication::handshake(&host, master_port, port, replica_db).await {
                eprintln!("Replication error: {}", e);
            }
        });
    }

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
