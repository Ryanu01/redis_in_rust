use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

use crate::command::{self, StoredValue};
use std::collections::HashMap;
use std::sync::Arc;

pub async fn handle(
    mut stream: TcpStream,
    db: Arc<Mutex<HashMap<String, StoredValue>>>,
) -> std::io::Result<()> {
    let mut buf = [0; 512];

    loop {
        let bytes_read = stream.read(&mut buf).await.unwrap();

        if bytes_read == 0 {
            break;
        }

        let response = command::process_request(&buf[..bytes_read], &db).await;

        stream.write_all(&response).await?;
    }

    Ok(())
}
