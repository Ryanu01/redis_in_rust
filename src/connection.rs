use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{command, db::Db};

pub async fn handle(mut stream: TcpStream, db: Arc<Db>) -> std::io::Result<()> {
    let mut buf = [0; 512];
    let mut transaction = command::TransactionState::default();
    loop {
        let bytes_read = stream.read(&mut buf).await.unwrap();

        if bytes_read == 0 {
            break;
        }

        let response = command::process_request(&buf[..bytes_read], &db, &mut transaction).await;

        stream.write_all(&response).await?;
    }

    Ok(())
}
