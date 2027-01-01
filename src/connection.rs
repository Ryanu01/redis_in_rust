use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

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

        if response.starts_with(b"+FULLRESYNC") {
            let (mut read_half, mut write_half) = stream.into_split();
            let (replica_sender, mut replica_receiver) = mpsc::unbounded_channel::<Vec<u8>>();

            db.add_replica(replica_sender).await;

            tokio::spawn(async move {
                while let Some(command_data) = replica_receiver.recv().await {
                    if write_half.write_all(&command_data).await.is_err() {
                        break;
                    }
                }
            });

            let mut replica_buf = [0; 512];

            while read_half.read(&mut replica_buf).await? > 0 {}
            break;
        }
    }

    Ok(())
}
