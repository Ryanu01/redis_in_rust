use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::{command, db::Db, resp};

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

            let replica_id = db.add_replica(replica_sender).await;

            tokio::spawn(async move {
                while let Some(command_data) = replica_receiver.recv().await {
                    if write_half.write_all(&command_data).await.is_err() {
                        break;
                    }
                }
            });

            let mut pending = Vec::new();
            let mut replica_buf = [0u8; 1024];

            loop {
                let bytes_read = read_half.read(&mut replica_buf).await?;

                if bytes_read == 0 {
                    break;
                }

                pending.extend_from_slice(&replica_buf[..bytes_read]);

                loop {
                    let frame_length = match resp::parse_request_frame(&pending) {
                        Ok(Some(length)) => length,
                        Ok(None) => break,
                        Err(_) => {
                            pending.clear();
                            break;
                        }
                    };

                    let frame: Vec<u8> = pending.drain(..frame_length).collect();

                    if let Ok(args) = resp::parse_request(&frame) {
                        if args
                            .first()
                            .is_some_and(|command| command.eq_ignore_ascii_case("REPLCONF"))
                            && args
                                .get(1)
                                .is_some_and(|argument| argument.eq_ignore_ascii_case("ACK"))
                        {
                            if let Some(offset) = args.get(2).and_then(|value| value.parse().ok()) {
                                db.update_replica_ack(replica_id, offset).await;
                            }
                        }
                    }
                }
            }

            db.remove_replica(replica_id).await;
            break;
        }
    }

    Ok(())
}
