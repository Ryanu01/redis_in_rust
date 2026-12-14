use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::command;

pub async fn handle(mut stream: TcpStream) -> std::io::Result<()> {
    let mut buf = [0; 512];

    loop {
        let bytes_read = stream.read(&mut buf).await.unwrap();

        if bytes_read == 0 {
            break;
        }

        let response = command::process_request(&buf[..bytes_read]);

        stream.write_all(&response).await?;
    }

    Ok(())
}
