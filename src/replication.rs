use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

pub async fn handshake(host: &str, port: u16) -> std::io::Result<()> {
    let mut stream = TcpStream::connect((host, port)).await?;

    stream.write_all(PING).await?;
    stream.flush().await;

    let mut buf = [0; 1024];

    loop {
        if stream.read(&mut buf).await? == 0 {
            break;
        }
    }

    Ok(())
}
