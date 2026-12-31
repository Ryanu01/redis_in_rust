use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
const PSYNC: &[u8] = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
const REPLCONF_CAPA: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";

pub async fn handshake(host: &str, master_port: u16, listening_port: u16) -> std::io::Result<()> {
    let mut stream = TcpStream::connect((host, master_port)).await?;
    send_and_read_reply(&mut stream, PING).await?;

    let port = listening_port.to_string();
    let replconf_port = format!(
        "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n",
        port.len(),
        port
    );

    send_and_read_reply(&mut stream, replconf_port.as_bytes()).await?;
    send_and_read_reply(&mut stream, REPLCONF_CAPA).await?;
    send_and_read_reply(&mut stream, PSYNC).await?;
    let mut buf = [0; 1024];

    loop {
        if stream.read(&mut buf).await? == 0 {
            break;
        }
    }

    Ok(())
}

async fn send_and_read_reply(stream: &mut TcpStream, command: &[u8]) -> std::io::Result<String> {
    stream.write_all(command).await?;
    stream.flush().await?;
    read_reply_line(stream).await
}

async fn read_reply_line(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];

    loop {
        if stream.read(&mut byte).await? == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "master closed connection during handshake",
            ));
        }
        line.push(byte[0]);

        if line.ends_with(b"\r\n") {
            return Ok(String::from_utf8_lossy(&line).into_owned());
        }
    }
}
