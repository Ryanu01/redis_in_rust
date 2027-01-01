use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{
    command::{self, TransactionState},
    db::Db,
    resp,
};
const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
const PSYNC: &[u8] = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
const REPLCONF_CAPA: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";

pub async fn handshake(
    host: &str,
    master_port: u16,
    listening_port: u16,
    db: Arc<Db>,
) -> std::io::Result<()> {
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

    let rdb_header = read_reply_line(&mut stream).await?;
    let rdb_length = rdb_header
        .trim_end_matches("\r\n")
        .strip_prefix('$')
        .ok_or_else(|| invalid_data("Invalid RDB header"))?
        .parse::<usize>()
        .map_err(|_| invalid_data("Invalid RDB length"))?;

    let mut rdb = vec![0u8; rdb_length];
    stream.read_exact(&mut rdb).await?;
    let mut pending = Vec::new();
    let mut read_buffer = [0u8; 1024];
    let mut transactions = TransactionState::default();

    loop {
        let bytes_read = stream.read(&mut read_buffer).await?;
        if bytes_read == 0 {
            break;
        }

        pending.extend_from_slice(&read_buffer[..bytes_read]);

        loop {
            let frame_length =
                resp::parse_request_frame(&pending).map_err(|message| invalid_data(&message))?;
            let Some(frame_length) = frame_length else {
                break;
            };

            let frame: Vec<u8> = pending.drain(..frame_length).collect();
            let should_ack = is_replconf_getack(&frame);
            let response = command::process_request(&frame, &db, &mut transactions).await;

            if should_ack {
                stream.write_all(&response).await?;
                stream.flush().await?;
            }
            db.add_repl_offset(frame_length as u64);
        }
    }

    Ok(())
}
fn invalid_data(message: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message)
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

fn is_replconf_getack(frame: &[u8]) -> bool {
    resp::parse_request(frame).is_ok_and(|args| {
        args.first()
            .is_some_and(|command| command.eq_ignore_ascii_case("REPLCONF"))
            && args
                .get(1)
                .is_some_and(|argument| argument.eq_ignore_ascii_case("GETACK"))
    })
}
