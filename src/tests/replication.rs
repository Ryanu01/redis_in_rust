use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::{db::Db, rdb, replication};

const PING_REQUEST: &[u8] = b"*1\r\n$4\r\nPING\r\n";
const GETACK_REQUEST: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
const SET_FOO_REQUEST: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n";
const SET_BAR_REQUEST: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nbar\r\n$1\r\n2\r\n";

async fn expect_request(stream: &mut TcpStream, expected: &[u8]) {
    let mut buffer = vec![0; expected.len()];
    stream.read_exact(&mut buffer).await.unwrap();
    assert_eq!(buffer, expected);
}

async fn complete_handshake(stream: &mut TcpStream) {
    expect_request(stream, PING_REQUEST).await;
    stream.write_all(b"+PONG\r\n").await.unwrap();

    expect_request(
        stream,
        b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n",
    )
    .await;
    stream.write_all(b"+OK\r\n").await.unwrap();

    expect_request(
        stream,
        b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n",
    )
    .await;
    stream.write_all(b"+OK\r\n").await.unwrap();

    expect_request(stream, b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n").await;

    let mut response = b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n".to_vec();
    response.extend_from_slice(&rdb::encode_empty_rdb());
    stream.write_all(&response).await.unwrap();
}

fn ack_response(offset: &str) -> Vec<u8> {
    format!(
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
        offset.len(),
        offset
    )
    .into_bytes()
}

#[tokio::test]
async fn replica_handshake_sends_expected_commands_and_consumes_rdb() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let db = Arc::new(Db::with_role(true));

    let master = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        complete_handshake(&mut stream).await;
        stream.shutdown().await.unwrap();
    });

    replication::handshake("127.0.0.1", address.port(), 6380, db)
        .await
        .unwrap();
    master.await.unwrap();
}

#[tokio::test]
async fn replica_processes_commands_and_tracks_ack_offsets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let db = Arc::new(Db::with_role(true));

    let master = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        complete_handshake(&mut stream).await;

        stream.write_all(GETACK_REQUEST).await.unwrap();
        expect_request(&mut stream, &ack_response("0")).await;

        stream.write_all(PING_REQUEST).await.unwrap();
        stream.write_all(GETACK_REQUEST).await.unwrap();
        expect_request(&mut stream, &ack_response("51")).await;

        let mut set_commands = Vec::new();
        set_commands.extend_from_slice(SET_FOO_REQUEST);
        set_commands.extend_from_slice(SET_BAR_REQUEST);
        stream.write_all(&set_commands).await.unwrap();
        stream.write_all(GETACK_REQUEST).await.unwrap();
        expect_request(&mut stream, &ack_response("146")).await;

        stream.shutdown().await.unwrap();
    });

    replication::handshake("127.0.0.1", address.port(), 6380, Arc::clone(&db))
        .await
        .unwrap();
    master.await.unwrap();

    assert_eq!(db.get("foo").await.unwrap(), Some("1".to_string()));
    assert_eq!(db.get("bar").await.unwrap(), Some("2".to_string()));
    assert_eq!(db.master_repl_offset(), 183);
}

#[tokio::test]
async fn replica_handles_commands_split_across_reads() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let db = Arc::new(Db::with_role(true));

    let master = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        complete_handshake(&mut stream).await;

        let split = SET_FOO_REQUEST.len() / 2;
        stream.write_all(&SET_FOO_REQUEST[..split]).await.unwrap();
        stream.write_all(&SET_FOO_REQUEST[split..]).await.unwrap();
        stream.write_all(GETACK_REQUEST).await.unwrap();
        expect_request(&mut stream, &ack_response("29")).await;

        stream.shutdown().await.unwrap();
    });

    replication::handshake("127.0.0.1", address.port(), 6380, Arc::clone(&db))
        .await
        .unwrap();
    master.await.unwrap();

    assert_eq!(db.get("foo").await.unwrap(), Some("1".to_string()));
    assert_eq!(db.master_repl_offset(), 66);
}
