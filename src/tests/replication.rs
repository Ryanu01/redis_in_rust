use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::encode_request;
use crate::{command, connection, db::Db, rdb, replication};

const PING_REQUEST: &[u8] = b"*1\r\n$4\r\nPING\r\n";
const GETACK_REQUEST: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
const SET_FOO_REQUEST: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n";
const SET_BAR_REQUEST: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nbar\r\n$1\r\n2\r\n";

async fn expect_request(stream: &mut TcpStream, expected: &[u8]) {
    let mut buffer = vec![0; expected.len()];
    stream.read_exact(&mut buffer).await.unwrap();
    assert_eq!(buffer, expected);
}

async fn read_response_line(stream: &mut TcpStream) -> String {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];

    loop {
        stream.read_exact(&mut byte).await.unwrap();
        line.push(byte[0]);

        if line.ends_with(b"\r\n") {
            return String::from_utf8(line).unwrap();
        }
    }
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

#[tokio::test]
async fn master_parses_replica_acks_for_wait() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let db = Arc::new(Db::new());

    let server_db = Arc::clone(&db);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        connection::handle(stream, server_db).await.unwrap();
    });

    let mut replica = TcpStream::connect(address).await.unwrap();

    replica.write_all(PING_REQUEST).await.unwrap();
    assert_eq!(read_response_line(&mut replica).await, "+PONG\r\n");

    replica
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n")
        .await
        .unwrap();
    assert_eq!(read_response_line(&mut replica).await, "+OK\r\n");

    replica
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n")
        .await
        .unwrap();
    assert_eq!(read_response_line(&mut replica).await, "+OK\r\n");

    replica
        .write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
        .await
        .unwrap();
    assert_eq!(
        read_response_line(&mut replica).await,
        "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n"
    );
    assert_eq!(read_response_line(&mut replica).await, "$88\r\n");

    let mut rdb_payload = vec![0u8; rdb::EMPTY_RDB.len()];
    replica.read_exact(&mut rdb_payload).await.unwrap();
    assert_eq!(rdb_payload, rdb::EMPTY_RDB);

    for _ in 0..100 {
        if db.wait_for_replicas(1, 0).await == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(db.wait_for_replicas(1, 0).await, 1);

    let mut transaction = command::TransactionState::default();
    let set_request = encode_request(&["SET", "foo", "1"]);
    let response = command::process_request(&set_request, &db, &mut transaction).await;
    assert_eq!(response.as_slice(), b"+OK\r\n");

    let mut propagated = vec![0u8; set_request.len()];
    replica.read_exact(&mut propagated).await.unwrap();
    assert_eq!(propagated, set_request);

    let wait_db = Arc::clone(&db);
    let wait_task = tokio::spawn(async move {
        let mut transaction = command::TransactionState::default();
        command::process_request(
            &encode_request(&["WAIT", "1", "500"]),
            wait_db.as_ref(),
            &mut transaction,
        )
        .await
    });

    let getack = encode_request(&["REPLCONF", "GETACK", "*"]);
    let mut received_getack = vec![0u8; getack.len()];
    replica.read_exact(&mut received_getack).await.unwrap();
    assert_eq!(received_getack, getack);

    let offset = set_request.len().to_string();
    let ack = encode_request(&["REPLCONF", "ACK", &offset]);
    replica.write_all(&ack).await.unwrap();

    assert_eq!(wait_task.await.unwrap().as_slice(), b":1\r\n");
    assert_eq!(
        db.master_repl_offset(),
        (set_request.len() + getack.len()) as u64
    );

    drop(replica);
    server.await.unwrap();
}
