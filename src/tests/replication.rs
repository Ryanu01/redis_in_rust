use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::replication;

async fn expect_request(stream: &mut TcpStream, expected: &[u8]) {
    let mut buffer = vec![0; expected.len()];
    stream.read_exact(&mut buffer).await.unwrap();
    assert_eq!(buffer, expected);
}

#[tokio::test]
async fn replica_handshake_sends_expected_commands_in_order() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let master = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();

        expect_request(&mut stream, b"*1\r\n$4\r\nPING\r\n").await;
        stream.write_all(b"+PONG\r\n").await.unwrap();

        expect_request(
            &mut stream,
            b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n",
        )
        .await;
        stream.write_all(b"+OK\r\n").await.unwrap();

        expect_request(
            &mut stream,
            b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n",
        )
        .await;
        stream.write_all(b"+OK\r\n").await.unwrap();

        expect_request(&mut stream, b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n").await;
        stream
            .write_all(b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    });

    replication::handshake("127.0.0.1", address.port(), 6380)
        .await
        .unwrap();
    master.await.unwrap();
}
