#![allow(unreachable_patterns)]
use std::{io::Write, net::TcpListener};

fn main() {
    let listner = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listner.incoming() {
        match stream {
            Ok(mut stream) => {
                stream.write_all(b"+PONG\r\n").unwrap();
            }

            Err(e) => {
                println!("error: {}", e)
            }
        }
    }
}
