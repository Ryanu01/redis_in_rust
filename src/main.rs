#![allow(unreachable_patterns)]

mod command;
mod connection;
mod server;
#[tokio::main]
async fn main() -> std::io::Result<()> {
    server::run("127.0.0.1:6379").await
}
