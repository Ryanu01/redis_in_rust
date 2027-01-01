mod commands;
mod config;
mod replication;
mod resp;

use crate::{command, db::Db};

fn encode_request(args: &[&str]) -> Vec<u8> {
    let mut request = format!("*{}\r\n", args.len());

    for arg in args {
        request.push_str(&format!("${}\r\n{}\r\n", arg.len(), arg));
    }

    request.into_bytes()
}

async fn process(db: &Db, args: &[&str]) -> String {
    let mut transaction = command::TransactionState::default();
    process_with_state(db, &mut transaction, args).await
}

async fn process_bytes(db: &Db, args: &[&str]) -> Vec<u8> {
    let mut transaction = command::TransactionState::default();
    command::process_request(&encode_request(args), db, &mut transaction).await
}

async fn process_with_state(
    db: &Db,
    transaction: &mut command::TransactionState,
    args: &[&str],
) -> String {
    process_raw_with_state(db, transaction, &encode_request(args)).await
}

async fn process_raw_with_state(
    db: &Db,
    transaction: &mut command::TransactionState,
    data: &[u8],
) -> String {
    String::from_utf8(command::process_request(data, db, transaction).await)
        .expect("response should be UTF-8")
}
