mod commands;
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
    process_raw(db, &encode_request(args)).await
}

async fn process_raw(db: &Db, data: &[u8]) -> String {
    String::from_utf8(command::process_request(data, db).await).expect("response should be UTF-8")
}
