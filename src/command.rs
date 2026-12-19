use std::{collections::HashMap, sync::Arc};

use tokio::sync::Mutex;

enum Command {
    Ping,
    Echo(String),
    Set(String, String),
    Get(String),
}

fn parse_command(data: &[u8]) -> Result<Command, String> {
    let input = String::from_utf8_lossy(data);

    let mut parts = input.split("\r\n");

    let array_len = parts
        .next()
        .ok_or("Missing array length")?
        .strip_prefix('*')
        .ok_or("Invalid RESP array")?
        .parse::<usize>()
        .map_err(|_| "Invalid array length")?;

    let mut args = Vec::new();

    for _ in 0..array_len {
        let len = parts
            .next()
            .ok_or("Missing array length")?
            .strip_prefix("$")
            .ok_or("Invalid bulk string")?
            .parse::<usize>()
            .map_err(|_| "Invalid bulk string length")?;

        let value = parts.next().ok_or("Missing argument")?;

        if value.len() != len {
            return Err("Bulk string length mismatch".into());
        }

        args.push(value.to_string());
    }

    match args.first().map(|s| s.to_uppercase()).as_deref() {
        Some("PING") => Ok(Command::Ping),

        Some("ECHO") => {
            let message = args.get(1).ok_or("ECHO requires message")?;
            Ok(Command::Echo(message.clone()))
        }

        Some("SET") => {
            if args.len() != 3 {
                return Err("SET requires a key and value".into());
            }

            Ok(Command::Set(args[1].clone(), args[2].clone()))
        }

        Some("GET") => {
            let key = args.get(1).ok_or("GET requires a key")?;
            Ok(Command::Get(key.clone()))
        }

        Some(cmd) => Err(format!("Unknow command: {}", cmd)),

        None => Err("Empty command".into()),
    }
}

pub async fn process_request(data: &[u8], db: &Arc<Mutex<HashMap<String, String>>>) -> Vec<u8> {
    match parse_command(data) {
        Ok(Command::Ping) => b"+PONG\r\n".to_vec(),

        Ok(Command::Echo(message)) => format!("${}\r\n{}\r\n", message.len(), message).into_bytes(),

        Ok(Command::Set(key, value)) => {
            db.lock().await.insert(key, value);
            b"+OK\r\n".to_vec()
        }

        Ok(Command::Get(key)) => {
            let db = db.lock().await;

            match db.get(&key) {
                Some(value) => format!("${}\r\n{}\r\n", value.len(), value).into_bytes(),

                None => b"$-1\r\n".to_vec(),
            }
        }

        Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
    }
}
