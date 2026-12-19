use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::Mutex;

pub struct StoredValue {
    value: String,
    expires_at: Option<Instant>,
}

enum Command {
    Ping,
    Echo(String),
    Set(String, String, Option<u64>),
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
            if args.len() != 3 && args.len() != 5 {
                return Err("Invalid set of arguments".into());
            }

            let expiry = if args.len() == 5 {
                if !args[3].eq_ignore_ascii_case("PX") {
                    return Err("Unsupported SET option".into());
                }

                Some(args[4].parse::<u64>().map_err(|_| "Invalid expiry time")?)
            } else {
                None
            };

            Ok(Command::Set(args[1].clone(), args[2].clone(), expiry))
        }

        Some("GET") => {
            let key = args.get(1).ok_or("GET requires a key")?;
            Ok(Command::Get(key.clone()))
        }

        Some(cmd) => Err(format!("Unknow command: {}", cmd)),

        None => Err("Empty command".into()),
    }
}

pub async fn process_request(
    data: &[u8],
    db: &Arc<Mutex<HashMap<String, StoredValue>>>,
) -> Vec<u8> {
    match parse_command(data) {
        Ok(Command::Ping) => b"+PONG\r\n".to_vec(),

        Ok(Command::Echo(message)) => format!("${}\r\n{}\r\n", message.len(), message).into_bytes(),

        Ok(Command::Set(key, value, expiry)) => {
            let expires_at = expiry.map(|ms| Instant::now() + Duration::from_millis(ms));

            let stored = StoredValue { value, expires_at };
            db.lock().await.insert(key, stored);
            b"+OK\r\n".to_vec()
        }

        Ok(Command::Get(key)) => {
            let mut db = db.lock().await;

            let expired = db
                .get(&key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expiry| Instant::now() >= expiry);

            if expired {
                db.remove(&key);
            }

            match db.get(&key) {
                Some(entry) => {
                    format!("${}\r\n{}\r\n", entry.value.len(), entry.value).into_bytes()
                }

                None => b"$-1\r\n".to_vec(),
            }
        }

        Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
    }
}
