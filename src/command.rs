use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio::sync::Mutex;

pub enum RedisValue {
    String(String),
    List(Vec<String>),
}

pub struct StoredValue {
    data: RedisValue,
    expires_at: Option<Instant>,
}

enum Command {
    Ping,
    Echo(String),
    Set(String, String, Option<u64>),
    Get(String),
    RPush(String, Vec<String>),
    LRange(String, isize, isize),
    LPush(String, Vec<String>),
    LLen(String),
    LPop(String, Option<usize>),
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

        Some("RPUSH") => {
            if args.len() < 3 {
                return Err("RPUSH requires a key and at least one value".into());
            }

            Ok(Command::RPush(args[1].clone(), args[2..].to_vec()))
        }

        Some("LRANGE") => {
            if args.len() != 4 {
                return Err("LRANGE requires a key, start and stop".into());
            }

            let start = args[2]
                .parse::<isize>()
                .map_err(|_| "Invalid start index")?;

            let stop = args[3]
                .parse::<isize>()
                .map_err(|_| "Invalid start index")?;

            Ok(Command::LRange(args[1].clone(), start, stop))
        }

        Some("LPUSH") => {
            if args.len() < 3 {
                return Err("LPUSH requires a key and at least one value".into());
            }

            Ok(Command::LPush(args[1].clone(), args[2..].to_vec()))
        }

        Some("LLEN") => {
            if args.len() != 2 {
                return Err("LLEN requires a key".into());
            }

            Ok(Command::LLen(args[1].clone()))
        }

        Some("LPOP") => {
            if args.len() != 2 && args.len() != 3 {
                return Err("LPOP requires a key and an optional count".into());
            }

            let count = if args.len() == 3 {
                Some(args[2].parse::<usize>().map_err(|_| "Invalid LPOP count")?)
            } else {
                None
            };

            Ok(Command::LPop(args[1].clone(), count))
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

            let stored = StoredValue {
                data: RedisValue::String(value),
                expires_at,
            };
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
                Some(entry) => match &entry.data {
                    RedisValue::String(value) => {
                        format!("${}\r\n{}\r\n", value.len(), value).into_bytes()
                    }

                    RedisValue::List(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                            .to_vec()
                    }
                },
                None => b"$-1\r\n".to_vec(),
            }
        }

        Ok(Command::RPush(key, values)) => {
            let mut db = db.lock().await;

            let expired = db
                .get(&key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expiry| Instant::now() >= expiry);

            if expired {
                db.remove(&key);
            }

            let list_len = match db.get_mut(&key) {
                Some(entry) => match &mut entry.data {
                    RedisValue::List(list) => {
                        list.extend(values);
                        list.len()
                    }
                    RedisValue::String(_) => {
                        return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec();
                    }
                },

                None => {
                    let list_len = values.len();

                    db.insert(
                        key,
                        StoredValue {
                            data: RedisValue::List(values),
                            expires_at: None,
                        },
                    );

                    list_len
                }
            };
            format!(":{}\r\n", list_len).into_bytes()
        }

        Ok(Command::LRange(key, start, stop)) => {
            let mut db = db.lock().await;

            let expired = db
                .get(&key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expiry| Instant::now() >= expiry);

            if expired {
                db.remove(&key);
            }

            match db.get(&key) {
                Some(entry) => match &entry.data {
                    RedisValue::List(list) => {
                        let len = list.len() as isize;

                        let start = if start < 0 {
                            (len + start).max(0)
                        } else {
                            start
                        };

                        let stop = if stop < 0 { (len + stop).max(0) } else { stop };

                        if start >= len || start > stop || start >= len {
                            return b"*0\r\n".to_vec();
                        }

                        let stop = stop.min(len - 1);

                        let selected = &list[start as usize..=stop as usize];

                        let mut response = format!("*{}\r\n", selected.len());

                        for value in selected {
                            response.push_str(&format!("${}\r\n{}\r\n", value.len(), value));
                        }
                        response.into_bytes()
                    }
                    RedisValue::String(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                            .to_vec()
                    }
                },

                None => b"*0\r\n".to_vec(),
            }
        }

        Ok(Command::LPush(key, values)) => {
            let mut db = db.lock().await;

            let expired = db
                .get(&key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expiry| Instant::now() >= expiry);

            if expired {
                db.remove(&key);
            }
            let list_len = match db.get_mut(&key) {
                Some(entry) => match &mut entry.data {
                    RedisValue::List(list) => {
                        for value in values {
                            list.insert(0, value);
                        }
                        list.len()
                    }

                    RedisValue::String(_) => {
                        return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec();
                    }
                },

                None => {
                    let list_len = values.len();

                    let mut list = Vec::new();

                    for value in values {
                        list.insert(0, value);
                    }

                    db.insert(
                        key,
                        StoredValue {
                            data: RedisValue::List(list),
                            expires_at: None,
                        },
                    );

                    list_len
                }
            };

            format!(":{}\r\n", list_len).into_bytes()
        }

        Ok(Command::LLen(key)) => {
            let mut db = db.lock().await;

            let expired = db
                .get(&key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expiry| Instant::now() >= expiry);

            if expired {
                db.remove(&key);
            }

            match db.get(&key) {
                Some(entry) => match &entry.data {
                    RedisValue::List(list) => format!(":{}\r\n", list.len()).into_bytes(),
                    RedisValue::String(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                            .to_vec()
                    }
                },
                None => b":0\r\n".to_vec(),
            }
        }

        Ok(Command::LPop(key, count)) => {
            let mut db = db.lock().await;

            let expired = db
                .get(&key)
                .and_then(|entry| entry.expires_at)
                .is_some_and(|expiry| Instant::now() >= expiry);

            if expired {
                db.remove(&key);
            }

            match db.get_mut(&key) {
                Some(entry) => match &mut entry.data {
                    RedisValue::List(list) => match count {
                        None => match list.is_empty() {
                            true => b"$-1\r\n".to_vec(),

                            false => {
                                let value = list.remove(0);

                                format!("${}\r\n{}\r\n", value.len(), value).into_bytes()
                            }
                        },

                        Some(count) => {
                            let remove_count = count.min(list.len());

                            let removed: Vec<String> = list.drain(..remove_count).collect();

                            let mut response = format!("*{}\r\n", removed.len());

                            for value in removed {
                                response.push_str(&format!("${}\r\n{}\r\n", value.len(), value));
                            }
                            response.into_bytes()
                        }
                    },

                    RedisValue::String(_) => {
                        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                            .to_vec()
                    }
                },

                None => match count {
                    None => b"$-1\r\n".to_vec(),
                    Some(_) => b"*0\r\n".to_vec(),
                },
            }
        }

        Err(e) => format!("-ERR {}\r\n", e).into_bytes(),
    }
}
