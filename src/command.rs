use std::collections::HashMap;

use crate::{
    db::{Db, DbError, LPopResult, Streamentry},
    resp,
};

#[derive(Default)]
pub struct TransactionState {
    pub in_multi: bool,
    pub queue: Vec<Vec<u8>>,
    pub watched: HashMap<String, u64>,
}
#[allow(dead_code)]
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
    BLPop(String, f64),
    Type(String),
    Xadd(String, String, Vec<(String, String)>),
    Xrange(String, String, String),
    Xread(Vec<(String, String)>, Option<u64>),
    Incr(String),
    Multi,
    Exec,
    Discard,
    Watch(Vec<String>),
    Unwatch,
    Info(Option<String>),
    ReplConf,
    Psync,
}

fn parse_command(data: &[u8]) -> Result<Command, String> {
    let args = resp::parse_request(data)?;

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

        Some("BLPOP") => {
            if args.len() != 3 {
                return Err("BLPOP requires a key and timeout".into());
            }

            let timeout = args[2]
                .parse::<f64>()
                .map_err(|_| "Invalid BLPOP timeout")?;

            if !timeout.is_finite() || timeout < 0.0 {
                return Err("Invalid BLPOP timeout".into());
            }

            Ok(Command::BLPop(args[1].clone(), timeout))
        }

        Some("TYPE") => {
            if args.len() != 2 {
                return Err("TYPE requires exactly one key".into());
            }

            Ok(Command::Type(args[1].clone()))
        }

        Some("XADD") => {
            if args.len() < 5 || (args.len() - 3) % 2 != 0 {
                return Err("XADD requires a key, ID and field-value pairs".into());
            }
            let key = args[1].clone();
            let id = args[2].clone();

            let mut fields = Vec::new();

            for pair in args[3..].chunks_exact(2) {
                fields.push((pair[0].clone(), pair[1].clone()));
            }

            Ok(Command::Xadd(key, id, fields))
        }

        Some("XRANGE") => {
            if args.len() != 4 {
                return Err("Err wrong number of arguments for 'xrange' command".into());
            }

            Ok(Command::Xrange(
                args[1].clone(),
                args[2].clone(),
                args[3].clone(),
            ))
        }

        Some("XREAD") => {
            let has_block = args
                .get(1)
                .is_some_and(|arg| arg.eq_ignore_ascii_case("BLOCK"));

            let min_args = if has_block { 6 } else { 4 };

            if args.len() < min_args {
                return Err("XREAD requires STREAMS, a key and an ID".into());
            }

            let (block, streams_index) = if has_block {
                let timeout = args[2]
                    .parse::<u64>()
                    .map_err(|_| "Invalid BLOCK timeout")?;

                (Some(timeout), 3)
            } else {
                (None, 1)
            };

            if !args[streams_index].eq_ignore_ascii_case("STREAMS") {
                return Err("XREAD requires the STREAMS keyword".into());
            }

            let remaining = &args[streams_index + 1..];

            if remaining.len() % 2 != 0 {
                return Err("XREAD requires an equal number of keys and IDs".into());
            }

            let count = remaining.len() / 2;

            let keys = &remaining[..count];
            let ids = &remaining[count..];

            let streams = keys
                .iter()
                .zip(ids.iter())
                .map(|(key, id)| (key.clone(), id.clone()))
                .collect();

            Ok(Command::Xread(streams, block))
        }

        Some("INCR") => {
            if args.len() != 2 {
                return Err("INCR requires a key".into());
            }
            Ok(Command::Incr(args[1].clone()))
        }

        Some("MULTI") => {
            if args.len() != 1 {
                return Err("MULTI takes no argument".into());
            }

            Ok(Command::Multi)
        }

        Some("EXEC") => {
            if args.len() != 1 {
                return Err("EXEC takes no arguments".into());
            }

            Ok(Command::Exec)
        }

        Some("DISCARD") => {
            if args.len() != 1 {
                return Err("DISCARD takes no argument".into());
            }

            Ok(Command::Discard)
        }

        Some("WATCH") => {
            if args.len() < 2 {
                return Err("WATCH requires a key".into());
            }

            Ok(Command::Watch(args[1..].to_vec()))
        }

        Some("UNWATCH") => {
            if args.len() != 1 {
                return Err("UNWATCH takes no arguments".into());
            }

            Ok(Command::Unwatch)
        }

        Some("INFO") => {
            if args.len() > 2 {
                return Err("INFO accepts at most one section".into());
            }

            Ok(Command::Info(args.get(1).cloned()))
        }

        Some("REPLCONF") => Ok(Command::ReplConf),

        Some("PSYNC") => {
            if args.len() != 3 {
                return Err("PSYNC requires replication ID and offset".into());
            }

            Ok(Command::Psync)
        }

        Some(cmd) => Err(format!("Unknow command: {}", cmd)),

        None => Err("Empty command".into()),
    }
}

fn encode_stream_entries(entries: Vec<Streamentry>) -> Vec<Vec<u8>> {
    let mut encoded_entries = Vec::new();

    for entry in entries {
        let fields: Vec<String> = entry
            .fields
            .into_iter()
            .flat_map(|(field, value)| vec![field, value])
            .collect();

        let encoded_entry = resp::array(&[resp::bulk_string(&entry.id), resp::bulk_array(&fields)]);

        encoded_entries.push(encoded_entry);
    }

    encoded_entries
}

pub async fn process_request(data: &[u8], db: &Db, transactions: &mut TransactionState) -> Vec<u8> {
    if transactions.in_multi {
        match parse_command(data) {
            Ok(Command::Exec) => {
                transactions.in_multi = false;

                let watched_changed = db.watched_keys_changed(&transactions.watched).await;
                transactions.watched.clear();

                if watched_changed {
                    transactions.queue.clear();
                    return resp::null_array();
                }

                let queued = std::mem::take(&mut transactions.queue);
                let mut responses = Vec::with_capacity(queued.len());

                for command_data in queued {
                    let response = Box::pin(process_request(&command_data, db, transactions)).await;
                    responses.push(response);
                }

                return resp::array(&responses);
            }
            Ok(Command::Multi) => {
                return resp::error("MULTI calls can not be nested");
            }

            Ok(Command::Discard) => {
                transactions.in_multi = false;
                transactions.queue.clear();
                transactions.watched.clear();
                return resp::simple_string("OK");
            }

            Ok(Command::Watch(_)) => {
                return resp::error("WATCH inside MULTI is not allowed");
            }
            Ok(_) => {
                transactions.queue.push(data.to_vec());
                return resp::simple_string("QUEUED");
            }
            Err(e) => return resp::error(&e),
        }
    }
    match parse_command(data) {
        Ok(Command::Ping) => resp::simple_string("PONG"),

        Ok(Command::Echo(message)) => resp::bulk_string(&message),

        Ok(Command::Set(key, value, expiry)) => {
            db.set(key, value, expiry).await;
            resp::simple_string("OK")
        }

        Ok(Command::Get(key)) => match db.get(&key).await {
            Ok(Some(value)) => resp::bulk_string(&value),
            Ok(None) => resp::null_bulk(),
            Err(DbError::WrongType) => resp::wrongtype(),
            Err(_) => resp::wrongtype(),
        },

        Ok(Command::RPush(key, values)) => match db.rpush(key, values).await {
            Ok(list_len) => resp::integer(list_len),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Ok(Command::LRange(key, start, stop)) => match db.lrange(&key, start, stop).await {
            Ok(values) => resp::bulk_array(&values),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Ok(Command::LPush(key, values)) => match db.lpush(key, values).await {
            Ok(list_len) => resp::integer(list_len),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Ok(Command::LLen(key)) => match db.llen(&key).await {
            Ok(list_len) => resp::integer(list_len),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Ok(Command::LPop(key, count)) => match db.lpop(&key, count).await {
            Ok(LPopResult::Value(Some(value))) => resp::bulk_string(&value),
            Ok(LPopResult::Value(None)) => resp::null_bulk(),
            Ok(LPopResult::Values(values)) => resp::bulk_array(&values),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Ok(Command::BLPop(key, timeout)) => match db.blpop(&key, timeout).await {
            Ok(Some(value)) => resp::bulk_array(&[key, value]),

            Ok(None) => resp::null_array(),

            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Ok(Command::Type(key)) => match db.key_type(&key).await {
            Some(value_type) => resp::simple_string(value_type),
            None => resp::simple_string("none"),
        },

        Ok(Command::Xadd(key, id, fields)) => match db.xadd(key, id, fields).await {
            Ok(id) => resp::bulk_string(&id),
            Err(DbError::WrongType) => resp::wrongtype(),
            Err(DbError::InvalidStreamId) => {
                resp::error("The ID specified in XADD must be greater than 0-0")
            }

            Err(DbError::StreamIdNotGreater) => resp::error(
                "The ID specified in XADD is equal or smaller than the target stream top item",
            ),
            Err(_) => resp::error("XADD failed"),
        },
        Ok(Command::Xrange(key, start, end)) => match db.xrange(key, start, end).await {
            Ok(entries) => {
                let mut encoded_entries: Vec<Vec<u8>> = Vec::new();

                for entry in entries {
                    let fields: Vec<String> = entry
                        .fields
                        .into_iter()
                        .flat_map(|(field, value)| vec![field, value])
                        .collect();

                    let encoded_entry =
                        resp::array(&[resp::bulk_string(&entry.id), resp::bulk_array(&fields)]);

                    encoded_entries.push(encoded_entry);
                }

                resp::array(&encoded_entries)
            }

            Err(DbError::WrongType) => resp::wrongtype(),

            Err(DbError::InvalidStreamId) => resp::error("Invalid stream ID"),

            Err(_) => resp::error("XRANGE failed"),
        },

        Ok(Command::Xread(streams, block)) => {
            if let Some(timeout_ms) = block {
                return match db.xread_blocking(&streams, timeout_ms).await {
                    Ok(Some(results)) => {
                        let mut encoded_streams: Vec<Vec<u8>> = Vec::new();

                        for (key, entries) in results {
                            let encoded_entries = encode_stream_entries(entries);

                            let encoded_stream = resp::array(&[
                                resp::bulk_string(&key),
                                resp::array(&encoded_entries),
                            ]);

                            encoded_streams.push(encoded_stream);
                        }

                        resp::array(&encoded_streams)
                    }

                    Ok(None) => resp::null_array(),

                    Err(DbError::WrongType) => resp::wrongtype(),
                    Err(_) => resp::error("XREAD failed"),
                };
            }

            let mut encoded_streams: Vec<Vec<u8>> = Vec::new();

            for (key, start) in streams {
                match db.xread(&key, &start).await {
                    Ok(entries) => {
                        let encoded_entries = encode_stream_entries(entries);

                        let encoded_stream =
                            resp::array(&[resp::bulk_string(&key), resp::array(&encoded_entries)]);

                        encoded_streams.push(encoded_stream);
                    }

                    Err(DbError::WrongType) => return resp::wrongtype(),
                    Err(_) => return resp::error("XREAD failed"),
                }
            }

            resp::array(&encoded_streams)
        }

        Ok(Command::Incr(key)) => match db.incr(&key).await {
            Ok(value) => resp::integer(value),
            Err(DbError::WrongType) => resp::wrongtype(),
            Err(DbError::InvalidInteger) => resp::error("value is not an integer or out of range"),

            Err(DbError::KeyNotFound) => resp::error("no such key"),
            Err(_) => resp::error("Incr Failed"),
        },

        Ok(Command::Multi) => {
            if transactions.in_multi {
                resp::error("MULTI calls can not be nested")
            } else {
                transactions.in_multi = true;
                resp::simple_string("OK")
            }
        }

        Ok(Command::Exec) => {
            if !transactions.in_multi {
                resp::error("EXEC without MULTI")
            } else {
                transactions.in_multi = false;
                resp::array(&[])
            }
        }

        Ok(Command::Discard) => resp::error("DISCARD without MULTI"),

        Ok(Command::Watch(keys)) => {
            let versions = db.watch_keys(&keys).await;

            for (key, version) in versions {
                transactions.watched.entry(key).or_insert(version);
            }

            resp::simple_string("OK")
        }

        Ok(Command::Unwatch) => {
            transactions.watched.clear();
            resp::simple_string("OK")
        }

        Ok(Command::Info(_)) => {
            let info = format!(
                "role:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n",
                db.role(),
                db.master_replid(),
                db.master_repl_offset()
            );
            resp::bulk_string(&info)
        }

        Ok(Command::ReplConf) => resp::simple_string("OK"),

        Ok(Command::Psync) => {
            let response = format!(
                "FULLRESYNC {} {}",
                db.master_replid(),
                db.master_repl_offset()
            );

            resp::simple_string(&response)
        }

        Err(e) => resp::error(&e),
    }
}
