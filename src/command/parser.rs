use crate::resp;

use super::Command;

pub(super) fn parse_command(data: &[u8]) -> Result<Command, String> {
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

        Some("REPLCONF") => Ok(Command::ReplConf(args[1..].to_vec())),

        Some("PSYNC") => {
            if args.len() != 3 {
                return Err("PSYNC requires replication ID and offset".into());
            }

            Ok(Command::Psync)
        }

        Some("WAIT") => {
            if args.len() != 3 {
                return Err("WAIT requires numreplicas and timeout".into());
            }

            let numreplicas = args[1]
                .parse::<u64>()
                .map_err(|_| "Invalid WAIT numreplicas")?;
            let timeout = args[2].parse::<u64>().map_err(|_| "Invalid WAIT timeout")?;

            Ok(Command::Wait(numreplicas, timeout))
        }

        Some("CONFIG") => {
            if args.len() < 3 || !args[1].eq_ignore_ascii_case("GET") {
                return Err("CONFIG requires GET and at least one parameter".into());
            }

            Ok(Command::ConfigGet(args[2..].to_vec()))
        }

        Some(cmd) => Err(format!("Unknow command: {}", cmd)),

        None => Err("Empty command".into()),
    }
}
