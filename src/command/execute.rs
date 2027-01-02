use crate::{
    db::{Db, DbError, LPopResult, Streamentry},
    rdb, resp,
};

use super::{Command, TransactionState};

pub(super) async fn execute_command(
    command: Command,
    db: &Db,
    transactions: &mut TransactionState,
) -> Vec<u8> {
    match command {
        Command::Ping => resp::simple_string("PONG"),

        Command::Echo(message) => resp::bulk_string(&message),

        Command::Set(key, value, expiry) => {
            db.set(key, value, expiry).await;
            resp::simple_string("OK")
        }

        Command::Get(key) => match db.get(&key).await {
            Ok(Some(value)) => resp::bulk_string(&value),
            Ok(None) => resp::null_bulk(),
            Err(DbError::WrongType) => resp::wrongtype(),
            Err(_) => resp::wrongtype(),
        },

        Command::RPush(key, values) => match db.rpush(key, values).await {
            Ok(list_len) => resp::integer(list_len),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Command::LRange(key, start, stop) => match db.lrange(&key, start, stop).await {
            Ok(values) => resp::bulk_array(&values),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Command::LPush(key, values) => match db.lpush(key, values).await {
            Ok(list_len) => resp::integer(list_len),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Command::LLen(key) => match db.llen(&key).await {
            Ok(list_len) => resp::integer(list_len),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Command::LPop(key, count) => match db.lpop(&key, count).await {
            Ok(LPopResult::Value(Some(value))) => resp::bulk_string(&value),
            Ok(LPopResult::Value(None)) => resp::null_bulk(),
            Ok(LPopResult::Values(values)) => resp::bulk_array(&values),
            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Command::BLPop(key, timeout) => match db.blpop(&key, timeout).await {
            Ok(Some(value)) => resp::bulk_array(&[key, value]),

            Ok(None) => resp::null_array(),

            Err(DbError::WrongType) => resp::wrongtype(),

            Err(_) => resp::wrongtype(),
        },

        Command::Type(key) => match db.key_type(&key).await {
            Some(value_type) => resp::simple_string(value_type),
            None => resp::simple_string("none"),
        },

        Command::Xadd(key, id, fields) => match db.xadd(key, id, fields).await {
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

        Command::Xrange(key, start, end) => match db.xrange(key, start, end).await {
            Ok(entries) => resp::array(&encode_stream_entries(entries)),
            Err(DbError::WrongType) => resp::wrongtype(),
            Err(DbError::InvalidStreamId) => resp::error("Invalid stream ID"),
            Err(_) => resp::error("XRANGE failed"),
        },

        Command::Xread(streams, block) => {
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

        Command::Incr(key) => match db.incr(&key).await {
            Ok(value) => resp::integer(value),
            Err(DbError::WrongType) => resp::wrongtype(),
            Err(DbError::InvalidInteger) => resp::error("value is not an integer or out of range"),

            Err(DbError::KeyNotFound) => resp::error("no such key"),
            Err(_) => resp::error("Incr Failed"),
        },

        Command::Multi => {
            if transactions.in_multi {
                resp::error("MULTI calls can not be nested")
            } else {
                transactions.in_multi = true;
                resp::simple_string("OK")
            }
        }

        Command::Exec => {
            if !transactions.in_multi {
                resp::error("EXEC without MULTI")
            } else {
                transactions.in_multi = false;
                resp::array(&[])
            }
        }

        Command::Discard => resp::error("DISCARD without MULTI"),

        Command::Watch(keys) => {
            let versions = db.watch_keys(&keys).await;

            for (key, version) in versions {
                transactions.watched.entry(key).or_insert(version);
            }

            resp::simple_string("OK")
        }

        Command::Unwatch => {
            transactions.watched.clear();
            resp::simple_string("OK")
        }

        Command::Info(_) => {
            let info = format!(
                "role:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n",
                db.role(),
                db.master_replid(),
                db.master_repl_offset()
            );
            resp::bulk_string(&info)
        }

        Command::ReplConf(args) => {
            if args
                .first()
                .is_some_and(|subcommand| subcommand.eq_ignore_ascii_case("GETACK"))
            {
                let offset = db.master_repl_offset().to_string();

                resp::array(&[
                    resp::bulk_string("REPLCONF"),
                    resp::bulk_string("ACK"),
                    resp::bulk_string(&offset),
                ])
            } else {
                resp::simple_string("OK")
            }
        }
        Command::Psync => {
            let mut response = resp::simple_string(&format!(
                "FULLRESYNC {} {}",
                db.master_replid(),
                db.master_repl_offset()
            ));
            response.extend_from_slice(&rdb::encode_empty_rdb());
            response
        }

        Command::Wait(numreplicas, timeout) => {
            resp::integer(db.wait_for_replicas(numreplicas as usize, timeout).await)
        }

        Command::ConfigGet(parameters) => {
            let mut response = Vec::new();

            for parameter in parameters {
                if parameter.eq_ignore_ascii_case("dir") {
                    response.push(resp::bulk_string("dir"));
                    response.push(resp::bulk_string(db.dir()));
                } else if parameter.eq_ignore_ascii_case("dbfilename") {
                    response.push(resp::bulk_string("dbfilename"));
                    response.push(resp::bulk_string(db.dbfilename()));
                }
            }

            resp::array(&response)
        }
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
