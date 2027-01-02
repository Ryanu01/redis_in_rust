use std::collections::HashMap;

use crate::{db::Db, resp};

mod execute;
mod parser;

use execute::execute_command;
use parser::parse_command;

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
    ReplConf(Vec<String>),
    Psync,
    Wait(u64, u64),
    ConfigGet(Vec<String>),
}

impl Command {
    fn is_write(&self) -> bool {
        matches!(
            self,
            Command::Set(..)
                | Command::RPush(..)
                | Command::LPush(..)
                | Command::LPop(..)
                | Command::BLPop(..)
                | Command::Xadd(..)
                | Command::Incr(..)
        )
    }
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
        Ok(command) => {
            let is_write = command.is_write();
            let response = execute_command(command, db, transactions).await;

            if is_write && !response.starts_with(b"-") {
                db.propagate(data).await;
            }
            response
        }
        Err(e) => resp::error(&e),
    }
}
