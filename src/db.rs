use std::{
    collections::HashMap,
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

pub enum DbError {
    WrongType,
}

pub enum LPopResult {
    Value(Option<String>),
    Values(Vec<String>),
}

pub struct Db {
    data: Mutex<HashMap<String, StoredValue>>,
}

impl Db {
    pub fn new() -> Self {
        Self {
            data: Mutex::new(HashMap::new()),
        }
    }

    fn remove_if_expired(db: &mut HashMap<String, StoredValue>, key: &str) {
        let expired = db
            .get(key)
            .and_then(|entry| entry.expires_at)
            .is_some_and(|expiry| Instant::now() >= expiry);

        if expired {
            db.remove(key);
        }
    }

    pub async fn set(&self, key: String, value: String, expiry: Option<u64>) {
        let expires_at = expiry.map(|ms| Instant::now() + Duration::from_millis(ms));

        let stored = StoredValue {
            data: RedisValue::String(value),
            expires_at,
        };
        self.data.lock().await.insert(key, stored);
    }

    pub async fn get(&self, key: &str) -> Result<Option<String>, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(entry) => match &entry.data {
                RedisValue::String(value) => Ok(Some(value.clone())),
                RedisValue::List(_) => Err(DbError::WrongType),
            },
            None => Ok(None),
        }
    }

    pub async fn rpush(&self, key: String, values: Vec<String>) -> Result<usize, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, &key);

        match db.get_mut(&key) {
            Some(entry) => match &mut entry.data {
                RedisValue::List(list) => {
                    list.extend(values);
                    Ok(list.len())
                }
                RedisValue::String(_) => Err(DbError::WrongType),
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

                Ok(list_len)
            }
        }
    }

    pub async fn lrange(
        &self,
        key: &str,
        start: isize,
        stop: isize,
    ) -> Result<Vec<String>, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(entry) => match &entry.data {
                RedisValue::List(list) => {
                    let len = list.len() as isize;

                    let start = if start < 0 { (len + start).max(0) } else { start };

                    let stop = if stop < 0 { (len + stop).max(0) } else { stop };

                    if start >= len || start > stop || start >= len {
                        return Ok(Vec::new());
                    }

                    let stop = stop.min(len - 1);

                    let selected = &list[start as usize..=stop as usize];

                    Ok(selected.to_vec())
                }
                RedisValue::String(_) => Err(DbError::WrongType),
            },

            None => Ok(Vec::new()),
        }
    }

    pub async fn lpush(&self, key: String, values: Vec<String>) -> Result<usize, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, &key);

        match db.get_mut(&key) {
            Some(entry) => match &mut entry.data {
                RedisValue::List(list) => {
                    for value in values {
                        list.insert(0, value);
                    }
                    Ok(list.len())
                }

                RedisValue::String(_) => Err(DbError::WrongType),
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

                Ok(list_len)
            }
        }
    }

    pub async fn llen(&self, key: &str) -> Result<usize, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(entry) => match &entry.data {
                RedisValue::List(list) => Ok(list.len()),
                RedisValue::String(_) => Err(DbError::WrongType),
            },
            None => Ok(0),
        }
    }

    pub async fn lpop(&self, key: &str, count: Option<usize>) -> Result<LPopResult, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get_mut(key) {
            Some(entry) => match &mut entry.data {
                RedisValue::List(list) => match count {
                    None => match list.is_empty() {
                        true => Ok(LPopResult::Value(None)),

                        false => {
                            let value = list.remove(0);

                            Ok(LPopResult::Value(Some(value)))
                        }
                    },

                    Some(count) => {
                        let remove_count = count.min(list.len());

                        let removed: Vec<String> = list.drain(..remove_count).collect();

                        Ok(LPopResult::Values(removed))
                    }
                },

                RedisValue::String(_) => Err(DbError::WrongType),
            },

            None => match count {
                None => Ok(LPopResult::Value(None)),
                Some(_) => Ok(LPopResult::Values(Vec::new())),
            },
        }
    }
}
