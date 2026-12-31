use std::{sync::Arc, time::Duration};

use tokio::sync::Notify;

use super::{Db, DbError, LPopResult, RedisValue, StoredValue};

impl Db {
    pub async fn rpush(&self, key: String, values: Vec<String>) -> Result<usize, DbError> {
        let count = values.len();

        let result = {
            let mut db = self.data.lock().await;

            Self::remove_if_expired(&mut db, &key);

            match db.get_mut(&key) {
                Some(entry) => match &mut entry.data {
                    RedisValue::List(list) => {
                        list.extend(values);
                        Ok(list.len())
                    }
                    RedisValue::String(_) => Err(DbError::WrongType),

                    RedisValue::Stream(_) => Err(DbError::WrongType),
                },

                None => {
                    db.insert(
                        key.clone(),
                        StoredValue {
                            data: RedisValue::List(values),
                            expires_at: None,
                        },
                    );

                    Ok(count)
                }
            }
        };

        if result.is_ok() {
            self.mark_modified(&key).await;
            self.notify_waiters(&key, count).await;
        }
        result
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

                    let start = if start < 0 {
                        (len + start).max(0)
                    } else {
                        start
                    };

                    let stop = if stop < 0 { (len + stop).max(0) } else { stop };

                    if start >= len || start > stop {
                        return Ok(Vec::new());
                    }

                    let stop = stop.min(len - 1);

                    let selected = &list[start as usize..=stop as usize];

                    Ok(selected.to_vec())
                }
                RedisValue::String(_) => Err(DbError::WrongType),

                RedisValue::Stream(_) => Err(DbError::WrongType),
            },

            None => Ok(Vec::new()),
        }
    }

    pub async fn lpush(&self, key: String, values: Vec<String>) -> Result<usize, DbError> {
        let count = values.len();

        let result = {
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

                    RedisValue::Stream(_) => Err(DbError::WrongType),
                },

                None => {
                    let list_len = values.len();

                    let mut list = Vec::new();

                    for value in values {
                        list.insert(0, value);
                    }

                    db.insert(
                        key.clone(),
                        StoredValue {
                            data: RedisValue::List(list),
                            expires_at: None,
                        },
                    );

                    Ok(list_len)
                }
            }
        };

        if result.is_ok() {
            self.mark_modified(&key).await;
            self.notify_waiters(&key, count).await;
        }

        result
    }

    pub async fn llen(&self, key: &str) -> Result<usize, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(entry) => match &entry.data {
                RedisValue::List(list) => Ok(list.len()),

                RedisValue::Stream(_) => Err(DbError::WrongType),
                RedisValue::String(_) => Err(DbError::WrongType),
            },
            None => Ok(0),
        }
    }

    pub async fn lpop(&self, key: &str, count: Option<usize>) -> Result<LPopResult, DbError> {
        let (result, modified) = {
            let mut db = self.data.lock().await;

            Self::remove_if_expired(&mut db, key);

            match db.get_mut(key) {
                Some(entry) => match &mut entry.data {
                    RedisValue::List(list) => match count {
                        None => match list.is_empty() {
                            true => (Ok(LPopResult::Value(None)), false),

                            false => {
                                let value = list.remove(0);

                                (Ok(LPopResult::Value(Some(value))), true)
                            }
                        },

                        Some(count) => {
                            let remove_count = count.min(list.len());

                            let removed: Vec<String> = list.drain(..remove_count).collect();
                            let modified = !removed.is_empty();

                            (Ok(LPopResult::Values(removed)), modified)
                        }
                    },

                    RedisValue::Stream(_) => (Err(DbError::WrongType), false),
                    RedisValue::String(_) => (Err(DbError::WrongType), false),
                },

                None => match count {
                    None => (Ok(LPopResult::Value(None)), false),
                    Some(_) => (Ok(LPopResult::Values(Vec::new())), false),
                },
            }
        };

        if modified {
            self.mark_modified(key).await;
        }

        result
    }
    async fn get_notifier(&self, key: &str) -> Arc<Notify> {
        let mut notifications = self.notifications.lock().await;
        notifications
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    async fn notify_waiters(&self, key: &str, count: usize) {
        let notifier = self.notifications.lock().await.get(key).cloned();

        if let Some(notifier) = notifier {
            for _ in 0..count {
                notifier.notify_one();
            }
        }
    }

    pub async fn blpop(&self, key: &str, timeout: f64) -> Result<Option<String>, DbError> {
        let notifier = self.get_notifier(key).await;
        let wait_for_value = async {
            loop {
                let notified = notifier.notified();
                tokio::pin!(notified);

                notified.as_mut().enable();

                match self.lpop(key, None).await? {
                    LPopResult::Value(Some(value)) => {
                        return Ok(Some(value));
                    }

                    LPopResult::Value(None) => {
                        notified.await;
                    }

                    LPopResult::Values(_) => unreachable!(),
                }
            }
        };

        if timeout == 0.0 {
            wait_for_value.await
        } else {
            match tokio::time::timeout(Duration::from_secs_f64(timeout), wait_for_value).await {
                Ok(result) => result,
                Err(_) => Ok(None),
            }
        }
    }
}
