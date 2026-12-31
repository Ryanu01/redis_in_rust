use std::time::{Duration, Instant};

use super::{Db, DbError, RedisValue, StoredValue};

impl Db {
    pub async fn set(&self, key: String, value: String, expiry: Option<u64>) {
        let expires_at = expiry.map(|ms| Instant::now() + Duration::from_millis(ms));

        let stored = StoredValue {
            data: RedisValue::String(value),
            expires_at,
        };
        self.data.lock().await.insert(key.clone(), stored);
        self.mark_modified(&key).await;
    }

    pub async fn get(&self, key: &str) -> Result<Option<String>, DbError> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(entry) => match &entry.data {
                RedisValue::String(value) => Ok(Some(value.clone())),
                RedisValue::List(_) => Err(DbError::WrongType),
                RedisValue::Stream(_) => Err(DbError::WrongType),
            },
            None => Ok(None),
        }
    }

    pub async fn incr(&self, key: &str) -> Result<i64, DbError> {
        let result = {
            let mut db = self.data.lock().await;

            Self::remove_if_expired(&mut db, key);

            match db.get_mut(key) {
                Some(entry) => match &mut entry.data {
                    RedisValue::String(value) => {
                        let current = value.parse::<i64>().map_err(|_| DbError::InvalidInteger)?;
                        let next = current.checked_add(1).ok_or(DbError::InvalidInteger)?;

                        *value = next.to_string();

                        Ok(next)
                    }

                    RedisValue::List(_) => Err(DbError::WrongType),
                    RedisValue::Stream(_) => Err(DbError::WrongType),
                },

                None => {
                    db.insert(
                        key.to_string(),
                        StoredValue {
                            data: RedisValue::String("1".to_string()),
                            expires_at: None,
                        },
                    );

                    Ok(1)
                }
            }
        };

        if result.is_ok() {
            self.mark_modified(key).await;
        }

        result
    }
}
