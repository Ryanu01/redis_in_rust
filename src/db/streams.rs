use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{Db, DbError, RedisValue, StoredValue, Streamentry};

fn current_timestamp_ms() -> Result<u64, DbError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| DbError::InvalidStreamId)?;

    Ok(duration.as_millis() as u64)
}

fn parse_stream_id(id: &str) -> Result<(u64, u64), DbError> {
    let (milliseconds, sequence) = id.split_once('-').ok_or(DbError::InvalidStreamId)?;

    let milliseconds = milliseconds
        .parse::<u64>()
        .map_err(|_| DbError::InvalidStreamId)?;

    let sequence = sequence
        .parse::<u64>()
        .map_err(|_| DbError::InvalidStreamId)?;

    Ok((milliseconds, sequence))
}

fn parse_range_id(id: &str, is_end: bool) -> Result<(u64, u64), DbError> {
    if id == "-" {
        return Ok((0, 0));
    }

    if id == "+" {
        return Ok((u64::MAX, u64::MAX));
    }
    if let Some((milliseconds, sequence)) = id.split_once('-') {
        let milliseconds = milliseconds
            .parse::<u64>()
            .map_err(|_| DbError::InvalidStreamId)?;

        let sequence = sequence
            .parse::<u64>()
            .map_err(|_| DbError::InvalidStreamId)?;

        Ok((milliseconds, sequence))
    } else {
        let milliseconds = id.parse::<u64>().map_err(|_| DbError::InvalidStreamId)?;

        let sequence = if is_end { u64::MAX } else { 0 };

        Ok((milliseconds, sequence))
    }
}

impl Db {
    pub async fn xadd(
        &self,
        key: String,
        id: String,
        fields: Vec<(String, String)>,
    ) -> Result<String, DbError> {
        let id = {
            let mut db = self.data.lock().await;

            Self::remove_if_expired(&mut db, &key);

            let last_id = match db.get(&key) {
                Some(stored) => match &stored.data {
                    RedisValue::Stream(entries) => entries
                        .last()
                        .map(|entry| parse_stream_id(&entry.id))
                        .transpose()?,
                    _ => return Err(DbError::WrongType),
                },
                None => None,
            };

            let id = if id == "*" {
                let now = current_timestamp_ms()?;

                let (milliseconds, sequence) = match last_id {
                    Some((last_ms, last_seq)) if now <= last_ms => (
                        last_ms,
                        last_seq.checked_add(1).ok_or(DbError::InvalidStreamId)?,
                    ),
                    _ => (now, 0),
                };
                format!("{}-{}", milliseconds, sequence)
            } else if let Some(milliseconds) = id.strip_suffix("-*") {
                let milliseconds = milliseconds
                    .parse::<u64>()
                    .map_err(|_| DbError::InvalidStreamId)?;

                let sequence = match last_id {
                    Some((last_ms, last_seq)) if last_ms == milliseconds => {
                        last_seq.checked_add(1).ok_or(DbError::InvalidStreamId)?
                    }

                    _ if milliseconds == 0 => 1,
                    _ => 0,
                };

                format!("{}-{}", milliseconds, sequence)
            } else {
                id
            };

            let new_id = parse_stream_id(&id)?;

            if new_id == (0, 0) {
                return Err(DbError::InvalidStreamId);
            }

            if let Some(last_id) = last_id
                && new_id <= last_id
            {
                return Err(DbError::StreamIdNotGreater);
            }

            let entry = Streamentry {
                id: id.clone(),
                fields,
            };

            match db.get_mut(&key) {
                Some(stored) => match &mut stored.data {
                    RedisValue::Stream(entries) => {
                        entries.push(entry);
                    }
                    _ => return Err(DbError::WrongType),
                },

                None => {
                    db.insert(
                        key.clone(),
                        StoredValue {
                            data: RedisValue::Stream(vec![entry]),
                            expires_at: None,
                        },
                    );
                }
            }

            id
        };

        self.mark_modified(&key).await;

        self.stream_notifications.notify_waiters();
        Ok(id)
    }

    pub async fn xrange(
        &self,
        key: String,
        start: String,
        end: String,
    ) -> Result<Vec<Streamentry>, DbError> {
        let start_id = parse_range_id(&start, false)?;
        let end_id = parse_range_id(&end, true)?;

        if start_id > end_id {
            return Ok(Vec::new());
        }

        let mut db = self.data.lock().await;
        Self::remove_if_expired(&mut db, &key);

        let stored = match db.get(&key) {
            Some(stored) => stored,
            None => return Ok(Vec::new()),
        };
        let entries = match &stored.data {
            RedisValue::Stream(entries) => entries,
            _ => return Err(DbError::WrongType),
        };

        let result = entries
            .iter()
            .filter(|entry| {
                let entry_id = parse_stream_id(&entry.id)
                    .expect("Stream entries should always have valid IDs");

                entry_id >= start_id && entry_id <= end_id
            })
            .cloned()
            .collect();

        Ok(result)
    }

    pub async fn xread(&self, key: &str, start: &str) -> Result<Vec<Streamentry>, DbError> {
        let start_id = parse_stream_id(start)?;
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        let stored = match db.get(key) {
            Some(stored) => stored,
            None => return Ok(Vec::new()),
        };

        let entries = match &stored.data {
            RedisValue::Stream(entries) => entries,
            _ => return Err(DbError::WrongType),
        };

        let result = entries
            .iter()
            .filter(|entry| {
                let entry_id = parse_stream_id(&entry.id)
                    .expect("Stream entries should always have valid IDs");

                entry_id > start_id
            })
            .cloned()
            .collect();

        Ok(result)
    }

    pub async fn xread_blocking(
        &self,
        streams: &[(String, String)],
        timeout_ms: u64,
    ) -> Result<Option<Vec<(String, Vec<Streamentry>)>>, DbError> {
        let mut resolved_streams = Vec::with_capacity(streams.len());

        for (key, start) in streams {
            let resolved_start = self.resolve_xread_id(key, start).await?;
            resolved_streams.push((key.clone(), resolved_start));
        }
        let wait_for_entries = async {
            loop {
                let notified = self.stream_notifications.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let mut results = Vec::new();

                for (key, start) in &resolved_streams {
                    let entries = self.xread(key, start).await?;

                    if !entries.is_empty() {
                        results.push((key.clone(), entries));
                    }
                }
                if !results.is_empty() {
                    return Ok(Some(results));
                }

                notified.await;
            }
        };
        if timeout_ms == 0 {
            wait_for_entries.await
        } else {
            match tokio::time::timeout(Duration::from_millis(timeout_ms), wait_for_entries).await {
                Ok(result) => result,
                Err(_) => Ok(None),
            }
        }
    }

    async fn resolve_xread_id(&self, key: &str, id: &str) -> Result<String, DbError> {
        if id != "$" {
            return Ok(id.to_string());
        }

        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(stored) => match &stored.data {
                RedisValue::Stream(entries) => Ok(entries
                    .last()
                    .map(|entry| entry.id.clone())
                    .unwrap_or_else(|| "0-0".to_string())),
                _ => Err(DbError::WrongType),
            },
            None => Ok("0-0".to_string()),
        }
    }
}
