use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use tokio::sync::{Mutex, Notify};

pub enum RedisValue {
    String(String),
    List(Vec<String>),
    Stream(Vec<Streamentry>),
}
#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct Streamentry {
    pub id: String,
    pub fields: Vec<(String, String)>,
}

pub struct StoredValue {
    data: RedisValue,
    expires_at: Option<Instant>,
}

#[derive(Debug)]
#[allow(dead_code)]
pub enum DbError {
    WrongType,
    InvalidStreamId,
    StreamIdNotGreater,
    KeyNotFound,
    InvalidInteger,
}

pub enum LPopResult {
    Value(Option<String>),
    Values(Vec<String>),
}

pub struct Db {
    data: Mutex<HashMap<String, StoredValue>>,
    notifications: Mutex<HashMap<String, Arc<Notify>>>,
    stream_notifications: Notify,
    key_versions: Mutex<HashMap<String, u64>>,
    is_replica: bool,
    master_replid: String,
    master_repl_offset: AtomicU64,
}
const DEFAULT_MASTER_REPLID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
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
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self::with_role(false)
    }

    pub fn with_role(is_replica: bool) -> Self {
        Self {
            data: Mutex::new(HashMap::new()),
            notifications: Mutex::new(HashMap::new()),
            stream_notifications: Notify::new(),
            key_versions: Mutex::new(HashMap::new()),
            is_replica,
            master_replid: DEFAULT_MASTER_REPLID.to_string(),
            master_repl_offset: AtomicU64::new(0),
        }
    }

    pub fn master_replid(&self) -> &str {
        &self.master_replid
    }

    pub fn master_repl_offset(&self) -> u64 {
        self.master_repl_offset.load(Ordering::Relaxed)
    }

    pub fn role(&self) -> &'static str {
        if self.is_replica { "slave" } else { "master" }
    }

    async fn mark_modified(&self, key: &str) {
        let mut versions = self.key_versions.lock().await;
        *versions.entry(key.to_string()).or_insert(0) += 1;
    }

    pub async fn watch_keys(&self, keys: &[String]) -> HashMap<String, u64> {
        let versions = self.key_versions.lock().await;

        keys.iter()
            .map(|key| (key.clone(), versions.get(key).copied().unwrap_or(0)))
            .collect()
    }

    pub async fn watched_keys_changed(&self, watched: &HashMap<String, u64>) -> bool {
        let versions = self.key_versions.lock().await;

        watched
            .iter()
            .any(|(key, version)| versions.get(key).copied().unwrap_or(0) != *version)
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

                    if start >= len || start > stop || start >= len {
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

    pub async fn key_type(&self, key: &str) -> Option<&'static str> {
        let mut db = self.data.lock().await;

        Self::remove_if_expired(&mut db, key);

        match db.get(key) {
            Some(entry) => match &entry.data {
                RedisValue::String(_) => Some("string"),
                RedisValue::List(_) => Some("list"),
                RedisValue::Stream(_) => Some("stream"),
            },
            None => None,
        }
    }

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

            if let Some(last_id) = last_id {
                if new_id <= last_id {
                    return Err(DbError::StreamIdNotGreater);
                }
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
