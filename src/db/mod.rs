use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use tokio::sync::{Mutex, Notify, mpsc, watch};

mod lists;
mod replication;
mod streams;
mod strings;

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
    replicas: Mutex<Vec<Replica>>,
    next_replica_id: AtomicU64,
    replica_updates: watch::Sender<u64>,
    last_write_offset: AtomicU64,
    last_waited_write_offset: AtomicU64,
    dir: String,
    dbfilename: String,
}

pub struct Replica {
    id: u64,
    sender: mpsc::UnboundedSender<Vec<u8>>,
    acked_offset: u64,
}

const DEFAULT_MASTER_REPLID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";

impl Db {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self::with_role(false)
    }

    pub fn with_role(is_replica: bool) -> Self {
        Self::with_config(is_replica, ".".to_string(), "dump.rdb".to_string())
    }

    pub fn with_config(is_replica: bool, dir: String, dbfilename: String) -> Self {
        let (replica_updates, _) = watch::channel(0u64);

        Self {
            data: Mutex::new(HashMap::new()),
            notifications: Mutex::new(HashMap::new()),
            stream_notifications: Notify::new(),
            key_versions: Mutex::new(HashMap::new()),
            is_replica,
            master_replid: DEFAULT_MASTER_REPLID.to_string(),
            master_repl_offset: AtomicU64::new(0),
            replicas: Mutex::new(Vec::new()),
            next_replica_id: AtomicU64::new(1),
            replica_updates,
            last_write_offset: AtomicU64::new(0),
            last_waited_write_offset: AtomicU64::new(0),
            dir,
            dbfilename,
        }
    }

    pub fn dir(&self) -> &str {
        &self.dir
    }

    pub fn dbfilename(&self) -> &str {
        &self.dbfilename
    }

    pub fn master_replid(&self) -> &str {
        &self.master_replid
    }

    pub fn master_repl_offset(&self) -> u64 {
        self.master_repl_offset.load(Ordering::Relaxed)
    }
    pub fn add_repl_offset(&self, bytes: u64) {
        self.master_repl_offset.fetch_add(bytes, Ordering::Relaxed);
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
}
