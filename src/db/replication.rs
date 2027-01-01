use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::{Db, Replica};
use tokio::sync::mpsc;

const GETACK: &[u8] = b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
impl Db {
    pub async fn add_replica(&self, sender: mpsc::UnboundedSender<Vec<u8>>) -> u64 {
        let id = self.next_replica_id.fetch_add(1, Ordering::Relaxed);
        let mut replicas = self.replicas.lock().await;
        replicas.push(Replica {
            id,
            sender,
            acked_offset: 0,
        });

        drop(replicas);

        self.notify_replica_change();
        id
    }

    pub async fn remove_replica(&self, id: u64) {
        let mut replicas = self.replicas.lock().await;
        let previous_len = replicas.len();
        replicas.retain(|replica| replica.id != id);
        let changed = replicas.len() != previous_len;
        drop(replicas);

        if changed {
            self.notify_replica_change();
        }
    }

    pub async fn update_replica_ack(&self, id: u64, offset: u64) {
        let mut replicas = self.replicas.lock().await;

        let Some(replica) = replicas.iter_mut().find(|replica| replica.id == id) else {
            return;
        };

        replica.acked_offset = offset;
        drop(replicas);

        self.notify_replica_change();
    }
    async fn count_replicas_acked_at(&self, offset: u64) -> usize {
        let replicas = self.replicas.lock().await;

        replicas
            .iter()
            .filter(|replica| replica.acked_offset >= offset)
            .count()
    }
    pub async fn propagate(&self, command: &[u8]) {
        if self.is_replica {
            return;
        }

        let mut replicas = self.replicas.lock().await;

        self.add_repl_offset(command.len() as u64);
        self.last_write_offset
            .store(self.master_repl_offset(), Ordering::Relaxed);

        replicas.retain(|replica| replica.sender.send(command.to_vec()).is_ok());
    }

    async fn request_replica_acks(&self) {
        let mut replicas = self.replicas.lock().await;

        self.add_repl_offset(GETACK.len() as u64);
        replicas.retain(|replica| replica.sender.send(GETACK.to_vec()).is_ok());
    }

    fn notify_replica_change(&self) {
        let next = (*self.replica_updates.borrow()).wrapping_add(1);
        let _ = self.replica_updates.send_replace(next);
    }

    pub async fn wait_for_replicas(&self, numreplicas: usize, timeout_ms: u64) -> usize {
        let target = self.last_write_offset.load(Ordering::Relaxed);
        let last_waited = self.last_waited_write_offset.load(Ordering::Relaxed);

        if target > last_waited {
            self.last_waited_write_offset
                .store(target, Ordering::Relaxed);
            self.request_replica_acks().await;
        } else {
            return self.count_replicas_acked_at(target).await;
        }

        let mut updates = self.replica_updates.subscribe();
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);

        loop {
            let acked = self.count_replicas_acked_at(target).await;

            if acked >= numreplicas {
                return acked;
            }

            let remaining = deadline.saturating_duration_since(Instant::now());

            if remaining.is_zero() {
                return acked;
            }

            match tokio::time::timeout(remaining, updates.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return acked,
                Err(_) => return self.count_replicas_acked_at(target).await,
            }
        }
    }
}
