use super::Db;
use tokio::sync::mpsc;

impl Db {
    pub async fn add_replica(&self, sender: mpsc::UnboundedSender<Vec<u8>>) {
        self.replicas.lock().await.push(sender);
    }

    pub async fn propagate(&self, command: &[u8]) {
        let mut replicas = self.replicas.lock().await;

        replicas.retain(|replica| replica.send(command.to_vec()).is_ok());
    }

    pub async fn replica_count(&self) -> usize {
        self.replicas.lock().await.len()
    }
}
