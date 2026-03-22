use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncStatus {
    Disconnected,
    Connecting,
    Buffering,
    FetchingSnapshot,
    Hydrating,
    Live,
    ResyncRequired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SequenceWindow {
    pub last_applied: Option<u64>,
    pub buffered_from: Option<u64>,
    pub buffered_to: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSyncState {
    pub status: SyncStatus,
    pub window: SequenceWindow,
}

impl Default for BookSyncState {
    fn default() -> Self {
        Self {
            status: SyncStatus::Disconnected,
            window: SequenceWindow::default(),
        }
    }
}
