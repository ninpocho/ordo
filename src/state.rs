use std::sync::Mutex;

use rusqlite::Connection;
use tokio::sync::broadcast;
use yezelhlev::ordo::giftia::v1::MandateEventRecord;

use crate::config::Config;
use crate::db;

pub struct AppState {
    pub config: Config,
    pub db: Mutex<Connection>,
    pub event_tx: broadcast::Sender<MandateEventRecord>,
}

impl AppState {
    pub fn initialize(config: Config) -> Result<Self, String> {
        std::fs::create_dir_all(&config.spool_dir)
            .map_err(|e| format!("failed to create spool dir '{}': {e}", config.spool_dir.display()))?;
        let conn = db::open_and_migrate(&config.db_path)
            .map_err(|e| format!("failed to open/migrate sqlite '{}': {e}", config.db_path.display()))?;
        let (event_tx, _) = broadcast::channel(1024);
        Ok(Self {
            config,
            db: Mutex::new(conn),
            event_tx,
        })
    }
}
