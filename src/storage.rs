use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::search::Engine;

const PROVIDER: &str = "chatgpt-configured";
pub const SCHEDULED_EVENT_KEY: &str = "schedule-v1/synthetic";
pub const RESTART_EVENT_KEY: &str = "schedule-v2/restart";
const SCHEMA: &str = "
    PRAGMA cache_size=-256;
    PRAGMA mmap_size=0;
    PRAGMA journal_mode=DELETE;
    PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS inbox (
        id INTEGER PRIMARY KEY,
        event_key TEXT NOT NULL UNIQUE,
        created_utc INTEGER NOT NULL,
        provider TEXT NOT NULL,
        message TEXT NOT NULL,
        heard INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS pending_schedule (
        slot INTEGER PRIMARY KEY CHECK (slot = 1),
        run_id TEXT NOT NULL,
        event_key TEXT NOT NULL,
        due_unix_ms INTEGER NOT NULL
    );
";
pub(crate) const INSERT: &str = "INSERT INTO inbox(event_key,created_utc,provider,message)
    VALUES (?1,?2,?3,?4) ON CONFLICT(event_key) DO NOTHING";

pub struct Store {
    path: PathBuf,
    connection: Mutex<Option<Connection>>,
}

pub struct Summary {
    pub total: u32,
    pub native: u32,
    pub internet: u32,
    pub scheduled: u32,
    pub restarted: u32,
    pub bytes: u64,
    pub journal_bytes: u64,
}

impl fmt::Display for Summary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "rows={} native_rows={} internet_rows={} scheduled_rows={} restart_rows={} db_bytes={} journal_bytes={}",
            self.total,
            self.native,
            self.internet,
            self.scheduled,
            self.restarted,
            self.bytes,
            self.journal_bytes
        )
    }
}

impl Store {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            connection: Mutex::new(None),
        }
    }

    pub fn exists_on_disk(&self) -> Result<bool, &'static str> {
        self.path.try_exists().map_err(|_| "DB_OPEN")
    }

    pub fn with_db<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>,
    ) -> Result<T, &'static str> {
        let mut owner = self.connection.lock().map_err(|_| "DB_LOCK")?;
        if owner.is_none() {
            let mut conn = Connection::open(&self.path).map_err(|_| "DB_OPEN")?;
            conn.busy_timeout(Duration::from_millis(100))
                .map_err(|_| "DB_INIT")?;
            crate::repository::migrate(&mut conn).map_err(|_| "DB_SCHEMA")?;
            conn.execute_batch(SCHEMA).map_err(|_| "DB_INIT")?;
            *owner = Some(conn);
        }
        f(owner.as_mut().ok_or("DB_OPEN")?).map_err(|error| match error {
            rusqlite::Error::SqliteFailure(code, _)
                if matches!(
                    code.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                ) =>
            {
                "DB_BUSY"
            }
            rusqlite::Error::SqliteFailure(code, _)
                if code.code == rusqlite::ErrorCode::DiskFull =>
            {
                "DB_FULL"
            }
            _ => "DB_OPERATION",
        })
    }

    pub fn existing(&self, engine: Engine) -> Result<bool, &'static str> {
        self.with_db(|db| Ok(entry(db, engine)?.is_some()))
    }

    pub fn put(
        &self,
        engine: Engine,
        count: u8,
        may_commit: impl FnOnce() -> bool,
    ) -> Result<usize, &'static str> {
        if !(1..=5).contains(&count) {
            return Err("INVALID_COUNT");
        }
        self.insert_event(
            &event_key(engine),
            PROVIDER,
            &format!("Проверка поиска. Получено {count} материалов"),
            may_commit,
        )
    }

    fn insert_event(
        &self,
        key: &str,
        provider: &str,
        message: &str,
        may_commit: impl FnOnce() -> bool,
    ) -> Result<usize, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changed = tx.execute(
                INSERT,
                params![key, (crate::unix_ms() / 1_000) as i64, provider, message],
            )?;
            if may_commit() {
                tx.commit()?;
                Ok(Some(changed))
            } else {
                tx.rollback()?;
                Ok(None)
            }
        })?
        .ok_or("CANCELLED")
    }

    pub fn replay(&self, may_commit: impl FnOnce() -> bool) -> Result<Summary, &'static str> {
        let applied = self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut seen = false;
            for engine in Engine::ALL {
                if let Some((created, provider, message)) = entry(&tx, engine)? {
                    seen = true;
                    let inserted = tx.execute(
                        INSERT,
                        params![event_key(engine), created, provider, message],
                    )?;
                    if inserted != 0 {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                }
            }
            if !seen {
                return Ok(Err("NO_TEST_ROW"));
            }
            if !may_commit() {
                return Ok(Err("CANCELLED"));
            }
            tx.commit()?;
            Ok(Ok(()))
        })?;
        applied?;
        self.summary()
    }

    pub fn summary(&self) -> Result<Summary, &'static str> {
        let (total, native, internet, scheduled, restarted) = self.with_db(|db| {
            db.query_row(
                "SELECT count(*), count(CASE WHEN event_key=?1 THEN 1 END),
                    count(CASE WHEN event_key=?2 THEN 1 END),
                    count(CASE WHEN event_key=?3 THEN 1 END),
                    count(CASE WHEN event_key=?4 THEN 1 END) FROM inbox",
                params![
                    event_key(Engine::Native),
                    event_key(Engine::Internet),
                    SCHEDULED_EVENT_KEY,
                    RESTART_EVENT_KEY
                ],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
        })?;
        Ok(Summary {
            total,
            native,
            internet,
            scheduled,
            restarted,
            bytes: size(&self.path),
            journal_bytes: size(&self.path.with_file_name("probe.sqlite3-journal")),
        })
    }
}

pub fn event_key(engine: Engine) -> String {
    format!("probe-v1/{}", engine.id())
}

fn entry(db: &Connection, engine: Engine) -> rusqlite::Result<Option<(i64, String, String)>> {
    db.query_row(
        "SELECT created_utc,provider,message FROM inbox WHERE event_key=?1",
        [event_key(engine)],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
}

fn size(path: &Path) -> u64 {
    path.metadata().map_or(0, |metadata| metadata.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_once_and_reads_same_message_after_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "agent-probe-{}-{}",
            std::process::id(),
            crate::unix_ms()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("probe.sqlite3");
        {
            let store = Store::new(path.clone());
            assert_eq!(store.replay(|| true).err(), Some("NO_TEST_ROW"));
            assert_eq!(store.put(Engine::Native, 2, || true), Ok(1));
            assert_eq!(store.replay(|| true).unwrap().total, 1);
            assert_eq!(store.put(Engine::Native, 5, || true), Ok(0));
            assert_eq!(store.summary().unwrap().journal_bytes, 0);
        }
        let store = Store::new(path.clone());
        assert!(store.existing(Engine::Native).unwrap());
        assert_eq!(store.summary().unwrap().native, 1);
        let stored = store
            .with_db(|db| entry(db, Engine::Native))
            .unwrap()
            .unwrap();
        assert_eq!(stored.1, PROVIDER);
        assert_eq!(stored.2, "Проверка поиска. Получено 2 материалов");
        assert_eq!(store.put(Engine::Internet, 2, || false), Err("CANCELLED"));
        assert!(!store.existing(Engine::Internet).unwrap());
        drop(store);
        assert_eq!(
            Store::new(path.join("inaccessible")).summary().err(),
            Some("DB_OPEN")
        );
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
