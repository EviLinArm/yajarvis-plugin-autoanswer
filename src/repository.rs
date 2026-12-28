use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use serde::Serialize;

use crate::{
    plan::{Plan, Schedule, Source},
    storage::Store,
};

pub const SCHEMA_VERSION: i64 = 7;
const TASK_FIELDS: &str = "id, plan_json, generation, state, source_state, next_run_utc, check_utc, retry_utc, failures, last_error, last_success_utc, last_attempt_utc";
const DUE: &str = "COALESCE(retry_utc, CASE WHEN check_utc IS NULL THEN next_run_utc WHEN next_run_utc IS NULL THEN check_utc ELSE min(next_run_utc,check_utc) END)";
const READY: &str = "state='active' AND source_state IN ('fixture','ready')";
pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS tasks (
        id INTEGER PRIMARY KEY, plan_json TEXT NOT NULL, schema INTEGER NOT NULL, topic_key TEXT NOT NULL,
        generation INTEGER NOT NULL DEFAULT 1, state TEXT NOT NULL, source_state TEXT NOT NULL,
        next_run_utc INTEGER, check_utc INTEGER, retry_utc INTEGER, failures INTEGER NOT NULL DEFAULT 0,
        last_error TEXT, last_success_utc INTEGER, last_attempt_utc INTEGER
    );
    CREATE UNIQUE INDEX IF NOT EXISTS tasks_live_topic
        ON tasks(topic_key) WHERE state IN ('active','paused');
    CREATE INDEX IF NOT EXISTS tasks_due ON tasks(state,source_state,next_run_utc);
    CREATE TABLE IF NOT EXISTS runs (
        id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL, generation INTEGER NOT NULL, due_utc INTEGER NOT NULL,
        manual INTEGER NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 1, updated_utc INTEGER NOT NULL,
        UNIQUE(task_id,generation,due_utc)
    );
    CREATE TABLE IF NOT EXISTS snapshots (
        task_id INTEGER PRIMARY KEY, source TEXT NOT NULL, observed_utc INTEGER NOT NULL, items INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS seen (
        task_id INTEGER NOT NULL, event_key TEXT NOT NULL, discovered_utc INTEGER NOT NULL,
        PRIMARY KEY(task_id,event_key)
    );
    CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL, event_key TEXT NOT NULL, discovered_utc INTEGER NOT NULL,
        title TEXT NOT NULL, body TEXT NOT NULL, source TEXT NOT NULL, url TEXT, detail TEXT,
        analysis TEXT NOT NULL, read_at INTEGER, erased_at INTEGER, UNIQUE(task_id,event_key)
    );
    CREATE INDEX IF NOT EXISTS messages_unread ON messages(read_at,erased_at,discovered_utc,id);
    CREATE TABLE IF NOT EXISTS playback (
        channel TEXT PRIMARY KEY, message_id INTEGER NOT NULL, expires_utc INTEGER NOT NULL
    );
";

pub fn migrate(db: &mut Connection) -> rusqlite::Result<()> {
    let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    match version {
        SCHEMA_VERSION => Ok(()),
        0..=6 => {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if version == 0 {
                tx.execute_batch(SCHEMA)?;
            }
            if version < 2 {
                tx.execute_batch(crate::control::SCHEMA)?;
            }
            if version < 3 {
                tx.execute_batch(crate::monitor::SCHEMA)?;
            }
            if version < 4 {
                tx.execute_batch(crate::policy::SCHEMA)?;
            }
            if version < 6 {
                tx.execute_batch(crate::observation::SCHEMA)?;
            }
            tx.execute_batch("DROP TABLE IF EXISTS drafts; DROP TABLE IF EXISTS voice_drafts;")?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            tx.commit()
        }
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Task {
    pub id: i64,
    pub plan: Plan,
    pub generation: i64,
    pub state: String,
    pub source_state: String,
    pub next_run_utc: Option<i64>,
    pub check_utc: Option<i64>,
    pub retry_utc: Option<i64>,
    pub failures: u32,
    pub last_error: Option<String>,
    pub last_success_utc: Option<i64>,
    pub last_attempt_utc: Option<i64>,
}

impl Task {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        let json: String = row.get(1)?;
        let plan = serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
        Ok(Self {
            id: row.get(0)?,
            plan,
            generation: row.get(2)?,
            state: row.get(3)?,
            source_state: row.get(4)?,
            next_run_utc: row.get(5)?,
            check_utc: row.get(6)?,
            retry_utc: row.get(7)?,
            failures: row.get(8)?,
            last_error: row.get(9)?,
            last_success_utc: row.get(10)?,
            last_attempt_utc: row.get(11)?,
        })
    }

    fn planned(&self) -> Option<(i64, bool)> {
        match (self.next_run_utc, self.check_utc) {
            (Some(due), Some(check)) if check < due => Some((check, true)),
            (Some(due), _) => Some((due, false)),
            (None, check) => check.map(|due| (due, true)),
        }
    }
}

#[derive(Debug)]
pub enum Created {
    New(Task),
    Existing(Task),
    TopicConflict(Task),
}

#[derive(Debug)]
pub struct Run {
    pub id: i64,
    pub task: Task,
    pub due: i64,
    pub manual: bool,
}

pub fn task_by_id(db: &Connection, id: i64) -> rusqlite::Result<Option<Task>> {
    db.query_row(
        &format!("SELECT {TASK_FIELDS} FROM tasks WHERE id=?1"),
        [id],
        Task::read,
    )
    .optional()
}

pub fn current(tx: &Transaction<'_>, run: &Run) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runs r JOIN tasks t ON t.id=r.task_id
        WHERE r.id=?1 AND r.status IN ('running','model_sent') AND t.state='active' AND r.generation=t.generation)",
        [run.id], |row| row.get(0),
    )
}

impl Store {
    pub fn create_task(
        &self,
        plan: Plan,
        now: i64,
        internal: bool,
    ) -> Result<Created, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let result = Self::create_task_tx(&tx, plan, now, internal)?;
            tx.commit()?;
            Ok(result)
        })?
    }

    pub fn create_task_tx(
        tx: &Transaction<'_>,
        plan: Plan,
        now: i64,
        internal: bool,
    ) -> rusqlite::Result<Result<Created, &'static str>> {
        let plan = match plan.validate(internal) {
            Ok(plan) => plan,
            Err(error) => return Ok(Err(error)),
        };
        let due = match plan.schedule.first(now) {
            Ok(due) => due,
            Err(error) => return Ok(Err(error)),
        };
        let key = plan.topic_key();
        let old = tx.query_row(&format!(
                "SELECT {TASK_FIELDS} FROM tasks WHERE topic_key=?1 AND state IN ('active','paused')"),
                [&key], Task::read).optional()?;
        if let Some(old) = old {
            return Ok(Ok(if old.plan.same_intent(&plan) || internal {
                Created::Existing(old)
            } else {
                Created::TopicConflict(old)
            }));
        }
        let count: u32 = tx.query_row(
            "SELECT count(*) FROM tasks WHERE state IN ('active','paused')",
            [],
            |r| r.get(0),
        )?;
        if count >= 20 {
            return Ok(Err("TASK_LIMIT"));
        }
        let saved = serde_json::to_string(&plan).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let source_state = if internal {
            "fixture"
        } else {
            "waiting_executor"
        };
        tx.execute(
            "INSERT INTO tasks(plan_json,schema,topic_key,state,source_state,next_run_utc)
                        VALUES(?1,1,?2,'active',?3,?4)",
            params![saved, key, source_state, due],
        )?;
        let task =
            task_by_id(tx, tx.last_insert_rowid())?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        Ok(Ok(Created::New(task)))
    }

    pub fn task_list(&self, after: i64, limit: u32) -> Result<Vec<Task>, &'static str> {
        self.with_db(|db| {
            let mut q = db.prepare(&format!(
                "SELECT {TASK_FIELDS} FROM tasks WHERE id>?1 ORDER BY id LIMIT ?2"
            ))?;
            q.query_map(params![after, limit], Task::read)?.collect()
        })
    }

    pub fn cancel_fixture(&self) -> Result<bool, &'static str> {
        self.with_db(|db| {
            db.execute(
                "UPDATE tasks SET state='cancelled', generation=generation+1,
            check_utc=NULL,retry_utc=NULL WHERE topic_key='fixture' AND state='active'",
                [],
            )
            .map(|n| n != 0)
        })
    }

    pub fn recover_runs(&self) -> Result<(), &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute("UPDATE tasks SET source_state='outcome_unknown',last_error='POST_OUTCOME_UNKNOWN'
                        WHERE EXISTS(SELECT 1 FROM runs WHERE status='model_sent' AND task_id=tasks.id AND generation=tasks.generation)", [])?;
            tx.execute("UPDATE runs SET status='unknown' WHERE status='model_sent'", [])?;
            tx.execute("UPDATE runs SET status='retry' WHERE status='running'", [])?;
            tx.commit()
        })
    }

    pub fn next_task_due(&self) -> Result<Option<i64>, &'static str> {
        self.with_db(|db| {
            db.query_row(
                &format!("SELECT min({DUE}) FROM tasks WHERE {READY}"),
                [],
                |r| r.get(0),
            )
        })
    }

    pub fn run_counts(&self, now: i64) -> Result<(u32, u32, u32), &'static str> {
        self.with_db(|db| {
            db.query_row(
                &format!(
                    "SELECT (SELECT count(*) FROM tasks WHERE {READY} AND {DUE}<=?1),
                count(CASE WHEN status='succeeded' THEN 1 END),
                count(CASE WHEN status='superseded' THEN 1 END) FROM runs"
                ),
                [now],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
        })
    }

    pub fn claim_due(&self, now: i64) -> Result<Option<Run>, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let task = tx.query_row(&format!("SELECT {TASK_FIELDS} FROM tasks WHERE {READY} AND
                {DUE}<=?1 AND NOT EXISTS(SELECT 1 FROM runs r WHERE r.task_id=tasks.id
                AND r.generation=tasks.generation AND r.status IN ('running','model_sent'))
                ORDER BY {DUE},id LIMIT 1"), [now], Task::read).optional()?;
            let Some(task) = task else { return Ok(None) };
            let (due, manual) = task.planned().ok_or(rusqlite::Error::InvalidQuery)?;
            let run_id = tx.query_row("INSERT INTO runs(task_id,generation,due_utc,manual,status,updated_utc)
                 VALUES(?1,?2,?3,?4,'running',?5)
                 ON CONFLICT(task_id,generation,due_utc) DO UPDATE SET
                   status='running', attempts=attempts+1,updated_utc=excluded.updated_utc
                 WHERE status IN ('retry','deferred') RETURNING id",
                params![task.id,task.generation,due,manual,now], |r| r.get(0)).optional()?;
            let Some(id) = run_id else {
                tx.execute("UPDATE tasks SET source_state='blocked',last_error='DUPLICATE_DUE' WHERE id=?1", [task.id])?;
                tx.commit()?;
                return Ok(None);
            };
            tx.execute("UPDATE tasks SET last_attempt_utc=?1 WHERE id=?2", params![now,task.id])?;
            tx.commit()?;
            Ok(Some(Run { id, task, due, manual }))
        })
    }

    pub fn defer(
        &self,
        run: &Run,
        now: i64,
        reason: &str,
        zone: chrono_tz::Tz,
    ) -> Result<bool, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !current(&tx, run)? {
                return Ok(false);
            }
            tx.execute(
                "UPDATE tasks SET retry_utc=?1,last_error=?2 WHERE id=?3",
                params![now + 30, reason, run.task.id],
            )?;
            tx.execute(
                "UPDATE runs SET status='deferred',updated_utc=?1 WHERE id=?2",
                params![now, run.id],
            )?;
            let day = crate::monitor::day(now, zone);
            crate::monitor::usage(&tx, &day)?;
            tx.execute(
                "UPDATE daily_usage SET deferred=deferred+1 WHERE day=?1",
                [day],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn finish_run(
        &self,
        run: &Run,
        now: i64,
        write: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<bool>,
    ) -> Result<bool, &'static str> {
        self.finish_run_with_issue(run, now, None, write)
    }

    pub fn finish_run_with_issue(
        &self,
        run: &Run,
        now: i64,
        issue: Option<&str>,
        write: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<bool>,
    ) -> Result<bool, &'static str> {
        let next = if run.manual {
            run.task.next_run_utc
        } else if matches!(run.task.plan.schedule, Schedule::Once { .. }) {
            None
        } else {
            run.task.plan.schedule.next(run.due, now.max(run.due))?
        };
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !current(&tx, run)? {
                return Ok(false);
            }
            if !write(&tx)? {
                tx.commit()?;
                return Ok(false);
            }
            tx.execute(
                "UPDATE tasks SET state=?1,next_run_utc=?2,check_utc=NULL,retry_utc=NULL,
                        failures=0,last_error=?5,last_success_utc=?3 WHERE id=?4",
                params![
                    if next.is_some() { "active" } else { "done" },
                    next,
                    now,
                    run.task.id,
                    issue
                ],
            )?;
            tx.execute(
                "UPDATE runs SET status='succeeded',updated_utc=?1 WHERE id=?2",
                params![now, run.id],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn finish_fixture(&self, run: &Run, now: i64) -> Result<bool, &'static str> {
        if run.task.plan.source != Source::Fixture {
            return Err("INVALID_SOURCE");
        }
        self.finish_run(run, now, |tx| {
            tx.execute("INSERT INTO messages(task_id,event_key,discovered_utc,title,body,source,analysis)
                VALUES(?1,?2,?3,'Тест планировщика','Локальная проверка выполнена.','fixture','local')
                ON CONFLICT(task_id,event_key) DO NOTHING",params![run.task.id, format!("fixture:{}",run.due),now])?;
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removes_obsolete_drafts_and_keeps_existing_tasks() {
        let mut db = Connection::open_in_memory().unwrap();
        migrate(&mut db).unwrap();
        let tx = db.transaction().unwrap();
        let result = Store::create_task_tx(&tx, Plan::fixture(160), 100, true).unwrap();
        assert!(matches!(result, Ok(Created::New(_))));
        tx.commit().unwrap();
        db.execute_batch(
            "PRAGMA user_version=6;
             CREATE TABLE drafts (id TEXT);
             CREATE TABLE voice_drafts (id TEXT);
             INSERT INTO drafts VALUES ('old');
             INSERT INTO voice_drafts VALUES ('old');",
        )
        .unwrap();

        migrate(&mut db).unwrap();
        assert_eq!(
            db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            7
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name IN ('drafts','voice_drafts')",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(task_by_id(&db, 1).unwrap().unwrap().next_run_utc, Some(160));
    }

    #[test]
    fn migrates_a_legacy_database_and_recovers_an_atomic_fixture() {
        let path = std::env::temp_dir().join(format!("agent-r1-{}.sqlite3", std::process::id()));
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE prior (id INTEGER); INSERT INTO prior VALUES(42);")
            .unwrap();
        drop(db);
        let store = Store::new(path.clone());
        let Created::New(task) = store.create_task(Plan::fixture(160), 100, true).unwrap() else {
            panic!("expected task")
        };
        assert!(matches!(
            store.create_task(Plan::fixture(170), 110, true).unwrap(),
            Created::Existing(_)
        ));
        assert!(store.claim_due(159).unwrap().is_none());
        let initial = store.claim_due(160).unwrap().unwrap();
        assert!(store.claim_due(160).unwrap().is_none());
        assert!(
            store
                .finish_run(&initial, 160, |tx| {
                    tx.execute("UPDATE prior SET id=0", [])?;
                    Err(rusqlite::Error::InvalidQuery)
                })
                .is_err()
        );
        drop(store);
        let store = Store::new(path.clone());
        store.recover_runs().unwrap();
        let recovered = store.claim_due(180).unwrap().unwrap();
        assert_eq!(recovered.id, initial.id);
        assert_eq!(recovered.task.id, task.id);
        assert!(store.finish_fixture(&recovered, 181).unwrap());
        assert!(!store.finish_fixture(&recovered, 182).unwrap());
        assert_eq!(store.task_list(0, 5).unwrap()[0].state, "done");
        store
            .with_db(|db| {
                assert_eq!(
                    db.query_row("SELECT id FROM prior", [], |r| r.get::<_, i64>(0))?,
                    42
                );
                assert_eq!(
                    db.query_row("SELECT count(*) FROM messages", [], |r| r.get::<_, i64>(0))?,
                    1
                );
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_file(path).unwrap();
    }
}
