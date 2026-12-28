use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{Action, Probe, Run, State, storage, unix_ms};

struct Job {
    id: String,
    event_key: String,
    due_unix_ms: i64,
}

impl Job {
    fn pending(db: &Connection) -> rusqlite::Result<Option<Self>> {
        db.query_row(
            "SELECT run_id, event_key, due_unix_ms FROM pending_schedule WHERE slot=1",
            [],
            |row| {
                Ok(Self {
                    id: row.get(0)?,
                    event_key: row.get(1)?,
                    due_unix_ms: row.get(2)?,
                })
            },
        )
        .optional()
    }
}

impl Probe {
    pub(super) fn restore_schedule(&self) -> Result<(), &'static str> {
        if self.store.exists_on_disk()?
            && let Some(job) = self.store.with_db(|db| Job::pending(db))?
        {
            let mut state = self.state.lock().expect("state lock");
            self.arm_schedule(&mut state, job, true);
        }
        Ok(())
    }

    pub(super) async fn schedule_request(
        &self,
        event_key: &'static str,
        delay: Duration,
    ) -> String {
        let probe = self.clone();
        let result =
            tokio::task::spawn_blocking(move || probe.enqueue_schedule(event_key, delay)).await;
        result
            .unwrap_or(Err("DB_TASK"))
            .unwrap_or_else(str::to_owned)
    }

    fn enqueue_schedule(&self, event_key: &str, delay: Duration) -> Result<String, &'static str> {
        self.store.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut state = self.state.lock().expect("state lock");
            if state.stopped {
                return Ok("STOPPED".into());
            }
            if let Some(run) = &state.run {
                return Ok(format!("BUSY {}", run.id));
            }
            let (job, restored) = if let Some(job) = Job::pending(&tx)? {
                (job, true)
            } else {
                state.next += 1;
                let now = unix_ms();
                let job = Job {
                    id: format!("{now}-{}", state.next),
                    event_key: event_key.into(),
                    due_unix_ms: (now + delay.as_millis()) as i64,
                };
                tx.execute(
                    "INSERT INTO pending_schedule(slot,run_id,event_key,due_unix_ms) VALUES(1,?1,?2,?3)",
                    params![job.id, job.event_key, job.due_unix_ms],
                )?;
                (job, false)
            };
            tx.commit()?;
            Ok(self.arm_schedule(&mut state, job, restored))
        })
    }

    fn arm_schedule(&self, state: &mut State, job: Job, restored: bool) -> String {
        let remaining = job.due_unix_ms.saturating_sub(unix_ms() as i64).max(0) as u64;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(remaining);
        let started = Instant::now();
        let id = job.id.clone();
        let timing = format!("due_unix_ms={} restored={restored}", job.due_unix_ms);
        let receipt = format!("Поставлено в очередь {id} {timing}");
        state.last = format!("QUEUED {id} Schedule {timing}");
        eprintln!(
            "agent-probe unix={} run={id} stage=QUEUED action=Schedule {timing}",
            unix_ms()
        );
        let probe = self.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let worker = probe.clone();
            let worker_id = job.id.clone();
            let result = tokio::task::spawn_blocking(move || worker.complete_schedule(&job)).await;
            let outcome = result
                .unwrap_or(Err("DB_TASK"))
                .unwrap_or_else(str::to_owned);
            probe.finish(&worker_id, &format!("{outcome} {timing}"));
        });
        state.run = Some(Run {
            id,
            action: Action::Schedule,
            task,
            started,
            submitted: false,
            committing: false,
            echo: None,
        });
        receipt
    }

    fn complete_schedule(&self, job: &Job) -> Result<String, &'static str> {
        let fired_ms = unix_ms();
        let inserted = self.store.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let consumed = tx.execute(
                "DELETE FROM pending_schedule WHERE slot=1 AND run_id=?1",
                [&job.id],
            )?;
            if consumed == 0 {
                return Ok(Err("SCHEDULE_NOT_PENDING"));
            }
            let inserted = tx.execute(
                storage::INSERT,
                params![
                    job.event_key,
                    (fired_ms / 1_000) as i64,
                    "local-synthetic",
                    "Синтетическое задание по расписанию выполнено."
                ],
            )?;
            if !self.claim_commit(&job.id) {
                return Ok(Err("CANCELLED"));
            }
            tx.commit()?;
            Ok(Ok(inserted))
        })??;
        let key = &job.event_key;
        let summary = self.store.summary()?;
        Ok(format!(
            "SCHEDULE_OK inserted={inserted} key={key} fired_unix_ms={fired_ms} {summary}"
        ))
    }

    pub(super) async fn cancel_request(&self) -> String {
        let id = {
            let mut state = self.state.lock().expect("state lock");
            match &state.run {
                None => return "IDLE".into(),
                Some(run) if run.action == Action::Schedule => run.id.clone(),
                Some(_) => {
                    state.cancel("CANCELLED");
                    return state.last.clone();
                }
            }
        };
        let probe = self.clone();
        let result = tokio::task::spawn_blocking(move || {
            probe.store.with_db(|db| {
                let mut state = probe.state.lock().expect("state lock");
                if !state.stopped
                    && state
                        .run
                        .as_ref()
                        .is_some_and(|run| run.id == id && !run.committing)
                {
                    db.execute(
                        "DELETE FROM pending_schedule WHERE slot=1 AND run_id=?1",
                        [&id],
                    )?;
                    state.cancel("CANCELLED");
                }
                Ok(state.last.clone())
            })
        })
        .await;
        result
            .unwrap_or(Err("DB_TASK"))
            .unwrap_or_else(str::to_owned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jarvis_plugin_sdk::{Map, Response};
    use std::sync::Arc;

    struct UnusedHost;

    impl crate::Host for UnusedHost {
        fn dialog(&self) -> Response<'_> {
            panic!("durable schedule contacted the host");
        }

        fn plugins(&self) -> Response<'_> {
            panic!("durable schedule contacted the host");
        }
    }

    #[tokio::test]
    async fn rolled_back_completion_keeps_an_overdue_job_available() {
        let dir = std::env::temp_dir().join(format!(
            "agent-probe-rollback-{}-{}",
            std::process::id(),
            unix_ms()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("probe.sqlite3");
        let mut probe = Probe::new(Arc::new(UnusedHost), Map::new());
        probe.store = Arc::new(storage::Store::new(path.clone()));
        let job = Job {
            id: "overdue-test".into(),
            event_key: storage::RESTART_EVENT_KEY.into(),
            due_unix_ms: 1,
        };
        probe
            .store
            .with_db(|db| {
                db.execute(
                    "INSERT INTO pending_schedule VALUES (1,?1,?2,?3)",
                    params![job.id, job.event_key, job.due_unix_ms],
                )
            })
            .unwrap();
        assert_eq!(probe.complete_schedule(&job), Err("CANCELLED"));
        assert_eq!(probe.store.summary().unwrap().total, 0);
        assert!(
            probe
                .store
                .with_db(|db| Job::pending(db))
                .unwrap()
                .is_some()
        );

        probe.restore_schedule().unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while probe.state.lock().unwrap().run.is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(probe.store.summary().unwrap().restarted, 1);
        assert!(
            probe
                .store
                .with_db(|db| Job::pending(db))
                .unwrap()
                .is_none()
        );
        assert_eq!(probe.complete_schedule(&job), Err("SCHEDULE_NOT_PENDING"));
        assert_eq!(probe.store.summary().unwrap().total, 1);
        drop(probe);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
