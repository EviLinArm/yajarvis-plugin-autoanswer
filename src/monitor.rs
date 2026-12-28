use rusqlite::{OptionalExtension, TransactionBehavior, params};

use crate::{
    Dialog, Probe, http, observation,
    plan::{Source, Trigger, seconds},
    repository::{Run, current},
    search::{self, Card, Engine},
    storage::Store,
};

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS daily_usage (
        day TEXT PRIMARY KEY, searches INTEGER NOT NULL DEFAULT 0, posts INTEGER NOT NULL DEFAULT 0,
        analyses INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0, deferred INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS analysis_cooldown (slot INTEGER PRIMARY KEY CHECK(slot=1), until_utc INTEGER NOT NULL);
";
pub const ZONE: &str = "Asia/Vladivostok";

pub fn room_for(
    tx: &rusqlite::Transaction<'_>,
    run: &Run,
    now: i64,
    capacity: usize,
    required: usize,
    zone: chrono_tz::Tz,
) -> rusqlite::Result<bool> {
    if required == 0 {
        return Ok(true);
    }
    let occupied: u32 = tx.query_row(
        "SELECT count(*) FROM messages WHERE erased_at IS NULL",
        [],
        |r| r.get(0),
    )?;
    if occupied as usize + required <= capacity {
        return Ok(true);
    }
    tx.execute(
        "UPDATE tasks SET retry_utc=?1,last_error='INBOX_FULL' WHERE id=?2",
        params![now + 3600, run.task.id],
    )?;
    tx.execute(
        "UPDATE runs SET status='deferred',updated_utc=?1 WHERE id=?2",
        params![now, run.id],
    )?;
    let day = day(now, zone);
    usage(tx, &day)?;
    tx.execute(
        "UPDATE daily_usage SET deferred=deferred+1 WHERE day=?1",
        [&day],
    )?;
    Ok(false)
}

pub fn day(now: i64, zone: chrono_tz::Tz) -> String {
    chrono::DateTime::from_timestamp(now, 0)
        .unwrap_or_default()
        .with_timezone(&zone)
        .date_naive()
        .to_string()
}

pub fn usage(db: &rusqlite::Connection, day: &str) -> rusqlite::Result<()> {
    db.execute(
        "INSERT INTO daily_usage(day) VALUES(?1) ON CONFLICT(day) DO NOTHING",
        [day],
    )?;
    Ok(())
}

fn reserve_post(tx: &rusqlite::Transaction<'_>, day: &str, limit: u32) -> rusqlite::Result<bool> {
    tx.execute(
        "UPDATE daily_usage SET posts=posts+1 WHERE day=?1 AND posts<?2",
        params![day, limit],
    )
    .map(|changed| changed != 0)
}

impl Store {
    pub fn awaiting_source(&self) -> Result<bool, &'static str> {
        self.with_db(|db|db.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE state='active' AND source_state IN ('waiting_executor','waiting_source'))",[],|r|r.get(0)))
    }

    pub fn activate_source(&self, engine: Engine, now: i64) -> Result<usize, &'static str> {
        self.with_db(|db| {
            db.execute(
                "UPDATE tasks SET source_state='ready', retry_utc=NULL,
            check_utc=CASE WHEN NOT EXISTS(SELECT 1 FROM snapshots WHERE task_id=tasks.id)
              AND json_extract(tasks.plan_json,'$.trigger.type') IN ('new_item','keyword_any')
              THEN coalesce(check_utc,?1) ELSE check_utc END
            WHERE state='active' AND source_state IN ('waiting_executor','waiting_source')
              AND NOT EXISTS(SELECT 1 FROM snapshots WHERE task_id=tasks.id AND source!=?2)",
                params![now, engine.id()],
            )
        })
    }

    pub fn pinned_source(&self, task: i64) -> Result<Option<String>, &'static str> {
        self.with_db(|db| {
            db.query_row(
                "SELECT source FROM snapshots WHERE task_id=?1",
                [task],
                |r| r.get(0),
            )
            .optional()
        })
    }

    pub fn search_attempt(&self, run: &Run, day: &str) -> Result<bool, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !current(&tx, run)? {
                return Ok(false);
            }
            usage(&tx, day)?;
            tx.execute(
                "UPDATE daily_usage SET searches=searches+1 WHERE day=?1",
                [day],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn source_failure(
        &self,
        run: &Run,
        now: i64,
        reason: &str,
        unavailable: bool,
        zone: chrono_tz::Tz,
    ) -> Result<(), &'static str> {
        let retries = [300, 900, 3600];
        let delay = retries.get(run.task.failures as usize).copied();
        let state = if unavailable {
            "waiting_source"
        } else if delay.is_none() {
            "blocked"
        } else {
            "ready"
        };
        self.with_db(|db|{
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !current(&tx,run)? {return Ok(());}
            let day=day(now,zone);
            usage(&tx,&day)?;
            tx.execute("UPDATE daily_usage SET errors=errors+1 WHERE day=?1",[day])?;
            tx.execute("UPDATE tasks SET source_state=?1,last_error=?2,failures=failures+1,retry_utc=?3 WHERE id=?4",
                params![state,reason,delay.map(|d|now+d),run.task.id])?;
            tx.execute("UPDATE runs SET status='retry',updated_utc=?1 WHERE id=?2",params![now,run.id])?;
            tx.commit()
        })
    }

    #[cfg(test)]
    pub fn reserve_model(
        &self,
        run: &Run,
        now: i64,
        limit: u32,
        zone: chrono_tz::Tz,
    ) -> Result<bool, &'static str> {
        if limit == 0 {
            return Ok(false);
        }
        let day = day(now, zone);
        self.with_db(|db| {
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !current(&tx,run)? { return Ok(false); }
            let cooldown=tx.query_row("SELECT until_utc FROM analysis_cooldown WHERE slot=1",[],|r|r.get::<_,i64>(0)).optional()?;
            if cooldown.is_some_and(|until|until>now) {return Ok(false);}
            let changed=tx.execute("UPDATE runs SET status='model_sent',updated_utc=?1 WHERE id=?2 AND status='running'",params![now,run.id])?;
            if changed==0 {return Ok(false);}
            usage(&tx,&day)?;
            if !reserve_post(&tx,&day,limit)? {
                return Ok(false);
            }
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn reserve_diagnostic(
        &self,
        now: i64,
        zone: chrono_tz::Tz,
        limit: u32,
    ) -> Result<bool, &'static str> {
        if limit == 0 {
            return Ok(false);
        }
        let day = day(now, zone);
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let cooldown = tx
                .query_row(
                    "SELECT until_utc FROM analysis_cooldown WHERE slot=1",
                    [],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?;
            if cooldown.is_some_and(|until| until > now) {
                return Ok(false);
            }
            usage(&tx, &day)?;
            let reserved = reserve_post(&tx, &day, limit)?;
            tx.commit()?;
            Ok(reserved)
        })
    }

    pub fn model_outcome(
        &self,
        now: i64,
        result: Result<(), http::Error>,
        usage_day: &str,
    ) -> Result<(), &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            usage(&tx, usage_day)?;
            tx.execute(
                "UPDATE daily_usage SET analyses=analyses+?1,errors=errors+?2 WHERE day=?3",
                params![result.is_ok(), result.is_err(), usage_day],
            )?;
            if result == Err(http::Error::Http(429)) {
                tx.execute(
                    "INSERT INTO analysis_cooldown VALUES(1,?1)
                    ON CONFLICT(slot) DO UPDATE SET until_utc=excluded.until_utc",
                    [now + 900],
                )?;
            }
            tx.commit()
        })
    }

    fn candidates(&self, run: &Run, cards: &[Card]) -> Result<(bool, Vec<usize>), &'static str> {
        if matches!(run.task.plan.trigger, Trigger::Digest { .. }) {
            let mut ordered: Vec<_> = cards.iter().enumerate().collect();
            ordered.sort_by_key(|(_, card)| std::cmp::Reverse(card.published));
            return Ok((false, observation::distinct_digest(ordered.into_iter())));
        }
        self.with_db(|db| {
            let baseline = !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM snapshots WHERE task_id=?1)",
                [run.task.id],
                |r| r.get::<_, bool>(0),
            )?;
            if baseline {
                return Ok((true, Vec::new()));
            }
            let mut indexes = Vec::new();
            for (index, card) in cards.iter().enumerate() {
                let seen: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM seen WHERE task_id=?1 AND event_key=?2)",
                    params![run.task.id, card.key],
                    |r| r.get(0),
                )?;
                let trigger = &run.task.plan.trigger;
                if !seen
                    && (!matches!(trigger, Trigger::KeywordAny { .. })
                        || match_count(trigger, card) != 0)
                {
                    indexes.push(index);
                }
            }
            Ok((false, indexes))
        })
    }

    fn finish_search(&self, run: &Run, now: i64, data: &Batch<'_>) -> Result<bool, &'static str> {
        let id = run.task.id;
        let required = if data.baseline {
            0
        } else if matches!(run.task.plan.trigger, Trigger::Digest { .. }) {
            usize::from(!data.selected.is_empty())
        } else {
            data.selected.len()
        };
        let issue = (data.cards.is_empty() && !run.task.plan.filters.is_empty())
            .then_some("NO_MATCHING_SOURCE_OR_DATE");
        self.finish_run_with_issue(run,now,issue,|tx| {
            let selected = data.selected;
            if !room_for(tx, run, now, data.capacity, required, data.zone)? { return Ok(false); }
            if !data.cards.is_empty() {
                tx.execute("INSERT INTO snapshots VALUES(?1,?2,?3,?4)
                    ON CONFLICT(task_id) DO UPDATE SET observed_utc=excluded.observed_utc,items=excluded.items",
                    params![id,data.source,now,data.cards.len() as u32])?;
            }
            if !data.baseline && !selected.is_empty() {
                let digest=matches!(run.task.plan.trigger,Trigger::Digest { .. });
                for index in selected {
                    let card=&data.cards[*index];
                    let (key,body,url,detail)=if digest {
                        let details=selected.iter().map(|index| {
                            let card = &data.cards[*index];
                            let published = card.published.map_or_else(|| "дата не указана".into(), observation::timestamp);
                            format!("{} · {} · {}", card.title, card.url.as_deref().unwrap_or("ссылка не предоставлена"), published)
                        }).collect::<Vec<_>>().join("\n");
                        let headlines=selected.iter().take(2).map(|index| data.cards[*index].title.chars().take(90).collect::<String>()).collect::<Vec<_>>().join(". ");
                        (format!("digest:{}",run.due),format!("Сводка «{}». Материалов: {}. {}.",run.task.plan.title,selected.len(),headlines),card.url.as_deref(),Some(details))
                    } else {
                        (card.key.clone(),"Найдена новая публикация.".into(),card.url.as_deref(),Some(format!("{} · {}",card.title,card.excerpt)))
                    };
                    tx.execute("INSERT INTO messages(task_id,event_key,discovered_utc,title,body,source,url,detail,analysis)
                        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'local') ON CONFLICT(task_id,event_key) DO NOTHING",
                        params![id,key,now,run.task.plan.title,body,data.source,url,detail])?;
                    if digest {break;}
                }
            }
            for card in data.cards {
                tx.execute("INSERT INTO seen VALUES(?1,?2,?3) ON CONFLICT DO NOTHING",params![id,card.key,now])?;
            }
            Ok(true)
        })
    }
}

struct Batch<'a> {
    source: &'a str,
    cards: &'a [Card],
    selected: &'a [usize],
    baseline: bool,
    capacity: usize,
    zone: chrono_tz::Tz,
}

fn match_count(trigger: &Trigger, card: &Card) -> u8 {
    if let Trigger::KeywordAny { terms } = trigger {
        let text = format!("{} {}", card.title, card.excerpt).to_lowercase();
        terms
            .iter()
            .filter(|term| text.contains(term.as_str()))
            .count() as u8
    } else {
        0
    }
}

impl Probe {
    pub async fn discover_worker(&self) -> bool {
        if !self.database(Store::awaiting_source).await.unwrap_or(false) {
            return false;
        }
        let preferred = self.policy().engine;
        if let Ok(list) = self.host.plugins().await {
            let mut engines = search::available_engines(&list);
            engines.sort_by_key(|engine| Some(*engine) != preferred);
            for engine in engines {
                let _ = self
                    .database(move |db| db.activate_source(engine, seconds()))
                    .await;
            }
        }
        self.database(Store::awaiting_source).await.unwrap_or(false)
    }

    pub async fn run_search(&self, run: Run) -> Result<bool, &'static str> {
        let run = std::sync::Arc::new(run);
        let Source::Search { query, kind } = &run.task.plan.source else {
            return Err("INVALID_SOURCE");
        };
        let pinned = self
            .database({
                let id = run.task.id;
                move |db| db.pinned_source(id)
            })
            .await?;
        let _guard = self.network_worker.lock().await;
        let _measurement = self.metrics.enter();
        let policy = self.policy();
        let zone = policy.timezone;
        if Dialog::sample(&*self.host).await != Dialog::Inactive {
            return self
                .database(move |db| db.defer(&run, seconds(), "DIALOG_DEFERRED", zone))
                .await;
        }
        let directory = self.host.plugins().await.map_err(|_| "UNAVAILABLE");
        let engine = directory.ok().and_then(|list| {
            let engines = search::available_engines(&list);
            match pinned.as_deref() {
                Some(pin) => engines.into_iter().find(|engine| engine.id() == pin),
                None => policy
                    .engine
                    .filter(|engine| engines.contains(engine))
                    .or_else(|| engines.first().copied()),
            }
        });
        let Some(engine) = engine else {
            self.database(move |db| {
                db.source_failure(&run, seconds(), "SOURCE_UNAVAILABLE", true, zone)
            })
            .await?;
            return Ok(false);
        };
        let probe_id = run.id;
        let usage_day = day(seconds(), zone);
        if !self
            .database({
                let run = run.clone();
                move |db| db.search_attempt(&run, &usage_day)
            })
            .await?
        {
            return Ok(false);
        }
        let started = std::time::Instant::now();
        let filters = &run.task.plan.filters;
        let result = search::execute_query(&*self.host, engine, query, *kind, filters).await;
        self.metrics.search(started.elapsed());
        eprintln!("agent-probe task_run={probe_id} {result}");
        let mut cards = match result.into_cards() {
            Ok(cards) => cards,
            Err(code) => {
                self.database(move |db| db.source_failure(&run, seconds(), code, false, zone))
                    .await?;
                return Ok(false);
            }
        };
        let at = seconds();
        let found = cards.len();
        cards.retain(|card| observation::admits(card, filters, at, zone));
        if cards.len() != found {
            eprintln!(
                "agent-probe task_run={probe_id} evidence accepted={} total={found}",
                cards.len()
            );
        }
        if run.task.plan.trigger.uses_observation() {
            return self
                .database(move |db| {
                    db.finish_observation(&run, at, &cards, policy.capacity, zone, engine.id())
                })
                .await;
        }
        let (baseline, selected, cards) = self
            .database({
                let run = run.clone();
                move |db| {
                    let (baseline, selected) = db.candidates(&run, &cards)?;
                    Ok((baseline, selected, cards))
                }
            })
            .await?;
        self.database(move |db| {
            db.finish_search(
                &run,
                seconds(),
                &Batch {
                    source: engine.id(),
                    cards: &cards,
                    selected: &selected,
                    baseline,
                    capacity: policy.capacity,
                    zone,
                },
            )
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn long_interval_plan(index: u32) -> crate::plan::Plan {
        let title = format!("topic-{index}");
        serde_json::from_value(serde_json::json!({"schema":1,"title":title,
            "source":{"type":"search","query":title,"kind":"news"},"trigger":{"type":"new_item"},
            "delivery":"inbox","schedule":{"type":"interval","minutes":10080}}))
        .unwrap()
    }

    #[test]
    fn local_load_and_full_inbox_keep_commits_bounded() {
        use crate::control::Operation;
        let path =
            std::env::temp_dir().join(format!("agent-r6-load-{}.sqlite3", std::process::id()));
        let db = Store::new(path.clone());
        let zone = chrono_tz::Asia::Vladivostok;
        assert_eq!(db.run_counts(100), Ok((0, 0, 0)));
        for topic in 1..=20 {
            db.create_task(long_interval_plan(topic), 100, false)
                .unwrap();
        }
        assert!(matches!(
            db.create_task(long_interval_plan(21), 100, false),
            Err("TASK_LIMIT")
        ));
        assert_eq!(db.activate_source(Engine::Native, 100), Ok(20));
        assert_eq!(db.run_counts(100), Ok((20, 0, 0)));
        let cards = |generation: u32| {
            (0..5)
                .map(|card| Card {
                    key: format!("synthetic-{generation}-{card}"),
                    title: format!("Synthetic {card}"),
                    excerpt: String::new(),
                    page: String::new(),
                    url: None,
                    published: None,
                })
                .collect::<Vec<_>>()
        };
        let finish = |run: &Run, now, data: &[Card], capacity| {
            let (baseline, selected) = db.candidates(run, data).unwrap();
            db.finish_search(
                run,
                now,
                &Batch {
                    source: Engine::Native.id(),
                    cards: data,
                    selected: &selected,
                    baseline,
                    capacity,
                    zone,
                },
            )
            .unwrap()
        };
        for id in 1..=20 {
            let run = db.claim_due(100).unwrap().unwrap();
            assert_eq!(run.task.id, id);
            assert!(finish(&run, 100, &cards(0), 90));
        }
        assert!(db.claim_due(100).unwrap().is_none());
        let mut windows = [std::time::Duration::ZERO; 2];
        for index in 0..1000 {
            let now = 160 + 60 * index;
            let id = 1 + index % 20;
            let begun = std::time::Instant::now();
            db.change_task(id, 1, Operation::Check, None, now).unwrap();
            let run = db.claim_due(now).unwrap().unwrap();
            let generation = if index < 20 { 1 } else { 0 };
            assert!(finish(&run, now, &cards(generation), 200));
            assert!(db.claim_due(now).unwrap().is_none());
            windows[usize::from(index >= 500)] += begun.elapsed();
        }
        assert_eq!(db.run_counts(61_000), Ok((0, 1020, 0)));
        assert_eq!(db.inbox_count(), Ok((100, 100)));
        db.change_task(1, 1, Operation::Check, None, 62_000)
            .unwrap();
        let run = db.claim_due(62_000).unwrap().unwrap();
        assert!(!finish(&run, 62_000, &cards(2), 50));
        assert_eq!(db.inbox_count(), Ok((100, 100)));
        assert_eq!(db.candidates(&run, &cards(2)).unwrap().1.len(), 5);
        assert!(db.claim_due(65_599).unwrap().is_none());
        let retry = db.claim_due(65_600).unwrap().unwrap();
        assert_eq!(retry.id, run.id);
        assert!(finish(&retry, 65_600, &cards(2), 200));
        assert_eq!(db.inbox_count(), Ok((105, 105)));
        assert_eq!(db.run_counts(65_600), Ok((0, 1021, 0)));
        println!(
            "6R local windows 500+500 ms={}/{} sqlite_bytes={}",
            windows[0].as_millis(),
            windows[1].as_millis(),
            db.summary().unwrap().bytes
        );
        drop(db);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn competing_write_and_unknown_post_are_recoverable_without_resending() {
        let path =
            std::env::temp_dir().join(format!("agent-r6-recovery-{}.sqlite3", std::process::id()));
        let db = Store::new(path.clone());
        let zone = chrono_tz::Asia::Vladivostok;
        db.create_task(long_interval_plan(1), 100, false).unwrap();
        db.activate_source(Engine::Native, 100).unwrap();
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(matches!(db.claim_due(100), Err("DB_BUSY")));
        lock.execute_batch("ROLLBACK").unwrap();
        let run = db.claim_due(100).unwrap().unwrap();
        assert!(!db.reserve_diagnostic(100, zone, 0).unwrap());
        assert!(db.reserve_model(&run, 100, 1, zone).unwrap());
        assert!(!db.reserve_diagnostic(101, zone, 1).unwrap());
        drop(db);
        let db = Store::new(path.clone());
        db.recover_runs().unwrap();
        assert_eq!(db.usage_snapshot(&day(100, zone)).unwrap().1, 1);
        assert!(db.next_task_due().unwrap().is_none());
        assert!(db.claim_due(104).unwrap().is_none());
        assert!(!db.reserve_diagnostic(104, zone, 1).unwrap());
        db.model_outcome(200, Err(http::Error::Http(429)), &day(100, zone))
            .unwrap();
        assert!(!db.reserve_diagnostic(300, zone, 4).unwrap());
        assert!(db.reserve_diagnostic(1100, zone, 4).unwrap());
        assert!(db.reserve_diagnostic(24 * 3600, zone, 1).unwrap());
        assert_eq!(db.with_db(|sql|sql.query_row("PRAGMA integrity_check",[],|r|r.get::<_,String>(0))).unwrap(),"ok");
        drop(lock);
        drop(db);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn supplied_search_sequence_preserves_seen_across_empty_and_erased_results() {
        use crate::{control::Operation, plan::Plan, repository::Created};
        let path = std::env::temp_dir().join(format!("agent-r3-{}.sqlite3", std::process::id()));
        let mut db = Store::new(path.clone());
        let plan: Plan = serde_json::from_value(serde_json::json!({"schema":1,"title":"Test",
            "source":{"type":"search","query":"Test","kind":"news"},"trigger":{"type":"new_item"},
            "delivery":"inbox","schedule":{"type":"interval","minutes":180}}))
        .unwrap();
        let Created::New(task) = db.create_task(plan, 100, false).unwrap() else {
            panic!("task not created")
        };
        db.activate_source(Engine::Native, 100).unwrap();
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/search_sequence.json")).unwrap();
        for (index, step) in fixture.as_array().unwrap().iter().enumerate() {
            let now = 101 + index as i64 * 1000;
            if let Some(rows) = step["urls"].as_array() {
                db.change_task(task.id, task.generation, Operation::Check, None, now)
                    .unwrap();
                let run = db.claim_due(now).unwrap().unwrap();
                let values: Vec<_> = rows
                    .iter()
                    .map(|url| serde_json::json!({"title":"example","url":url}))
                    .collect();
                let cards = search::fixture_cards(&serde_json::json!({"results":values}));
                let (baseline, selected) = db.candidates(&run, &cards).unwrap();
                assert_eq!(
                    selected.len(),
                    step["new"].as_u64().unwrap() as usize,
                    "{step}"
                );
                assert!(
                    db.finish_search(
                        &run,
                        now,
                        &Batch {
                            source: "native-search",
                            cards: &cards,
                            selected: &selected,
                            baseline,
                            capacity: 200,
                            zone: chrono_tz::Asia::Vladivostok,
                        }
                    )
                    .unwrap()
                );
            } else if step["step"] == "offline" {
                db.change_task(task.id, task.generation, Operation::Check, None, now)
                    .unwrap();
                let run = db.claim_due(now).unwrap().unwrap();
                assert!(
                    !db.reserve_model(&run, now, 0, chrono_tz::Asia::Vladivostok)
                        .unwrap()
                );
                db.source_failure(&run, now, "TIMEOUT", false, chrono_tz::Asia::Vladivostok)
                    .unwrap();
            } else if step["step"] == "restart" {
                db = Store::new(path.clone());
                db.recover_runs().unwrap();
            } else {
                db.with_db(|c| c.execute("UPDATE messages SET erased_at=?1", [now]))
                    .unwrap();
            }
            let count = db
                .with_db(|c| {
                    c.query_row(
                        "SELECT count(*) FROM messages WHERE erased_at IS NULL",
                        [],
                        |r| r.get::<_, u32>(0),
                    )
                })
                .unwrap();
            assert_eq!(u64::from(count), step["total"].as_u64().unwrap());
        }
        drop(db);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn digest_places_newest_first_and_keeps_search_order_for_ties() {
        let path =
            std::env::temp_dir().join(format!("agent-digest-order-{}.sqlite3", std::process::id()));
        let db = Store::new(path.clone());
        let mut plan = long_interval_plan(0);
        plan.trigger = Trigger::Digest { field: None };
        db.create_task(plan, 10, false).unwrap();
        db.activate_source(Engine::Native, 10).unwrap();
        assert!(db.claim_due(604809).unwrap().is_none());
        let run = db.claim_due(604810).unwrap().unwrap();
        let article = |key: &str, title: &str, published| Card {
            key: key.into(),
            title: title.into(),
            excerpt: String::new(),
            page: String::new(),
            url: None,
            published,
        };
        let cards = [
            article("unknown", "Без даты", None),
            article("old", "Выставка", Some(10)),
            article("fresh", "Выставка", Some(100)),
            article("tie", "Афиша", Some(100)),
            article("recent", "Концерт", Some(30)),
        ];
        let (baseline, selected) = db.candidates(&run, &cards).unwrap();
        assert!(!baseline);
        assert_eq!(selected, vec![2, 3, 4, 0]);
        let batch = Batch {
            source: "native-search",
            cards: &cards,
            selected: &selected,
            baseline,
            capacity: 200,
            zone: chrono_tz::UTC,
        };
        assert_eq!(db.finish_search(&run, 604810, &batch), Ok(true));
        assert_eq!(db.inbox_count().unwrap(), (1, 1));

        let task = run.task;
        db.change_task(
            task.id,
            task.generation,
            crate::control::Operation::Check,
            None,
            604811,
        )
        .unwrap();
        let in_flight = db.claim_due(604811).unwrap().unwrap();
        db.change_task(
            task.id,
            task.generation,
            crate::control::Operation::Pause,
            None,
            604812,
        )
        .unwrap();
        assert_eq!(db.finish_search(&in_flight, 604813, &batch), Ok(false));
        assert_eq!(db.inbox_count().unwrap(), (1, 1));
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
