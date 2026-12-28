use chrono::{NaiveTime, Timelike};
use chrono_tz::Tz;
use rusqlite::{TransactionBehavior, params};

use crate::{
    Map, Probe, Value,
    control::{choice, panel_error, prompt},
    json,
    plan::seconds,
    search::Engine,
    storage::Store,
};

#[derive(Clone, Copy, PartialEq)]
pub enum Delivery {
    Silent,
    NextRequest,
    Immediate,
    Scheduled,
}

#[derive(Clone, Copy, PartialEq)]
pub struct Policy {
    pub minutes: u32,
    pub capacity: usize,
    pub timezone: Tz,
    pub engine: Option<Engine>,
    pub delivery: Delivery,
    quiet: Option<(NaiveTime, NaiveTime)>,
    at: NaiveTime,
}

impl Default for Policy {
    fn default() -> Self {
        Self::read(&Map::new()).expect("valid policy defaults")
    }
}

impl Policy {
    pub fn read(raw: &Map<String, Value>) -> Option<Self> {
        fn number(
            raw: &Map<String, Value>,
            key: &str,
            default: u32,
            min: u32,
            max: u32,
        ) -> Option<u32> {
            let n = match raw.get(key) {
                Some(v) => u32::try_from(v.as_u64()?).ok()?,
                None => default,
            };
            (min..=max).contains(&n).then_some(n)
        }
        fn value<'a>(raw: &'a Map<String, Value>, key: &str, default: &'a str) -> Option<&'a str> {
            match raw.get(key) {
                Some(v) => v.as_str(),
                None => Some(default),
            }
        }
        fn time(s: &str) -> Option<NaiveTime> {
            if s.len() != 5 {
                return None;
            }
            NaiveTime::parse_from_str(s, "%H:%M").ok()
        }
        let start = time(value(raw, "quiet_start", "22:00")?)?;
        let end = time(value(raw, "quiet_end", "08:00")?)?;
        let enabled = match raw.get("quiet_enabled") {
            Some(v) => v.as_bool()?,
            None => true,
        };
        if enabled && start == end {
            return None;
        }
        let quiet = enabled.then_some((start, end));
        let at = time(value(raw, "notification_time", "10:00")?)?;
        let timezone = value(raw, "timezone", crate::monitor::ZONE)?.parse().ok()?;
        let engine = match value(raw, "search_engine", "auto")? {
            "auto" => None,
            "native-search" => Some(Engine::Native),
            "internet-search" => Some(Engine::Internet),
            _ => return None,
        };
        let delivery = match value(raw, "delivery_mode", "silent")? {
            "silent" => Delivery::Silent,
            "next_request" => Delivery::NextRequest,
            "immediate" => Delivery::Immediate,
            "scheduled" => Delivery::Scheduled,
            _ => return None,
        };
        Some(Self {
            minutes: number(raw, "default_minutes", 180, 15, 10080)?,
            capacity: number(raw, "inbox_capacity", 200, 1, 2000)? as usize,
            timezone,
            engine,
            delivery,
            quiet,
            at,
        })
    }

    fn is_quiet(self, time: NaiveTime) -> bool {
        self.quiet.is_some_and(|(start, end)| {
            if start < end {
                (start..end).contains(&time)
            } else {
                time >= start || time < end
            }
        })
    }

    fn notification(self, now: i64, unread: u32) -> &'static str {
        if unread == 0 {
            return "Нет непрочитанных записей.";
        }
        match self.delivery {
            Delivery::Silent => "Тихая запись.",
            Delivery::NextRequest => "Количество покажется при открытии автоответчика.",
            Delivery::Immediate | Delivery::Scheduled => {
                let Some(local) = chrono::DateTime::from_timestamp(now, 0)
                    .map(|utc| utc.with_timezone(&self.timezone))
                else {
                    return "Ожидание: время станции неизвестно.";
                };
                if self.is_quiet(local.time()) {
                    return "Ожидание: тихие часы.";
                }
                if self.delivery == Delivery::Scheduled
                    && (local.hour(), local.minute()) < (self.at.hour(), self.at.minute())
                {
                    return "Ожидание: время объявления ещё не наступило.";
                }
                "Запись сохранена. На этой версии ядра активная озвучка недоступна."
            }
        }
    }
}

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS cleanup_confirmation (
        id INTEGER PRIMARY KEY CHECK(id=1), expires_utc INTEGER NOT NULL, last_id INTEGER NOT NULL, read_before INTEGER NOT NULL
    );";

impl Store {
    pub fn usage_snapshot(&self, day: &str) -> Result<(i64, i64, i64, i64, i64), &'static str> {
        self.with_db(|db| db.query_row("SELECT coalesce(searches,0),coalesce(posts,0),coalesce(analyses,0),
            coalesce(errors,0),coalesce(deferred,0) FROM (SELECT 1) LEFT JOIN daily_usage ON day=?1",
            [day],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))))
    }

    fn cleanup(&self, now: i64, confirmation: Option<i64>) -> Result<u32, &'static str> {
        self.with_db(|db| {
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if let Some(expiry)=confirmation {
                let changed=tx.execute("UPDATE messages SET erased_at=?1,title='',body='',source='',url=NULL,detail=NULL
                    WHERE erased_at IS NULL AND EXISTS (SELECT 1 FROM cleanup_confirmation
                      WHERE expires_utc=?2 AND expires_utc>?1 AND messages.id<=last_id AND messages.read_at<read_before)",
                    params![now,expiry])?;
                tx.execute("DELETE FROM cleanup_confirmation WHERE expires_utc=?1",[expiry])?;
                tx.commit()?;
                return Ok(changed as u32);
            }
            let (count,last):(u32,i64)=tx.query_row("SELECT count(*),coalesce(max(id),0) FROM messages
                WHERE erased_at IS NULL AND read_at<?1",[now],|r|Ok((r.get(0)?,r.get(1)?)))?;
            tx.execute("INSERT INTO cleanup_confirmation VALUES(1,?1,?2,?3)
                ON CONFLICT(id) DO UPDATE SET expires_utc=excluded.expires_utc,last_id=excluded.last_id,read_before=excluded.read_before",
                params![now+60,last,now])?;
            tx.commit()?;
            Ok(count)
        })
    }
}

impl Probe {
    pub fn policy(&self) -> Policy {
        self.state
            .lock()
            .expect("state lock")
            .settings
            .as_ref()
            .map(|s| s.policy)
            .unwrap_or_default()
    }

    pub async fn usage_card(&self) -> Result<String, &'static str> {
        let policy = self.policy();
        let counters = self.metrics.sample();
        self.database(move |db|{
            let now=seconds();
            let day=crate::monitor::day(now,policy.timezone);
            let (searches,posts,analyses,errors,deferred)=db.usage_snapshot(&day)?;
            let (unread,total)=db.inbox_count()?;
            let size=db.summary()?;
            let (due,success,obsolete)=db.run_counts(now)?;
            Ok(format!("{day} · поиск {searches}, POST {posts}, анализ {analyses}, ошибки {errors}, отложено {deferred}\nЯщик {total}/{}, новых {unread} · SQLite {} байт, журнал {} байт\nСроков в очереди {due} · завершено {success}, отменено {obsolete}\n{counters}\n{}",
                policy.capacity,size.bytes,size.journal_bytes,policy.notification(now,unread)))
        }).await
    }

    pub async fn cleanup_card(&self, args: Value) -> Value {
        self.database(move |db| {
            let step = args["step"].as_str().unwrap_or_default();
            let now = seconds();
            if step.is_empty() || (step == "inbox-menu" && args["value"] == "cleanup") {
                let count = db.cleanup(now, None)?;
                if count == 0 {
                    return Ok(json!({"message":"Пока нет прочитанных записей для удаления."}));
                }
                return Ok(prompt(
                    &format!("cleanup-{}", now + 60),
                    format!("Удалить прочитанные записи ({count})?"),
                    vec![
                        choice("keep", "Оставить записи"),
                        choice("erase", "Удалить прочитанное"),
                    ],
                ));
            }
            if args["value"] == "keep" {
                return Ok(json!({"message":"Записи сохранены."}));
            }
            let expiry = step
                .strip_prefix("cleanup-")
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or("CONFIRM_IN_CARD")?;
            if args["value"] != "erase" || expiry <= now {
                return Err("CONFIRM_IN_CARD");
            }
            let count = db.cleanup(now, Some(expiry))?;
            Ok(json!({"message":format!("Удалено прочитанных записей: {count}.")}))
        })
        .await
        .unwrap_or_else(|error| json!({"message":panel_error(error)}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn supplied_quiet_boundaries_and_safe_fallback() {
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/quiet.json")).unwrap();
        let fields = json!({"quiet_start":fixture["start"],"quiet_end":fixture["end"],"timezone":fixture["timezone"]});
        let policy = Policy::read(fields.as_object().unwrap()).unwrap();
        for (time, expected) in fixture["quiet"].as_object().unwrap() {
            assert_eq!(
                policy.is_quiet(NaiveTime::parse_from_str(time, "%H:%M").unwrap()),
                expected.as_bool().unwrap()
            );
        }
        let invalid = json!({"quiet_start":"22:00","quiet_end":"22:00"});
        assert!(Policy::read(invalid.as_object().unwrap()).is_none());
        assert_eq!(policy.notification(0, 1), "Тихая запись.");
        let data = json!({"delivery_mode":"immediate","quiet_enabled":false});
        let immediate = Policy::read(data.as_object().unwrap()).unwrap();
        assert!(immediate.notification(0, 1).contains("недоступна"));
    }

    #[test]
    fn cleanup_preserves_unread_and_seen_with_one_confirmation() {
        let path = std::env::temp_dir().join(format!("agent-r5-{}.sqlite3", std::process::id()));
        let db = Store::new(path.clone());
        assert_eq!(db.fixture_inbox(false, 100), Ok(3));
        db.with_db(|c| c.execute("INSERT INTO seen VALUES(42,'key',100)", []))
            .unwrap();
        assert_eq!(db.cleanup(101, None), Ok(1));
        assert_eq!(db.cleanup(102, Some(160)), Ok(0));
        assert_eq!(db.cleanup(102, Some(161)), Ok(1));
        assert_eq!(db.cleanup(103, Some(161)), Ok(0));
        assert_eq!(db.inbox_count(), Ok((2, 2)));
        assert_eq!(
            db.with_db(|c| c.query_row("SELECT count(*) FROM seen", [], |r| r.get::<_, u32>(0))),
            Ok(1)
        );
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
