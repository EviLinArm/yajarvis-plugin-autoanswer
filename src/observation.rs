use std::collections::HashSet;

use chrono::DateTime;
use chrono_tz::Tz;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{
    plan::{ObservationField, SearchRules, Trigger, clean},
    repository::Run,
    search::Card,
    storage::Store,
};

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS task_observations (
        task_id INTEGER PRIMARY KEY, evidence TEXT NOT NULL, condition_met INTEGER
    );
";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Reading {
    Number(f64),
    Text(String),
}

impl Reading {
    fn label(&self) -> String {
        match self {
            Self::Number(number) => number.to_string().replace('.', ","),
            Self::Text(text) => format!("«{text}»"),
        }
    }

    fn equivalent(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Text(a), Self::Text(b)) => a.to_lowercase() == b.to_lowercase(),
            _ => self == other,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Evidence {
    value: Reading,
    url: String,
    published_utc: Option<i64>,
    observed_utc: i64,
}

impl Evidence {
    fn detail(&self) -> String {
        let published = self
            .published_utc
            .map_or_else(|| "дата публикации не указана".into(), timestamp);
        format!(
            "{} · {} · публикация {} · проверено {}",
            self.value.label(),
            self.url,
            published,
            timestamp(self.observed_utc)
        )
    }
}

pub fn timestamp(seconds: i64) -> String {
    DateTime::from_timestamp(seconds, 0)
        .map(|date| date.to_rfc3339())
        .unwrap_or_default()
}

pub fn admits(card: &Card, rules: &SearchRules, now: i64, zone: Tz) -> bool {
    if let Some(domain) = &rules.domain {
        let url = card.url.as_deref().and_then(|url| Url::parse(url).ok());
        if !url.is_some_and(|url| {
            url.scheme() == "https"
                && url.host_str().is_some_and(|host| {
                    host == domain
                        || host
                            .strip_suffix(domain)
                            .is_some_and(|prefix| prefix.ends_with('.'))
                })
        }) {
            return false;
        }
    }
    if rules.today {
        return card
            .published
            .filter(|at| *at <= now)
            .and_then(|at| DateTime::from_timestamp(at, 0))
            .zip(DateTime::from_timestamp(now, 0))
            .is_some_and(|(published, current)| {
                published.with_timezone(&zone).date_naive()
                    == current.with_timezone(&zone).date_naive()
            });
    }
    if let Some(hours) = rules.max_age_hours {
        return card
            .published
            .is_some_and(|at| (now - i64::from(hours) * 3600..=now).contains(&at));
    }
    true
}

pub fn distinct_digest<'a>(cards: impl Iterator<Item = (usize, &'a Card)>) -> Vec<usize> {
    let mut titles = HashSet::new();
    cards
        .filter_map(|(index, card)| {
            let title = card.title.to_lowercase();
            titles.insert(title).then_some(index)
        })
        .collect()
}

fn values<'a>(text: &'a str, marker: &'a str) -> impl Iterator<Item = &'a str> {
    text.match_indices(marker)
        .filter_map(move |(offset, found)| {
            let prefix = &text[..offset];
            let tail = &text[offset + found.len()..];
            if prefix
                .chars()
                .next_back()
                .is_some_and(char::is_alphanumeric)
                || tail.chars().next().is_none_or(char::is_alphanumeric)
            {
                return None;
            }
            let value = tail.trim_start_matches(|ch: char| {
                ch.is_whitespace() || matches!(ch, ':' | '=' | '—' | '–')
            });
            (!value.is_empty()).then_some(value)
        })
}

fn number(value: &str, unit: &str) -> Option<Reading> {
    let end =
        value.find(|ch: char| !ch.is_ascii_digit() && !matches!(ch, '.' | ',' | '-' | '+'))?;
    let (numeral, tail) = value.split_at(end);
    let remainder = tail.trim_start().strip_prefix(unit)?;
    if remainder.chars().next().is_some_and(char::is_alphanumeric) {
        return None;
    }
    let parsed: f64 = numeral.replace(',', ".").parse().ok()?;
    (parsed.is_finite() && parsed.abs() <= 1e12).then_some(Reading::Number(if parsed == 0.0 {
        0.0
    } else {
        parsed
    }))
}

fn extract(card: &Card, trigger: &Trigger) -> Vec<Reading> {
    let (marker, unit) = match trigger {
        Trigger::Change {
            field: ObservationField::Title,
        }
        | Trigger::Digest {
            field: Some(ObservationField::Title),
        } => {
            return (!card.title.is_empty())
                .then(|| Reading::Text(card.title.clone()))
                .into_iter()
                .collect();
        }
        Trigger::Change {
            field: ObservationField::Text { marker },
        }
        | Trigger::Digest {
            field: Some(ObservationField::Text { marker }),
        } => (marker, None),
        Trigger::Change {
            field: ObservationField::Number { marker, unit },
        }
        | Trigger::Digest {
            field: Some(ObservationField::Number { marker, unit }),
        } => (marker, Some(unit)),
        Trigger::Condition { field, .. } => (&field.marker, Some(&field.unit)),
        _ => return Vec::new(),
    };
    let marker = marker.to_lowercase();
    let unit = unit.map(|unit| unit.to_lowercase());
    let mut readings = Vec::new();
    for text in [&card.title, &card.excerpt, &card.page] {
        if let Some(unit) = &unit {
            let lower = text.to_lowercase();
            readings.extend(values(&lower, &marker).filter_map(|value| number(value, unit)));
        } else {
            readings.extend(values(text, marker.as_str()).filter_map(|value| {
                let value = clean(value.split([';', '|']).next().unwrap_or_default());
                (!value.is_empty() && value.chars().count() <= 120).then_some(Reading::Text(value))
            }));
            let lower = text.to_lowercase();
            if lower != *text && lower.len() == text.len() {
                readings.extend(values(&lower, &marker).filter_map(|value| {
                    let start = lower.len() - value.len();
                    let value = clean(text.get(start..)?.split([';', '|']).next()?);
                    (!value.is_empty() && value.chars().count() <= 120)
                        .then_some(Reading::Text(value))
                }));
            }
        }
    }
    readings
}

fn evidence(cards: &[Card], trigger: &Trigger, now: i64) -> Option<Evidence> {
    let mut best: Option<Evidence> = None;
    let mut conflict = false;
    for card in cards {
        let Some(url) = &card.url else {
            continue;
        };
        for value in extract(card, trigger) {
            match &best {
                Some(old) if card.published < old.published_utc => continue,
                Some(old) if card.published == old.published_utc => {
                    conflict |= !value.equivalent(&old.value);
                }
                _ => {
                    best = Some(Evidence {
                        value,
                        url: url.clone(),
                        published_utc: card.published,
                        observed_utc: now,
                    });
                    conflict = false;
                }
            }
        }
    }
    if conflict { None } else { best }
}

impl Store {
    pub fn finish_observation(
        &self,
        run: &Run,
        now: i64,
        cards: &[Card],
        capacity: usize,
        zone: Tz,
        source: &str,
    ) -> Result<bool, &'static str> {
        let observation = evidence(cards, &run.task.plan.trigger, now);
        let mut outcome = "unknown";
        let issue = observation.is_none().then_some("NO_VERIFIABLE_VALUE");
        let result = self.finish_run_with_issue(run, now, issue, |tx| {
            let Some(new) = observation else { return Ok(true); };
            let id = run.task.id;
            let saved = tx.query_row("SELECT evidence,condition_met FROM task_observations WHERE task_id=?1",
                [id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,Option<bool>>(1)?))).optional()?;
            let previous = saved.as_ref().map(|(json,_)| serde_json::from_str::<Evidence>(json)
                .map_err(|_| rusqlite::Error::InvalidQuery)).transpose()?;
            if previous.as_ref().is_some_and(|old| new.published_utc < old.published_utc) {
                outcome = "older_than_baseline";
                return Ok(true);
            }
            let mut condition = None;
            let message = match &run.task.plan.trigger {
                Trigger::Digest { field: Some(field) } => {
                    let unit = match field {
                        ObservationField::Number { unit, .. } => format!(" {unit}"),
                        _ => String::new(),
                    };
                    Some((format!("{}: {}{unit}.",run.task.plan.title,new.value.label()),
                        format!("Сводка по расписанию\n{}",new.detail())))
                }
                Trigger::Change { field } => previous.as_ref().filter(|old| !old.value.equivalent(&new.value)).map(|old| {
                    let suffix = match field {
                        ObservationField::Number { unit, .. } => format!(" {unit}"),
                        _ => String::new(),
                    };
                    (format!("{}: было {}{suffix}, стало {}{suffix}.",run.task.plan.title,old.value.label(),new.value.label()),
                        format!("Изменение значения\nБыло: {}\nСтало: {}",old.detail(),new.detail()))
                }),
                Trigger::Condition { field, operator, threshold } => {
                    let Reading::Number(value) = new.value else { return Ok(true); };
                    let met = operator.matches(value,*threshold);
                    condition = Some(met);
                    (met && saved.and_then(|(_, flag)| flag) != Some(true)).then(|| {
                        (format!("{}: {} {}. Условие выполнено.", run.task.plan.title,new.value.label(),field.unit),
                            format!("Условие: {} {} {}\n{}",operator.label(), threshold,field.unit,new.detail()))
                    })
                }
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            if let Some((body, detail)) = message {
                if !crate::monitor::room_for(tx, run, now, capacity, 1, zone)? {
                    outcome = "inbox_full";
                    return Ok(false);
                }
                tx.execute("INSERT INTO messages(task_id,event_key,discovered_utc,title,body,source,url,detail,analysis)
                    VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'local') ON CONFLICT(task_id,event_key) DO NOTHING",
                    params![id,format!("observation:{}",run.due),now,run.task.plan.title,body,source,new.url,detail])?;
                outcome = "notified";
            } else {
                outcome = if previous.is_none() { "baseline" } else { "no_event" };
            }
            let raw = serde_json::to_string(&new).map_err(|_| rusqlite::Error::InvalidQuery)?;
            tx.execute("INSERT INTO task_observations VALUES(?1,?2,?3) ON CONFLICT(task_id)
                DO UPDATE SET evidence=excluded.evidence,condition_met=excluded.condition_met",params![id,raw,condition])?;
            tx.execute("INSERT INTO snapshots VALUES(?1,?2,?3,?4) ON CONFLICT(task_id)
                DO UPDATE SET observed_utc=excluded.observed_utc,items=excluded.items",params![id,source,now,cards.len() as u32])?;
            Ok(true)
        });
        if result.is_ok() {
            eprintln!("agent-probe task_run={} observation={outcome}", run.id);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::plan::Plan;
    use crate::repository::Created;
    use crate::search::{Engine, fixture_cards};

    const ZONE: Tz = chrono_tz::Asia::Vladivostok;

    fn cards(value: &str, url: &str, published: Option<&str>) -> Vec<Card> {
        fixture_cards(
            &json!({"results":[{"title":"Показатель","text":value,"url":url,"published_at":published}]}),
        )
    }

    #[test]
    fn dates_and_domains_require_evidence_at_the_requested_resolution() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-28T01:35:00+10:00")
            .unwrap()
            .timestamp();
        let rules = SearchRules {
            domain: Some("example.org".into()),
            today: true,
            max_age_hours: None,
        };
        for (url, date, accepted) in [
            (
                "https://rates.example.org/data",
                Some("2026-12-27T15:00:00Z"),
                true,
            ),
            (
                "https://example.org/data",
                Some("2026-12-27T13:59:00Z"),
                false,
            ),
            (
                "https://fakeexample.org/data",
                Some("2026-12-27T15:00:00Z"),
                false,
            ),
            (
                "https://example.org.evil.test/data",
                Some("2026-12-27T15:00:00Z"),
                false,
            ),
            (
                "http://example.org/data",
                Some("2026-12-27T15:00:00Z"),
                false,
            ),
            (
                "https://example.org/data",
                Some("2026-12-27T23:00:00Z"),
                false,
            ),
            ("https://example.org/data", None, false),
        ] {
            assert_eq!(
                admits(&cards("Цена: 9,5 руб.", url, date)[0], &rules, now, ZONE),
                accepted
            );
        }
        let duplicate = cards("Другое содержание", "https://two.example.org/data", None);
        let mut results = cards("Цена: 9,5 руб.", "https://example.org/data", None);
        results.extend(duplicate);
        assert_eq!(distinct_digest(results.iter().enumerate()), vec![0]);
    }

    fn plan(trigger: Value) -> Plan {
        serde_json::from_value(json!({"schema":1,"title":"Показатель","source":{"type":"search","query":"Показатель","kind":"web"},
            "trigger":trigger,"schedule":{"type":"interval","minutes":15},"delivery":"inbox",
            "filters":{"domain":"example.org"}})).unwrap()
    }

    fn sample(db: &Store, value: Option<&str>, count: u32) {
        let due = db.next_task_due().unwrap().unwrap();
        let run = db.claim_due(due).unwrap().unwrap();
        let cards = value.map_or_else(Vec::new, |value| {
            cards(value, "https://example.org/constant", None)
        });
        assert!(
            db.finish_observation(&run, due, &cards, 10, ZONE, "native-search")
                .unwrap()
        );
        assert!(
            !db.finish_observation(&run, due, &cards, 10, ZONE, "native-search")
                .unwrap()
        );
        assert_eq!(db.inbox_count().unwrap(), (count, count));
    }

    #[test]
    fn value_changes_and_threshold_edges_are_durable_and_idempotent() {
        let path = std::env::temp_dir().join(format!(
            "agent-observe-{}.db",
            crate::control::token().unwrap()
        ));
        let db = Store::new(path.clone());
        let change =
            plan(json!({"type":"change","field":{"type":"number","marker":"Цена","unit":"руб"}}));
        let Created::New(task) = db.create_task(change, 100, false).unwrap() else {
            panic!("new task");
        };
        db.activate_source(Engine::Native, 100).unwrap();
        sample(&db, Some("Цена: 9,50 руб."), 0);
        sample(&db, Some("Цена: 9.5 руб."), 0);
        drop(db);
        let db = Store::new(path.clone());
        sample(&db, Some("Цена: 8 руб. Цена: 11 руб."), 0);
        sample(&db, Some("Цена: 10 руб."), 1);
        db.with_db(|sql| {
            let (body, url, detail): (String, String, String) =
                sql.query_row("SELECT body,url,detail FROM messages", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?;
            assert!(body.contains("было 9,5 руб, стало 10 руб"));
            assert_eq!(url, "https://example.org/constant");
            assert!(detail.contains("проверено"));
            Ok(())
        })
        .unwrap();
        db.change_task(task.id, 1, crate::control::Operation::Cancel, None, 4000)
            .unwrap();
        let condition = plan(
            json!({"type":"condition","field":{"marker":"Цена","unit":"руб"},"operator":"at_least","threshold":10}),
        );
        db.create_task(condition, 4000, false).unwrap();
        db.activate_source(Engine::Native, 4000).unwrap();
        sample(&db, Some("Цена: 10 руб."), 2);
        sample(&db, None, 2);
        sample(&db, Some("Цена: 11 руб."), 2);
        sample(&db, Some("Цена: 9 руб."), 2);
        sample(&db, Some("Цена: 10 рублей"), 2);
        sample(&db, Some("Цена: 10 руб."), 3);
        drop(db);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn factual_digest_records_one_sourced_value_per_period() {
        let path = std::env::temp_dir().join(format!(
            "agent-fact-digest-{}.db",
            crate::control::token().unwrap()
        ));
        let db = Store::new(path.clone());
        let digest =
            plan(json!({"type":"digest","field":{"type":"number","marker":"Цена","unit":"руб"}}));
        db.create_task(digest, 100, false).unwrap();
        db.activate_source(Engine::Native, 100).unwrap();
        sample(&db, None, 0);
        sample(&db, Some("Цена: 10 руб."), 1);
        sample(&db, Some("Цена: 10 руб."), 2);
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
