use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use serde_json::{Value, json};

use crate::{
    Dialog, Probe,
    control::{choice, local_time, panel_error, prompt},
    plan::seconds,
    storage::Store,
};

const FIELDS: &str = "id,discovered_utc,title,body,source,url,detail,read_at,erased_at";

#[derive(Debug)]
pub struct Entry {
    id: i64,
    at: i64,
    title: String,
    body: String,
    source: String,
    url: Option<String>,
    detail: Option<String>,
    read_at: Option<i64>,
    erased_at: Option<i64>,
}

impl Entry {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            at: row.get(1)?,
            title: row.get(2)?,
            body: row.get(3)?,
            source: row.get(4)?,
            url: row.get(5)?,
            detail: row.get(6)?,
            read_at: row.get(7)?,
            erased_at: row.get(8)?,
        })
    }

    fn safe_voice(&self, action: &str) -> Value {
        let source = match self.source.as_str() {
            "native-search" => "Native Search",
            "internet-search" => "Internet Search",
            "fixture" => "локальная проверка",
            _ => "сохранённые данные",
        };
        let utc = chrono::DateTime::from_timestamp(self.at, 0)
            .map(|time| time.format("%d.%m.%Y %H:%M UTC").to_string())
            .unwrap_or_default();
        let domain = self
            .url
            .as_deref()
            .and_then(|url| url::Url::parse(url).ok())
            .and_then(|url| url.host_str().map(str::to_owned));
        let origin = domain.as_ref().map_or_else(
            || source.into(),
            |host| format!("{host}, найдено через {source}"),
        );
        let message = match action {
            "detail" => format!("{} Обнаружено {}. Источник: {}.", self.body, utc, origin),
            "source" => format!("Источник сохранённой записи: {origin}."),
            _ => self.body.clone(),
        };
        json!({"id":self.id,"message":message})
    }
}

fn entry(db: &Connection, id: i64) -> rusqlite::Result<Option<Entry>> {
    db.query_row(
        &format!("SELECT {FIELDS} FROM messages WHERE id=?1"),
        [id],
        Entry::read,
    )
    .optional()
}

fn cursor(db: &Connection, channel: &str, now: i64) -> rusqlite::Result<Option<Entry>> {
    db.query_row(
        &format!(
            "SELECT {FIELDS} FROM messages WHERE id=(SELECT message_id FROM playback
        WHERE channel=?1 AND expires_utc>?2)"
        ),
        params![channel, now],
        Entry::read,
    )
    .optional()
}

impl Store {
    pub fn inbox_count(&self) -> Result<(u32, u32), &'static str> {
        self.with_db(|db| {
            db.query_row(
                "SELECT count(CASE WHEN read_at IS NULL THEN 1 END),count(*)
            FROM messages WHERE erased_at IS NULL",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
    }

    fn mailbox_entry(
        &self,
        action: &str,
        target: Option<i64>,
        channel: &str,
        now: i64,
    ) -> Result<Option<Entry>, &'static str> {
        self.with_db(|db| {
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let current = cursor(&tx,channel,now)?;
            let selected=match action {
                "read_new" => tx.query_row(&format!("SELECT {FIELDS} FROM messages WHERE erased_at IS NULL AND read_at IS NULL ORDER BY discovered_utc,id LIMIT 1"),[],Entry::read).optional()?,
                "first" => tx.query_row(&format!("SELECT {FIELDS} FROM messages WHERE erased_at IS NULL ORDER BY discovered_utc,id LIMIT 1"),[],Entry::read).optional()?,
                "select" => if let Some(id)=target {entry(&tx,id)?} else {None},
                "next" | "previous" => {
                    let Some(old)=current else {return Ok(Err("OPEN_INBOX_FIRST"));};
                    let (cmp,dir)=if action=="next" {(">","ASC")} else {("<","DESC")};
                    tx.query_row(&format!("SELECT {FIELDS} FROM messages WHERE erased_at IS NULL
                        AND (discovered_utc,id){cmp}(?1,?2) ORDER BY discovered_utc {dir},id {dir} LIMIT 1"),
                        params![old.at,old.id],Entry::read).optional()?
                }
                "repeat" | "detail" | "source" => current,
                _ => return Ok(Err("INVALID_ACTION")),
            };
            let Some(mut selected)=selected else {return Ok(Ok(None));};
            if selected.erased_at.is_some() {return Ok(Err("MESSAGE_ERASED"));}
            if !matches!(action,"detail"|"source") {
                tx.execute("UPDATE messages SET read_at=coalesce(read_at,?1) WHERE id=?2",params![now,selected.id])?;
                selected.read_at=selected.read_at.or(Some(now));
                tx.execute("INSERT INTO playback VALUES(?1,?2,?3) ON CONFLICT(channel)
                    DO UPDATE SET message_id=excluded.message_id,expires_utc=excluded.expires_utc",
                    params![channel,selected.id,now+90])?;
            }
            tx.commit()?;
            Ok(Ok(Some(selected)))
        })?
    }

    fn erase_message(&self, id: i64, channel: &str, now: i64) -> Result<bool, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if entry(&tx, id)?.is_some_and(|item| item.erased_at.is_some()) {
                return Ok(Ok(false));
            }
            if !cursor(&tx, channel, now)?.is_some_and(|current| current.id == id) {
                return Ok(Err("CURRENT_MESSAGE_REQUIRED"));
            }
            let changed = tx.execute(
                "UPDATE messages SET erased_at=?1,title='',body='',source='',url=NULL,detail=NULL
                WHERE id=?2 AND erased_at IS NULL",
                params![now, id],
            )?;
            tx.commit()?;
            Ok(Ok(changed != 0))
        })?
    }

    fn page_inbox(&self, after: i64, unread: bool) -> Result<Vec<Entry>, &'static str> {
        self.with_db(|db|{
            let mut stmt=db.prepare(&format!("SELECT {FIELDS} FROM messages WHERE id>?1 AND erased_at IS NULL
                AND ((?2 AND read_at IS NULL) OR (NOT ?2 AND read_at IS NOT NULL)) ORDER BY id LIMIT 6"))?;
            stmt.query_map(params![after,unread],Entry::read)?.collect()
        })
    }

    pub fn fixture_inbox(&self, clear: bool, now: i64) -> Result<usize, &'static str> {
        let fixture: Value = serde_json::from_str(include_str!("../tests/fixtures/inbox.json"))
            .map_err(|_| "FIXTURE_INVALID")?;
        self.with_db(|db| {
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut count=0;
            if clear {
                tx.execute("DELETE FROM playback WHERE message_id IN (SELECT id FROM messages WHERE task_id=0 AND event_key LIKE 'inbox-fixture:%')",[])?;
                count=tx.execute("DELETE FROM messages WHERE task_id=0 AND event_key LIKE 'inbox-fixture:%'",[])?;
            } else {
                for row in fixture["rows"].as_array().ok_or(rusqlite::Error::InvalidQuery)? {
                    let key=format!("inbox-fixture:{}",row["id"].as_i64().ok_or(rusqlite::Error::InvalidQuery)?);
                    let title=row["title"].as_str().ok_or(rusqlite::Error::InvalidQuery)?;
                    let at=now+row["at"].as_i64().ok_or(rusqlite::Error::InvalidQuery)?-101;
                    let read_at=(row["heard"]==true).then_some(now);
                    count+=tx.execute("INSERT INTO messages(task_id,event_key,discovered_utc,title,body,source,analysis,read_at)
                        VALUES(0,?1,?2,?3,'Синтетическая запись для проверки ящика.','fixture','local',?4)
                        ON CONFLICT(task_id,event_key) DO NOTHING",params![key,at,title,read_at])?;
                }
            }
            tx.commit()?;
            Ok(count)
        })
    }
}

pub fn tools() -> [Value; 2] {
    [
        json!({"type":"function","name":"mailbox_inbox","description":"Используй только для явной команды «Автоответчик». Одиночное «дальше» может означать музыку. Передай explicit=true только когда владелец явно открыл или назвал автоответчик.","parameters":{"type":"object","properties":{"action":{"enum":["count","read_new","first","next","previous","repeat","detail","source"]},"explicit":{"type":"boolean"}},"required":["action","explicit"],"additionalProperties":false}}),
        json!({"type":"function","name":"mailbox_erase","description":"Только явная голосовая команда стереть текущую запись автоответчика с указанным номером. Обычное «сотри» требует карточки.","parameters":{"type":"object","properties":{"id":{"type":"integer"},"explicit":{"type":"boolean"}},"required":["id","explicit"],"additionalProperties":false}}),
    ]
}

impl Probe {
    pub async fn mailbox_tool(&self, method: &str, args: Value) -> Value {
        if args["explicit"] != true {
            return json!({"error":"NAME_INBOX_EXPLICITLY"});
        }
        let result = match method {
            "mailbox_inbox"
                if args.as_object().is_some_and(|v| {
                    v.keys()
                        .all(|k| matches!(k.as_str(), "action" | "explicit"))
                }) =>
            {
                let action = args["action"].as_str().unwrap_or_default().to_owned();
                if action == "count" {
                    self.database(|db| {
                        db.inbox_count().map(|(unread, total)| {
                            json!({"unread":unread,"total":total,
                        "message":format!("Новых записей: {unread}. Всего: {total}.")})
                        })
                    })
                    .await
                } else if action == "first"
                    && self.policy().delivery == crate::policy::Delivery::NextRequest
                {
                    self.database(|db| {
                        let (unread, total) = db.inbox_count()?;
                        let item = db.mailbox_entry("first", None, "voice", seconds())?;
                        let mut reply = item
                            .map_or(json!({"message":"Ящик пуст."}), |item| {
                                item.safe_voice("first")
                            });
                        let message = reply["message"].as_str().unwrap_or_default();
                        reply["message"] = json!(format!(
                            "Новых записей: {unread}. Всего: {total}. {message}"
                        ));
                        Ok(reply)
                    })
                    .await
                } else {
                    self.database(move |db| {
                        db.mailbox_entry(&action, None, "voice", seconds())
                            .map(|item| {
                                item.map_or(
                                    json!({"message":"Больше нет подходящих записей."}),
                                    |item| item.safe_voice(&action),
                                )
                            })
                    })
                    .await
                }
            }
            "mailbox_erase"
                if args
                    .as_object()
                    .is_some_and(|v| v.keys().all(|k| matches!(k.as_str(), "id" | "explicit"))) =>
            {
                if Dialog::sample(&*self.host).await != Dialog::Active {
                    return json!({"error":"CONFIRM_IN_CARD"});
                }
                match args["id"].as_i64() {
                    Some(id) => {
                        self.database(move |db| {
                            db.erase_message(id, "voice", seconds())
                                .map(|erased| json!({"id":id,"erased":erased}))
                        })
                        .await
                    }
                    None => Err("CONFIRM_IN_CARD"),
                }
            }
            _ => Err("INVALID_ACTION"),
        };
        if result.is_ok() && args["action"] != "count" {
            self.led.changed.notify_one();
        }
        result.unwrap_or_else(|error| json!({"error":error}))
    }

    pub async fn inbox_card(&self, args: Value) -> Value {
        let step = args["step"].as_str().unwrap_or_default();
        if step.starts_with("cleanup-") || (step == "inbox-menu" && args["value"] == "cleanup") {
            return self.cleanup_card(args).await;
        }
        let zone = self.policy().timezone;
        let changes_unread = step == "inbox-row" || step.starts_with("erase-");
        let reply = self.database(move |db| {
            let step = args["step"].as_str().unwrap_or_default();
            let value = args["value"].as_str().unwrap_or_default();
            let now = seconds();
            if step.is_empty() || value == "back" {
                let (unread, total) = db.inbox_count()?;
                let mut choices = vec![
                    choice("new", "Непрочитанные записи"),
                    choice("archive", "Прочитанные записи"),
                ];
                if total > unread {
                    choices.push(choice("cleanup", "Удалить прочитанные записи"));
                }
                let mut reply = prompt("inbox-menu", "Что открыть?".into(), choices);
                reply["message"] = json!(format!("Новых записей: {unread}. Всего в ящике: {total}."));
                return Ok(reply);
            }
            if let Some(number) = step.strip_prefix("erase-") {
                let id = number.parse().map_err(|_| "SELECT_MESSAGE")?;
                let erased = value == "erase" && db.erase_message(id, "panel", now)?;
                return Ok(json!({"message":if erased {"Запись удалена."} else {"Запись оставлена в ящике."}}));
            }
            if step == "inbox-op" {
                let id = value.strip_prefix("erase-").and_then(|part|part.parse::<i64>().ok())
                    .ok_or("SELECT_MESSAGE")?;
                return Ok(prompt(&format!("erase-{id}"), "Удалить эту запись?".into(),
                    vec![choice("keep","Оставить запись"), choice("erase","Удалить запись")]));
            }
            if step == "inbox-row" && let Ok(id) = value.parse::<i64>() {
                let item = db.mailbox_entry("select", Some(id), "panel", now)?.ok_or("MESSAGE_NOT_FOUND")?;
                let mut text = format!("«{}»\n{}", item.title, item.body);
                if let Some(date) = local_time(item.at, zone) {
                    text.push_str(&format!("\nДобавлено {date}."));
                }
                if let Some(link) = item.url { text.push_str(&format!("\nИсточник — {link}")); }
                if let Some(detail) = item.detail { text.push_str(&format!("\n{detail}")); }
                let mut reply = prompt("inbox-op", "Что сделать с записью?".into(), vec![
                    choice("back", "Назад в ящик"), choice(format!("erase-{id}"), "Удалить запись")
                ]);
                reply["message"] = json!(text.chars().take(500).collect::<String>());
                return Ok(reply);
            }
            let (kind, after) = value.split_once('-')
                .map_or((value,0), |(kind, id)| (kind, id.parse().unwrap_or(0)));
            if !matches!(kind,"new"|"archive") { return Err("SELECT_MESSAGE"); }
            let unread = kind == "new";
            let entries = db.page_inbox(after, unread)?;
            let mut choices: Vec<_> = entries.iter().take(5).map(|entry| choice(entry.id, &entry.title)).collect();
            if entries.len() > 5 { choices.push(choice(format!("{kind}-{}",entries[4].id), "Показать ещё записи")); }
            choices.push(choice("back", "Назад в ящик"));
            let mut reply = prompt("inbox-row", "Выберите запись".into(), choices);
            if entries.is_empty() {
                reply["message"] = json!(if unread { "Непрочитанных записей нет." } else { "Прочитанных записей пока нет." });
            }
            Ok(reply)
        }).await.unwrap_or_else(|error|json!({"message":panel_error(error)}));
        if changes_unread {
            self.led.changed.notify_one();
        }
        reply
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixture_navigation_does_not_follow_new_arrivals_or_resurrect_erased_text() {
        let path = std::env::temp_dir().join(format!("agent-r4-{}.sqlite3", std::process::id()));
        let db = Store::new(path.clone());
        assert_eq!(db.fixture_inbox(false, 101), Ok(3));
        assert_eq!(db.inbox_count(), Ok((2, 3)));
        let read = |action| {
            db.mailbox_entry(action, None, "voice", 102)
                .unwrap()
                .unwrap()
                .id
        };
        assert_eq!(read("read_new"), 1);
        assert_eq!(read("repeat"), 1);
        assert_eq!(db.inbox_count(), Ok((1, 3)));
        assert_eq!(
            db.erase_message(1, "panel", 102),
            Err("CURRENT_MESSAGE_REQUIRED")
        );
        assert_eq!(db.erase_message(1, "voice", 102), Ok(true));
        assert_eq!(db.erase_message(1, "voice", 102), Ok(false));
        assert_eq!(read("next"), 2);
        assert_eq!(db.inbox_count(), Ok((0, 2)));
        assert_eq!(read("next"), 3);
        assert_eq!(read("previous"), 2);
        assert_eq!(db.fixture_inbox(false, 103), Ok(0));
        drop(db);
        let reopened = Store::new(path.clone());
        assert_eq!(reopened.inbox_count(), Ok((0, 2)));
        assert!(
            reopened
                .mailbox_entry("repeat", None, "voice", 200)
                .unwrap()
                .is_none()
        );
        drop(reopened);
        std::fs::remove_file(path).unwrap();
    }
}
