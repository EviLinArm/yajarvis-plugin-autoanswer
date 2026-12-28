use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{
    Probe,
    confirmation::{DraftContent, HELP, Proposal},
    plan::{Plan, Schedule, Source, seconds},
    repository::{Created, Task, task_by_id},
    storage::Store,
};

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS task_confirmations(
        token TEXT PRIMARY KEY, task_id INTEGER NOT NULL, generation INTEGER NOT NULL, expires_utc INTEGER NOT NULL
    );
";

#[derive(Clone, Copy, Deserialize, Debug, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Edit,
    Pause,
    Resume,
    Check,
    Cancel,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Control {
    action: Operation,
    task_id: i64,
    generation: i64,
    patch: Option<Value>,
}

pub fn token() -> Result<String, &'static str> {
    let mut random = [0; 8];
    getrandom::fill(&mut random).map_err(|_| "RANDOM_UNAVAILABLE")?;
    Ok(format!("{:016x}", u64::from_le_bytes(random)))
}

impl Store {
    pub fn change_task(
        &self,
        id: i64,
        generation: i64,
        op: Operation,
        patch: Option<Value>,
        now: i64,
    ) -> Result<Task, &'static str> {
        self.with_db(|db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let result = Self::change_task_tx(&tx, id, generation, op, patch, now)?;
            tx.commit()?;
            Ok(result)
        })?
    }

    pub fn change_task_tx(
        tx: &Transaction<'_>,
        id: i64,
        generation: i64,
        op: Operation,
        patch: Option<Value>,
        now: i64,
    ) -> rusqlite::Result<Result<Task, &'static str>> {
        let task = match editable(tx, id, generation)? {
            Ok(task) => task,
            Err(error) => return Ok(Err(error)),
        };
        if op == Operation::Check {
            if task.state != "active" {
                return Ok(Err("TASK_PAUSED"));
            }
            tx.execute(
                "UPDATE tasks SET check_utc=coalesce(check_utc,?1) WHERE id=?2
                    AND NOT EXISTS(SELECT 1 FROM runs WHERE task_id=?2 AND generation=?3
                        AND (status IN ('running','model_sent') OR updated_utc>=?1))",
                params![now, id, generation],
            )?;
        } else {
            let mut updated = task.plan.clone();
            if op == Operation::Edit {
                match apply_patch(&updated, patch) {
                    Ok(plan) => updated = plan,
                    Err(error) => return Ok(Err(error)),
                }
            }
            let source_changed = task.plan.source != updated.source
                || task.plan.trigger != updated.trigger
                || task.plan.filters != updated.filters;
            let key = updated.topic_key();
            let conflict: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id!=?1 AND topic_key=?2 AND state IN ('active','paused'))",
                    params![id,key],|r| r.get(0))?;
            if conflict {
                return Ok(Err("TOPIC_CONFLICT"));
            }
            let next = if task.plan.schedule == updated.schedule {
                task.next_run_utc
            } else {
                match updated.schedule.first(now) {
                    Ok(at) => Some(at),
                    Err(e) => return Ok(Err(e)),
                }
            };
            let status = match op {
                Operation::Pause => "paused",
                Operation::Resume => "active",
                Operation::Cancel => "cancelled",
                _ => &task.state,
            };
            let source = if task.source_state == "blocked" || task.source_state == "outcome_unknown"
            {
                "waiting_executor"
            } else {
                &task.source_state
            };
            let saved =
                serde_json::to_string(&updated).map_err(|_| rusqlite::Error::InvalidQuery)?;
            tx.execute("UPDATE tasks SET generation=generation+1,state=?1,source_state=?2,
                    plan_json=?3,topic_key=?4,next_run_utc=?5,check_utc=NULL,retry_utc=NULL,failures=0,last_error=NULL
                    WHERE id=?6",params![status,source,saved,key,next,id])?;
            tx.execute("UPDATE runs SET status=CASE WHEN status='model_sent' THEN 'unknown' ELSE 'superseded' END
                    WHERE task_id=?1 AND generation=?2 AND status IN ('running','model_sent','retry','deferred')",params![id,generation])?;
            if source_changed {
                tx.execute("DELETE FROM snapshots WHERE task_id=?1", [id])?;
                tx.execute("DELETE FROM task_observations WHERE task_id=?1", [id])?;
            }
        }
        let changed = task_by_id(tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        Ok(Ok(changed))
    }

    fn register_cancel(
        &self,
        task: i64,
        generation: i64,
        now: i64,
    ) -> Result<String, &'static str> {
        let token = token()?;
        self.with_db(|db| {
            db.execute(
                "DELETE FROM task_confirmations WHERE expires_utc<=?1 OR task_id=?2",
                params![now, task],
            )?;
            db.execute(
                "INSERT INTO task_confirmations VALUES(?1,?2,?3,?4)",
                params![token, task, generation, now + 60],
            )?;
            Ok(token)
        })
    }

    fn consume_cancel(&self, confirmation: &str, now: i64) -> Result<(i64, i64), &'static str> {
        self.with_db(|db| {
            db.query_row("DELETE FROM task_confirmations WHERE token=?1 AND expires_utc>?2 RETURNING task_id,generation",
                params![confirmation,now],|r|Ok((r.get(0)?,r.get(1)?))).optional()
        })?.ok_or("CONFIRMATION_EXPIRED")
    }
}

pub fn editable(
    db: &rusqlite::Connection,
    id: i64,
    generation: i64,
) -> rusqlite::Result<Result<Task, &'static str>> {
    let Some(task) = task_by_id(db, id)? else {
        return Ok(Err("TASK_NOT_FOUND"));
    };
    if task.generation != generation {
        return Ok(Err("GENERATION_CHANGED"));
    }
    if task.plan.source == Source::Fixture {
        return Ok(Err("TEST_TASK"));
    }
    if matches!(task.state.as_str(), "done" | "cancelled") {
        return Ok(Err("TASK_CLOSED"));
    }
    Ok(Ok(task))
}

pub fn apply_patch(plan: &Plan, patch: Option<Value>) -> Result<Plan, &'static str> {
    let Some(Value::Object(patch)) = patch else {
        return Err("INVALID_PATCH");
    };
    if patch.is_empty() || patch.keys().any(|key| !plan_field(key)) {
        return Err("INVALID_PATCH");
    }
    let mut fields = serde_json::to_value(plan).map_err(|_| "INVALID_PLAN")?;
    fields.as_object_mut().ok_or("INVALID_PLAN")?.extend(patch);
    serde_json::from_value::<Plan>(fields)
        .map_err(|_| "INVALID_PLAN")?
        .validate(false)
}

fn plan_field(key: &str) -> bool {
    matches!(
        key,
        "title" | "source" | "trigger" | "schedule" | "delivery" | "filters"
    )
}

fn blank_text(value: &Value) -> bool {
    value.is_null() || value.as_str().is_some_and(|text| text.trim().is_empty())
}

fn normalize_trigger(trigger: &mut Map<String, Value>) {
    let allowed: &[&str] = match trigger.get("type").and_then(Value::as_str) {
        Some("digest" | "change") => &["field"],
        Some("condition") => &["field", "operator", "threshold"],
        Some("keyword_any") => &["terms"],
        Some("new_item") => &[],
        _ => return,
    };
    trigger.retain(|key, _| {
        !["field", "operator", "threshold", "terms"].contains(&key.as_str())
            || allowed.contains(&key.as_str())
    });
    let digest = trigger["type"] == "digest";
    let condition = trigger["type"] == "condition";
    if digest
        && trigger.get("field").is_some_and(|field| {
            field.is_null()
                || field.as_object().is_some_and(|field| {
                    field.get("type").and_then(Value::as_str) == Some("title")
                        && field.len() == 3
                        && ["marker", "unit"]
                            .iter()
                            .all(|key| field.get(*key).is_some_and(blank_text))
                })
        })
    {
        // The subscription backend supplies every optional property for a publication digest.
        trigger.remove("field");
    }
    if let Some(Value::Object(field)) = trigger.get_mut("field") {
        if condition {
            if field
                .get("type")
                .is_some_and(|kind| blank_text(kind) || kind == "number")
            {
                field.remove("type");
            }
        } else if let Some(allowed) = match field.get("type").and_then(Value::as_str) {
            Some("title") => Some(&[][..]),
            Some("text") => Some(&["marker"][..]),
            _ => None,
        } {
            field.retain(|key, value| {
                !["marker", "unit"].contains(&key.as_str())
                    || allowed.contains(&key.as_str())
                    || !blank_text(value)
            });
        }
    }
}

pub fn normalize_watch_fields(fields: &mut Map<String, Value>, timezone: chrono_tz::Tz) {
    if let Some(Value::Object(schedule)) = fields.get_mut("schedule") {
        let fields_for_type: &[&str] = match schedule.get("type").and_then(Value::as_str) {
            Some("once") => &["at_utc"],
            Some("interval") => &["minutes"],
            Some("daily") => &["local_time", "timezone"],
            Some("weekly") => &["local_time", "timezone", "weekdays"],
            _ => &[],
        };
        const KNOWN_FIELDS: &[&str] = &["at_utc", "minutes", "local_time", "timezone", "weekdays"];
        if !fields_for_type.is_empty() {
            schedule.retain(|key, _| {
                !KNOWN_FIELDS.contains(&key.as_str()) || fields_for_type.contains(&key.as_str())
            });
            if fields_for_type.contains(&"timezone")
                && schedule.get("timezone").is_none_or(|value| {
                    value.is_null()
                        || value
                            .as_str()
                            .is_some_and(|zone| matches!(zone.trim(), "" | "station"))
                })
            {
                schedule.insert("timezone".into(), json!(timezone.to_string()));
            }
        }
    } else if fields.get("schedule").is_some_and(Value::is_null) {
        fields.remove("schedule");
    }
    if let Some(Value::Object(trigger)) = fields.get_mut("trigger") {
        normalize_trigger(trigger);
    } else if fields.get("trigger").is_some_and(Value::is_null) {
        fields.remove("trigger");
    }
    if let Some(Value::Object(filters)) = fields.get_mut("filters") {
        filters.retain(|key, value| match key.as_str() {
            "domain" => !blank_text(value),
            "max_age_hours" => !value.is_null() && value.as_u64() != Some(0),
            "today" => !value.is_null(),
            _ => true,
        });
    } else if fields.get("filters").is_some_and(Value::is_null) {
        fields.remove("filters");
    }
}

pub fn watch_fields(args: Value) -> Result<(Option<String>, Map<String, Value>), &'static str> {
    let Value::Object(mut fields) = args else {
        return Err("INVALID_PLAN");
    };
    if fields.remove("intent").as_ref().and_then(Value::as_str) != Some("watch") {
        return Err("EXPLICIT_WATCH_REQUIRED");
    }
    let previous = match fields.remove("draft_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) if id.trim().is_empty() => None,
        Some(Value::String(id)) => Some(id),
        _ => return Err("INVALID_DRAFT"),
    };
    if fields.keys().any(|key| !plan_field(key)) {
        return Err("INVALID_PLAN");
    }
    if let Some(value) = fields.get("source")
        && serde_json::from_value::<Source>(value.clone())
            .ok()
            .is_none_or(|s| matches!(s, Source::Fixture))
    {
        return Err("INVALID_SOURCE");
    }
    Ok((previous, fields))
}

pub fn prepare_watch(
    mut fields: Map<String, Value>,
    now: i64,
    policy: crate::policy::Policy,
    voice: bool,
) -> Result<DraftContent, &'static str> {
    normalize_watch_fields(&mut fields, policy.timezone);
    let problem = if !fields.contains_key("source") || !fields.contains_key("title") {
        Some("Какую тему отслеживать?")
    } else if let Some(schedule)=fields.get("schedule")
        && serde_json::from_value::<crate::plan::Schedule>(schedule.clone()).ok()
            .is_none_or(|s|s.first(now).is_err() || matches!(s,crate::plan::Schedule::Interval{minutes} if !(15..=10080).contains(&minutes))) {
        Some("Уточните срок или интервал от 15 минут до 7 суток.")
    } else { None };
    if let Some(question) = problem {
        return Ok(DraftContent::Clarify { fields, question });
    }
    fields
        .entry("schedule")
        .or_insert(json!({"type":"interval","minutes":policy.minutes}));
    fields
        .entry("trigger")
        .or_insert(json!({"type":"new_item"}));
    fields.entry("delivery").or_insert(json!("inbox"));
    if voice
        && fields
            .get("trigger")
            .is_some_and(|trigger| trigger["type"] == "digest")
        && fields
            .get("source")
            .is_some_and(|source| source["kind"] == "news")
    {
        let filters = fields.entry("filters").or_insert(json!({}));
        if let Some(filters) = filters.as_object_mut()
            && !filters.contains_key("max_age_hours")
            && filters.get("today") != Some(&Value::Bool(true))
        {
            filters.insert("max_age_hours".into(), json!(168));
        }
    }
    let mut plan_fields = fields.clone();
    plan_fields.insert("schema".into(), json!(1));
    let plan: Plan =
        serde_json::from_value(Value::Object(plan_fields)).map_err(|_| "INVALID_PLAN")?;
    if voice && plan.trigger.uses_observation() && plan.filters.domain.is_none() {
        return Ok(DraftContent::Clarify {
            fields,
            question: "На каком сайте искать значение?",
        });
    }
    let plan = plan.validate(false)?;
    plan.schedule.first(now)?;
    Ok(DraftContent::Ready(Proposal::Create { plan }))
}

pub fn created_response(created: Created) -> Value {
    let (status, task, message) = match created {
        Created::New(t) => ("created", t, "Поручение запущено."),
        Created::Existing(t) => ("existing", t, "Такое поручение уже есть."),
        Created::TopicConflict(t) => (
            "use_edit",
            t,
            "Поручение по этой теме уже есть. Скажите «автоответчик, измени это поручение» и назовите изменение.",
        ),
    };
    json!({"status":status,"task":task,"message":message})
}

fn task_key(text: &str) -> Result<(i64, i64), &'static str> {
    let (id, generation) = text.split_once('-').ok_or("SELECT_TASK")?;
    Ok((
        id.parse().map_err(|_| "SELECT_TASK")?,
        generation.parse().map_err(|_| "SELECT_TASK")?,
    ))
}

pub fn prompt(step: &str, label: String, options: Vec<Value>) -> Value {
    if options.is_empty() {
        return json!({"message":"Ничего не найдено."});
    }
    json!({"prompt":{"type":"select","step":step,"label":label,"options":options}})
}

pub fn choice(value: impl ToString, label: impl AsRef<str>) -> Value {
    json!({"value":value.to_string(),"label":label.as_ref().chars().take(110).collect::<String>()})
}

impl Probe {
    pub async fn panel_watch(&self, args: Value) -> Value {
        let policy = self.policy();
        let result = self
            .database(move |db| {
                let (_, fields) = watch_fields(args)?;
                let now = seconds();
                match prepare_watch(fields, now, policy, false)? {
                    DraftContent::Ready(Proposal::Create { plan }) => {
                        db.create_task(plan, now, false).map(created_response)
                    }
                    DraftContent::Clarify { question, .. } => Ok(json!({"question":question})),
                    _ => Err("INVALID_PLAN"),
                }
            })
            .await;
        self.agent_changed.notify_one();
        result.unwrap_or_else(|error| json!({"error":error}))
    }

    pub async fn task_tool(&self, name: &str, args: Value) -> Value {
        let result = match name {
            "mailbox_confirm" => return self.voice_decision(args).await,
            "mailbox_help" if args["drafts"] == true => Ok(self.voice_draft_status()),
            "mailbox_help" => Ok(json!({"message":HELP})),
            "mailbox_watch" => return self.voice_watch(args).await,
            "mailbox_tasks"
                if args
                    .as_object()
                    .is_some_and(|o| o.keys().all(|k| k == "after")) =>
            {
                let after = args["after"].as_i64().unwrap_or(0).max(0);
                self.database(move |db| Ok(json!({"tasks":db.task_list(after,5)?})))
                    .await
            }
            "mailbox_control" => {
                if let Ok(command) = serde_json::from_value::<Control>(args) {
                    if matches!(command.action, Operation::Cancel | Operation::Edit) {
                        return self
                            .voice_change(
                                command.task_id,
                                command.generation,
                                command.action,
                                command.patch,
                            )
                            .await;
                    } else {
                        self.database(move |db| {
                            db.change_task(
                                command.task_id,
                                command.generation,
                                command.action,
                                command.patch,
                                seconds(),
                            )
                            .map(|task| json!({"status":"saved","task":task}))
                        })
                        .await
                    }
                } else {
                    Err("INVALID_CONTROL")
                }
            }
            _ => Err("UNKNOWN_TOOL"),
        };
        self.agent_changed.notify_one();
        result.unwrap_or_else(|code| json!({"error":code}))
    }

    pub async fn manage_card(&self, args: Value) -> Value {
        let zone = self.policy().timezone;
        let result = self.database(move |db| {
            let step = args["step"].as_str().unwrap_or("");
            let value = args["value"].as_str().unwrap_or("");
            if step.is_empty() {
                return task_page(db, 0);
            }
            if step == "task" {
                if let Some(after) = value.strip_prefix("page-") {
                    return task_page(db, after.parse().map_err(|_| "SELECT_TASK")?);
                }
                let task = panel_task(db, value)?;
                let mut options = Vec::new();
                if task.state == "active" {
                    options.push(choice(format!("{value}:check"), "Проверить сейчас"));
                    options.push(choice(format!("{value}:pause"), "Поставить на паузу"));
                } else if task.state == "paused" {
                    options.push(choice(format!("{value}:resume"), "Возобновить проверки"));
                }
                if matches!(task.state.as_str(), "active" | "paused") {
                    if let Some(label) = edit_label(&task.plan.schedule) {
                        options.push(choice(format!("{value}:edit"), label));
                    }
                    options.push(choice(format!("{value}:cancel"), "Отменить поручение"));
                }
                let description = task_description(&task, zone);
                if options.is_empty() {
                    return Ok(json!({"message":description}));
                }
                let mut reply = prompt("task-op", "Что сделать с поручением?".into(), options);
                reply["message"] = json!(description);
                return Ok(reply);
            }
            if let Some(key) = step.strip_prefix("edit-") {
                let task = panel_task(db, key)?;
                let schedule = match task.plan.schedule {
                    Schedule::Interval { .. } => {
                        let minutes = value.trim().parse().map_err(|_| "INVALID_INTERVAL")?;
                        Schedule::Interval { minutes }
                    }
                    Schedule::Daily { timezone, .. } => {
                        Schedule::Daily { local_time: panel_clock(value)?, timezone }
                    }
                    Schedule::Weekly { timezone, weekdays, .. } => {
                        Schedule::Weekly { local_time: panel_clock(value)?, timezone, weekdays }
                    }
                    Schedule::Once { .. } => return Err("INVALID_STEP"),
                };
                let updated = db.change_task(task.id, task.generation, Operation::Edit,
                    Some(json!({"schedule":schedule})), seconds())?;
                return Ok(json!({"message":format!("Расписание обновлено. {}", task_description(&updated, zone))}));
            }
            if step == "task-op" {
                let (key, op) = value.split_once(':').ok_or("SELECT_TASK")?;
                let task = panel_task(db, key)?;
                if !matches!(task.state.as_str(), "active" | "paused") { return Err("TASK_CLOSED"); }
                if op == "edit" {
                    let label = match task.plan.schedule {
                        Schedule::Interval { .. } => "Введите число минут между проверками. Например, 120 — раз в два часа.",
                        Schedule::Daily { .. } | Schedule::Weekly { .. } => "Введите новое время. Например, 09:30.",
                        Schedule::Once { .. } => return Err("INVALID_STEP"),
                    };
                    return Ok(json!({"prompt":{"type":"text","step":format!("edit-{key}"),"label":label}}));
                }
                if op == "cancel" {
                    let confirmation = db.register_cancel(task.id, task.generation, seconds())?;
                    let label = format!("Отменить «{}»?", task.plan.title).chars().take(120).collect();
                    return Ok(prompt("task-confirm", label, vec![
                        choice("keep", "Оставить поручение"), choice(confirmation, "Отменить поручение")
                    ]));
                }
                let (action, message) = match op {
                    "check" => (Operation::Check, "Проверка поставлена в очередь."),
                    "pause" if task.state == "active" => (Operation::Pause, "Проверки приостановлены."),
                    "resume" if task.state == "paused" => (Operation::Resume, "Проверки возобновлены."),
                    _ => return Err("INVALID_STEP"),
                };
                let updated = db.change_task(task.id, task.generation, action, None, seconds())?;
                let message = if action == Operation::Check && updated.source_state != "ready" {
                    "Проверка начнётся, когда поиск снова заработает."
                } else if action == Operation::Check && updated.check_utc.is_none() {
                    "Проверка уже идёт или только что закончилась."
                } else { message };
                return Ok(json!({"message":message}));
            }
            if step == "task-confirm" {
                if value == "keep" { return Ok(json!({"message":"Поручение оставлено."})); }
                let (id, generation) = db.consume_cancel(value, seconds())?;
                db.change_task(id, generation, Operation::Cancel, None, seconds())?;
                return Ok(json!({"message":"Поручение отменено. Найденные записи остались в ящике."}));
            }
            Err("INVALID_STEP")
        }).await;
        self.agent_changed.notify_one();
        result.unwrap_or_else(|code| json!({"message":panel_error(code)}))
    }
}

fn task_page(db: &Store, after: i64) -> Result<Value, &'static str> {
    let tasks = db.task_list(after, 6)?;
    if tasks.is_empty() {
        return Ok(json!({"message":"Поручений пока нет. Нажмите «Добавить поручение»."}));
    }
    let mut options: Vec<_> = tasks
        .iter()
        .take(5)
        .map(|task| {
            let title: String = task.plan.title.chars().take(82).collect();
            choice(
                format!("{}-{}", task.id, task.generation),
                format!("{title} · {}", task_state(task)),
            )
        })
        .collect();
    if tasks.len() > 5 {
        options.push(choice(
            format!("page-{}", tasks[4].id),
            "Показать ещё поручения",
        ));
    }
    Ok(prompt("task", "Выберите поручение".into(), options))
}

fn panel_task(db: &Store, key: &str) -> Result<Task, &'static str> {
    let (id, generation) = task_key(key)?;
    let task = db
        .with_db(|conn| task_by_id(conn, id))?
        .ok_or("TASK_NOT_FOUND")?;
    if generation != task.generation {
        return Err("GENERATION_CHANGED");
    }
    Ok(task)
}

fn panel_clock(value: &str) -> Result<String, &'static str> {
    chrono::NaiveTime::parse_from_str(value.trim(), "%H:%M")
        .map(|clock| clock.format("%H:%M").to_string())
        .map_err(|_| "INVALID_TIME")
}

fn edit_label(schedule: &Schedule) -> Option<&'static str> {
    match schedule {
        Schedule::Interval { .. } => Some("Изменить интервал"),
        Schedule::Daily { .. } | Schedule::Weekly { .. } => Some("Изменить время"),
        Schedule::Once { .. } => None,
    }
}

pub fn local_time(timestamp: i64, zone: chrono_tz::Tz) -> Option<String> {
    chrono::DateTime::from_timestamp(timestamp, 0).map(|date| {
        date.with_timezone(&zone)
            .format("%d.%m.%Y в %H:%M")
            .to_string()
    })
}

fn task_state(task: &Task) -> &'static str {
    match task.state.as_str() {
        "paused" => "На паузе",
        "done" => "Завершено",
        "cancelled" => "Отменено",
        _ if matches!(
            task.source_state.as_str(),
            "waiting_executor" | "waiting_source"
        ) =>
        {
            "Ждёт поиска"
        }
        _ if matches!(task.source_state.as_str(), "blocked" | "outcome_unknown") => {
            "Нужна проверка"
        }
        _ => "В работе",
    }
}

fn task_description(task: &Task, zone: chrono_tz::Tz) -> String {
    let mut message = format!("«{}». {}.", task.plan.title, task_state(task));
    if task.state == "active" && matches!(task.source_state.as_str(), "fixture" | "ready") {
        let scheduled = [task.next_run_utc, task.check_utc]
            .into_iter()
            .flatten()
            .min();
        if let Some(date) = task
            .retry_utc
            .or(scheduled)
            .and_then(|at| local_time(at, zone))
        {
            message.push_str(&format!(" Следующая проверка {date}."));
        }
    }
    if let Some(date) = task.last_success_utc.and_then(|at| local_time(at, zone)) {
        message.push_str(&format!(" Последняя успешная проверка {date}."));
    }
    if let Some(problem) = task.last_error.as_deref() {
        let explanation = match problem {
            "SOURCE_UNAVAILABLE" => "Поиск недоступен. Проверьте подключение.",
            "INBOX_FULL" => "Ящик заполнен. Удалите прочитанные записи.",
            "NO_MATCHING_SOURCE_OR_DATE" => {
                "Поиск не нашёл материалов за выбранное время или на указанном сайте."
            }
            "NO_VERIFIABLE_VALUE" => "Подтвердить нужное значение пока не удалось.",
            "DIALOG_DEFERRED" | "DIALOG_BUSY" | "DIALOG_ACTIVE" | "DIALOG_UNKNOWN" => {
                "Проверка отложена до окончания разговора."
            }
            "POST_OUTCOME_UNKNOWN" => {
                "Предыдущая проверка не завершилась. Можно запустить её снова."
            }
            _ => "Последнюю проверку не удалось завершить.",
        };
        message.push(' ');
        message.push_str(explanation);
    }
    message
}

pub fn panel_error(code: &str) -> &'static str {
    match code {
        "INVALID_PLAN" | "INVALID_SOURCE" => {
            "Введите тему поиска, например «Бесплатные выставки во Владивостоке»."
        }
        "INVALID_INTERVAL" => {
            "Введите число минут от 15 до 10 080. Например, 120 — раз в два часа."
        }
        "INVALID_TIME" | "INVALID_SCHEDULE" | "PAST_DUE" => "Проверьте время. Например, 09:30.",
        "TASK_NOT_FOUND" | "SELECT_TASK" | "GENERATION_CHANGED" => {
            "Откройте «Мои поручения» и выберите поручение снова."
        }
        "TASK_PAUSED" => "Сначала возобновите проверки этого поручения.",
        "TASK_CLOSED" | "TEST_TASK" => "Это поручение уже нельзя изменить.",
        "TASK_LIMIT" => {
            "Поручений слишком много. Отмените одно из тех, которыми больше не пользуетесь."
        }
        "TOPIC_CONFLICT" => {
            "Поручение по этой теме уже есть. Откройте «Мои поручения» и измените его."
        }
        "CONFIRMATION_EXPIRED" | "CONFIRM_IN_CARD" | "CURRENT_MESSAGE_REQUIRED" => {
            "Подтверждение устарело. Откройте список и попробуйте снова."
        }
        "MESSAGE_NOT_FOUND" | "MESSAGE_ERASED" | "SELECT_MESSAGE" => {
            "Откройте ящик и выберите запись снова."
        }
        _ => "Не удалось выполнить действие. Попробуйте ещё раз.",
    }
}

pub fn tools() -> [Value; 5] {
    let schedule = json!({"type":"object","description":"Передавай только поля выбранного типа. Для daily и weekly передай timezone=station, если пользователь явно не назвал часовой пояс.","properties":{"type":{"enum":["once","interval","daily","weekly"]},
        "at_utc":{"type":"string"},"minutes":{"type":"integer"},"local_time":{"type":"string"},
        "timezone":{"type":"string"},"weekdays":{"type":"array","items":{"type":"integer"}}},"required":["type"],"additionalProperties":false});
    let trigger = json!({"type":"object","properties":{
        "type":{"enum":["digest","change","condition","new_item","keyword_any"]},
        "field":{"type":"object","description":"Для change: title, text с marker либо number с marker и unit. Для фактической digest: text с marker либо number с marker и unit. Для сводки публикаций пропусти field. Для condition: number с marker и unit. Маркер — подпись показателя сразу перед значением." ,"properties":{"type":{"enum":["title","text","number"]},"marker":{"type":"string"},"unit":{"type":"string"}},"additionalProperties":false},
        "operator":{"enum":["below","at_most","above","at_least","equal"]},"threshold":{"type":"number"},
        "terms":{"type":"array","description":"Только для keyword_any.","items":{"type":"string"}}
    },"required":["type"],"additionalProperties":false});
    let filters = json!({"type":"object","description":"Указывай домен, если пользователь назвал источник, например cbr.ru для Банка России. Для «на сегодня» передай today=true. Для последних N часов передай max_age_hours, не указывай оба. Для change и condition нужен известный пользователю источник.","properties":{
        "domain":{"type":"string"},"today":{"type":"boolean"},"max_age_hours":{"type":"integer"}
    },"additionalProperties":false});
    [
        json!({"type":"function","name":"mailbox_watch","description":"Подготовь черновик при явной просьбе создать поручение. Обычный разовый вопрос не создаёт поручение. Режимы: digest — сводка к сроку, change — сравнение показателя, condition — достижение порога. Если для факта неясны дата, источник или единицы, уточни у владельца. Озвучь поле message целиком. При needs_clarification передай draft_id со следующим уточнением. Для изменения черновика передай draft_id и правку. Не произноси draft_id. При choose_draft спроси, какое поручение оставить. Всегда жди новой реплики пользователя для mailbox_confirm.","parameters":{
            "type":"object","properties":{"intent":{"enum":["watch"]},"draft_id":{"type":"string","description":"Для нового поручения пропусти поле. Для уточнения или правки передай внутренний идентификатор из предыдущего ответа. Никогда не проси пользователя произносить его."},"title":{"type":"string"},
            "source":{"type":"object","properties":{"type":{"enum":["search"]},"query":{"type":"string"},"kind":{"enum":["news","web"]}},"required":["type","query","kind"],"additionalProperties":false},
            "trigger":trigger,"filters":filters,"schedule":schedule,"delivery":{"enum":["inbox"]}},"required":["intent"],"additionalProperties":false}}),
        json!({"type":"function","name":"mailbox_tasks","description":"Покажи поручения автоответчика с постоянными ID и поколениями.","parameters":{"type":"object","properties":{"after":{"type":"integer"}},"additionalProperties":false}}),
        json!({"type":"function","name":"mailbox_control","description":"Правка, пауза, продолжение, проверка и отмена действующего поручения по ID и поколению из списка. При edit и cancel озвучь message целиком. Жди отдельной команды «Подтверди поручение» или «Отмени черновик».","parameters":{"type":"object","properties":{"action":{"enum":["edit","pause","resume","check","cancel"]},"task_id":{"type":"integer"},"generation":{"type":"integer"},"patch":{"type":"object"}},"required":["action","task_id","generation"],"additionalProperties":false}}),
        json!({"type":"function","name":"mailbox_confirm","description":"После озвученного черновика вызови инструмент только на новую команду человека. «Подтверди поручение» — confirm, «Отмени черновик» — discard, «Измени время» — edit_time, «Первое поручение» — first, «Второе поручение» — second. Если новое время уже названо, передай расписание и draft_id через mailbox_watch. Озвучь message целиком. При выборе черновика сначала перескажи его, затем снова жди решения. О запуске говори только после статуса created или existing.","parameters":{"type":"object","properties":{"action":{"enum":["confirm","discard","edit_time","first","second"]}},"required":["action"],"additionalProperties":false}}),
        json!({"type":"function","name":"mailbox_help","description":"Ответь на «Автоответчик, что можно сказать?». Для текущего черновика передай drafts=true и озвучь message.","parameters":{"type":"object","properties":{"drafts":{"type":"boolean"}},"additionalProperties":false}}),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_digest_payloads_normalize_unused_fields() {
        let (_, fields) = watch_fields(json!({
            "intent":"watch","delivery":"inbox","draft_id":"","title":"Сводка новостей о Владивостоке",
            "source":{"type":"search","query":"новости Владивостока","kind":"news"},
            "trigger":{"type":"digest","field":{"type":"title","marker":"","unit":""},
                "operator":"equal","threshold":0,"terms":[]},
            "filters":{"domain":"","today":false,"max_age_hours":0},
            "schedule":{"type":"daily","at_utc":"","minutes":0,"local_time":"09:00","timezone":"station","weekdays":[]}
        })).unwrap();
        let DraftContent::Ready(Proposal::Create { plan }) =
            prepare_watch(fields, 100, crate::policy::Policy::default(), true).unwrap()
        else {
            panic!("ready draft");
        };
        assert_eq!(
            serde_json::to_value(plan.schedule).unwrap(),
            json!({"type":"daily","local_time":"09:00","timezone":"Asia/Vladivostok"})
        );
        assert_eq!(
            serde_json::to_value(plan.trigger).unwrap(),
            json!({"type":"digest"})
        );
        assert_eq!(plan.filters.max_age_hours, Some(168));
        assert_eq!(plan.filters.domain, None);
    }

    #[test]
    fn normalizing_a_condition_keeps_the_requested_threshold_and_source() {
        let (_, fields) = watch_fields(json!({
            "intent":"watch","title":"Цена","source":{"type":"search","query":"цена","kind":"web"},
            "trigger":{"type":"condition","field":{"type":"number","marker":"Цена","unit":"руб"},
                "operator":"below","threshold":3000,"terms":[]},
            "filters":{"domain":"shop.test","today":true,"max_age_hours":0}
        }))
        .unwrap();
        let DraftContent::Ready(Proposal::Create { plan }) =
            prepare_watch(fields, 100, crate::policy::Policy::default(), true).unwrap()
        else {
            panic!("expected a condition");
        };
        assert_eq!(plan.filters.domain.as_deref(), Some("shop.test"));
        assert!(plan.filters.today);
        assert!(matches!(
            plan.trigger,
            crate::plan::Trigger::Condition {
                threshold: 3000.0,
                ..
            }
        ));
    }

    #[test]
    fn controls_keep_generation_and_one_use_panel_cancel() {
        let path = std::env::temp_dir().join(format!("agent-r2-{}.sqlite3", std::process::id()));
        let db = Store::new(path.clone());
        assert_eq!(
            watch_fields(json!({"intent":"question"})),
            Err("EXPLICIT_WATCH_REQUIRED")
        );
        assert_eq!(
            watch_fields(json!({"intent":"watch","url":"http://example.test"})),
            Err("INVALID_PLAN")
        );
        let (_, fields) = watch_fields(json!({"intent":"watch","title":"Афиша",
            "source":{"type":"search","query":"Афиша","kind":"news"}}))
        .unwrap();
        let DraftContent::Ready(Proposal::Create { plan }) =
            prepare_watch(fields, 100, crate::policy::Policy::default(), false).unwrap()
        else {
            panic!("ready panel plan");
        };
        assert!(matches!(
            db.create_task(plan.clone(), 101, false),
            Ok(Created::New(_))
        ));
        assert!(matches!(
            db.create_task(plan, 101, false),
            Ok(Created::Existing(_))
        ));
        let task = db.task_list(0, 5).unwrap().remove(0);
        assert_eq!(task.source_state, "waiting_executor");
        let pause = db
            .change_task(task.id, 1, Operation::Pause, None, 102)
            .unwrap();
        assert_eq!(pause.generation, 2);
        assert_eq!(
            db.change_task(task.id, 1, Operation::Resume, None, 103)
                .unwrap_err(),
            "GENERATION_CHANGED"
        );
        let token = db.register_cancel(task.id, 2, 104).unwrap();
        assert_eq!(db.consume_cancel(&token, 105), Ok((task.id, 2)));
        assert_eq!(db.consume_cancel(&token, 106), Err("CONFIRMATION_EXPIRED"));
        db.change_task(task.id, 2, Operation::Cancel, None, 105)
            .unwrap();
        assert_eq!(db.task_list(0, 5).unwrap()[0].state, "cancelled");
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
