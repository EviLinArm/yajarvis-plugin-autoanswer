use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{
    Dialog, Probe,
    control::{
        Operation, apply_patch, created_response, editable, normalize_watch_fields, prepare_watch,
        watch_fields,
    },
    http::Http,
    plan::{Plan, seconds},
    storage::Store,
};

pub const HELP: &str = "Скажите «Автоответчик, создай поручение» и назовите тему и время. Я перескажу поручение. Затем скажите «Подтверди поручение», «Измени время» или «Отмени черновик». Чтобы услышать новые записи, скажите «Автоответчик, прочитай первую непрочитанную запись».";
const NO_DRAFT: &str = "В этом разговоре нет черновика. Скажите «Автоответчик, создай поручение».";
const REPEAT_COMMAND: &str =
    "Скажите отдельной фразой «Подтверди поручение», «Измени время» или «Отмени черновик».";
const LIFETIME: Duration = Duration::from_secs(90);

#[derive(Debug, PartialEq)]
pub enum Proposal {
    Create {
        plan: Plan,
    },
    Edit {
        task_id: i64,
        generation: i64,
        plan: Plan,
    },
    Cancel {
        task_id: i64,
        generation: i64,
        title: String,
    },
}

impl Proposal {
    fn title(&self) -> &str {
        match self {
            Self::Create { plan } | Self::Edit { plan, .. } => &plan.title,
            Self::Cancel { title, .. } => title,
        }
    }

    fn description(&self) -> String {
        match self {
            Self::Create { plan } => plan.spoken(),
            Self::Edit { task_id, plan, .. } => {
                format!("Изменение поручения №{task_id}. {}", plan.spoken())
            }
            Self::Cancel { task_id, title, .. } => {
                format!("Отменить поручение №{task_id} «{title}»? Записи в ящике сохранятся.")
            }
        }
    }

    fn revise(
        &mut self,
        mut fields: Map<String, Value>,
        now: i64,
        timezone: chrono_tz::Tz,
    ) -> Result<(), &'static str> {
        normalize_watch_fields(&mut fields, timezone);
        let plan = match self {
            Self::Create { plan } | Self::Edit { plan, .. } => plan,
            Self::Cancel { .. } => return Err("INVALID_DRAFT"),
        };
        let updated = apply_patch(plan, Some(Value::Object(fields)))?;
        if updated.schedule != plan.schedule {
            updated.schedule.first(now)?;
        }
        *plan = updated;
        Ok(())
    }
}

#[derive(PartialEq)]
pub enum DraftContent {
    Clarify {
        fields: Map<String, Value>,
        question: &'static str,
    },
    Ready(Proposal),
}

struct Draft {
    id: String,
    content: DraftContent,
}

impl Draft {
    fn title(&self) -> &str {
        match &self.content {
            DraftContent::Clarify { fields, .. } => fields
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("Поручение без темы"),
            DraftContent::Ready(proposal) => proposal.title(),
        }
    }

    fn choice_description(&self) -> String {
        match &self.content {
            DraftContent::Ready(proposal) => proposal.description(),
            DraftContent::Clarify { question, .. } => format!("«{}». {question}", self.title()),
        }
    }

    fn review(&self, waiting_for_time: bool) -> Value {
        match &self.content {
            DraftContent::Clarify { question, .. } => json!({
                "status":"needs_clarification", "draft_id":self.id,
                "question":question,
                "message":format!("{question} Если передумали, скажите «Отмени черновик».")
            }),
            DraftContent::Ready(_) if waiting_for_time => json!({
                "status":"needs_clarification","draft_id":self.id,
                "message":"На какое время назначить проверку? Если передумали, скажите «Отмени черновик»."
            }),
            DraftContent::Ready(proposal) => {
                let summary = proposal.description();
                let edit = if matches!(proposal, Proposal::Cancel { .. }) {
                    ""
                } else {
                    ", «Измени время»"
                };
                json!({"status":"awaiting_confirmation","draft_id":self.id,"summary":summary,
                    "message":format!("{summary} Скажите «Подтверди поручение»{edit} или «Отмени черновик».")})
            }
        }
    }
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Decision {
    Confirm,
    Discard,
    EditTime,
    First,
    Second,
}

enum Outcome {
    Reply(Value),
    Apply(Proposal),
}

fn phrase(text: &str) -> String {
    let normalized = text
        .to_lowercase()
        .replace(|c: char| !c.is_alphanumeric(), " ");
    let mut words = normalized.split_whitespace().peekable();
    if matches!(words.peek(), Some(&("алиса" | "джарвис" | "jarvis"))) {
        words.next();
    }
    if words.peek() == Some(&"автоответчик") {
        words.next();
    }
    words.collect::<Vec<_>>().join(" ")
}

fn decision(text: &str) -> Option<Decision> {
    match text {
        "подтверди поручение" | "подтверждаю поручение" => {
            Some(Decision::Confirm)
        }
        "отмени черновик" => Some(Decision::Discard),
        "измени время" | "измени время черновика" => {
            Some(Decision::EditTime)
        }
        "первое" | "первое поручение" | "выбери первое" => {
            Some(Decision::First)
        }
        "второе" | "второе поручение" | "выбери второе" => {
            Some(Decision::Second)
        }
        _ => None,
    }
}

#[derive(Default)]
pub struct VoiceSession {
    epoch: u64,
    revision: u64,
    drafts: Vec<Draft>,
    last_input: String,
    expires: Option<Instant>,
    waiting_for_time: bool,
}

impl VoiceSession {
    pub fn end(&mut self) {
        self.epoch += 1;
        self.clear();
    }

    fn clear(&mut self) {
        self.revision += 1;
        self.drafts.clear();
        self.last_input.clear();
        self.expires = None;
        self.waiting_for_time = false;
    }

    fn expire(&mut self) {
        if self.expires.is_some_and(|until| until <= Instant::now()) {
            self.clear();
        }
    }

    fn update(&mut self, input: String) {
        self.revision += 1;
        self.last_input = input;
        self.expires = Some(Instant::now() + LIFETIME);
    }

    fn status(&self) -> Value {
        match self.drafts.as_slice() {
            [] => json!({"status":"no_draft","message":NO_DRAFT}),
            [draft] => draft.review(self.waiting_for_time),
            [first, second] => {
                let options = if first.title().to_lowercase() == second.title().to_lowercase() {
                    format!(
                        "Первое поручение. {} Второе поручение. {}",
                        first.choice_description(),
                        second.choice_description()
                    )
                } else {
                    format!(
                        "Первое поручение — «{}». Второе — «{}».",
                        first.title(),
                        second.title()
                    )
                };
                json!({"status":"choose_draft",
                    "message":format!("{options} Какое оставить? Скажите «Первое поручение» или «Второе поручение».")})
            }
            _ => unreachable!("only two choices can be reviewed"),
        }
    }

    fn stage(&mut self, content: DraftContent, input: String) -> Result<Value, &'static str> {
        if self.drafts.len() < 2 && !self.drafts.iter().any(|draft| draft.content == content) {
            self.drafts.push(Draft {
                id: crate::control::token()?,
                content,
            });
            self.update(input);
        }
        Ok(self.status())
    }

    fn revise(
        &mut self,
        id: &str,
        fields: Map<String, Value>,
        input: String,
        policy: crate::policy::Policy,
    ) -> Result<Value, &'static str> {
        if self.drafts.len() != 1 {
            return Ok(self.status());
        }
        let draft = &mut self.drafts[0];
        if draft.id != id {
            return Err("DRAFT_EXPIRED");
        }
        if fields.is_empty() || input == self.last_input {
            return Ok(self.status());
        }
        if self.waiting_for_time && !fields.contains_key("schedule") {
            return Ok(self.status());
        }
        let now = seconds();
        match &mut draft.content {
            DraftContent::Clarify { fields: saved, .. } => {
                let mut merged = saved.clone();
                merged.extend(fields);
                draft.content = prepare_watch(merged, now, policy, true)?;
            }
            DraftContent::Ready(proposal) => proposal.revise(fields, now, policy.timezone)?,
        }
        self.waiting_for_time = false;
        self.update(input);
        Ok(self.status())
    }

    fn act(&mut self, action: Decision, input: String) -> Outcome {
        if self.drafts.is_empty() || input == self.last_input {
            return Outcome::Reply(self.status());
        }
        if self.drafts.len() == 2 {
            if matches!(action, Decision::First | Decision::Second) {
                let discard = usize::from(matches!(action, Decision::First));
                self.drafts.remove(discard);
                self.waiting_for_time = false;
                self.update(input);
            }
            return Outcome::Reply(self.status());
        }
        if action == Decision::Discard {
            self.clear();
            return Outcome::Reply(json!({"status":"discarded","message":"Черновик отменён."}));
        }
        match (action, &self.drafts[0].content) {
            (
                Decision::EditTime,
                DraftContent::Ready(Proposal::Create { .. } | Proposal::Edit { .. }),
            ) => {
                self.waiting_for_time = true;
                self.update(input);
                Outcome::Reply(self.status())
            }
            (Decision::Confirm, DraftContent::Ready(_)) if !self.waiting_for_time => {
                let DraftContent::Ready(proposal) = self.drafts.remove(0).content else {
                    unreachable!()
                };
                self.clear();
                Outcome::Apply(proposal)
            }
            _ => Outcome::Reply(self.status()),
        }
    }
}

impl Store {
    fn apply_proposal(&self, proposal: Proposal, now: i64) -> Result<Value, &'static str> {
        match proposal {
            Proposal::Create { plan } => self.create_task(plan, now, false).map(created_response),
            Proposal::Edit {
                task_id,
                generation,
                plan,
            } => {
                let mut patch = serde_json::to_value(plan).map_err(|_| "INVALID_PLAN")?;
                patch
                    .as_object_mut()
                    .ok_or("INVALID_PLAN")?
                    .remove("schema");
                let task =
                    self.change_task(task_id, generation, Operation::Edit, Some(patch), now)?;
                Ok(json!({"status":"saved","task":task,"message":"Изменение поручения сохранено."}))
            }
            Proposal::Cancel {
                task_id,
                generation,
                ..
            } => {
                let task = self.change_task(task_id, generation, Operation::Cancel, None, now)?;
                Ok(
                    json!({"status":"cancelled","task":task,"message":"Поручение отменено. Записи в ящике сохранены."}),
                )
            }
        }
    }
}

fn voice_error(error: &'static str) -> Value {
    let message = match error {
        "DRAFT_EXPIRED" => NO_DRAFT,
        "VOICE_REQUIRED" => REPEAT_COMMAND,
        "VOICE_KEY_REQUIRED" => {
            "Для голосового подтверждения укажите действующий ключ подключения YaJarvis. Пока поручение можно добавить в панели."
        }
        "INVALID_SCHEDULE" | "INVALID_TIME" | "INVALID_INTERVAL" | "PAST_DUE" => {
            "Уточните новое время проверки."
        }
        "GENERATION_CHANGED" => "Поручение уже изменилось. Назовите его снова.",
        _ => "Поручение не изменилось. Уточните тему и время проверки.",
    };
    json!({"error":error,"message":message})
}

fn draft_error(error: &'static str) -> Value {
    if error == "VOICE_REQUIRED" {
        return json!({"error":error,"message":"Не удалось разобрать поручение. Повторите его голосом."});
    }
    voice_error(error)
}

impl Probe {
    async fn heard_phrase(&self, expected: Option<Decision>) -> Result<String, &'static str> {
        let settings = self
            .state
            .lock()
            .expect("state lock")
            .settings
            .clone()
            .ok_or("VOICE_REQUIRED")?;
        if settings.bridge_token.is_empty() {
            return Err("VOICE_KEY_REQUIRED");
        }
        let http = Http::new().map_err(|_| "VOICE_REQUIRED")?;
        for attempt in 0..3 {
            if Dialog::sample(&*self.host).await != Dialog::Active {
                break;
            }
            let transcript = http
                .user_transcript(settings.port, &settings.bridge_token)
                .await;
            if matches!(
                transcript,
                Err(crate::http::Error::Http(401 | 403) | crate::http::Error::BadToken)
            ) {
                return Err("VOICE_KEY_REQUIRED");
            }
            if let Ok(text) = transcript {
                let input = phrase(&text);
                if !input.is_empty()
                    && decision(&input) == expected
                    && Dialog::sample(&*self.host).await == Dialog::Active
                {
                    return Ok(input);
                }
            }
            if attempt < 2 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        Err("VOICE_REQUIRED")
    }

    pub fn voice_draft_status(&self) -> Value {
        let mut session = self.voice.lock().expect("voice lock");
        session.expire();
        session.status()
    }

    pub async fn voice_watch(&self, args: Value) -> Value {
        let result = async {
            let (previous, fields) = watch_fields(args)?;
            let epoch = self.voice.lock().expect("voice lock").epoch;
            let input = self.heard_phrase(None).await?;
            let policy = self.policy();
            let mut session = self.voice.lock().expect("voice lock");
            session.expire();
            if session.epoch != epoch {
                return Err("DRAFT_EXPIRED");
            }
            let previous = previous.or_else(|| {
                if let [draft] = session.drafts.as_slice()
                    && !fields.contains_key("title")
                    && !fields.contains_key("source")
                {
                    Some(draft.id.clone())
                } else {
                    None
                }
            });
            if let Some(id) = previous {
                session.revise(&id, fields, input, policy)
            } else {
                let content = prepare_watch(fields, seconds(), policy, true)?;
                session.stage(content, input)
            }
        }
        .await;
        result.unwrap_or_else(draft_error)
    }

    pub async fn voice_change(
        &self,
        task_id: i64,
        generation: i64,
        action: Operation,
        patch: Option<Value>,
    ) -> Value {
        let result = async {
            let epoch = self.voice.lock().expect("voice lock").epoch;
            let input = self.heard_phrase(None).await?;
            let task = self
                .database(move |db| db.with_db(|db| editable(db, task_id, generation))?)
                .await?;
            let proposal = if action == Operation::Cancel {
                Proposal::Cancel {
                    task_id,
                    generation,
                    title: task.plan.title,
                }
            } else {
                let mut proposal = Proposal::Edit {
                    task_id,
                    generation,
                    plan: task.plan,
                };
                let patch = patch
                    .and_then(|value| value.as_object().cloned())
                    .ok_or("INVALID_PATCH")?;
                proposal.revise(patch, seconds(), self.policy().timezone)?;
                proposal
            };
            let mut session = self.voice.lock().expect("voice lock");
            session.expire();
            if session.epoch != epoch {
                return Err("DRAFT_EXPIRED");
            }
            session.stage(DraftContent::Ready(proposal), input)
        }
        .await;
        result.unwrap_or_else(draft_error)
    }

    pub async fn voice_decision(&self, args: Value) -> Value {
        let result = async {
            let action = serde_json::from_value::<Decision>(args["action"].clone())
                .map_err(|_| "INVALID_DECISION")?;
            let revision = {
                let mut session = self.voice.lock().expect("voice lock");
                session.expire();
                if session.drafts.is_empty() {
                    return Ok(session.status());
                }
                session.revision
            };
            let input = self.heard_phrase(Some(action)).await?;
            let effect = {
                let mut session = self.voice.lock().expect("voice lock");
                session.expire();
                if session.revision != revision {
                    return Ok(session.status());
                }
                session.act(action, input)
            };
            match effect {
                Outcome::Reply(reply) => Ok(reply),
                Outcome::Apply(proposal) => {
                    let result = self
                        .database(move |db| db.apply_proposal(proposal, seconds()))
                        .await;
                    self.agent_changed.notify_one();
                    result
                }
            }
        }
        .await;
        result.unwrap_or_else(voice_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::fixture::{listen, receive, reply};
    use crate::{Host, Plugin, Response};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    struct VoiceHost {
        talking: AtomicBool,
        results: Mutex<Value>,
    }

    impl Host for VoiceHost {
        fn dialog(&self) -> Response<'_> {
            Box::pin(async { Ok(Value::Bool(self.talking.load(Ordering::Relaxed))) })
        }

        fn plugins(&self) -> Response<'_> {
            Box::pin(async {
                Ok(
                    json!([{"id":"native-search","name":"Fixture search","version":"1.0.0",
                    "tools":[{"name":"native_search"}]}]),
                )
            })
        }

        fn search(&self, id: &str, tool: &str, _args: Value, _timeout: u64) -> Response<'_> {
            assert_eq!((id, tool), ("native-search", "native_search"));
            Box::pin(async {
                Ok(json!({"request_id":"fixture-search","ok":true,"ms":1,
                    "result":{"results":*self.results.lock().unwrap()}}))
            })
        }
    }

    fn request(title: &str) -> Value {
        json!({"intent":"watch","title":title,"source":{"type":"search","kind":"news","query":title}})
    }

    fn content(title: &str) -> DraftContent {
        let (_, fields) = watch_fields(request(title)).unwrap();
        prepare_watch(fields, 100, crate::policy::Policy::default(), true).unwrap()
    }

    fn message(outcome: Outcome) -> Value {
        let Outcome::Reply(reply) = outcome else {
            panic!("expected a reply");
        };
        reply
    }

    #[tokio::test]
    async fn voice_confirmation_reaches_the_inbox_through_scheduled_search() {
        let (listener, port) = listen().await;
        let heard = Arc::new(Mutex::new("Алиса, автоответчик, собирай афишу".to_string()));
        let spoken = heard.clone();
        let accepted = Arc::new(AtomicBool::new(true));
        let authorized = accepted.clone();
        let server = tokio::spawn(async move {
            loop {
                let (socket, request) = receive(&listener).await;
                assert!(request.starts_with("GET /api/ha/status "));
                if !authorized.load(Ordering::Relaxed) {
                    reply(socket, 401, "", "{}").await;
                    continue;
                }
                let body =
                    json!({"ok":true,"talking":true,"last_user_text":*spoken.lock().unwrap()})
                        .to_string();
                reply(socket, 200, "", &body).await;
            }
        });
        let path = std::env::temp_dir().join(format!(
            "agent-voice-{}.db",
            crate::control::token().unwrap()
        ));
        let host = Arc::new(VoiceHost {
            talking: AtomicBool::new(true),
            results: Mutex::new(json!([])),
        });
        let mut probe = Probe::new(
            host.clone(),
            Map::from_iter([
                ("port".into(), json!(port)),
                ("bridge_token".into(), json!("test-token")),
            ]),
        );
        probe.store = Store::new(path.clone()).into();
        let deepseek_reply = json!({"text":"","tool_calls":[{
            "id":"call-1","name":"mailbox_watch","arguments":request("Афиша").to_string()
        }]});
        let call = &deepseek_reply["tool_calls"][0];
        let arguments: Value = serde_json::from_str(call["arguments"].as_str().unwrap()).unwrap();
        let draft = probe
            .request("tool", json!({"name":call["name"],"arguments":arguments}))
            .await
            .unwrap();
        assert_eq!(draft["status"], "awaiting_confirmation");
        assert!(draft.get("code").is_none());
        let confirm = json!({"action":"confirm"});
        accepted.store(false, Ordering::Relaxed);
        assert_eq!(
            probe.task_tool("mailbox_confirm", confirm.clone()).await["error"],
            "VOICE_KEY_REQUIRED"
        );
        accepted.store(true, Ordering::Relaxed);
        assert_eq!(
            probe.task_tool("mailbox_confirm", confirm.clone()).await["error"],
            "VOICE_REQUIRED"
        );
        assert!(probe.store.task_list(0, 5).unwrap().is_empty());
        *heard.lock().unwrap() = "Измени время".into();
        assert_eq!(
            probe
                .task_tool("mailbox_confirm", json!({"action":"edit_time"}))
                .await["status"],
            "needs_clarification"
        );
        *heard.lock().unwrap() = "Подтверди поручение".into();
        assert_eq!(
            probe.task_tool("mailbox_confirm", confirm.clone()).await["status"],
            "needs_clarification"
        );
        *heard.lock().unwrap() = "Каждые два часа".into();
        let edited = probe
            .task_tool(
                "mailbox_watch",
                json!({
                    "intent":"watch","schedule":{"type":"interval","minutes":120}
                }),
            )
            .await;
        assert!(edited["summary"].as_str().unwrap().contains("120"));
        *heard.lock().unwrap() = "Подтверди поручение".into();
        let (first, second) = tokio::join!(
            probe.task_tool("mailbox_confirm", confirm.clone()),
            probe.task_tool("mailbox_confirm", confirm.clone()),
        );
        let (confirmed, duplicate) = if first["status"] == "created" {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(confirmed["status"], "created");
        assert_eq!(duplicate["status"], "no_draft");
        assert_eq!(confirmed["task"]["plan"]["schedule"]["minutes"], 120);
        assert_eq!(
            probe.task_tool("mailbox_confirm", confirm.clone()).await["status"],
            "no_draft"
        );
        assert_eq!(probe.store.task_list(0, 5).unwrap().len(), 1);

        host.talking.store(false, Ordering::Relaxed);
        assert!(!probe.discover_worker().await);
        let task = probe.store.task_list(0, 5).unwrap().remove(0);
        let due = task.next_run_utc.unwrap();
        let baseline_due = task.check_utc.unwrap();
        assert!(baseline_due < due);
        let sample = |name: &str| json!({"title":name,"url":format!("https://example.org/{name}")});
        let first = sample("first");
        let new = sample("new");
        for (tick, results, expected) in [
            (baseline_due, json!([first]), 0),
            (due, json!([first]), 0),
            (due + 1, json!([first, new, new]), 1),
        ] {
            if tick == due {
                assert!(probe.store.claim_due(due - 1).unwrap().is_none());
            }
            if tick > due {
                probe
                    .store
                    .change_task(
                        task.id,
                        task.generation,
                        crate::control::Operation::Check,
                        None,
                        tick,
                    )
                    .unwrap();
            }
            *host.results.lock().unwrap() = results;
            let run = probe.store.claim_due(tick).unwrap().unwrap();
            assert_eq!(run.due, tick);
            assert_eq!(probe.run_search(run).await, Ok(true));
            assert_eq!(probe.store.inbox_count().unwrap(), (expected, expected));
        }
        host.talking.store(true, Ordering::Relaxed);
        let answer = probe
            .request(
                "tool",
                json!({"name":"mailbox_inbox","arguments":{"action":"read_new","explicit":true}}),
            )
            .await
            .unwrap();
        assert_eq!(answer["message"], "Найдена новая публикация.");
        assert_eq!(probe.store.inbox_count().unwrap(), (0, 1));
        let erased = probe
            .request(
                "tool",
                json!({"name":"mailbox_erase","arguments":{"id":answer["id"],"explicit":true}}),
            )
            .await
            .unwrap();
        assert_eq!(erased["erased"], true);
        assert_eq!(probe.store.inbox_count().unwrap(), (0, 0));

        *heard.lock().unwrap() = "Создай поручение про сад".into();
        assert_eq!(
            probe.task_tool("mailbox_watch", request("Сад")).await["status"],
            "awaiting_confirmation"
        );
        probe
            .request("event", json!({"type":"dialog.ended"}))
            .await
            .unwrap();
        *heard.lock().unwrap() = "Подтверди поручение".into();
        assert_eq!(
            probe.task_tool("mailbox_confirm", confirm).await["status"],
            "no_draft"
        );
        assert_eq!(probe.store.task_list(0, 5).unwrap().len(), 1);
        server.abort();
        drop(probe);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn ambiguity_requires_a_choice_and_another_confirmation() {
        let mut session = VoiceSession::default();
        session
            .stage(content("Афиша"), "найди афишу".into())
            .unwrap();
        session
            .stage(content("Посылка"), "следи за посылкой".into())
            .unwrap();
        assert_eq!(
            message(session.act(Decision::Confirm, "подтверди поручение".into()))["status"],
            "choose_draft"
        );
        let selected = message(session.act(Decision::Second, "второе поручение".into()));
        assert_eq!(selected["status"], "awaiting_confirmation");
        assert!(selected["summary"].as_str().unwrap().contains("Посылка"));
        assert_eq!(session.drafts.len(), 1);
        assert!(matches!(
            session.act(Decision::Confirm, "второе поручение".into()),
            Outcome::Reply(_)
        ));
        assert!(
            matches!(session.act(Decision::Confirm, "подтверди поручение".into()),
            Outcome::Apply(Proposal::Create { plan }) if plan.title == "Посылка")
        );
        assert_eq!(session.status()["status"], "no_draft");
    }

    #[test]
    fn discard_clears_clarification_and_expiry_clears_ready_draft() {
        let mut session = VoiceSession::default();
        let (_, fields) = watch_fields(json!({"intent":"watch"})).unwrap();
        let pending = prepare_watch(fields, 100, crate::policy::Policy::default(), true).unwrap();
        assert_eq!(
            session.stage(pending, "создай поручение".into()).unwrap()["status"],
            "needs_clarification"
        );
        assert_eq!(
            message(session.act(Decision::Discard, "отмени черновик".into()))["status"],
            "discarded"
        );
        session
            .stage(content("Афиша"), "найди афишу".into())
            .unwrap();
        session.expires = Some(Instant::now());
        session.expire();
        assert_eq!(session.status()["status"], "no_draft");
        assert!(decision(&phrase("Алиса, не подтверди поручение")).is_none());
        assert!(decision(&phrase("Скажи: подтверди поручение")).is_none());
    }

    #[test]
    fn equal_titles_include_the_two_schedules() {
        let mut session = VoiceSession::default();
        let DraftContent::Ready(Proposal::Create { mut plan }) = content("Афиша") else {
            panic!("expected a plan");
        };
        plan.schedule = crate::plan::Schedule::Interval { minutes: 55 };
        session
            .stage(
                DraftContent::Ready(Proposal::Create { plan: plan.clone() }),
                "первая афиша".into(),
            )
            .unwrap();
        plan.schedule = crate::plan::Schedule::Interval { minutes: 125 };
        let options = session
            .stage(
                DraftContent::Ready(Proposal::Create { plan }),
                "вторая афиша".into(),
            )
            .unwrap();
        let text = options["message"].as_str().unwrap();
        assert!(text.contains("55 мин.") && text.contains("125 мин."));
    }
}
