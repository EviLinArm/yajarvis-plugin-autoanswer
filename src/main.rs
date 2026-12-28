mod agent;
mod assistant;
mod brain;
mod confirmation;
mod control;
mod http;
mod led;
mod mailbox;
mod metrics;
mod monitor;
mod observation;
mod plan;
mod policy;
mod repository;
mod schedule;
mod search;
mod storage;

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use jarvis_plugin_sdk::{Map, Plugin, Response, Value, json, process};
use tokio::task::JoinHandle;

const PING: &str = "mailbox_probe_ping";
const ECHO: &str = "mailbox_probe_echo";
const SCHEDULE_DELAY: Duration = Duration::from_secs(10);
const RESTART_DELAY: Duration = Duration::from_secs(20);

trait Host: Send + Sync {
    fn dialog(&self) -> Response<'_>;
    fn plugins(&self) -> Response<'_>;
    fn search(&self, _id: &str, _tool: &str, _args: Value, _timeout: u64) -> Response<'_> {
        Box::pin(async { Err("UNAVAILABLE".into()) })
    }
}

impl Host for process::HostLink {
    fn dialog(&self) -> Response<'_> {
        Box::pin(self.call("dialog.active", Value::Null, Duration::from_secs(2)))
    }

    fn plugins(&self) -> Response<'_> {
        Box::pin(process::HostLink::plugins(self))
    }

    fn search(&self, id: &str, tool: &str, args: Value, timeout: u64) -> Response<'_> {
        let (id, tool) = (id.to_owned(), tool.to_owned());
        Box::pin(async move { self.call_plugin(&id, &tool, args, timeout).await })
    }
}

#[derive(Clone, PartialEq)]
struct Settings {
    port: u16,
    bridge_token: String,
    expected_profile: String,
    allow_model: bool,
    subscription_confirmed: bool,
    model_budget: u32,
    unread_light: bool,
    light_repeat: Duration,
    policy: policy::Policy,
}

impl Settings {
    fn read(raw: Map<String, Value>) -> Option<Self> {
        fn setting_text(raw: &Map<String, Value>, key: &str) -> Option<String> {
            match raw.get(key) {
                None | Some(Value::Null) => Some(String::new()),
                Some(value) => Some(value.as_str()?.trim().to_owned()),
            }
        }

        let port = match raw.get("port") {
            None => 8080,
            Some(value) => u16::try_from(value.as_u64()?).ok().filter(|p| *p != 0)?,
        };
        Some(Self {
            port,
            bridge_token: setting_text(&raw, "bridge_token")?,
            expected_profile: setting_text(&raw, "expected_profile")?,
            allow_model: match raw.get("allow_model") {
                None => false,
                Some(value) => value.as_bool()?,
            },
            subscription_confirmed: match raw.get("subscription_confirmed") {
                None => false,
                Some(value) => value.as_bool()?,
            },
            model_budget: match raw.get("model_budget") {
                None => 0,
                Some(value) => u32::try_from(value.as_u64()?)
                    .ok()
                    .filter(|value| *value <= 100)?,
            },
            unread_light: raw
                .get("unread_light")
                .map_or(Some(false), Value::as_bool)?,
            light_repeat: led::repeat(raw.get("unread_light_repeat"))?,
            policy: policy::Policy::read(&raw)?,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialog {
    Inactive,
    Active,
    Unknown,
}

impl Dialog {
    async fn sample(host: &dyn Host) -> Self {
        match host.dialog().await {
            Ok(Value::Bool(false)) => Self::Inactive,
            Ok(Value::Bool(true)) => Self::Active,
            _ => Self::Unknown,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Inactive => "false",
            Self::Active => "true",
            Self::Unknown => "UNKNOWN",
        }
    }
}

async fn await_idle(host: &dyn Host, interval: Duration, limit: Duration) -> Result<(), Dialog> {
    let mut previous = Dialog::Unknown;
    tokio::time::timeout(limit, async {
        loop {
            let sample = Dialog::sample(host).await;
            if previous == Dialog::Inactive && sample == Dialog::Inactive {
                return;
            }
            previous = sample;
            tokio::time::sleep(interval).await;
        }
    })
    .await
    .map_err(|_| previous)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Discover,
    Native,
    Internet,
    Brain,
    Combined,
    Storage,
    Replay,
    Schedule,
}

impl Action {
    fn from_key(key: &str) -> Option<Self> {
        match key {
            "discover" => Some(Self::Discover),
            "native" => Some(Self::Native),
            "internet" => Some(Self::Internet),
            "brain" => Some(Self::Brain),
            "combined" => Some(Self::Combined),
            "storage" => Some(Self::Storage),
            "replay" => Some(Self::Replay),
            _ => None,
        }
    }

    fn delay(self) -> Duration {
        match self {
            Self::Brain | Self::Combined => Duration::from_secs(30),
            _ => Duration::ZERO,
        }
    }
}

struct Echo {
    code: u16,
    mark: u16,
    seen: bool,
}

impl Echo {
    fn new() -> Result<Self, &'static str> {
        let mut bytes = [0; 4];
        getrandom::fill(&mut bytes).map_err(|_| "RANDOM_FAILURE")?;
        let code = 1000 + u16::from_le_bytes([bytes[0], bytes[1]]) % 9000;
        let mark =
            1000 + (code - 1000 + 1 + u16::from_le_bytes([bytes[2], bytes[3]]) % 8999) % 9000;
        Ok(Self {
            code,
            mark,
            seen: false,
        })
    }
}

struct Run {
    id: String,
    action: Action,
    task: JoinHandle<()>,
    started: Instant,
    submitted: bool,
    committing: bool,
    echo: Option<Echo>,
}

struct State {
    route: brain::Route,
    search_ok: [bool; 2],
    settings: Option<Settings>,
    run: Option<Run>,
    next: u64,
    stopped: bool,
    last: String,
}

impl State {
    fn has_run(&self, id: &str) -> bool {
        self.run.as_ref().is_some_and(|run| run.id == id)
    }

    fn cancel(&mut self, reason: &str) {
        if self.run.as_ref().is_some_and(|run| run.committing) {
            return;
        }
        if let Some(run) = self.run.take() {
            run.task.abort();
            let outcome = if run.submitted {
                "POST_OUTCOME_UNKNOWN"
            } else {
                reason
            };
            self.last = format!("{} {outcome}", run.id);
            eprintln!(
                "agent-probe unix={} run={} stage={outcome} ms={}",
                unix_ms(),
                run.id,
                run.started.elapsed().as_millis()
            );
        }
    }
}

#[derive(Clone)]
struct Probe {
    state: Arc<Mutex<State>>,
    voice: Arc<Mutex<confirmation::VoiceSession>>,
    station_timezone: chrono_tz::Tz,
    host: Arc<dyn Host>,
    store: Arc<storage::Store>,
    agent_changed: Arc<tokio::sync::Notify>,
    agent_worker: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    led_worker: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    led: Arc<led::Led>,
    network_worker: Arc<tokio::sync::Mutex<()>>,
    metrics: Arc<metrics::Metrics>,
}

impl Probe {
    #[cfg(test)]
    fn new(host: Arc<dyn Host>, settings: Map<String, Value>) -> Self {
        Self::with_station_timezone(host, settings, policy::Policy::default().timezone)
    }

    fn with_station_timezone(
        host: Arc<dyn Host>,
        settings: Map<String, Value>,
        station_timezone: chrono_tz::Tz,
    ) -> Self {
        Self {
            host,
            station_timezone,
            voice: Arc::default(),
            store: Arc::new(storage::Store::new("probe.sqlite3".into())),
            agent_changed: Arc::default(),
            agent_worker: Arc::default(),
            led_worker: Arc::default(),
            led: Arc::default(),
            network_worker: Arc::default(),
            metrics: Arc::default(),
            state: Arc::new(Mutex::new(State {
                route: brain::Route::default(),
                search_ok: [false; 2],
                settings: Self::read_settings(settings, station_timezone),
                run: None,
                next: 0,
                stopped: false,
                last: "IDLE".into(),
            })),
        }
    }

    fn read_settings(
        mut settings: Map<String, Value>,
        station_timezone: chrono_tz::Tz,
    ) -> Option<Settings> {
        settings
            .entry("timezone")
            .or_insert_with(|| json!(station_timezone.name()));
        Settings::read(settings)
    }

    fn start(&self, action: Action) -> String {
        let mut state = self.state.lock().expect("state lock");
        if state.stopped {
            return "STOPPED".into();
        }
        if let Some(run) = &state.run {
            return format!("BUSY {}", run.id);
        }
        let Some(settings) = state.settings.clone() else {
            return "INVALID_SETTINGS".into();
        };
        state.next += 1;
        let queued_ms = unix_ms();
        let id = format!("{queued_ms}-{}", state.next);
        let started = Instant::now();
        let delay = action.delay();
        let deadline = tokio::time::Instant::now() + delay;
        let receipt = format!("Поставлено в очередь {id}");
        state.last = format!("QUEUED {id} {action:?}");
        eprintln!("agent-probe unix={queued_ms} run={id} stage=QUEUED action={action:?}");
        let probe = self.clone();
        let worker_id = id.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let outcome = probe.work(&worker_id, action, settings).await;
            probe.finish(&worker_id, &outcome);
        });
        state.run = Some(Run {
            id: id.clone(),
            action,
            task,
            started,
            submitted: false,
            committing: false,
            echo: None,
        });
        receipt
    }

    async fn work(&self, id: &str, action: Action, settings: Settings) -> String {
        if matches!(action, Action::Storage | Action::Replay) {
            return self
                .inspect_store(id, action)
                .await
                .unwrap_or_else(|e| e.into());
        }
        let _network = self.network_worker.lock().await;
        let _measurement = self.metrics.enter();
        if let Err(last) = await_idle(
            &*self.host,
            Duration::from_secs(2),
            Duration::from_secs(120),
        )
        .await
        {
            return format!("DIALOG_UNVERIFIED dialog_last={}", last.label());
        }
        if let Some(engine) = match action {
            Action::Native => Some(search::Engine::Native),
            Action::Internet => Some(search::Engine::Internet),
            _ => None,
        } {
            let result = self.search_run(id, engine).await;
            let dialog = Dialog::sample(&*self.host).await;
            return format!(
                "{result} dialog_before=false dialog_after={}",
                dialog.label()
            );
        }
        let client = match http::Http::new() {
            Ok(client) => client,
            Err(error) => return error.to_string(),
        };
        match action {
            Action::Discover => {
                let list = self.host.plugins().await.ok().filter(Value::is_array);
                let directory = list
                    .as_ref()
                    .map(search::directory_summary)
                    .unwrap_or_else(|| "PLUGINS_RPC_UNAVAILABLE".into());
                let outcome = self
                    .discover_http(id, &settings, &client)
                    .await
                    .unwrap_or_else(|e| e);
                format!("{outcome} dialog_before=false {directory}")
            }
            Action::Brain => self
                .model(id, &settings, &client, 0)
                .await
                .unwrap_or_else(|e| e),
            Action::Combined => self
                .combined(id, &settings, &client)
                .await
                .unwrap_or_else(|e| e),
            _ => unreachable!("handled local and search actions"),
        }
    }

    async fn combined(
        &self,
        id: &str,
        settings: &Settings,
        client: &http::Http,
    ) -> Result<String, String> {
        self.approved_route(settings)?;
        let engine = {
            let state = self.state.lock().expect("state lock");
            search::Engine::ALL
                .into_iter()
                .find(|engine| state.search_ok[*engine as usize])
                .ok_or("SEARCH_CONTROL_REQUIRED")?
        };
        let store = self.store.clone();
        if tokio::task::spawn_blocking(move || store.existing(engine))
            .await
            .map_err(|_| "DB_TASK")??
        {
            return Ok(format!("ALREADY_STORED key={}", storage::event_key(engine)));
        }

        let search = self.search_run(id, engine).await;
        let Some(count) = search.count() else {
            return Err(search.to_string());
        };
        if let Err(last) = await_idle(
            &*self.host,
            Duration::from_secs(2),
            Duration::from_secs(120),
        )
        .await
        {
            return Err(format!(
                "{search} DIALOG_UNVERIFIED dialog_last={}",
                last.label()
            ));
        }
        let model = self
            .model(id, settings, client, count)
            .await
            .map_err(|error| format!("{search} {error}"))?;
        let probe = self.clone();
        let id = id.to_owned();
        let (inserted, summary) = tokio::task::spawn_blocking(move || {
            let inserted = probe.store.put(engine, count, || probe.claim_commit(&id))?;
            Ok::<_, &'static str>((inserted, probe.store.summary()?))
        })
        .await
        .map_err(|_| "DB_TASK")?
        .map_err(|e| format!("{search} {model} {e}"))?;
        Ok(format!(
            "{search} {model} DB_OK inserted={inserted} key={} {summary}",
            storage::event_key(engine)
        ))
    }

    async fn inspect_store(&self, id: &str, action: Action) -> Result<String, &'static str> {
        let probe = self.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || match action {
            Action::Replay => {
                let summary = probe.store.replay(|| probe.claim_commit(&id))?;
                Ok(format!("REPLAY_OK inserted=0 {summary}"))
            }
            Action::Storage => Ok(format!("DB_OK {}", probe.store.summary()?)),
            _ => unreachable!("not a local storage action"),
        })
        .await
        .map_err(|_| "DB_TASK")?
    }

    fn claim_commit(&self, id: &str) -> bool {
        let mut state = self.state.lock().expect("state lock");
        if state.stopped {
            return false;
        }
        if let Some(run) = state.run.as_mut().filter(|run| run.id == id) {
            run.committing = true;
            state.last = format!("{id} COMMITTING");
            true
        } else {
            false
        }
    }

    async fn search_run(&self, id: &str, engine: search::Engine) -> search::Search {
        {
            let mut state = self.state.lock().expect("state lock");
            if state.has_run(id) {
                state.last = format!("{id} SEARCH {} dialog_before=false", engine.id());
            }
        }
        let started = Instant::now();
        let result = search::execute(&*self.host, engine).await;
        self.metrics.search(started.elapsed());
        let mut state = self.state.lock().expect("state lock");
        if state.has_run(id) {
            state.search_ok[engine as usize] = result.count().is_some();
        }
        result
    }

    fn finish(&self, id: &str, outcome: &str) {
        let mut state = self.state.lock().expect("state lock");
        if state.has_run(id) {
            let run = state.run.take().expect("matching run");
            state.last = format!("{id} {outcome} ms={}", run.started.elapsed().as_millis());
            eprintln!("agent-probe unix={} run={}", unix_ms(), state.last);
        }
    }

    fn tool(&self, params: Value) -> Result<Value, String> {
        let code = parse_code(&params["arguments"]["code"]).ok_or("INVALID_CODE")?;
        match params["name"].as_str() {
            Some(PING) => {
                eprintln!(
                    "agent-probe unix={} tool={PING} code={code:04} result=PONG-{code:04}",
                    unix_ms()
                );
                Ok(json!(format!("PONG-{code:04}")))
            }
            Some(ECHO) => {
                let mut state = self.state.lock().expect("state lock");
                let run = state
                    .run
                    .as_mut()
                    .filter(|r| r.submitted && matches!(r.action, Action::Brain | Action::Combined))
                    .ok_or("NO_ACTIVE_ECHO")?;
                let echo = run
                    .echo
                    .as_mut()
                    .filter(|echo| echo.code == code)
                    .ok_or("INVALID_CODE")?;
                echo.seen = true;
                let mark = format!("MARK-{}", echo.mark);
                eprintln!(
                    "agent-probe unix={} run={} tool={ECHO} code={code} mark={mark} ms={}",
                    unix_ms(),
                    run.id,
                    run.started.elapsed().as_millis()
                );
                Ok(json!(mark))
            }
            _ => Err("UNKNOWN_TOOL".into()),
        }
    }
}

impl Plugin for Probe {
    fn tools(&self) -> Vec<Value> {
        [
            (PING, "Контроль автоответчика. Подтверди переданный четырёхзначный код."),
            (ECHO, "Эхо внутренней диагностики автоответчика. Только по запросу с тестовым кодом."),
        ].into_iter().map(|(name, description)| json!({
            "type": "function", "name": name, "description": description,
            "parameters": {"type": "object", "properties": {"code": {"type": "string"}}, "required": ["code"]}
        })).chain(control::tools()).chain(mailbox::tools()).collect()
    }

    fn configure(&self, raw: Map<String, Value>) {
        let mut state = self.state.lock().expect("state lock");
        let preserve_password = raw
            .get("bridge_token")
            .is_none_or(|v| v.as_str().is_some_and(|s| s.trim().is_empty()));
        let Some(next) = Self::read_settings(raw, self.station_timezone) else {
            state.last =
                "Некорректные настройки. Проверьте время, диапазоны и часовой пояс.".into();
            return;
        };
        let mut settings = Some(next);
        if preserve_password && let (Some(old), Some(next)) = (&state.settings, &mut settings) {
            next.bridge_token.clone_from(&old.bridge_token);
        }
        if !state.stopped && state.settings != settings {
            if !state
                .run
                .as_ref()
                .is_some_and(|run| run.action == Action::Schedule)
            {
                state.cancel("CONFIG_CHANGED");
            }
            state
                .route
                .settings_changed(settings.as_ref().map(|s| s.port));
            state.settings = settings;
            self.agent_changed.notify_one();
            self.led.changed.notify_one();
        }
    }

    fn stop(&self) {
        self.voice.lock().expect("voice lock").end();
        if let Some(worker) = self.led_worker.lock().expect("led lock").take() {
            worker.abort();
        }
        if let Some(worker) = self.agent_worker.lock().expect("agent lock").take() {
            worker.abort();
        }
        let mut state = self.state.lock().expect("state lock");
        state.stopped = true;
        let reason = if state
            .run
            .as_ref()
            .is_some_and(|run| run.action == Action::Schedule)
        {
            "SCHEDULE_PAUSED"
        } else {
            "STOPPED"
        };
        state.cancel(reason);
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        if method == "event" && params["type"] == "dialog.ended" {
            self.voice.lock().expect("voice lock").end();
            return Box::pin(async { Ok(Value::Null) });
        }
        if method == "tool" {
            if matches!(
                params["name"].as_str(),
                Some(
                    "mailbox_watch"
                        | "mailbox_tasks"
                        | "mailbox_control"
                        | "mailbox_confirm"
                        | "mailbox_help"
                )
            ) {
                return Box::pin(async move {
                    let name = params["name"].as_str().unwrap_or_default();
                    Ok(self.task_tool(name, params["arguments"].clone()).await)
                });
            }
            if matches!(
                params["name"].as_str(),
                Some("mailbox_inbox" | "mailbox_erase")
            ) {
                return Box::pin(async move {
                    let name = params["name"].as_str().unwrap_or_default();
                    Ok(self.mailbox_tool(name, params["arguments"].clone()).await)
                });
            }
            let result = self.tool(params);
            return Box::pin(async { result });
        }
        if method != "panel.action" {
            return Box::pin(async { Ok(Value::Null) });
        }
        Box::pin(async move {
            let mut key = params["action"].as_str().unwrap_or("");
            if key == "discover" {
                return Ok(json!({"message":self.connection_card().await}));
            }
            if key == "agent-inbox" {
                return Ok(self.inbox_card(params).await);
            }
            if key == "agent-cleanup" {
                return Ok(self.cleanup_card(params).await);
            }
            if key == "agent-inbox-fixture" {
                if params["step"] != "fixture-op" {
                    return Ok(control::prompt(
                        "fixture-op",
                        "Тестовые записи".into(),
                        vec![
                            control::choice("seed", "Создать записи"),
                            control::choice("clear", "Удалить тестовые записи"),
                        ],
                    ));
                }
                let clear = match params["value"].as_str() {
                    Some("clear") => true,
                    Some("seed") => false,
                    _ => return Ok(json!({"message":"Выберите действие"})),
                };
                let result = self
                    .database(move |db| db.fixture_inbox(clear, plan::seconds()))
                    .await;
                if result.as_ref().is_ok_and(|count| *count > 0) {
                    self.led.changed.notify_one();
                }
                return Ok(
                    json!({"message":result.map_or_else(str::to_owned,|count| format!("Тестовых записей обработано: {count}"))}),
                );
            }
            if key == "agent-diagnostics" {
                if params["step"] == "diagnostic" && params["value"] == "led" {
                    return Ok(json!({"message":self.queue_light_test()}));
                }
                let options = [
                    ("native", "Поиск Native"),
                    ("internet", "Поиск Internet"),
                    ("combined", "Вся цепочка"),
                    ("storage", "SQLite"),
                    ("replay", "Повтор записи"),
                    ("led", "Проверить красный сигнал Лайт 1"),
                ];
                if params["step"] != "diagnostic" {
                    return Ok(control::prompt(
                        "diagnostic",
                        "Выберите проверку".into(),
                        options
                            .iter()
                            .map(|(value, label)| control::choice(*value, *label))
                            .collect(),
                    ));
                }
                key = options
                    .iter()
                    .find_map(|(value, _)| (params["value"] == *value).then_some(*value))
                    .unwrap_or("");
            }
            if key == "agent-manage" {
                return Ok(self.manage_card(params).await);
            }
            if key == "agent-new" {
                if params["step"] != "topic" {
                    return Ok(
                        json!({"prompt":{"type":"text","step":"topic","label":"За какой темой следить? Например, бесплатные мероприятия во Владивостоке."}}),
                    );
                }
                let topic = params["value"].as_str().unwrap_or_default();
                let reply = self
                    .panel_watch(json!({"intent":"watch","title":topic,
                    "source":{"type":"search","query":topic,"kind":"news"}}))
                    .await;
                let message = if reply["status"] == "created" {
                    let minutes = self.policy().minutes;
                    format!(
                        "Поручение добавлено. Когда поиск будет доступен, колонка сначала запомнит уже найденное. Затем она будет проверять тему каждые {minutes} мин. Новые публикации появятся в ящике."
                    )
                } else if reply["status"] == "existing" {
                    "Такое поручение уже есть. Откройте «Мои поручения».".into()
                } else if reply["status"] == "use_edit" {
                    control::panel_error("TOPIC_CONFLICT").into()
                } else {
                    reply["question"]
                        .as_str()
                        .unwrap_or_else(|| {
                            control::panel_error(reply["error"].as_str().unwrap_or("INVALID_PLAN"))
                        })
                        .into()
                };
                return Ok(json!({"message": message}));
            }
            let message = match key {
                "agent-test" => self.create_fixture().await.unwrap_or_else(str::to_owned),
                "agent-status" => self.agent_status().await.unwrap_or_else(str::to_owned),
                "agent-usage" => format!(
                    "{}\nИндикатор {}",
                    self.usage_card().await.unwrap_or_else(str::to_owned),
                    self.led.status()
                ),
                "agent-cancel" => {
                    let result = self.database(storage::Store::cancel_fixture).await;
                    self.agent_changed.notify_one();
                    result
                        .map(|changed| {
                            if changed {
                                "Тест отменён"
                            } else {
                                "Нет теста"
                            }
                        })
                        .unwrap_or_else(|e| e)
                        .into()
                }
                "status" => {
                    let dialog = Dialog::sample(&*self.host).await;
                    let rss = rss_kib().map_or_else(|| "n/a".into(), |rss| rss.to_string());
                    let state = self.state.lock().expect("state lock");
                    format!(
                        "{} · dialog.active={} rss_kib={rss}",
                        state.last,
                        dialog.label()
                    )
                }
                "cancel" => self.cancel_request().await,
                "schedule" => {
                    self.schedule_request(storage::SCHEDULED_EVENT_KEY, SCHEDULE_DELAY)
                        .await
                }
                "schedule-restart" => {
                    self.schedule_request(storage::RESTART_EVENT_KEY, RESTART_DELAY)
                        .await
                }
                _ => Action::from_key(key)
                    .map_or_else(|| "UNKNOWN_ACTION".into(), |action| self.start(action)),
            };
            Ok(json!({"message": message.chars().take(500).collect::<String>()}))
        })
    }
}

fn unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        line.strip_prefix("VmRSS:")?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

fn parse_code(value: &Value) -> Option<u16> {
    let code = match value {
        Value::String(text) if text.len() == 4 && text.bytes().all(|c| c.is_ascii_digit()) => {
            text.parse().ok()?
        }
        Value::Number(value) => u16::try_from(value.as_u64()?).ok()?,
        _ => return None,
    };
    (code <= 9999).then_some(code)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    process::serve_rpc(|init, host| {
        let timezone = init.info["timezone"]
            .as_str()
            .and_then(|name| name.parse().ok())
            .unwrap_or(chrono_tz::UTC);
        let probe = Probe::with_station_timezone(Arc::new(host), init.settings, timezone);
        if let Err(error) = probe.restore_schedule() {
            let status = format!("SCHEDULE_RESTORE_FAILED {error}");
            eprintln!("agent-probe unix={} {status}", unix_ms());
            probe.state.lock().expect("state lock").last = status;
        }
        *probe.agent_worker.lock().expect("agent lock") = Some(probe.start_worker());
        *probe.led_worker.lock().expect("led lock") = Some(probe.start_light_worker());
        Ok(Box::new(probe))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FakeHost {
        value: Value,
        calls: AtomicUsize,
    }

    impl Host for FakeHost {
        fn dialog(&self) -> Response<'_> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(self.value.clone()) })
        }
        fn plugins(&self) -> Response<'_> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(json!([])) })
        }
    }

    struct CatalogHost(Mutex<Value>);

    impl Host for CatalogHost {
        fn dialog(&self) -> Response<'_> {
            Box::pin(async { Ok(Value::Bool(false)) })
        }

        fn plugins(&self) -> Response<'_> {
            Box::pin(async { Ok(self.0.lock().unwrap().clone()) })
        }
    }

    #[tokio::test]
    async fn owner_panel_works_without_a_model_and_notices_a_new_search_plugin() {
        let (listener, port) = http::fixture::listen().await;
        let core = tokio::spawn(async move {
            let (socket, request) = http::fixture::receive(&listener).await;
            assert!(request.starts_with("GET /healthz "));
            http::fixture::reply(
                socket,
                200,
                "",
                r#"{"ready":true,"version":"0.11.8","boot_id":"test"}"#,
            )
            .await;
        });
        let path =
            std::env::temp_dir().join(format!("agent-panel-{}.db", control::token().unwrap()));
        let host = Arc::new(CatalogHost(Mutex::new(json!([]))));
        let mut probe = Probe::new(
            host.clone(),
            Map::from_iter([
                ("port".into(), json!(port)),
                ("search_engine".into(), json!("native-search")),
            ]),
        );
        probe.store = storage::Store::new(path.clone()).into();
        let action = |name: &str, step: &str, value: &str| {
            probe.request(
                "panel.action",
                json!({"action":name,"step":step,"value":value}),
            )
        };
        let help = action("discover", "", "").await.unwrap();
        assert!(
            help["message"]
                .as_str()
                .unwrap()
                .contains("Поиск пока недоступен")
        );
        assert!(
            help["message"]
                .as_str()
                .unwrap()
                .contains("голосового подтверждения")
        );
        core.await.unwrap();
        assert!(
            action("agent-inbox", "", "").await.unwrap()["message"]
                .as_str()
                .unwrap()
                .contains("Новых записей: 0")
        );
        assert!(
            action("agent-new", "topic", "Афиша").await.unwrap()["message"]
                .as_str()
                .unwrap()
                .contains("Поручение добавлено")
        );
        assert!(probe.discover_worker().await);
        assert_eq!(
            probe.store.task_list(0, 5).unwrap()[0].source_state,
            "waiting_executor"
        );
        *host.0.lock().unwrap() = json!([{"id":"internet-search","version":"1.0.0",
            "tools":[{"name":"internet_search"}]}]);
        assert!(!probe.discover_worker().await);
        assert_eq!(
            probe.store.task_list(0, 5).unwrap()[0].source_state,
            "ready"
        );
        let plan = serde_json::from_value(json!({"schema":1,"title":"Рынок","source":{"type":"search","kind":"web","query":"рынок"},
            "trigger":{"type":"digest"},"delivery":"inbox",
            "schedule":{"type":"weekly","local_time":"09:00","timezone":"Asia/Vladivostok","weekdays":[2,4]}})).unwrap();
        probe
            .store
            .create_task(plan, plan::seconds(), false)
            .unwrap();
        let edit = action("agent-manage", "task-op", "2-1:edit").await.unwrap();
        assert!(edit["prompt"]["label"].as_str().unwrap().contains("09:30"));
        let saved = action("agent-manage", "edit-2-1", "11:45").await.unwrap();
        assert!(
            saved["message"]
                .as_str()
                .unwrap()
                .contains("Расписание обновлено")
        );
        let task = probe.store.task_list(0, 5).unwrap().remove(1);
        assert_eq!(
            serde_json::to_value(task.plan.schedule).unwrap(),
            json!({"type":"weekly","local_time":"11:45","timezone":"Asia/Vladivostok","weekdays":[2,4]})
        );
        action("agent-manage", "task-op", "2-2:pause")
            .await
            .unwrap();
        let paused = action("agent-manage", "task", "2-3").await.unwrap();
        assert!(paused["message"].as_str().unwrap().contains("На паузе"));
        let options = paused["prompt"]["options"].as_array().unwrap();
        assert!(
            options
                .iter()
                .any(|option| option["label"] == "Возобновить проверки")
        );
        assert!(
            !options
                .iter()
                .any(|option| option["label"] == "Проверить сейчас")
        );

        probe.store.fixture_inbox(false, 100).unwrap();
        let cleanup = action("agent-inbox", "inbox-menu", "cleanup")
            .await
            .unwrap();
        assert_eq!(cleanup["prompt"]["options"][0]["label"], "Оставить записи");
        let step = cleanup["prompt"]["step"].as_str().unwrap();
        action("agent-inbox", step, "erase").await.unwrap();
        assert_eq!(probe.store.inbox_count().unwrap(), (2, 2));
        drop(probe);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn schedule_timezone_defaults_to_the_station_and_survives_a_settings_update() {
        let host = Arc::new(FakeHost {
            value: Value::Null,
            calls: 0.into(),
        });
        let probe = Probe::with_station_timezone(host, Map::new(), chrono_tz::Europe::Berlin);
        assert_eq!(probe.policy().timezone, chrono_tz::Europe::Berlin);
        probe.configure(Map::from_iter([("default_minutes".into(), json!(45))]));
        assert_eq!(probe.policy().timezone, chrono_tz::Europe::Berlin);
        probe.configure(Map::from_iter([("timezone".into(), json!("Asia/Tokyo"))]));
        assert_eq!(probe.policy().timezone, chrono_tz::Asia::Tokyo);
    }

    #[test]
    fn settings_update_preserves_password_and_rejects_the_entire_invalid_form() {
        let host = Arc::new(FakeHost {
            value: Value::Null,
            calls: 0.into(),
        });
        let values = json!({"bridge_token":"synthetic_test_value","default_minutes":180});
        let probe = Probe::new(host, values.as_object().unwrap().clone());
        let values = json!({"bridge_token":"","default_minutes":60});
        probe.configure(values.as_object().unwrap().clone());
        assert_eq!(probe.policy().minutes, 60);
        assert_eq!(
            probe
                .state
                .lock()
                .unwrap()
                .settings
                .as_ref()
                .unwrap()
                .bridge_token,
            "synthetic_test_value"
        );
        let invalid =
            json!({"bridge_token":"different","default_minutes":30,"timezone":"Invalid/Zone"});
        probe.configure(invalid.as_object().unwrap().clone());
        assert_eq!(probe.policy().minutes, 60);
        assert_eq!(
            probe
                .state
                .lock()
                .unwrap()
                .settings
                .as_ref()
                .unwrap()
                .bridge_token,
            "synthetic_test_value"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pending_schedule_survives_stop_and_executes_once_after_restore() {
        let dir = std::env::temp_dir().join(format!(
            "agent-probe-schedule-{}-{}",
            std::process::id(),
            unix_ms()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("probe.sqlite3");
        let host = Arc::new(FakeHost {
            value: Value::Null,
            calls: 0.into(),
        });
        let mut probe = Probe::new(host.clone(), Map::new());
        probe.store = Arc::new(storage::Store::new(path.clone()));

        let action = json!({"action": "schedule-restart"});
        let queued = probe.request("panel.action", action.clone()).await.unwrap();
        assert!(queued["message"].as_str().unwrap().contains("due_unix_ms="));
        let busy = probe.request("panel.action", action.clone()).await.unwrap();
        assert!(busy["message"].as_str().unwrap().starts_with("BUSY"));
        assert_eq!(probe.store.summary().unwrap().total, 0);
        let cancelled = probe
            .request("panel.action", json!({"action": "cancel"}))
            .await
            .unwrap();
        assert!(
            cancelled["message"]
                .as_str()
                .unwrap()
                .ends_with("CANCELLED")
        );
        probe.restore_schedule().unwrap();
        assert!(probe.state.lock().unwrap().run.is_none());

        let queued = probe.request("panel.action", action).await.unwrap();
        let receipt = queued["message"]
            .as_str()
            .unwrap()
            .strip_prefix("Поставлено в очередь ")
            .unwrap();
        let (id, timing) = receipt.split_once(' ').unwrap();
        let due = timing.split_whitespace().next().unwrap();
        probe.stop();
        assert_eq!(probe.store.summary().unwrap().total, 0);
        drop(probe);

        let mut probe = Probe::new(host.clone(), Map::new());
        probe.store = Arc::new(storage::Store::new(path.clone()));
        probe.restore_schedule().unwrap();
        {
            let state = probe.state.lock().unwrap();
            assert_eq!(state.run.as_ref().unwrap().id, id);
            assert!(state.last.contains(due));
            assert!(state.last.contains("restored=true"));
        }
        tokio::time::sleep(RESTART_DELAY - Duration::from_secs(2)).await;
        assert_eq!(probe.store.summary().unwrap().total, 0);
        tokio::time::sleep(Duration::from_secs(3)).await;
        tokio::time::resume();
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                {
                    let state = probe.state.lock().unwrap();
                    if state.run.is_none() {
                        break state.last.clone();
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(result.contains("SCHEDULE_OK inserted=1"), "{result}");
        assert!(result.contains("restart_rows=1"), "{result}");
        assert!(result.contains("restored=true"), "{result}");
        assert_eq!(host.calls.load(Ordering::Relaxed), 0);
        probe.stop();
        drop(probe);

        let mut final_process = Probe::new(host, Map::new());
        final_process.store = Arc::new(storage::Store::new(path.clone()));
        final_process.restore_schedule().unwrap();
        assert!(final_process.state.lock().unwrap().run.is_none());
        assert_eq!(final_process.store.summary().unwrap().total, 1);
        assert_eq!(final_process.store.summary().unwrap().restarted, 1);
        drop(final_process);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }

    #[tokio::test]
    async fn start_and_ping_are_idle_until_explicit_action() {
        let host = Arc::new(FakeHost {
            value: json!(false),
            calls: 0.into(),
        });
        let probe = Probe::new(host.clone(), Map::new());
        assert_eq!(
            probe.tool(json!({"name": PING, "arguments": {"code": 4821}})),
            Ok(json!("PONG-4821"))
        );
        assert_eq!(
            probe.tool(json!({"name": PING, "arguments": {"code": 21}})),
            Ok(json!("PONG-0021"))
        );
        assert!(
            probe
                .tool(json!({"name": PING, "arguments": {"code": "482x"}}))
                .is_err()
        );
        assert_eq!(host.calls.load(Ordering::Relaxed), 0);
        assert!(probe.start(Action::Brain).contains("очередь"));
        assert!(probe.start(Action::Brain).starts_with("BUSY"));
        probe.stop();
        probe.stop();
        assert_eq!(probe.start(Action::Brain), "STOPPED");
        assert_eq!(host.calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn guard_requires_two_strict_false_samples() {
        let interval = Duration::from_millis(5);
        let limit = Duration::from_millis(25);
        for value in [json!(true), Value::Null, json!("false"), json!(false)] {
            let host = FakeHost {
                value: value.clone(),
                calls: 0.into(),
            };
            assert_eq!(
                await_idle(&host, interval, limit).await.is_ok(),
                value == false
            );
            assert!(host.calls.load(Ordering::Relaxed) >= 2);
        }
    }

    #[tokio::test]
    async fn echo_is_scoped_and_available_while_worker_waits() {
        let host = Arc::new(FakeHost {
            value: json!(false),
            calls: 0.into(),
        });
        let probe = Probe::new(host, Map::new());
        probe.start(Action::Brain);
        let (code, mark) = {
            let mut state = probe.state.lock().unwrap();
            let run = state.run.as_mut().unwrap();
            let echo = Echo::new().unwrap();
            let pair = (echo.code, echo.mark);
            run.echo = Some(echo);
            run.submitted = true;
            pair
        };
        assert_ne!(code, mark);
        let invoke = || probe.tool(json!({"name": ECHO, "arguments": {"code": code}}));
        assert_eq!(invoke(), Ok(json!(format!("MARK-{mark}"))));
        assert_eq!(invoke(), Ok(json!(format!("MARK-{mark}"))));
        let reply = probe
            .request("panel.action", json!({"action": "cancel"}))
            .await
            .unwrap();
        assert!(
            reply["message"]
                .as_str()
                .unwrap()
                .contains("POST_OUTCOME_UNKNOWN")
        );
        assert!(invoke().is_err());
    }
}
