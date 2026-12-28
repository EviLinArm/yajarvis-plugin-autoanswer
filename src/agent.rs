use std::time::Duration;

use crate::{
    Dialog, Probe, assistant,
    http::{Error, Http},
    plan::{Plan, seconds},
    repository::{Created, Run},
    search,
    storage::Store,
};

impl Probe {
    pub async fn connection_card(&self) -> String {
        let Some(settings) = self.state.lock().expect("state lock").settings.clone() else {
            return "Откройте настройки автоответчика и проверьте заполненные поля.".into();
        };
        let (search_result, bridge) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(6), self.host.plugins()),
            async {
                let http = Http::new().ok()?;
                http.health(settings.port).await.ok()?;
                if settings.bridge_token.is_empty() {
                    Some(Ok(None))
                } else {
                    Some(
                        http.light_state(settings.port, &settings.bridge_token)
                            .await
                            .map(Some),
                    )
                }
            }
        );
        let search_message = match search_result {
            Ok(Ok(directory)) if directory.is_array() => {
                if !search::available_engines(&directory).is_empty() {
                    "Поиск подключён."
                } else {
                    "Поиск пока недоступен. Включите совместимый поисковик в разделе «Плагины»."
                }
            }
            _ => "Не удалось проверить поиск. Попробуйте ещё раз.",
        };
        self.agent_changed.notify_one();
        let bridge_message = match &bridge {
            None => {
                return format!(
                    "{search_message} Не удалось связаться с панелью YaJarvis. Проверьте, что её версия поддерживается."
                );
            }
            Some(Ok(None)) => {
                "Для голосового подтверждения и красных вспышек добавьте ключ из «Умный дом → Мост»."
            }
            Some(Err(Error::Http(401 | 403) | Error::BadToken)) => {
                "Проверьте ключ подключения в разделе «Умный дом → Мост»."
            }
            Some(Err(_)) => "Ключ сейчас не удалось проверить. Попробуйте ещё раз.",
            Some(Ok(Some(_))) => "Ключ моста принят.",
        };
        let (state, indicator, hint) = match bridge {
            Some(Ok(Some(state))) => {
                let hint = if state.mic_online == Some(false) || state.muted == Some(true) {
                    " Для голосовых команд включите микрофон."
                } else {
                    " При сбое откройте «Подключения» и проверьте разделы «Голос и ИИ» и «Сервисы»."
                };
                let indicator = if !state.eligible {
                    " Красный сигнал доступен на Станции Лайт 1."
                } else if !settings.unread_light {
                    " Красный сигнал выключен в настройках."
                } else if !state.idle {
                    " Колонка сейчас занята. Красный сигнал подождёт."
                } else {
                    " Красный сигнал включён."
                };
                (state.profile, indicator, hint)
            }
            _ => (None, "", ""),
        };
        let selected = tokio::task::spawn_blocking(move || {
            assistant::describe(
                state
                    .as_ref()
                    .map(|(id, name)| (id.as_str(), name.as_str())),
            )
        })
        .await
        .unwrap_or_else(|_| "Не удалось определить активный профиль YaJarvis.".into());
        format!("{selected} {search_message} {bridge_message}{indicator}{hint}")
    }

    pub async fn database<T: Send + 'static>(
        &self,
        call: impl FnOnce(&Store) -> Result<T, &'static str> + Send + 'static,
    ) -> Result<T, &'static str> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || call(&store))
            .await
            .map_err(|_| "DB_TASK")?
    }

    pub fn start_worker(&self) -> tokio::task::AbortHandle {
        let probe = self.clone();
        tokio::spawn(async move { probe.run_worker().await }).abort_handle()
    }

    async fn run_worker(&self) {
        if let Err(code) = self.database(Store::recover_runs).await {
            eprintln!("agent-probe worker=recovery code={code}");
        }
        loop {
            if self.state.lock().expect("state lock").stopped {
                return;
            }
            let awaiting = self.discover_worker().await;
            let delay = match self.database(Store::next_task_due).await {
                Ok(None) if awaiting => Duration::from_secs(60),
                Ok(None) => {
                    self.agent_changed.notified().await;
                    continue;
                }
                Ok(Some(due)) if due <= seconds() => {
                    match self.database(|db| db.claim_due(seconds())).await {
                        Ok(Some(run)) => {
                            self.handle_run(run).await;
                            continue;
                        }
                        Ok(None) => Duration::from_secs(1),
                        Err(_) => Duration::from_secs(30),
                    }
                }
                Ok(Some(due)) => Duration::from_secs((due - seconds()).clamp(1, 60) as u64),
                Err(_) => Duration::from_secs(30),
            };
            tokio::select! {
                () = self.agent_changed.notified() => {},
                () = tokio::time::sleep(delay) => {},
            }
        }
    }

    async fn handle_run(&self, run: Run) {
        let dialog = Dialog::sample(&*self.host).await;
        if dialog != Dialog::Inactive {
            let reason = if dialog == Dialog::Active {
                "DIALOG_ACTIVE"
            } else {
                "DIALOG_UNKNOWN"
            };
            let id = run.id;
            let zone = self.policy().timezone;
            let _ = self
                .database(move |db| db.defer(&run, seconds(), reason, zone))
                .await;
            eprintln!("agent-probe task_run={id} deferred={reason}");
            return;
        }
        let id = run.id;
        let task = run.task.id;
        let generation = run.task.generation;
        let due = run.due;
        let result = if run.task.plan.source == crate::plan::Source::Fixture {
            self.database(move |db| db.finish_fixture(&run, seconds()))
                .await
        } else {
            self.run_search(run).await
        };
        if result == Ok(true) {
            self.led.changed.notify_one();
        }
        eprintln!(
            "agent-probe task_run={id} task={task} generation={generation} due={due} result={result:?}"
        );
        if result.is_err() {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let _ = self.database(Store::recover_runs).await;
        }
    }

    pub async fn create_fixture(&self) -> Result<String, &'static str> {
        let created = self
            .database(|db| {
                let now = seconds();
                db.create_task(Plan::fixture(now + 120), now, true)
            })
            .await?;
        self.agent_changed.notify_one();
        let (task, label) = match created {
            Created::New(task) => (task, "queued"),
            Created::Existing(task) => (task, "already_queued"),
            Created::TopicConflict(task) => (task, "topic_conflict"),
        };
        Ok(format!(
            "{label} id={} due_utc={}",
            task.id,
            task.next_run_utc.unwrap_or_default()
        ))
    }

    pub async fn agent_status(&self) -> Result<String, &'static str> {
        self.database(|db| {
            let tasks = db.task_list(0,5)?;
            let (count, unread): (u32,u32) = db.with_db(|conn| conn.query_row(
                "SELECT count(*),count(CASE WHEN read_at IS NULL THEN 1 END) FROM messages WHERE erased_at IS NULL",[],|r| Ok((r.get(0)?,r.get(1)?))))?;
            let mut output = format!("Ящик {count}, новых {unread}");
            for task in tasks {
                output.push_str(&format!("\n#{} {} {} due={} {}",task.id,task.state,task.source_state,
                    task.next_run_utc.unwrap_or_default(),task.last_error.as_deref().unwrap_or("")));
            }
            Ok(output)
        }).await
    }
}
