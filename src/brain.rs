use super::*;
use crate::http::{Error, Health, Http};

#[derive(Default)]
pub struct Route {
    candidate: Option<(u16, Health)>,
    approved: bool,
}

impl Route {
    pub fn settings_changed(&mut self, new_port: Option<u16>) {
        self.approved = false;
        if self.candidate.as_ref().map(|(port, _)| *port) != new_port {
            self.candidate = None;
        }
    }
}

impl Probe {
    pub fn invalidate_route(&self) {
        self.state.lock().expect("state lock").route.approved = false;
    }

    pub async fn discover_http(
        &self,
        id: &str,
        settings: &Settings,
        client: &Http,
    ) -> Result<String, String> {
        let health = client
            .health(settings.port)
            .await
            .map_err(|e| e.to_string())?;
        let info = format!("core={} boot={}", health.version, health.boot_id);
        let same_boot = {
            let mut state = self.state.lock().expect("state lock");
            if !state.has_run(id) {
                return Err("CANCELLED".into());
            }
            state.route.approved = false;
            let candidate = (settings.port, health);
            let same_boot = state.route.candidate.as_ref() == Some(&candidate);
            state.route.candidate = Some(candidate);
            same_boot
        };
        if !same_boot || settings.bridge_token.is_empty() {
            let stage = if same_boot {
                "LOCAL_ONLY"
            } else {
                "VERIFY_HEALTH_FIRST"
            };
            return Ok(format!("{stage} {info}"));
        }

        let status = client
            .status(settings.port, &settings.bridge_token)
            .await
            .map_err(|e| e.to_string())?;
        let matches =
            !settings.expected_profile.is_empty() && status.profile == settings.expected_profile;
        let mut state = self.state.lock().expect("state lock");
        if !state.has_run(id) {
            return Err("CANCELLED".into());
        }
        state.route.approved = matches;
        let stage = if matches {
            "AUTH_PROFILE_OK"
        } else {
            "PROFILE_UNVERIFIED"
        };
        Ok(format!(
            "{stage} {info} profile={} talking={}",
            status.profile, status.talking
        ))
    }

    pub fn approved_route(&self, settings: &Settings) -> Result<Health, &'static str> {
        if settings.bridge_token.is_empty() {
            return Err("LOCAL_ONLY");
        }
        if !settings.allow_model {
            return Err("MODEL_DISABLED");
        }
        if !settings.subscription_confirmed {
            return Err("SUBSCRIPTION_UNVERIFIED");
        }
        if settings.model_budget == 0 {
            return Err("MODEL_BUDGET_EMPTY");
        }
        let state = self.state.lock().expect("state lock");
        match &state.route.candidate {
            Some((port, health)) if *port == settings.port && state.route.approved => {
                Ok(health.clone())
            }
            _ => Err("DISCOVER_REQUIRED"),
        }
    }

    pub async fn model(
        &self,
        id: &str,
        settings: &Settings,
        client: &Http,
        count: u8,
    ) -> Result<String, String> {
        let expected_health = self.approved_route(settings)?;
        let current = client
            .health(settings.port)
            .await
            .map_err(|e| e.to_string())?;
        if current != expected_health {
            self.state.lock().expect("state lock").route.approved = false;
            return Err("BOOT_CHANGED".into());
        }
        let status = client.status(settings.port, &settings.bridge_token).await;
        if matches!(status, Err(Error::Http(401 | 403))) {
            self.invalidate_route();
        }
        let status = status.map_err(|e| e.to_string())?;
        if status.profile != settings.expected_profile {
            self.state.lock().expect("state lock").route.approved = false;
            return Err("PROFILE_CHANGED".into());
        }
        let before = Dialog::sample(&*self.host).await;
        if status.talking || before != Dialog::Inactive {
            return Err(format!(
                "DIALOG_BEFORE={} status.talking={}",
                before.label(),
                status.talking
            ));
        }

        let echo = Echo::new()?;
        let (code, mark) = (echo.code, echo.mark);
        let submitted_at = plan::seconds();
        let (timezone, budget) = (settings.policy.timezone, settings.model_budget);
        if !self
            .database(move |db| db.reserve_diagnostic(submitted_at, timezone, budget))
            .await?
        {
            return Err("MODEL_BUDGET_OR_COOLDOWN".into());
        }
        {
            let mut state = self.state.lock().expect("state lock");
            let run = state
                .run
                .as_mut()
                .filter(|run| run.id == id)
                .ok_or("CANCELLED")?;
            run.submitted = true;
            run.echo = Some(echo);
            state.last = format!("{id} ASK code={code} count={count} dialog_before=false");
        }
        eprintln!(
            "agent-probe unix={} run={id} stage=ASK code={code} count={count} dialog_before=false",
            unix_ms()
        );

        let mut first_unverified = None;
        let mut samples = 0u32;
        let mut sampling = false;
        let started = Instant::now();
        let query = client.ask(settings.port, &settings.bridge_token, code, count);
        let watch = async {
            let interval = Duration::from_secs(1);
            let mut clock =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                clock.tick().await;
                sampling = true;
                let dialog = tokio::time::timeout(interval, Dialog::sample(&*self.host))
                    .await
                    .unwrap_or(Dialog::Unknown);
                sampling = false;
                samples += 1;
                if dialog != Dialog::Inactive {
                    first_unverified.get_or_insert(dialog);
                }
            }
        };
        let answer = tokio::select! {
            result = query => result,
            () = watch => unreachable!("dialog observation ends with the request"),
        };
        self.metrics.ask(started.elapsed());
        if matches!(answer, Err(Error::Http(401 | 403))) {
            self.invalidate_route();
        }
        if sampling {
            first_unverified.get_or_insert(Dialog::Unknown);
        }
        let seen = {
            let mut state = self.state.lock().expect("state lock");
            let run = state
                .run
                .as_mut()
                .filter(|run| run.id == id)
                .ok_or("CANCELLED")?;
            run.submitted = matches!(answer, Err(Error::Timeout | Error::Transport));
            run.echo.take().is_some_and(|echo| echo.seen)
        };
        let after = Dialog::sample(&*self.host).await;
        let outcome = match &answer {
            Ok(answer) if seen && answer == &format!("MARK-{mark} {count}") => Ok(()),
            Ok(_) => Err(Error::Schema),
            Err(error) => Err(*error),
        };
        let day = monitor::day(submitted_at, timezone);
        let _ = self
            .database(move |db| db.model_outcome(plan::seconds(), outcome, &day))
            .await;
        let evidence = format!(
            "code={code} mark=MARK-{mark} echo={seen} count={count} dialog_after={} samples={samples} dialog_issue={}",
            after.label(),
            first_unverified.map_or("none", Dialog::label),
        );
        let answer = match answer {
            Ok(answer) => answer,
            Err(Error::Timeout | Error::Transport) => {
                return Err(format!("POST_OUTCOME_UNKNOWN {evidence}"));
            }
            Err(error) => return Err(format!("{error} {evidence}")),
        };
        if !seen {
            return Err(format!("TEXT_OK PROVIDER_UNVERIFIED {evidence}"));
        }
        if answer != format!("MARK-{mark} {count}") {
            return Err(format!("FORMAT_FAIL {evidence}"));
        }
        if after != Dialog::Inactive || first_unverified.is_some() {
            return Err(format!("DIALOG_UNVERIFIED {evidence}"));
        }
        Ok(format!("TEXT_OK ECHO_OK PROVIDER_LOG_REQUIRED {evidence}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::fixture::*;

    struct IdleHost;

    impl Host for IdleHost {
        fn dialog(&self) -> Response<'_> {
            Box::pin(async { Ok(json!(false)) })
        }

        fn plugins(&self) -> Response<'_> {
            Box::pin(async {
                Ok(
                    json!([{"id":"native-search","version":"1.7.3","tools":[{"name":"native_search"}]}]),
                )
            })
        }

        fn search(&self, id: &str, tool: &str, _args: Value, timeout: u64) -> Response<'_> {
            assert_eq!(
                (id, tool, timeout),
                ("native-search", "native_search", 30_000)
            );
            Box::pin(async {
                Ok(json!({"ok":true,"request_id":"agent-probe:1","ms":4,
                "result":{"results":[{"title":"Synthetic fixture","url":"https://fixture.invalid/a"}]}}))
            })
        }
    }

    #[tokio::test]
    async fn combined_persists_only_one_message_and_never_reasks_on_replay() {
        let (server, port) = listen().await;
        let raw = json!({"port": port, "bridge_token": "fixture-token", "expected_profile": "p1", "allow_model": true, "subscription_confirmed":true, "model_budget":2});
        let raw = raw.as_object().unwrap().clone();
        let settings = Settings::read(raw.clone()).unwrap();
        let dir = std::env::temp_dir().join(format!(
            "agent-probe-combined-{}-{}",
            std::process::id(),
            unix_ms()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("probe.sqlite3");
        let mut probe = Probe::new(Arc::new(IdleHost), raw);
        probe.store = Arc::new(storage::Store::new(path.clone()));
        probe.start(Action::Combined);
        let id = probe.state.lock().unwrap().run.as_ref().unwrap().id.clone();
        let http = Http::new().unwrap();
        let server_probe = probe.clone();
        let server_task = tokio::spawn(async move {
            let (socket, request) = receive(&server).await;
            assert!(request.starts_with("GET /healthz "));
            reply(
                socket,
                200,
                "",
                r#"{"ready":true,"version":"0.11.7","boot_id":"fixture-boot"}"#,
            )
            .await;
            let (socket, request) = receive(&server).await;
            assert!(request.starts_with("GET /api/ha/status "));
            reply(
                socket,
                200,
                "",
                r#"{"ok":true,"active_profile":"p1","talking":false}"#,
            )
            .await;
            let (socket, request) = receive(&server).await;
            assert!(request.starts_with("POST /api/ha/ask "));
            let body =
                serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            let prompt = body["text"].as_str().unwrap();
            assert!(prompt.contains("число 1."));
            assert!(!prompt.contains("Synthetic fixture"));
            assert!(!prompt.contains("fixture.invalid"));
            let code = prompt
                .split_whitespace()
                .find_map(|part| part.trim_end_matches('.').parse::<u16>().ok())
                .unwrap();
            let mark = server_probe
                .request("tool", json!({"name":ECHO, "arguments":{"code":code}}))
                .await
                .unwrap();
            let answer = json!({"ok":true,"answer":format!("{} 1", mark.as_str().unwrap())});
            reply(socket, 200, "", &answer.to_string()).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(200), server.accept())
                    .await
                    .is_err()
            );
        });
        {
            let mut state = probe.state.lock().unwrap();
            state.search_ok[search::Engine::Native as usize] = true;
            state.route.approved = true;
            state.route.candidate = Some((
                port,
                Health {
                    version: "0.11.7".into(),
                    boot_id: "fixture-boot".into(),
                },
            ));
        }
        let outcome = probe.combined(&id, &settings, &http).await.unwrap();
        assert!(outcome.contains("DB_OK inserted=1"));
        assert!(
            probe
                .combined(&id, &settings, &http)
                .await
                .unwrap()
                .starts_with("ALREADY_STORED")
        );
        assert!(
            probe
                .inspect_store(&id, Action::Replay)
                .await
                .unwrap()
                .starts_with("REPLAY_OK inserted=0 rows=1")
        );
        probe
            .state
            .lock()
            .unwrap()
            .run
            .as_ref()
            .unwrap()
            .task
            .abort();
        probe.finish(&id, &outcome);
        probe.stop();
        server_task.await.unwrap();
        drop(probe);
        assert_eq!(
            storage::Store::new(path.clone()).summary().unwrap().total,
            1
        );
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }

    #[tokio::test]
    async fn echo_roundtrip_and_profile_change_do_not_retry_or_leak() {
        let (server, port) = listen().await;
        let settings = json!({"port": port, "bridge_token": "fixture-token", "expected_profile": "p1", "allow_model": true, "subscription_confirmed":true, "model_budget":2});
        let mut probe = Probe::new(Arc::new(IdleHost), settings.as_object().unwrap().clone());
        let path =
            std::env::temp_dir().join(format!("agent-r6-echo-{}.sqlite3", std::process::id()));
        probe.store = Arc::new(storage::Store::new(path.clone()));
        let mut settings = Settings::read(settings.as_object().unwrap().clone()).unwrap();
        let health_reply = r#"{"ready":true,"version":"0.11.7","boot_id":"fixture-boot"}"#;
        let ok_status = r#"{"ok":true,"active_profile":"p1","talking":false}"#;
        let task_probe = probe.clone();
        let server_task = tokio::spawn(async move {
            for check in 0..4 {
                let (socket, request) = receive(&server).await;
                assert!(request.starts_with("GET /healthz "));
                assert!(!request.contains("fixture-token"));
                reply(socket, 200, "", health_reply).await;
                if check == 0 {
                    continue;
                }

                let (socket, request) = receive(&server).await;
                assert!(request.starts_with("GET /api/ha/status "));
                assert!(request.contains("Bearer fixture-token"));
                let body = if check == 3 {
                    r#"{"ok":true,"active_profile":"changed","talking":false}"#
                } else {
                    ok_status
                };
                reply(socket, 200, "", body).await;
                if check != 2 {
                    continue;
                }

                let (socket, request) = receive(&server).await;
                let body = serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1)
                    .unwrap();
                let code = body["text"]
                    .as_str()
                    .unwrap()
                    .split_whitespace()
                    .find_map(|part| part.trim_end_matches('.').parse::<u16>().ok())
                    .unwrap();
                let echo = task_probe
                    .request("tool", json!({"name": ECHO, "arguments": {"code": code}}))
                    .await
                    .unwrap();
                assert!(!body.to_string().contains(echo.as_str().unwrap()));
                let answer = json!({"ok": true, "answer": format!("{} 0", echo.as_str().unwrap())});
                reply(socket, 200, "", &answer.to_string()).await;
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(70), server.accept())
                    .await
                    .is_err()
            );
        });
        probe.start(Action::Brain);
        let id = probe.state.lock().unwrap().run.as_ref().unwrap().id.clone();
        let http = Http::new().unwrap();
        settings.bridge_token.clear();
        assert!(
            probe
                .discover_http(&id, &settings, &http)
                .await
                .unwrap()
                .starts_with("VERIFY_HEALTH_FIRST")
        );
        settings.bridge_token = "fixture-token".into();
        assert!(
            probe
                .discover_http(&id, &settings, &http)
                .await
                .unwrap()
                .starts_with("AUTH_PROFILE_OK")
        );
        assert!(
            probe
                .model(&id, &settings, &http, 0)
                .await
                .unwrap()
                .contains("TEXT_OK ECHO_OK")
        );
        assert_eq!(
            probe.model(&id, &settings, &http, 0).await,
            Err("PROFILE_CHANGED".into())
        );
        assert!(!probe.state.lock().unwrap().route.approved);
        probe.stop();
        server_task.await.unwrap();
        assert_eq!(
            probe
                .store
                .usage_snapshot(&monitor::day(plan::seconds(), settings.policy.timezone))
                .unwrap()
                .1,
            1
        );
        drop(probe);
        tokio::task::yield_now().await;
        std::fs::remove_file(path).unwrap();
    }
}
