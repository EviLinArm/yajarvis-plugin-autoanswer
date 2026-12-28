use std::{
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};

use tokio::{
    sync::Notify,
    time::{Instant, sleep, sleep_until},
};

use crate::{
    Dialog, Probe, Settings,
    http::{Error, Http},
    storage::Store,
};

const SHORT: Duration = Duration::from_millis(250);
const LONG: Duration = Duration::from_millis(750);
const GAP: Duration = Duration::from_millis(300);
const PULSES: [Duration; 6] = [LONG, SHORT, LONG, SHORT, LONG, SHORT];
const PRESETS: [(&str, u64); 7] = [
    ("20 секунд", 20),
    ("1 минута", 60),
    ("5 минут", 300),
    ("15 минут", 900),
    ("30 минут", 1800),
    ("1 час", 3600),
    ("3 часа", 10800),
];

pub fn repeat(value: Option<&serde_json::Value>) -> Option<Duration> {
    match value {
        None => Some(Duration::from_secs(PRESETS[0].1)),
        Some(value) => PRESETS
            .iter()
            .find(|(label, _)| value.as_str() == Some(label))
            .map(|(_, seconds)| Duration::from_secs(*seconds)),
    }
}

#[derive(Default)]
struct Cadence {
    last_cycle: Option<Instant>,
}

impl Cadence {
    fn due(&self, repeat: Duration) -> Option<Instant> {
        self.last_cycle.map(|start| start + repeat)
    }
}

#[derive(Default)]
pub struct Led {
    pub changed: Notify,
    manual: AtomicBool,
    last: Mutex<Option<String>>,
}

impl Led {
    pub fn status(&self) -> String {
        self.last
            .lock()
            .expect("led state lock")
            .clone()
            .unwrap_or_else(|| "ожидает проверки".into())
    }

    fn report(&self, code: String) {
        let mut last = self.last.lock().expect("led state lock");
        if code == "OK pulses=6" || last.as_ref() != Some(&code) {
            eprintln!("agent-probe unread_light={code}");
        }
        *last = Some(code);
    }
}

enum Stop {
    Local(&'static str),
    Bridge(Error),
}

impl From<Error> for Stop {
    fn from(error: Error) -> Self {
        Self::Bridge(error)
    }
}

impl Probe {
    fn light_settings(&self) -> Option<Settings> {
        let state = self.state.lock().expect("state lock");
        state
            .settings
            .as_ref()
            .filter(|settings| settings.unread_light && !state.stopped)
            .cloned()
    }

    pub fn queue_light_test(&self) -> &'static str {
        if self.light_settings().is_none() {
            return "Включите красный сигнал в настройках плагина.";
        }
        self.led.manual.store(true, Relaxed);
        self.led.changed.notify_one();
        "Проверка поставлена в очередь. Результат в «Лимиты и уведомления»."
    }

    pub fn start_light_worker(&self) -> tokio::task::AbortHandle {
        let probe = self.clone();
        tokio::spawn(async move { probe.run_light_worker().await }).abort_handle()
    }

    async fn run_light_worker(&self) {
        let mut cadence = Cadence::default();
        let mut denied: Option<Settings> = None;
        loop {
            let Some(settings) = self.light_settings() else {
                self.led.manual.store(false, Relaxed);
                self.led.changed.notified().await;
                cadence = Cadence::default();
                continue;
            };
            let manual = self.led.manual.swap(false, Relaxed);
            match self.database(Store::inbox_count).await {
                Ok((0, _)) => {
                    cadence = Cadence::default();
                    if manual {
                        self.led.report("NO_UNREAD".into());
                    }
                    self.led.changed.notified().await;
                    continue;
                }
                Err(error) => {
                    self.led.report(error.into());
                    tokio::select! {
                        () = self.led.changed.notified() => {},
                        () = sleep(Duration::from_secs(30)) => {},
                    }
                    continue;
                }
                Ok(_) => {}
            }
            if denied.as_ref().is_some_and(|old| {
                old.port == settings.port && old.bridge_token == settings.bridge_token
            }) {
                self.led.changed.notified().await;
                continue;
            }
            if let Some(due) = cadence
                .due(settings.light_repeat)
                .filter(|at| *at > Instant::now())
            {
                if manual {
                    self.led.report("COOLDOWN".into());
                }
                tokio::select! {
                    () = self.led.changed.notified() => {},
                    () = sleep_until(due) => {},
                }
                continue;
            }
            cadence.last_cycle = Some(Instant::now());
            match self.light_signal(&settings, &mut cadence).await {
                Ok(()) => self.led.report("OK pulses=6".into()),
                Err(Stop::Local(reason)) => self.led.report(reason.into()),
                Err(Stop::Bridge(error)) => {
                    if matches!(error, Error::Http(401 | 403)) {
                        denied = Some(settings);
                    }
                    self.led.report(error.to_string());
                }
            }
        }
    }

    async fn can_flash(&self, settings: &Settings) -> Result<(), Stop> {
        if self.light_settings().is_none_or(|current| {
            current.port != settings.port || current.bridge_token != settings.bridge_token
        }) {
            return Err(Stop::Local("LIGHT_SETTINGS_CHANGED"));
        }
        if Dialog::sample(&*self.host).await != Dialog::Inactive {
            return Err(Stop::Local("DIALOG_BUSY_OR_UNKNOWN"));
        }
        if self
            .database(Store::inbox_count)
            .await
            .map_err(Stop::Local)?
            .0
            == 0
        {
            return Err(Stop::Local("NO_UNREAD"));
        }
        Ok(())
    }

    async fn light_signal(&self, settings: &Settings, cadence: &mut Cadence) -> Result<(), Stop> {
        if settings.bridge_token.is_empty() {
            return Err(Error::LocalOnly.into());
        }
        self.can_flash(settings).await?;
        let client = Http::new()?;
        client.health(settings.port).await?;
        for (index, length) in PULSES.into_iter().enumerate() {
            self.can_flash(settings).await?;
            let status = client
                .light_state(settings.port, &settings.bridge_token)
                .await?;
            if !status.eligible {
                return Err(Stop::Local("LITE_1_REQUIRED"));
            }
            if !status.idle {
                return Err(Stop::Local("STATION_BUSY_OR_MUTED"));
            }
            if index == 0 {
                cadence.last_cycle = Some(Instant::now());
            }
            client
                .red_pulse(settings.port, &settings.bridge_token, length)
                .await?;
            sleep(
                length
                    + if index + 1 == PULSES.len() {
                        Duration::ZERO
                    } else {
                        GAP
                    },
            )
            .await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct IdleHost;

    impl crate::Host for IdleHost {
        fn dialog(&self) -> crate::Response<'_> {
            Box::pin(async { Ok(serde_json::Value::Bool(false)) })
        }

        fn plugins(&self) -> crate::Response<'_> {
            Box::pin(async { Ok(serde_json::json!([])) })
        }
    }

    #[tokio::test]
    async fn red_pulses_stop_when_the_station_becomes_busy() {
        use crate::http::fixture::{listen, receive, reply};
        use serde_json::{Map, Value, json};

        let (listener, port) = listen().await;
        let path =
            std::env::temp_dir().join(format!("agent-led-{}.db", crate::control::token().unwrap()));
        let mut probe = Probe::new(
            std::sync::Arc::new(IdleHost),
            Map::from_iter([
                ("port".into(), json!(port)),
                ("bridge_token".into(), json!("test-token")),
                ("unread_light".into(), json!(true)),
            ]),
        );
        probe.store = Store::new(path.clone()).into();
        let settings = probe.light_settings().unwrap();
        let mut cadence = Cadence::default();
        assert!(matches!(
            probe.light_signal(&settings, &mut cadence).await,
            Err(Stop::Local("NO_UNREAD"))
        ));
        probe.store.fixture_inbox(false, 100).unwrap();
        let server = tokio::spawn(async move {
            let (socket, request) = receive(&listener).await;
            assert!(request.starts_with("GET /healthz "));
            reply(
                socket,
                200,
                "",
                r#"{"ready":true,"version":"0.11.8","boot_id":"test"}"#,
            )
            .await;
            for (index, seconds) in [0.75, 0.25, 0.75].into_iter().enumerate() {
                let (socket, request) = receive(&listener).await;
                assert!(request.starts_with("GET /api/ha/status "));
                reply(
                    socket,
                    200,
                    "",
                    &json!({"ok":true,"model_id":"lite","talking":false,
                    "muted":false,"timers_ringing":index == 2,"music":{"playing":false}})
                    .to_string(),
                )
                .await;
                if index == 2 {
                    break;
                }
                let (socket, request) = receive(&listener).await;
                assert!(request.starts_with("POST /api/ha/action "));
                let (_, body) = request.split_once("\r\n\r\n").unwrap();
                let body: Value = serde_json::from_str(body).unwrap();
                assert_eq!(
                    body,
                    json!({"action":"led","mode":"listening","style":"builtin",
                    "color":"#ff0000","brightness":100,"seconds":seconds})
                );
                reply(
                    socket,
                    200,
                    "",
                    r##"{"ok":true,"mode":"listening","color":"#FF0000"}"##,
                )
                .await;
            }
        });
        assert!(matches!(
            probe.light_signal(&settings, &mut cadence).await,
            Err(Stop::Local("STATION_BUSY_OR_MUTED"))
        ));
        server.await.unwrap();
        drop(probe);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn signal_alternates_long_and_short() {
        assert_eq!(PULSES, [LONG, SHORT, LONG, SHORT, LONG, SHORT]);
        assert_eq!(LONG, SHORT * 3);
        assert_eq!(
            PULSES.iter().sum::<Duration>() + GAP * 5,
            Duration::from_millis(4500)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn every_preset_counts_from_series_start_and_live_edit_reuses_start() {
        let manifest: serde_json::Value =
            serde_json::from_str(include_str!("../plugin.json")).unwrap();
        let setting = manifest["settings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|setting| setting["key"] == "unread_light_repeat")
            .unwrap();
        assert_eq!(setting["default"], PRESETS[0].0);
        assert_eq!(
            setting["options"],
            serde_json::json!(PRESETS.map(|(label, _)| label))
        );
        assert_eq!(repeat(None), Some(Duration::from_secs(20)));
        assert_eq!(repeat(Some(&serde_json::json!("2 минуты"))), None);
        let start = Instant::now();
        let mut cadence = Cadence {
            last_cycle: Some(start),
        };
        tokio::time::advance(Duration::from_secs(4)).await;
        for (label, seconds) in PRESETS {
            let period = repeat(Some(&serde_json::json!(label))).unwrap();
            assert_eq!(
                cadence.due(period).unwrap() - Instant::now(),
                Duration::from_secs(seconds - 4)
            );
        }
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(cadence.due(repeat(None).unwrap()).unwrap() < Instant::now());
        cadence.last_cycle = Some(Instant::now());
        assert_eq!(
            cadence.due(repeat(None).unwrap()).unwrap() - Instant::now(),
            Duration::from_secs(20)
        );
    }
}
