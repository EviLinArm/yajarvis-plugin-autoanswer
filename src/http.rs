use std::{fmt, net::Ipv4Addr, time::Duration};

use reqwest::{Client, Method, StatusCode, header};
use serde_json::{Value, json};

const GET_TIMEOUT: Duration = Duration::from_secs(5);
const ASK_TIMEOUT: Duration = Duration::from_secs(100);
const GET_LIMIT: usize = 64 * 1024;
const ASK_LIMIT: usize = 128 * 1024;
const VERIFIED_CORE: &[&str] = &["0.11.7", "0.11.8"];

#[derive(Clone, PartialEq, Eq)]
pub struct Health {
    pub version: String,
    pub boot_id: String,
}

pub struct Status {
    pub profile: String,
    pub talking: bool,
}

pub struct LightState {
    pub eligible: bool,
    pub idle: bool,
    pub mic_online: Option<bool>,
    pub muted: Option<bool>,
    pub profile: Option<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Client,
    LocalOnly,
    BadToken,
    Timeout,
    Transport,
    Redirect,
    Http(u16),
    TooLarge,
    Schema,
    CoreUnsupported,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(code) => write!(f, "HTTP_{code}"),
            Self::Client => f.write_str("HTTP_CLIENT"),
            Self::LocalOnly => f.write_str("LOCAL_ONLY"),
            Self::BadToken => f.write_str("INVALID_TOKEN_FORMAT"),
            Self::Timeout => f.write_str("HTTP_TIMEOUT"),
            Self::Transport => f.write_str("HTTP_TRANSPORT"),
            Self::Redirect => f.write_str("HTTP_REDIRECT"),
            Self::TooLarge => f.write_str("HTTP_BODY_LIMIT"),
            Self::Schema => f.write_str("HTTP_BAD_SCHEMA"),
            Self::CoreUnsupported => f.write_str("CORE_UNSUPPORTED"),
        }
    }
}

fn transport(error: reqwest::Error) -> Error {
    if error.is_timeout() {
        Error::Timeout
    } else {
        Error::Transport
    }
}

pub struct Http {
    client: Client,
}

impl Http {
    pub fn new() -> Result<Self, Error> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(2))
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|_| Error::Client)?;
        Ok(Self { client })
    }

    async fn request(&self, port: u16, endpoint: Endpoint<'_>) -> Result<Value, Error> {
        let (method, path, token, timeout, limit) = match endpoint {
            Endpoint::Health => (Method::GET, "/healthz", None, GET_TIMEOUT, GET_LIMIT),
            Endpoint::Status(token) => (
                Method::GET,
                "/api/ha/status",
                Some(token),
                GET_TIMEOUT,
                GET_LIMIT,
            ),
            Endpoint::Ask(token, _) => (
                Method::POST,
                "/api/ha/ask",
                Some(token),
                ASK_TIMEOUT,
                ASK_LIMIT,
            ),
            Endpoint::Light(token, _) => (
                Method::POST,
                "/api/ha/action",
                Some(token),
                Duration::from_secs(2),
                GET_LIMIT,
            ),
        };
        let url = format!("http://{}:{port}{path}", Ipv4Addr::LOCALHOST);
        let mut request = self.client.request(method, url).timeout(timeout);
        if let Some(token) = token {
            if token.is_empty() {
                return Err(Error::LocalOnly);
            }
            if !token.bytes().all(|c| c.is_ascii_graphic()) {
                return Err(Error::BadToken);
            }
            let mut value = header::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Error::BadToken)?;
            value.set_sensitive(true);
            request = request.header(header::AUTHORIZATION, value);
        }
        match endpoint {
            Endpoint::Ask(_, text) => {
                request = request.json(&json!({"text": text, "speak": false}))
            }
            Endpoint::Light(_, duration) => {
                request = request.json(&json!({
                    "action":"led","mode":"listening","style":"builtin","color":"#ff0000",
                    "brightness":100,"seconds":duration.as_secs_f64()
                }))
            }
            _ => {}
        }

        let mut response = request.send().await.map_err(transport)?;
        let status = response.status();
        if status.is_redirection() {
            return Err(Error::Redirect);
        }
        if status != StatusCode::OK {
            return Err(Error::Http(status.as_u16()));
        }
        if response.content_length().is_some_and(|n| n > limit as u64) {
            return Err(Error::TooLarge);
        }
        let mut data = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(transport)? {
            if chunk.len() > limit - data.len() {
                return Err(Error::TooLarge);
            }
            data.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&data).map_err(|_| Error::Schema)
    }

    pub async fn health(&self, port: u16) -> Result<Health, Error> {
        let value = self.request(port, Endpoint::Health).await?;
        if value["ready"] != true {
            return Err(Error::Schema);
        }
        let version = value["version"].as_str().ok_or(Error::Schema)?;
        if !VERIFIED_CORE.contains(&version) {
            return Err(Error::CoreUnsupported);
        }
        let boot_id = identifier(&value["boot_id"]).ok_or(Error::Schema)?;
        Ok(Health {
            version: version.into(),
            boot_id: boot_id.into(),
        })
    }

    pub async fn status(&self, port: u16, token: &str) -> Result<Status, Error> {
        let value = self.request(port, Endpoint::Status(token)).await?;
        if value["ok"] != true {
            return Err(Error::Schema);
        }
        Ok(Status {
            profile: identifier(&value["active_profile"])
                .ok_or(Error::Schema)?
                .into(),
            talking: value["talking"].as_bool().ok_or(Error::Schema)?,
        })
    }

    pub async fn light_state(&self, port: u16, token: &str) -> Result<LightState, Error> {
        let value = self.request(port, Endpoint::Status(token)).await?;
        if value["ok"] != true {
            return Err(Error::Schema);
        }
        Ok(LightState {
            eligible: value["model_id"] == "lite",
            mic_online: value["mic_online"].as_bool(),
            muted: value["muted"].as_bool(),
            profile: identifier(&value["active_profile"]).map(|id| {
                let name = value["active_profile_name"].as_str().unwrap_or(id);
                (id.into(), name.into())
            }),
            idle: [
                &value["talking"],
                &value["muted"],
                &value["timers_ringing"],
                &value["music"]["playing"],
            ]
            .into_iter()
            .all(|flag| flag.as_bool() == Some(false)),
        })
    }

    pub async fn user_transcript(&self, port: u16, token: &str) -> Result<String, Error> {
        let value = self.request(port, Endpoint::Status(token)).await?;
        if value["ok"] != true || value["talking"] != true {
            return Err(Error::Schema);
        }
        value["last_user_text"]
            .as_str()
            .map(str::to_owned)
            .ok_or(Error::Schema)
    }

    pub async fn red_pulse(&self, port: u16, token: &str, duration: Duration) -> Result<(), Error> {
        let value = self.request(port, Endpoint::Light(token, duration)).await?;
        if value["ok"] == true
            && value["mode"] == "listening"
            && value["color"]
                .as_str()
                .is_some_and(|color| color.eq_ignore_ascii_case("#ff0000"))
        {
            Ok(())
        } else {
            Err(Error::Schema)
        }
    }

    pub async fn ask(&self, port: u16, token: &str, code: u16, count: u8) -> Result<String, Error> {
        if !(1000..=9999).contains(&code) || count > 5 {
            return Err(Error::Schema);
        }
        let text = format!(
            "Диагностика. Вызови только инструмент mailbox_probe_echo с аргументом code равным строке {code}. Верни его точный результат, пробел и число {count}. Если вызов невозможен, ответь UNAVAILABLE."
        );
        self.answer(port, token, &text).await
    }

    async fn answer(&self, port: u16, token: &str, prompt: &str) -> Result<String, Error> {
        let value = self.request(port, Endpoint::Ask(token, prompt)).await?;
        let answer = value["answer"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if value["ok"] != true {
            return Err(Error::Schema);
        }
        answer.map(str::to_owned).ok_or(Error::Schema)
    }
}

enum Endpoint<'a> {
    Health,
    Status(&'a str),
    Ask(&'a str, &'a str),
    Light(&'a str, Duration),
}

pub fn identifier(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| {
        !s.is_empty()
            && s.len() <= 64
            && s.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_:.".contains(&c))
    })
}

#[cfg(test)]
pub mod fixture {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    pub async fn listen() -> (TcpListener, u16) {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        (listener, port)
    }

    pub async fn receive(listener: &TcpListener) -> (TcpStream, String) {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buf = [0; 4096];
        loop {
            let n = socket.read(&mut buf).await.unwrap();
            assert_ne!(n, 0, "incomplete request");
            request.extend_from_slice(&buf[..n]);
            if let Some(end) = request.windows(4).position(|p| p == b"\r\n\r\n") {
                let header = String::from_utf8_lossy(&request[..end]);
                let count = header
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                if request.len() >= end + 4 + count {
                    break;
                }
            }
        }
        (socket, String::from_utf8(request).unwrap())
    }

    pub async fn reply(mut socket: TcpStream, status: u16, extra: &str, body: &str) {
        let response = format!(
            "HTTP/1.1 {status} Fixture\r\nConnection: close\r\nContent-Length: {}\r\n{extra}\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::{fixture::*, *};
    use tokio::io::AsyncWriteExt;

    const TOKEN: &str = "synthetic-token-0r";

    #[tokio::test]
    async fn health_and_status_have_distinct_auth_and_strict_schema() {
        let (server, port) = listen().await;
        let task = tokio::spawn(async move {
            let (socket, request) = receive(&server).await;
            assert!(request.starts_with("GET /healthz "));
            assert!(!request.contains("authorization:"));
            reply(
                socket,
                200,
                "",
                r#"{"ready":true,"version":"0.11.7","boot_id":"boot-1"}"#,
            )
            .await;
            let (socket, request) = receive(&server).await;
            assert!(request.starts_with("GET /api/ha/status "));
            assert!(request.contains(&format!("authorization: Bearer {TOKEN}")));
            reply(
                socket,
                200,
                "",
                r#"{"ok":true,"active_profile":"p1","talking":"false"}"#,
            )
            .await;
        });
        let client = Http::new().unwrap();
        assert!(matches!(
            client.status(port, "").await,
            Err(Error::LocalOnly)
        ));
        assert_eq!(client.health(port).await.unwrap().boot_id, "boot-1");
        assert!(matches!(
            client.status(port, TOKEN).await,
            Err(Error::Schema)
        ));
        task.await.unwrap();
    }

    #[tokio::test]
    async fn ask_is_not_retried_on_denial_or_rate_limit() {
        let (server, port) = listen().await;
        let task = tokio::spawn(async move {
            for code in [401, 403, 429] {
                let (socket, request) = receive(&server).await;
                assert!(request.starts_with("POST /api/ha/ask "));
                assert!(request.contains(&format!("authorization: Bearer {TOKEN}")));
                let payload =
                    serde_json::from_str::<Value>(request.split_once("\r\n\r\n").unwrap().1)
                        .unwrap();
                assert_eq!(payload["speak"], false);
                assert!(payload["text"].as_str().unwrap().contains("4821"));
                reply(socket, code, "", TOKEN).await;
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(60), server.accept())
                    .await
                    .is_err()
            );
        });
        let client = Http::new().unwrap();
        for code in [401, 403, 429] {
            let error = client.ask(port, TOKEN, 4821, 0).await.unwrap_err();
            assert_eq!(error, Error::Http(code));
            assert!(!format!("{error:?} {error}").contains(TOKEN));
        }
        task.await.unwrap();
    }

    #[tokio::test]
    async fn redirect_never_reaches_the_second_listener() {
        let (server, port) = listen().await;
        let (target, target_port) = listen().await;
        let task = tokio::spawn(async move {
            let (socket, _) = receive(&server).await;
            reply(
                socket,
                307,
                &format!("Location: http://127.0.0.1:{target_port}/other\r\n"),
                "",
            )
            .await;
        });
        let client = Http::new().unwrap();
        assert_eq!(client.ask(port, TOKEN, 4821, 0).await, Err(Error::Redirect));
        task.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), target.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn streamed_body_is_bounded_without_content_length() {
        let (server, port) = listen().await;
        let task = tokio::spawn(async move {
            let (mut socket, _) = receive(&server).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                .await
                .unwrap();
            let oversized = format!(
                "{:x}\r\n{}\r\n0\r\n\r\n",
                GET_LIMIT + 1,
                "x".repeat(GET_LIMIT + 1)
            );
            let _ = socket.write_all(oversized.as_bytes()).await;
        });
        assert!(matches!(
            Http::new().unwrap().status(port, TOKEN).await,
            Err(Error::TooLarge)
        ));
        task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_health_times_out() {
        let (server, port) = listen().await;
        let request = Http::new().unwrap();
        let (result, ()) = tokio::join!(request.health(port), async {
            let (_socket, _) = receive(&server).await;
            tokio::time::sleep(GET_TIMEOUT + Duration::from_secs(1)).await;
        });
        assert!(matches!(result, Err(Error::Timeout)));
    }
}
