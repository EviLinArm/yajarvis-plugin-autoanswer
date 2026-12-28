use super::*;
use std::{collections::HashSet, fmt};

use url::Url;

const QUERY: &str = "SQLite documentation transactions";
const CALL_TIMEOUT_MS: u64 = 30_000;

pub struct Card {
    pub key: String,
    pub title: String,
    pub excerpt: String,
    pub page: String,
    pub url: Option<String>,
    pub published: Option<i64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    Native,
    Internet,
}

impl Engine {
    pub const ALL: [Self; 2] = [Self::Native, Self::Internet];

    pub fn id(self) -> &'static str {
        match self {
            Self::Native => "native-search",
            Self::Internet => "internet-search",
        }
    }

    pub fn tool(self) -> &'static str {
        match self {
            Self::Native => "native_search",
            Self::Internet => "internet_search",
        }
    }

    fn args(self, query: &str, kind: plan::SearchKind, filters: &plan::SearchRules) -> Value {
        let news = kind == plan::SearchKind::News;
        let query = filters
            .domain
            .as_ref()
            .map_or_else(|| query.to_owned(), |host| format!("site:{host} {query}"));
        let period = match filters.max_age_hours {
            _ if filters.today => "day",
            Some(1..=24) => "day",
            Some(25..=168) => "week",
            Some(_) => "month",
            None if news => "week",
            None => "all",
        };
        match self {
            Self::Native => {
                json!({"query": query, "category": if news {"news"} else {"general"}, "time_range": period, "official_only": false})
            }
            Self::Internet if news => {
                json!({"query": query, "subject": query, "kind": "news", "period":"week"})
            }
            Self::Internet => json!({"query": query, "subject": query, "kind": "web"}),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Data(u8),
    Empty,
    TextStatus,
    BadSchema,
    NotInstalled,
    Unavailable,
    Timeout,
    Failed,
}

impl Outcome {
    fn label(self) -> &'static str {
        match self {
            Self::Data(_) => "OK_DATA",
            Self::Empty => "EMPTY",
            Self::TextStatus => "TEXT_STATUS",
            Self::BadSchema => "BAD_SCHEMA",
            Self::NotInstalled => "NOT_INSTALLED",
            Self::Unavailable => "UNAVAILABLE",
            Self::Timeout => "TIMEOUT",
            Self::Failed => "FAILED",
        }
    }
}

pub struct Search {
    pub engine: Engine,
    outcome: Outcome,
    rpc: &'static str,
    request_id: Option<String>,
    ms: u128,
    shape: &'static str,
    cards: Vec<Card>,
}

impl Search {
    pub fn count(&self) -> Option<u8> {
        match self.outcome {
            Outcome::Data(count) => Some(count),
            _ => None,
        }
    }

    pub fn into_cards(self) -> Result<Vec<Card>, &'static str> {
        match self.outcome {
            Outcome::Data(_) | Outcome::Empty => Ok(self.cards),
            failure => Err(failure.label()),
        }
    }
}

impl fmt::Display for Search {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "search={} tool={} {} rpc={} request_id={} search_ms={} count={} shape={}",
            self.engine.id(),
            self.engine.tool(),
            self.outcome.label(),
            self.rpc,
            self.request_id.as_deref().unwrap_or("n/a"),
            self.ms,
            self.count().unwrap_or(0),
            self.shape,
        )
    }
}

pub fn directory_summary(value: &Value) -> String {
    Engine::ALL
        .map(|engine| {
            let item = describe(engine, value);
            let present = item.as_ref().filter(|(_, offers)| *offers);
            let shown = match (item.as_ref(), present) {
                (_, Some((version, _))) => format!("{version}/{}", engine.tool()),
                (Some((version, _)), None) => format!("{version}/NO_TOOL"),
                _ => "NOT_VISIBLE".into(),
            };
            format!("{}={shown}", engine.id())
        })
        .join(" ")
}

fn describe(engine: Engine, directory: &Value) -> Option<(String, bool)> {
    let entry = directory
        .as_array()?
        .iter()
        .find(|p| p["id"] == engine.id())?;
    let version = http::identifier(&entry["version"])
        .unwrap_or("UNKNOWN")
        .to_owned();
    let offers = entry["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == engine.tool()));
    Some((version, offers))
}

pub async fn execute(host: &dyn Host, engine: Engine) -> Search {
    execute_query(
        host,
        engine,
        QUERY,
        plan::SearchKind::Web,
        &plan::SearchRules::default(),
    )
    .await
}

pub fn available_engines(directory: &Value) -> Vec<Engine> {
    Engine::ALL
        .into_iter()
        .filter(|engine| describe(*engine, directory).is_some_and(|(_, ok)| ok))
        .collect()
}

pub async fn execute_query(
    host: &dyn Host,
    engine: Engine,
    query: &str,
    kind: plan::SearchKind,
    filters: &plan::SearchRules,
) -> Search {
    let started = Instant::now();
    let mut report = Search {
        engine,
        outcome: Outcome::Unavailable,
        rpc: "NOT_SENT",
        request_id: None,
        ms: 0,
        shape: "n/a",
        cards: Vec::new(),
    };
    let available = host
        .plugins()
        .await
        .ok()
        .and_then(|list| describe(engine, &list));
    if !available.is_some_and(|(_, offers)| offers) {
        report.ms = started.elapsed().as_millis();
        return report;
    }

    match tokio::time::timeout(
        Duration::from_millis(CALL_TIMEOUT_MS + 2_500),
        host.search(
            engine.id(),
            engine.tool(),
            engine.args(query, kind, filters),
            CALL_TIMEOUT_MS,
        ),
    )
    .await
    {
        Err(_) => {
            report.rpc = "TRANSPORT";
            report.outcome = Outcome::Timeout;
        }
        Ok(Err(error)) => {
            report.rpc = "TRANSPORT";
            report.outcome = if error.to_ascii_lowercase().contains("таймаут")
                || error.to_ascii_lowercase().contains("timeout")
            {
                Outcome::Timeout
            } else {
                Outcome::Failed
            };
        }
        Ok(Ok(reply)) => {
            report.request_id = http::identifier(&reply["request_id"]).map(str::to_owned);
            let ms = reply["ms"].as_u64();
            report.rpc = "MALFORMED";
            report.outcome = Outcome::BadSchema;
            if let (Some(_), Some(ms), Some(ok)) = (&report.request_id, ms, reply["ok"].as_bool()) {
                report.ms = ms.into();
                if ok {
                    report.rpc = "OK";
                    (report.outcome, report.shape, report.cards) = parse(engine, &reply["result"]);
                } else if let (Some(code), Some(_)) =
                    (reply["code"].as_str(), reply["error"].as_str())
                {
                    report.rpc = "ERROR";
                    report.outcome = match code {
                        "not_found" => Outcome::NotInstalled,
                        "timeout" => Outcome::Timeout,
                        "busy" | "denied" => Outcome::Unavailable,
                        _ => Outcome::Failed,
                    };
                }
                return report;
            }
        }
    }
    report.ms = started.elapsed().as_millis();
    report
}

fn parse(engine: Engine, payload: &Value) -> (Outcome, &'static str, Vec<Card>) {
    let decoded;
    let (rows, shape) = match engine {
        Engine::Native => (payload["results"].as_array(), "object.results"),
        Engine::Internet => {
            let Some(text) = payload.as_str() else {
                return (Outcome::BadSchema, "unexpected", Vec::new());
            };
            let tail = text.trim_end().rsplit('\n').next().unwrap_or("").trim();
            if !tail.starts_with('[') {
                return (Outcome::TextStatus, "text", Vec::new());
            }
            decoded = serde_json::from_str::<Value>(tail).ok();
            (decoded.as_ref().and_then(Value::as_array), "text.array")
        }
    };
    let Some(rows) = rows else {
        return (Outcome::BadSchema, shape, Vec::new());
    };
    let mut keys = HashSet::new();
    let mut cards = Vec::new();
    for row in rows {
        let Some(key) = card_key(engine, row) else {
            return (Outcome::BadSchema, shape, Vec::new());
        };
        if keys.insert(key.clone()) {
            let title = display_text(
                text(&row["title"])
                    .or_else(|| text(&row["headline"]))
                    .unwrap_or_default(),
                180,
            );
            let excerpt = display_text(text(&row["excerpt"]).unwrap_or_default(), 300);
            let page = display_text(text(&row["text"]).unwrap_or_default(), 3000);
            let published = ["published_at", "published"].iter().find_map(|field| {
                text(&row[*field])
                    .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                    .map(|value| value.timestamp())
            });
            cards.push(Card {
                url: text(&row["url"]).map(|_| key.clone()),
                key,
                title,
                excerpt,
                page,
                published,
            });
        }
        if cards.len() == 5 {
            break;
        }
    }
    let result = if keys.is_empty() {
        Outcome::Empty
    } else {
        Outcome::Data(keys.len() as u8)
    };
    (result, shape, cards)
}

fn display_text(text: &str, limit: usize) -> String {
    let mut in_tag = false;
    let plain: String = text
        .chars()
        .filter_map(|ch| match ch {
            '<' => {
                in_tag = true;
                None
            }
            '>' => {
                in_tag = false;
                Some(' ')
            }
            ch if !in_tag && !ch.is_control() => Some(ch),
            _ => None,
        })
        .take(limit)
        .collect();
    plan::clean(&plain)
}

fn text(value: &Value) -> Option<&str> {
    value.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn card_key(engine: Engine, row: &Value) -> Option<String> {
    if !row.is_object() || !(row["excerpt"].is_string() || row["excerpt"].is_null()) {
        return None;
    }
    let title = match engine {
        Engine::Native => text(&row["title"])?,
        Engine::Internet => text(&row["title"]).or_else(|| text(&row["headline"]))?,
    };
    if let Some(link) = text(&row["url"]) {
        let mut url = Url::parse(link).ok()?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || link.len() > 2048
        {
            return None;
        }
        url.set_fragment(None);
        let mut params: Vec<_> = url
            .query_pairs()
            .filter(|(key, _)| {
                let key = key.to_ascii_lowercase();
                !key.starts_with("utm_")
                    && !matches!(key.as_str(), "gclid" | "fbclid" | "yclid" | "msclkid")
            })
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        params.sort_unstable();
        url.set_query(None);
        if !params.is_empty() {
            url.query_pairs_mut().extend_pairs(params);
        }
        return Some(url.into());
    }
    if engine == Engine::Native || !(row["url"].is_string() || row["url"].is_null()) {
        return None;
    }
    let source = text(&row["source"])
        .or_else(|| text(&row["origin"]))
        .unwrap_or("");
    let date = text(&row["published_at"])
        .or_else(|| text(&row["published"]))
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|at| at.date_naive().to_string())
        .unwrap_or_default();
    Some(
        format!(
            "{}\n{}\n{date}",
            display_text(source, 100),
            display_text(title, 180)
        )
        .to_lowercase(),
    )
}

#[cfg(test)]
pub fn fixture_cards(payload: &Value) -> Vec<Card> {
    parse(Engine::Native, payload).2
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shapes_use_cards_not_sources_or_instructions() {
        assert_eq!(
            parse(
                Engine::Native,
                &json!({"results":[{"title":"a","url":"https://x.test/"}],"sources":[1,2]})
            )
            .0,
            Outcome::Data(1)
        );
        assert_eq!(
            parse(Engine::Native, &json!({"results":[]})).0,
            Outcome::Empty
        );
        assert_eq!(
            parse(Engine::Native, &json!({"results":[{"title":"a"}]})).0,
            Outcome::BadSchema
        );
        assert_eq!(parse(Engine::Internet, &json!("")).0, Outcome::TextStatus);
        assert_eq!(
            parse(
                Engine::Internet,
                &json!("Служебный текст [1]\n[{\"headline\":\"a\",\"url\":\"\"}]\n")
            )
            .0,
            Outcome::Data(1)
        );
        assert_eq!(
            parse(Engine::Internet, &json!("Служебный текст\n[]")).0,
            Outcome::Empty
        );
        assert_eq!(
            parse(Engine::Internet, &json!("Служебный текст\n[42]")).0,
            Outcome::BadSchema
        );
    }

    #[test]
    fn tracking_parameters_and_result_order_do_not_change_count() {
        let first = json!({"title":"a", "url":"https://x.test/doc?id=3"});
        let tracked =
            json!({"title":"a", "url":"https://x.test/doc?utm_source=feed&id=3#headline"});
        let second = json!({"title":"b", "url":"https://x.test/doc?id=4"});
        assert_eq!(
            parse(Engine::Native, &json!({"results":[first, second]})).0,
            Outcome::Data(2)
        );
        assert_eq!(
            parse(Engine::Native, &json!({"results":[second, tracked, first]})).0,
            Outcome::Data(2)
        );
    }

    struct Fake {
        reply: Result<Value, String>,
    }

    impl Host for Fake {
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
        fn search(&self, id: &str, tool: &str, args: Value, timeout: u64) -> Response<'_> {
            assert_eq!(
                (id, tool, timeout),
                ("native-search", "native_search", 30_000)
            );
            assert_eq!(args["query"], QUERY);
            Box::pin(async { self.reply.clone() })
        }
    }

    #[tokio::test]
    async fn rpc_errors_and_timeouts_are_distinct_from_empty_data() {
        for (reply, expected) in [
            (
                Ok(
                    json!({"ok":false,"code":"error","error":"fixture","request_id":"agent-probe:1","ms":12}),
                ),
                Outcome::Failed,
            ),
            (
                Ok(
                    json!({"ok":false,"code":"timeout","error":"fixture","request_id":"agent-probe:2","ms":30000}),
                ),
                Outcome::Timeout,
            ),
            (Err("RPC timeout".into()), Outcome::Timeout),
            (
                Ok(json!({"ok":true,"result":{"results":[]},"request_id":"agent-probe:3","ms":12})),
                Outcome::Empty,
            ),
        ] {
            assert_eq!(
                execute(&Fake { reply }, Engine::Native).await.outcome,
                expected
            );
        }
    }
}
