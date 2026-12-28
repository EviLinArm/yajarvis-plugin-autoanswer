use chrono::{DateTime, Datelike, Days, NaiveTime, TimeDelta, TimeZone, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub schema: u8,
    pub title: String,
    pub source: Source,
    pub trigger: Trigger,
    pub schedule: Schedule,
    pub delivery: Delivery,
    #[serde(default, skip_serializing_if = "SearchRules::is_empty")]
    pub filters: SearchRules,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    Search { query: String, kind: SearchKind },
    Fixture,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchKind {
    News,
    Web,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Trigger {
    NewItem,
    KeywordAny {
        terms: Vec<String>,
    },
    Digest {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        field: Option<ObservationField>,
    },
    Change {
        field: ObservationField,
    },
    Condition {
        field: NumericField,
        operator: Comparison,
        threshold: f64,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ObservationField {
    Title,
    Text { marker: String },
    Number { marker: String, unit: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NumericField {
    pub marker: String,
    pub unit: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Comparison {
    Below,
    AtMost,
    Above,
    AtLeast,
    Equal,
}

impl Comparison {
    pub fn label(self) -> &'static str {
        match self {
            Self::Below => "ниже",
            Self::AtMost => "не выше",
            Self::Above => "выше",
            Self::AtLeast => "не ниже",
            Self::Equal => "равно",
        }
    }

    pub fn matches(self, value: f64, threshold: f64) -> bool {
        match self {
            Self::Below => value < threshold,
            Self::AtMost => value <= threshold,
            Self::Above => value > threshold,
            Self::AtLeast => value >= threshold,
            Self::Equal => value == threshold,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRules {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_hours: Option<u16>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub today: bool,
}

impl SearchRules {
    pub fn is_empty(&self) -> bool {
        self.domain.is_none() && self.max_age_hours.is_none() && !self.today
    }

    fn validate(&mut self) -> Result<(), &'static str> {
        if self.today && self.max_age_hours.is_some()
            || self
                .max_age_hours
                .is_some_and(|hours| !(1..=720).contains(&hours))
        {
            return Err("INVALID_FRESHNESS");
        }
        if let Some(domain) = &mut self.domain {
            *domain = domain.trim().to_ascii_lowercase();
            let valid = domain.len() <= 253
                && domain.split('.').count() >= 2
                && domain.split('.').all(|part| {
                    !part.is_empty()
                        && part.len() <= 63
                        && !part.starts_with('-')
                        && !part.ends_with('-')
                        && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
                && domain
                    .rsplit('.')
                    .next()
                    .is_some_and(|last| last.bytes().any(|b| b.is_ascii_alphabetic()));
            if !valid {
                return Err("INVALID_DOMAIN");
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    Inbox,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Schedule {
    Once {
        at_utc: String,
    },
    Interval {
        minutes: u32,
    },
    Daily {
        local_time: String,
        timezone: String,
    },
    Weekly {
        local_time: String,
        timezone: String,
        weekdays: Vec<u8>,
    },
}

pub fn seconds() -> i64 {
    (crate::unix_ms() / 1000) as i64
}

pub fn clean(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn bounded(text: &mut String, limit: usize) -> bool {
    let valid = !text.chars().any(|c| c.is_control() && !c.is_whitespace());
    *text = clean(text);
    valid && !text.is_empty() && text.chars().count() <= limit
}

impl Plan {
    pub fn spoken(&self) -> String {
        let mode = match &self.trigger {
            Trigger::Digest { field } => match field {
                Some(ObservationField::Number { marker, unit }) => {
                    format!("Сводка по расписанию. Показатель «{marker}», единица «{unit}»")
                }
                Some(ObservationField::Text { marker }) => {
                    format!("Сводка по расписанию. Значение «{marker}»")
                }
                Some(ObservationField::Title) | None => "Сводка по расписанию".into(),
            },
            Trigger::NewItem => "Уведомлять о новых публикациях".into(),
            Trigger::KeywordAny { terms } => format!(
                "Уведомлять о новых публикациях по словам «{}»",
                terms.join(", ")
            ),
            Trigger::Change { field } => match field {
                ObservationField::Title => "Уведомлять об изменении заголовка".into(),
                ObservationField::Text { marker } => {
                    format!("Уведомлять об изменении значения «{marker}»")
                }
                ObservationField::Number { marker, unit } => {
                    format!("Уведомлять об изменении «{marker}», единица «{unit}»")
                }
            },
            Trigger::Condition {
                field,
                operator,
                threshold,
            } => {
                format!(
                    "Уведомлять, когда «{}» {} {} {}",
                    field.marker,
                    operator.label(),
                    threshold,
                    field.unit
                )
            }
        };
        let schedule = match &self.schedule {
            Schedule::Interval { minutes } => format!("интервал {minutes} мин."),
            Schedule::Daily {
                local_time,
                timezone,
            } => format!("ежедневно в {local_time}, часовой пояс {timezone}"),
            Schedule::Weekly {
                local_time,
                timezone,
                weekdays,
            } => {
                const DAYS: [&str; 7] = [
                    "понедельник",
                    "вторник",
                    "среда",
                    "четверг",
                    "пятница",
                    "суббота",
                    "воскресенье",
                ];
                let days = weekdays
                    .iter()
                    .map(|day| DAYS[usize::from(*day - 1)])
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("по дням недели {days} в {local_time}, часовой пояс {timezone}")
            }
            Schedule::Once { at_utc } => format!("один раз, {at_utc}"),
        };
        let source = match &self.source {
            Source::Search {
                query,
                kind: SearchKind::News,
            } => format!("поиск новостей по запросу «{query}»"),
            Source::Search {
                query,
                kind: SearchKind::Web,
            } => format!("поиск в интернете по запросу «{query}»"),
            Source::Fixture => "локальная проверка".into(),
        };
        let domain = self
            .filters
            .domain
            .as_ref()
            .map_or_else(String::new, |host| format!(" Только домен {host}."));
        let freshness = if self.filters.today {
            " Только за сегодня по местному времени колонки.".into()
        } else {
            self.filters
                .max_age_hours
                .map_or_else(String::new, |hours| {
                    format!(" Только за последние {hours} ч.")
                })
        };
        format!(
            "«{}». {mode}. Проверка — {schedule}. Источник — {source}.{domain}{freshness} Результат попадёт в автоответчик.",
            self.title
        )
    }

    pub fn fixture(due: i64) -> Self {
        let at_utc = DateTime::from_timestamp(due, 0)
            .unwrap_or_default()
            .to_rfc3339();
        Self {
            schema: 1,
            title: "Тест планировщика".into(),
            source: Source::Fixture,
            trigger: Trigger::Digest { field: None },
            schedule: Schedule::Once { at_utc },
            delivery: Delivery::Inbox,
            filters: SearchRules::default(),
        }
    }

    pub fn validate(mut self, internal: bool) -> Result<Self, &'static str> {
        if self.schema != 1 || !bounded(&mut self.title, 100) {
            return Err("INVALID_PLAN");
        }
        match &mut self.source {
            Source::Search { query, .. } => {
                if !bounded(query, 200) {
                    return Err("INVALID_SOURCE");
                }
            }
            Source::Fixture if internal => {}
            _ => return Err("INVALID_SOURCE"),
        }
        if let Trigger::KeywordAny { terms } = &mut self.trigger {
            if terms.is_empty()
                || terms.len() > 10
                || terms.iter_mut().any(|term| !bounded(term, 32))
            {
                return Err("INVALID_FILTER");
            }
            for term in &mut *terms {
                *term = term.to_lowercase();
            }
            terms.sort_unstable();
            terms.dedup();
        }
        self.filters.validate()?;
        match &mut self.trigger {
            Trigger::Change {
                field: ObservationField::Title,
            } => {}
            Trigger::Change {
                field: ObservationField::Text { marker },
            }
            | Trigger::Digest {
                field: Some(ObservationField::Text { marker }),
            } => {
                if !bounded(marker, 80) {
                    return Err("INVALID_OBSERVATION");
                }
            }
            Trigger::Change {
                field: ObservationField::Number { marker, unit },
            }
            | Trigger::Digest {
                field: Some(ObservationField::Number { marker, unit }),
            }
            | Trigger::Condition {
                field: NumericField { marker, unit },
                ..
            } => {
                if !bounded(marker, 80) || !bounded(unit, 24) {
                    return Err("INVALID_OBSERVATION");
                }
            }
            _ => {}
        }
        if self.trigger.uses_observation() && self.filters.domain.is_none() {
            return Err("OBSERVATION_REQUIRES_DOMAIN");
        }
        if let Trigger::Condition { threshold, .. } = &self.trigger
            && (!threshold.is_finite() || threshold.abs() > 1e12)
        {
            return Err("INVALID_THRESHOLD");
        }
        if matches!(self.schedule, Schedule::Once { .. })
            && !matches!(self.trigger, Trigger::Digest { .. })
        {
            return Err("ONCE_REQUIRES_DIGEST");
        }
        self.schedule.canonicalize()?;
        Ok(self)
    }

    pub fn topic_key(&self) -> String {
        match &self.source {
            Source::Search { query, kind } => {
                let key = format!("{kind:?}:{}", clean(query).to_lowercase());
                match self.trigger {
                    Trigger::Change { .. } => format!("change:{key}"),
                    Trigger::Condition { .. } => format!("condition:{key}"),
                    _ => key,
                }
            }
            Source::Fixture => "fixture".into(),
        }
    }

    pub fn same_intent(&self, other: &Self) -> bool {
        self.topic_key() == other.topic_key()
            && self.trigger == other.trigger
            && self.schedule == other.schedule
            && self.delivery == other.delivery
            && self.filters == other.filters
    }
}

impl Trigger {
    pub fn uses_observation(&self) -> bool {
        matches!(
            self,
            Self::Change { .. } | Self::Condition { .. } | Self::Digest { field: Some(_) }
        )
    }
}

impl Schedule {
    fn canonicalize(&mut self) -> Result<(), &'static str> {
        match self {
            Self::Once { at_utc } => {
                let time = DateTime::parse_from_rfc3339(at_utc).map_err(|_| "INVALID_TIME")?;
                *at_utc = time.with_timezone(&Utc).to_rfc3339();
            }
            Self::Interval { minutes } if !(15..=10_080).contains(minutes) => {
                return Err("INVALID_INTERVAL");
            }
            Self::Interval { .. } => {}
            Self::Daily {
                local_time,
                timezone,
            }
            | Self::Weekly {
                local_time,
                timezone,
                ..
            } => {
                parse_clock(local_time, timezone)?;
            }
        }
        if let Self::Weekly { weekdays, .. } = self {
            if weekdays.is_empty()
                || weekdays.len() > 7
                || weekdays.iter().any(|d| !(1..=7).contains(d))
            {
                return Err("INVALID_WEEKDAYS");
            }
            weekdays.sort_unstable();
            weekdays.dedup();
        }
        Ok(())
    }

    pub fn first(&self, now: i64) -> Result<i64, &'static str> {
        self.next(now, now)?.ok_or("PAST_DUE")
    }

    pub fn next(&self, phase: i64, now: i64) -> Result<Option<i64>, &'static str> {
        match self {
            Self::Once { at_utc } => {
                let at = DateTime::parse_from_rfc3339(at_utc).map_err(|_| "INVALID_TIME")?;
                let due = at.timestamp() + i64::from(at.timestamp_subsec_nanos() != 0);
                Ok((due > now).then_some(due))
            }
            Self::Interval { minutes } => {
                let period = i64::from(*minutes) * 60;
                if period == 0 {
                    return Err("INVALID_INTERVAL");
                }
                let periods = (now - phase).div_euclid(period).max(0) + 1;
                Ok(Some(phase + periods * period))
            }
            Self::Daily {
                local_time,
                timezone,
            } => next_calendar(local_time, timezone, &[], now).map(Some),
            Self::Weekly {
                local_time,
                timezone,
                weekdays,
            } => next_calendar(local_time, timezone, weekdays, now).map(Some),
        }
    }
}

fn parse_clock(time: &str, zone: &str) -> Result<(NaiveTime, Tz), &'static str> {
    if time.len() != 5 {
        return Err("INVALID_TIME");
    }
    let time = NaiveTime::parse_from_str(time, "%H:%M").map_err(|_| "INVALID_TIME")?;
    let zone = zone.parse().map_err(|_| "INVALID_TIMEZONE")?;
    Ok((time, zone))
}

fn next_calendar(time: &str, zone: &str, days: &[u8], now: i64) -> Result<i64, &'static str> {
    let (time, zone) = parse_clock(time, zone)?;
    let date = DateTime::from_timestamp(now, 0)
        .ok_or("INVALID_TIME")?
        .with_timezone(&zone)
        .date_naive();
    for offset in 0..15 {
        let day = date
            .checked_add_days(Days::new(offset))
            .ok_or("INVALID_TIME")?;
        if !days.is_empty() && !days.contains(&(day.weekday().number_from_monday() as u8)) {
            continue;
        }
        let mut local = day.and_time(time);
        for _ in 0..=2880 {
            if let Some(candidate) = zone.from_local_datetime(&local).earliest() {
                if candidate.timestamp() > now {
                    return Ok(candidate.timestamp());
                }
                break;
            }
            local = local
                .checked_add_signed(TimeDelta::minutes(1))
                .ok_or("INVALID_TIME")?;
        }
    }
    Err("INVALID_TIME")
}

#[cfg(test)]
mod tests {
    use super::*;
    fn timestamp(text: &str) -> i64 {
        DateTime::parse_from_rfc3339(text).unwrap().timestamp()
    }

    #[test]
    fn supplied_calendar_vectors_and_clock_changes() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/time.json")).unwrap();
        let schedules = [
            Schedule::Daily {
                local_time: "09:00".into(),
                timezone: "Asia/Vladivostok".into(),
            },
            Schedule::Weekly {
                local_time: "09:00".into(),
                timezone: "Asia/Vladivostok".into(),
                weekdays: vec![1],
            },
            Schedule::Interval { minutes: 180 },
        ];
        for (case, schedule) in cases.as_array().unwrap().iter().zip(schedules) {
            let now = timestamp(case["now"].as_str().unwrap());
            let phase = case["due"].as_str().map_or(now, timestamp);
            assert_eq!(
                schedule.next(phase, now),
                Ok(Some(timestamp(case["next"].as_str().unwrap())))
            );
        }
        let spring = Schedule::Daily {
            local_time: "02:30".into(),
            timezone: "America/New_York".into(),
        };
        assert_eq!(
            spring.first(timestamp("2026-03-08T05:00:00Z")),
            Ok(timestamp("2026-03-08T07:00:00Z"))
        );
        let fall = Schedule::Daily {
            local_time: "01:30".into(),
            timezone: "America/New_York".into(),
        };
        assert_eq!(
            fall.first(timestamp("2026-11-01T05:40:00Z")),
            Ok(timestamp("2026-11-02T06:30:00Z"))
        );
    }
}
