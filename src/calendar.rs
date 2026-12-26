//! Trading-session calendar for the US (NYSE/Nasdaq) and KR (KRX) markets.
//!
//! Built-in rules cover weekends, recurring holidays, observed holidays and
//! scheduled early closes. A JSON override file can add closures, change
//! session hours for a date (delayed open / early close) or force a date open.

use std::collections::BTreeMap;
use std::path::Path;

use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Utc, Weekday};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

/// Supported markets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum Market {
    /// NYSE / Nasdaq, America/New_York.
    #[default]
    #[serde(rename = "US", alias = "us")]
    Us,
    /// Korea Exchange, Asia/Seoul.
    #[serde(rename = "KR", alias = "kr")]
    Kr,
}

impl Market {
    pub fn as_str(self) -> &'static str {
        match self {
            Market::Us => "US",
            Market::Kr => "KR",
        }
    }

    pub fn timezone(self) -> Tz {
        match self {
            Market::Us => chrono_tz::America::New_York,
            Market::Kr => chrono_tz::Asia::Seoul,
        }
    }

    fn regular_hours(self) -> (NaiveTime, NaiveTime) {
        match self {
            Market::Us => (hm(9, 30), hm(16, 0)),
            Market::Kr => (hm(9, 0), hm(15, 30)),
        }
    }
}

fn hm(h: u32, m: u32) -> NaiveTime {
    NaiveTime::from_hms_opt(h, m, 0).expect("valid time")
}

/// Session classification for one instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    Open,
    PreOpen,
    PostClose,
    Weekend,
    Holiday,
}

/// Result of a session check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionInfo {
    pub market: Market,
    pub at_utc: DateTime<Utc>,
    pub local_time: String,
    pub local_date: String,
    pub phase: SessionPhase,
    pub is_open: bool,
    pub early_close: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_open: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_close: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Per-date override entry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DayOverride {
    /// Force the date closed.
    #[serde(default)]
    pub closed: bool,
    /// Force the date open even if built-in rules mark it closed.
    #[serde(default)]
    pub open: bool,
    /// Local session open, "HH:MM".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_open: Option<String>,
    /// Local session close, "HH:MM".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_close: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// JSON override document: market code -> date (YYYY-MM-DD) -> entry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalendarOverrides {
    #[serde(default, rename = "US", alias = "us")]
    pub us: BTreeMap<String, DayOverride>,
    #[serde(default, rename = "KR", alias = "kr")]
    pub kr: BTreeMap<String, DayOverride>,
}

#[derive(Debug, thiserror::Error)]
pub enum CalendarError {
    #[error("cannot read calendar override file: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid calendar override JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid calendar override for {market} {date}: {message}")]
    Invalid {
        market: &'static str,
        date: String,
        message: String,
    },
}

/// Calendar with optional overrides.
#[derive(Debug, Clone, Default)]
pub struct MarketCalendar {
    overrides: CalendarOverrides,
}

#[derive(Debug, Clone)]
struct DayPlan {
    closed: Option<SessionPhase>,
    open: NaiveTime,
    close: NaiveTime,
    early_close: bool,
    note: Option<String>,
}

impl MarketCalendar {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_overrides(overrides: CalendarOverrides) -> Result<Self, CalendarError> {
        validate_overrides(Market::Us, &overrides.us)?;
        validate_overrides(Market::Kr, &overrides.kr)?;
        Ok(Self { overrides })
    }

    pub fn load_overrides(path: &Path) -> Result<Self, CalendarError> {
        let text = std::fs::read_to_string(path)?;
        let overrides: CalendarOverrides = serde_json::from_str(&text)?;
        Self::from_overrides(overrides)
    }

    pub fn override_count(&self) -> usize {
        self.overrides.us.len() + self.overrides.kr.len()
    }

    fn override_for(&self, market: Market, date: NaiveDate) -> Option<&DayOverride> {
        let key = date.format("%Y-%m-%d").to_string();
        match market {
            Market::Us => self.overrides.us.get(&key),
            Market::Kr => self.overrides.kr.get(&key),
        }
    }

    fn plan(&self, market: Market, date: NaiveDate) -> DayPlan {
        let (mut open, mut close) = market.regular_hours();
        let mut early_close = false;
        let mut note = None;
        let mut closed = None;

        if matches!(date.weekday(), Weekday::Sat | Weekday::Sun) {
            closed = Some(SessionPhase::Weekend);
        } else {
            match market {
                Market::Us => {
                    if let Some(name) = us_holiday(date) {
                        closed = Some(SessionPhase::Holiday);
                        note = Some(name.to_string());
                    } else if us_early_close(date) {
                        close = hm(13, 0);
                        early_close = true;
                        note = Some("early close".to_string());
                    }
                }
                Market::Kr => {
                    if let Some(name) = kr_holiday(date) {
                        closed = Some(SessionPhase::Holiday);
                        note = Some(name.to_string());
                    } else if kr_first_trading_day(date) {
                        open = hm(10, 0);
                        note = Some("first trading day of the year: delayed open".to_string());
                    }
                }
            }
        }

        if let Some(ov) = self.override_for(market, date) {
            if ov.closed {
                closed = Some(SessionPhase::Holiday);
            } else if ov.open || ov.session_open.is_some() || ov.session_close.is_some() {
                closed = None;
            }
            if let Some(t) = ov.session_open.as_deref().and_then(parse_hm) {
                open = t;
            }
            if let Some(t) = ov.session_close.as_deref().and_then(parse_hm) {
                if t < close {
                    early_close = true;
                }
                close = t;
            }
            if ov.note.is_some() {
                note = ov.note.clone();
            }
        }

        DayPlan {
            closed,
            open,
            close,
            early_close,
            note,
        }
    }

    /// Classify the session for market at the given instant.
    pub fn session_at(&self, market: Market, at: DateTime<Utc>) -> SessionInfo {
        let tz = market.timezone();
        let local = at.with_timezone(&tz);
        let date = local.date_naive();
        let time = local.time();
        let plan = self.plan(market, date);

        let phase = match plan.closed {
            Some(p) => p,
            None if time < plan.open => SessionPhase::PreOpen,
            None if time >= plan.close => SessionPhase::PostClose,
            None => SessionPhase::Open,
        };
        let closed_day = plan.closed.is_some();
        SessionInfo {
            market,
            at_utc: at,
            local_time: local.format("%Y-%m-%dT%H:%M:%S%:z").to_string(),
            local_date: date.format("%Y-%m-%d").to_string(),
            phase,
            is_open: phase == SessionPhase::Open,
            early_close: plan.early_close && !closed_day,
            session_open: (!closed_day).then(|| plan.open.format("%H:%M").to_string()),
            session_close: (!closed_day).then(|| plan.close.format("%H:%M").to_string()),
            note: plan.note,
        }
    }
}

fn parse_hm(s: &str) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(s.trim(), "%H:%M").ok()
}

fn validate_overrides(
    market: Market,
    map: &BTreeMap<String, DayOverride>,
) -> Result<(), CalendarError> {
    for (date, entry) in map {
        let invalid = |message: String| CalendarError::Invalid {
            market: market.as_str(),
            date: date.clone(),
            message,
        };
        NaiveDate::parse_from_str(date, "%Y-%m-%d")
            .map_err(|_| invalid("date must be YYYY-MM-DD".into()))?;
        if entry.closed && entry.open {
            return Err(invalid("closed and open cannot both be true".into()));
        }
        for (label, value) in [
            ("session_open", &entry.session_open),
            ("session_close", &entry.session_close),
        ] {
            if let Some(v) = value {
                if parse_hm(v).is_none() {
                    return Err(invalid(format!("{label} must be HH:MM")));
                }
            }
        }
    }
    Ok(())
}

fn date(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).expect("valid date")
}

fn nth_weekday(year: i32, month: u32, weekday: Weekday, n: u32) -> NaiveDate {
    let first = date(year, month, 1);
    let offset = (7 + weekday.num_days_from_monday() as i64
        - first.weekday().num_days_from_monday() as i64)
        % 7;
    first + Duration::days(offset + 7 * (n as i64 - 1))
}

fn last_weekday(year: i32, month: u32, weekday: Weekday) -> NaiveDate {
    let next_month_first = if month == 12 {
        date(year + 1, 1, 1)
    } else {
        date(year, month + 1, 1)
    };
    let mut d = next_month_first - Duration::days(1);
    while d.weekday() != weekday {
        d -= Duration::days(1);
    }
    d
}

/// Gregorian Easter Sunday (anonymous algorithm).
fn easter_sunday(year: i32) -> NaiveDate {
    let a = year % 19;
    let b = year / 100;
    let c = year % 100;
    let d = b / 4;
    let e = b % 4;
    let f = (b + 8) / 25;
    let g = (b - f + 1) / 3;
    let h = (19 * a + b - d - g + 15) % 30;
    let i = c / 4;
    let k = c % 4;
    let l = (32 + 2 * e + 2 * i - h - k) % 7;
    let m = (a + 11 * h + 22 * l) / 451;
    let month = (h + l - 7 * m + 114) / 31;
    let day = ((h + l - 7 * m + 114) % 31) + 1;
    date(year, month as u32, day as u32)
}

/// Saturday holidays are observed on Friday, Sunday holidays on Monday.
fn observed(d: NaiveDate) -> NaiveDate {
    match d.weekday() {
        Weekday::Sat => d - Duration::days(1),
        Weekday::Sun => d + Duration::days(1),
        _ => d,
    }
}

/// US equity market full-day holiday name, if any.
pub fn us_holiday(d: NaiveDate) -> Option<&'static str> {
    let y = d.year();
    let new_year = date(y, 1, 1);
    // A Saturday New Year's Day is not observed on the preceding Friday.
    if d == new_year && new_year.weekday() != Weekday::Sat {
        return Some("New Year's Day");
    }
    if new_year.weekday() == Weekday::Sun && d == new_year + Duration::days(1) {
        return Some("New Year's Day (observed)");
    }
    if d == nth_weekday(y, 1, Weekday::Mon, 3) {
        return Some("Martin Luther King Jr. Day");
    }
    if d == nth_weekday(y, 2, Weekday::Mon, 3) {
        return Some("Washington's Birthday");
    }
    if d == easter_sunday(y) - Duration::days(2) {
        return Some("Good Friday");
    }
    if d == last_weekday(y, 5, Weekday::Mon) {
        return Some("Memorial Day");
    }
    if y >= 2022 && d == observed(date(y, 6, 19)) {
        return Some("Juneteenth National Independence Day");
    }
    if d == observed(date(y, 7, 4)) {
        return Some("Independence Day");
    }
    if d == nth_weekday(y, 9, Weekday::Mon, 1) {
        return Some("Labor Day");
    }
    if d == nth_weekday(y, 11, Weekday::Thu, 4) {
        return Some("Thanksgiving Day");
    }
    if d == observed(date(y, 12, 25)) {
        return Some("Christmas Day");
    }
    None
}

/// US equity market scheduled 13:00 early close.
pub fn us_early_close(d: NaiveDate) -> bool {
    if matches!(d.weekday(), Weekday::Sat | Weekday::Sun) || us_holiday(d).is_some() {
        return false;
    }
    let y = d.year();
    let thanksgiving = nth_weekday(y, 11, Weekday::Thu, 4);
    if d == thanksgiving + Duration::days(1) {
        return true;
    }
    if d == date(y, 12, 24) {
        return true;
    }
    // July 3 closes early when Independence Day falls on a weekday Tuesday-Friday,
    // i.e. July 3 is itself a trading day immediately before the holiday.
    if d == date(y, 7, 3)
        && matches!(
            date(y, 7, 4).weekday(),
            Weekday::Tue | Weekday::Wed | Weekday::Thu | Weekday::Fri
        )
    {
        return true;
    }
    false
}

/// Built-in KRX closures on weekdays (public holidays, substitute holidays,
/// election days and the year-end closure). Dates outside 2025-2028 rely on
/// weekend rules only and should be supplied through the override file.
const KR_CLOSURES: &[(&str, &str)] = &[
    ("2025-01-01", "New Year's Day"),
    ("2025-01-27", "Seollal holiday"),
    ("2025-01-28", "Seollal"),
    ("2025-01-29", "Seollal holiday"),
    ("2025-01-30", "Seollal holiday"),
    ("2025-03-03", "Independence Movement Day (substitute)"),
    ("2025-05-01", "Labor Day"),
    ("2025-05-05", "Children's Day / Buddha's Birthday"),
    ("2025-05-06", "Substitute holiday"),
    ("2025-06-03", "Presidential election"),
    ("2025-06-06", "Memorial Day"),
    ("2025-08-15", "Liberation Day"),
    ("2025-10-03", "National Foundation Day"),
    ("2025-10-06", "Chuseok holiday"),
    ("2025-10-07", "Chuseok"),
    ("2025-10-08", "Chuseok holiday"),
    ("2025-10-09", "Hangul Day"),
    ("2025-12-25", "Christmas Day"),
    ("2025-12-31", "Year-end closure"),
    ("2026-01-01", "New Year's Day"),
    ("2026-02-16", "Seollal holiday"),
    ("2026-02-17", "Seollal"),
    ("2026-02-18", "Seollal holiday"),
    ("2026-03-02", "Independence Movement Day (substitute)"),
    ("2026-05-01", "Labor Day"),
    ("2026-05-05", "Children's Day"),
    ("2026-05-25", "Buddha's Birthday (substitute)"),
    ("2026-06-03", "Local election"),
    ("2026-07-17", "Constitution Day"),
    ("2026-08-17", "Liberation Day (substitute)"),
    ("2026-09-24", "Chuseok holiday"),
    ("2026-09-25", "Chuseok"),
    ("2026-10-05", "National Foundation Day (substitute)"),
    ("2026-10-09", "Hangul Day"),
    ("2026-12-25", "Christmas Day"),
    ("2026-12-31", "Year-end closure"),
    ("2027-01-01", "New Year's Day"),
    ("2027-02-08", "Seollal holiday"),
    ("2027-02-09", "Seollal (substitute)"),
    ("2027-03-01", "Independence Movement Day"),
    ("2027-05-03", "Labor Day (substitute)"),
    ("2027-05-05", "Children's Day"),
    ("2027-05-13", "Buddha's Birthday"),
    ("2027-07-19", "Constitution Day (substitute)"),
    ("2027-08-16", "Liberation Day (substitute)"),
    ("2027-09-14", "Chuseok holiday"),
    ("2027-09-15", "Chuseok"),
    ("2027-09-16", "Chuseok holiday"),
    ("2027-10-04", "National Foundation Day (substitute)"),
    ("2027-10-11", "Hangul Day (substitute)"),
    ("2027-12-27", "Christmas Day (substitute)"),
    ("2027-12-31", "Year-end closure"),
    ("2028-01-26", "Seollal holiday"),
    ("2028-01-27", "Seollal"),
    ("2028-01-28", "Seollal holiday"),
    ("2028-03-01", "Independence Movement Day"),
    ("2028-05-01", "Labor Day"),
    ("2028-05-02", "Buddha's Birthday"),
    ("2028-05-05", "Children's Day"),
    ("2028-06-06", "Memorial Day"),
    ("2028-08-15", "Liberation Day"),
    ("2028-10-02", "Chuseok holiday"),
    ("2028-10-03", "Chuseok / National Foundation Day"),
    ("2028-10-04", "Chuseok holiday"),
    ("2028-10-05", "Substitute holiday"),
    ("2028-10-09", "Hangul Day"),
    ("2028-12-25", "Christmas Day"),
    ("2028-12-29", "Year-end closure"),
];

pub fn kr_holiday(d: NaiveDate) -> Option<&'static str> {
    let key = d.format("%Y-%m-%d").to_string();
    KR_CLOSURES
        .iter()
        .find(|(day, _)| *day == key)
        .map(|(_, name)| *name)
}

/// The first weekday session of the year on KRX opens at 10:00.
pub fn kr_first_trading_day(d: NaiveDate) -> bool {
    if matches!(d.weekday(), Weekday::Sat | Weekday::Sun) || kr_holiday(d).is_some() {
        return false;
    }
    let mut prev = d - Duration::days(1);
    while prev.year() == d.year() {
        if !matches!(prev.weekday(), Weekday::Sat | Weekday::Sun) && kr_holiday(prev).is_none() {
            return false;
        }
        prev -= Duration::days(1);
    }
    true
}

/// Convenience for building an instant from a local wall-clock time.
pub fn local_instant(
    market: Market,
    y: i32,
    m: u32,
    d: u32,
    hh: u32,
    mm: u32,
) -> Option<DateTime<Utc>> {
    let naive = date(y, m, d).and_hms_opt(hh, mm, 0)?;
    market
        .timezone()
        .from_local_datetime(&naive)
        .single()
        .map(|dt| dt.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(market: Market, y: i32, m: u32, d: u32, hh: u32, mm: u32) -> SessionInfo {
        MarketCalendar::new().session_at(market, local_instant(market, y, m, d, hh, mm).unwrap())
    }

    fn ymd(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn us_regular_session_boundaries() {
        assert_eq!(
            at(Market::Us, 2026, 6, 2, 9, 29).phase,
            SessionPhase::PreOpen
        );
        assert!(at(Market::Us, 2026, 6, 2, 9, 30).is_open);
        assert!(at(Market::Us, 2026, 6, 2, 15, 59).is_open);
        assert_eq!(
            at(Market::Us, 2026, 6, 2, 16, 0).phase,
            SessionPhase::PostClose
        );
        assert_eq!(
            at(Market::Us, 2026, 6, 6, 12, 0).phase,
            SessionPhase::Weekend
        );
    }

    #[test]
    fn us_holidays_match_published_2026_2028_schedule() {
        let expected: &[(&str, &[&str])] = &[
            (
                "2026",
                &[
                    "2026-01-01",
                    "2026-01-19",
                    "2026-02-16",
                    "2026-04-03",
                    "2026-05-25",
                    "2026-06-19",
                    "2026-07-03",
                    "2026-09-07",
                    "2026-11-26",
                    "2026-12-25",
                ],
            ),
            (
                "2027",
                &[
                    "2027-01-01",
                    "2027-01-18",
                    "2027-02-15",
                    "2027-03-26",
                    "2027-05-31",
                    "2027-06-18",
                    "2027-07-05",
                    "2027-09-06",
                    "2027-11-25",
                    "2027-12-24",
                ],
            ),
            (
                "2028",
                &[
                    "2028-01-17",
                    "2028-02-21",
                    "2028-04-14",
                    "2028-05-29",
                    "2028-06-19",
                    "2028-07-04",
                    "2028-09-04",
                    "2028-11-23",
                    "2028-12-25",
                ],
            ),
        ];
        for (year, days) in expected {
            let y: i32 = year.parse().unwrap();
            let mut computed = Vec::new();
            let mut d = date(y, 1, 1);
            while d.year() == y {
                if !matches!(d.weekday(), Weekday::Sat | Weekday::Sun) && us_holiday(d).is_some() {
                    computed.push(d.format("%Y-%m-%d").to_string());
                }
                d += Duration::days(1);
            }
            assert_eq!(computed, *days, "US holidays {year}");
        }
        // Saturday New Year's Day 2028 is not observed on Friday 2027-12-31.
        assert!(us_holiday(ymd("2027-12-31")).is_none());
    }

    #[test]
    fn us_early_closes_match_published_schedule() {
        let mut early = Vec::new();
        for y in 2026..=2028 {
            let mut d = date(y, 1, 1);
            while d.year() == y {
                if us_early_close(d) {
                    early.push(d.format("%Y-%m-%d").to_string());
                }
                d += Duration::days(1);
            }
        }
        assert_eq!(
            early,
            vec![
                "2026-11-27",
                "2026-12-24",
                "2027-11-26",
                "2028-07-03",
                "2028-11-24"
            ]
        );

        let before = at(Market::Us, 2026, 11, 27, 12, 59);
        assert!(before.is_open && before.early_close);
        assert_eq!(before.session_close.as_deref(), Some("13:00"));
        let after = at(Market::Us, 2026, 12, 24, 13, 0);
        assert!(!after.is_open);
        assert_eq!(after.phase, SessionPhase::PostClose);
        assert_eq!(
            at(Market::Us, 2026, 11, 26, 11, 0).phase,
            SessionPhase::Holiday
        );
    }

    #[test]
    fn kr_regular_session_holidays_and_delayed_open() {
        assert_eq!(
            at(Market::Kr, 2026, 6, 2, 8, 59).phase,
            SessionPhase::PreOpen
        );
        assert!(at(Market::Kr, 2026, 6, 2, 9, 0).is_open);
        assert!(at(Market::Kr, 2026, 6, 2, 15, 29).is_open);
        assert_eq!(
            at(Market::Kr, 2026, 6, 2, 15, 30).phase,
            SessionPhase::PostClose
        );
        assert_eq!(
            at(Market::Kr, 2026, 9, 25, 10, 0).phase,
            SessionPhase::Holiday
        );
        assert_eq!(
            at(Market::Kr, 2026, 12, 31, 10, 0).phase,
            SessionPhase::Holiday
        );
        assert_eq!(
            at(Market::Kr, 2027, 12, 27, 10, 0).phase,
            SessionPhase::Holiday
        );

        // First trading day of 2026 (Jan 2) and 2027 (Jan 4) open at 10:00.
        assert_eq!(
            at(Market::Kr, 2026, 1, 2, 9, 30).phase,
            SessionPhase::PreOpen
        );
        assert!(at(Market::Kr, 2026, 1, 2, 10, 0).is_open);
        assert_eq!(
            at(Market::Kr, 2027, 1, 4, 9, 30).phase,
            SessionPhase::PreOpen
        );
        assert!(at(Market::Kr, 2027, 1, 4, 10, 0).is_open);
        assert!(at(Market::Kr, 2026, 1, 5, 9, 0).is_open);
    }

    #[test]
    fn overrides_support_closure_delayed_open_and_early_close() {
        let json = r#"{
          "KR": {
            "2026-11-19": {"session_open": "10:00", "session_close": "16:30", "note": "exam day delayed open"},
            "2026-06-02": {"closed": true, "note": "special closure"}
          },
          "US": {
            "2026-06-06": {"open": true}
          }
        }"#;
        let overrides: CalendarOverrides = serde_json::from_str(json).unwrap();
        let cal = MarketCalendar::from_overrides(overrides).unwrap();
        assert_eq!(cal.override_count(), 3);

        let s = cal.session_at(
            Market::Kr,
            local_instant(Market::Kr, 2026, 11, 19, 9, 30).unwrap(),
        );
        assert_eq!(s.phase, SessionPhase::PreOpen);
        let s = cal.session_at(
            Market::Kr,
            local_instant(Market::Kr, 2026, 11, 19, 16, 0).unwrap(),
        );
        assert!(s.is_open);
        let s = cal.session_at(
            Market::Kr,
            local_instant(Market::Kr, 2026, 6, 2, 10, 0).unwrap(),
        );
        assert_eq!(s.phase, SessionPhase::Holiday);
        let s = cal.session_at(
            Market::Us,
            local_instant(Market::Us, 2026, 6, 6, 10, 0).unwrap(),
        );
        assert!(s.is_open);
    }

    #[test]
    fn invalid_overrides_are_rejected() {
        let bad_date: CalendarOverrides =
            serde_json::from_str(r#"{"US": {"2026-13-01": {"closed": true}}}"#).unwrap();
        assert!(MarketCalendar::from_overrides(bad_date).is_err());
        let bad_time: CalendarOverrides =
            serde_json::from_str(r#"{"KR": {"2026-11-19": {"session_open": "25:00"}}}"#).unwrap();
        assert!(MarketCalendar::from_overrides(bad_time).is_err());
    }
}
