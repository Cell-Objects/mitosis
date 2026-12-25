use crate::wake::civil_from_days;
use crate::Ms;

pub const RESERVED_CLASS: &str = ".cron";

pub fn reserved_cell(script_name: &str) -> String {
    format!("{RESERVED_CLASS}:{script_name}")
}

const MAX_LOOKAHEAD_DAYS: usize = 146_097;

const MINUTE: Field = Field {
    name: "minute",
    min: 0,
    max: 59,
    names: &[],
};
const HOUR: Field = Field {
    name: "hour",
    min: 0,
    max: 23,
    names: &[],
};
const DAY_OF_MONTH: Field = Field {
    name: "day of month",
    min: 1,
    max: 31,
    names: &[],
};
const MONTH: Field = Field {
    name: "month",
    min: 1,
    max: 12,
    names: &[
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ],
};
const DAY_OF_WEEK: Field = Field {
    name: "day of week",
    min: 1,
    max: 7,
    names: &["sun", "mon", "tue", "wed", "thu", "fri", "sat"],
};

struct Field {
    name: &'static str,
    min: u32,
    max: u32,
    names: &'static [&'static str],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cron {
    text: String,
    minute: u64,
    hour: u32,
    month: u16,
    day_of_month: DayOfMonth,
    day_of_week: DayOfWeek,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum DayOfMonth {
    All,
    Days(u32),
    Last,
    LastOffset(u32),
    LastWeekday,
    LastOffsetWeekday(u32),
    ClosestWeekday(u32),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum DayOfWeek {
    All,
    Days(u8),
    Last(u32),
    Nth(u32, u32),
}

impl Cron {
    pub fn text(&self) -> &str {
        &self.text
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CronError {
    pub expression: String,
    pub message: String,
}

impl std::fmt::Display for CronError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cron expression {:?}: {}", self.expression, self.message)
    }
}

impl std::error::Error for CronError {}

pub fn parse(expression: &str) -> Result<Cron, CronError> {
    let fail = |message: String| CronError {
        expression: expression.to_string(),
        message,
    };
    let fields: Vec<&str> = expression.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(fail(format!(
            "expected 5 fields (minute hour day-of-month month day-of-week), found {}",
            fields.len()
        )));
    }
    let minute = parse_field(fields[0], &MINUTE).map_err(&fail)?;
    let hour = parse_field(fields[1], &HOUR).map_err(&fail)?;
    let day_of_month = parse_day_of_month(fields[2]).map_err(&fail)?;
    let month = parse_field(fields[3], &MONTH).map_err(&fail)?;
    let day_of_week = parse_day_of_week(fields[4]).map_err(&fail)?;
    Ok(Cron {
        text: expression.trim().to_string(),
        minute,
        hour: hour as u32,
        month: month as u16,
        day_of_month,
        day_of_week,
    })
}

fn parse_day_of_month(text: &str) -> Result<DayOfMonth, String> {
    if text == "*" {
        return Ok(DayOfMonth::All);
    }
    if let Some(rest) = text.strip_prefix('L') {
        return match rest {
            "" => Ok(DayOfMonth::Last),
            "W" => Ok(DayOfMonth::LastWeekday),
            _ => {
                let (digits, weekday) = match rest.strip_suffix('W') {
                    Some(digits) => (digits, true),
                    None => (rest, false),
                };
                let offset = digits.strip_prefix('-').ok_or_else(|| {
                    format!("day of month field has an unreadable `L` form in {text:?}")
                })?;
                let offset = parse_digits(offset).ok_or_else(|| {
                    format!("day of month field has a non-numeric `L` offset in {text:?}")
                })?;
                if !(1..=30).contains(&offset) {
                    return Err(format!(
                        "day of month field has an `L` offset {offset} outside 1-30"
                    ));
                }
                if weekday {
                    Ok(DayOfMonth::LastOffsetWeekday(offset))
                } else {
                    Ok(DayOfMonth::LastOffset(offset))
                }
            }
        };
    }
    if let Some(day) = text.strip_suffix('W') {
        return Ok(DayOfMonth::ClosestWeekday(parse_value(day, &DAY_OF_MONTH)?));
    }
    Ok(DayOfMonth::Days(parse_field(text, &DAY_OF_MONTH)? as u32))
}

fn parse_day_of_week(text: &str) -> Result<DayOfWeek, String> {
    if text == "*" {
        return Ok(DayOfWeek::All);
    }
    if text == "L" {
        return Ok(DayOfWeek::Days(1 << 6));
    }
    if let Some(day) = text.strip_suffix('L') {
        return Ok(DayOfWeek::Last(parse_value(day, &DAY_OF_WEEK)? - 1));
    }
    if let Some((day, nth)) = text.split_once('#') {
        let day = parse_value(day, &DAY_OF_WEEK)? - 1;
        let nth = parse_digits(nth)
            .ok_or_else(|| format!("day of week field has a non-numeric `#` count in {text:?}"))?;
        if !(1..=5).contains(&nth) {
            return Err(format!(
                "day of week field has a `#` count {nth} outside 1-5"
            ));
        }
        return Ok(DayOfWeek::Nth(day, nth));
    }
    Ok(DayOfWeek::Days(
        (parse_field(text, &DAY_OF_WEEK)? >> 1) as u8,
    ))
}

fn parse_field(text: &str, field: &Field) -> Result<u64, String> {
    if text.is_empty() {
        return Err(format!("{} field is empty", field.name));
    }
    let mut bits = 0_u64;
    let items: Vec<&str> = text.split(',').collect();
    for item in &items {
        if items.len() > 1 && item.trim() == "*" {
            return Err(format!(
                "{} field has a `*` inside a list in {text:?}; write `*` alone, or list the values",
                field.name
            ));
        }
        bits |= parse_item(item, field)?;
    }
    Ok(bits)
}

fn parse_item(item: &str, field: &Field) -> Result<u64, String> {
    let (spec, step) = match item.split_once('/') {
        None => (item, 1_u32),
        Some((spec, step)) => {
            let step = parse_digits(step).ok_or_else(|| {
                format!("{} field has a non-numeric step in {item:?}", field.name)
            })?;
            if step == 0 || step > field.max - field.min {
                return Err(format!(
                    "{} field has a step {step} outside 1-{} in {item:?}",
                    field.name,
                    field.max - field.min
                ));
            }
            (spec, step)
        }
    };
    let (first, last) = match spec {
        "*" => (field.min, field.max),
        _ => match spec.split_once('-') {
            Some((from, to)) => (parse_value(from, field)?, parse_value(to, field)?),
            None => {
                let value = parse_value(spec, field)?;
                if step == 1 {
                    (value, value)
                } else {
                    (value, field.max)
                }
            }
        },
    };
    if first > last {
        return Err(format!(
            "{} field has a descending range in {item:?}; cellobjects does not wrap a range around the end of a field",
            field.name
        ));
    }
    let mut bits = 0_u64;
    let mut value = first;
    while value <= last {
        bits |= 1 << value;
        value += step;
    }
    Ok(bits)
}

fn parse_digits(text: &str) -> Option<u32> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_value(text: &str, field: &Field) -> Result<u32, String> {
    let text = text.trim();
    let lower = text.to_ascii_lowercase();
    if let Some(index) = field.names.iter().position(|name| *name == lower) {
        return Ok(field.min + index as u32);
    }
    let value = parse_digits(text).ok_or_else(|| {
        if field.names.is_empty() {
            format!("{} field has a non-numeric value {text:?}", field.name)
        } else {
            format!(
                "{} field has a value {text:?} that is neither a number nor a name",
                field.name
            )
        }
    })?;
    if value < field.min || value > field.max {
        return Err(format!(
            "{} field has {value} outside {}-{}",
            field.name, field.min, field.max
        ));
    }
    Ok(value)
}

pub fn matches(cron: &Cron, at_ms: Ms) -> bool {
    let minutes = at_ms.div_euclid(60_000);
    let day = minutes.div_euclid(1440);
    let time = minutes.rem_euclid(1440);
    day_matches(cron, day)
        && cron.hour & (1 << (time / 60)) != 0
        && cron.minute & (1 << (time % 60)) != 0
}

fn day_matches(cron: &Cron, day: i64) -> bool {
    let (year, month, day_of_month) = civil_from_days(day);
    if cron.month & (1 << month) == 0 {
        return false;
    }
    let day_of_week = (day + 4).rem_euclid(7) as u32;
    let last = days_in_month(year, month);
    let by_dom = day_of_month_matches(&cron.day_of_month, day_of_month, day_of_week, last);
    let by_dow = day_of_week_matches(&cron.day_of_week, day_of_month, day_of_week, last);
    match (
        cron.day_of_month == DayOfMonth::All,
        cron.day_of_week == DayOfWeek::All,
    ) {
        (true, true) => true,
        (false, true) => by_dom,
        (true, false) => by_dow,
        (false, false) => by_dom || by_dow,
    }
}

fn is_weekend(day_of_week: u32) -> bool {
    day_of_week == 0 || day_of_week == 6
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
            if leap {
                29
            } else {
                28
            }
        }
    }
}

fn day_of_month_matches(field: &DayOfMonth, day: u32, weekday: u32, last: u32) -> bool {
    match *field {
        DayOfMonth::All => true,
        DayOfMonth::Days(days) => days & (1 << day) != 0,
        DayOfMonth::Last => day == last,
        DayOfMonth::LastOffset(offset) => day + offset == last,
        DayOfMonth::LastWeekday => {
            (!is_weekend(weekday) && day == last) || (weekday == 5 && last - day < 3)
        }
        DayOfMonth::LastOffsetWeekday(offset) => {
            let target = day + offset;
            (!is_weekend(weekday) && target == last)
                || (weekday == 1 && target > last && target - last < 3)
                || (weekday == 5 && target + 1 == last)
        }
        DayOfMonth::ClosestWeekday(target) => {
            (!is_weekend(weekday) && day == target)
                || (weekday == 1 && day > 1 && day - 1 == target)
                || (weekday == 1 && day == 3 && target == 1)
                || (weekday == 5 && day + 1 == target)
                || (weekday == 5 && day + 2 == target && target == last)
        }
    }
}

fn day_of_week_matches(field: &DayOfWeek, day: u32, weekday: u32, last: u32) -> bool {
    match *field {
        DayOfWeek::All => true,
        DayOfWeek::Days(days) => days & (1 << weekday) != 0,
        DayOfWeek::Last(wanted) => weekday == wanted && day + 7 > last,
        DayOfWeek::Nth(wanted, nth) => weekday == wanted && (day - 1) / 7 + 1 == nth,
    }
}

pub fn next_after(cron: &Cron, after_ms: Ms) -> Option<Ms> {
    let start = after_ms.div_euclid(60_000) + 1;
    let mut time = start.rem_euclid(1440);
    for day in (start.div_euclid(1440)..).take(MAX_LOOKAHEAD_DAYS) {
        if day_matches(cron, day) {
            if let Some(found) = next_time_of_day(cron, time) {
                return Some((day * 1440 + found) * 60_000);
            }
        }
        time = 0;
    }
    None
}

fn next_time_of_day(cron: &Cron, from: i64) -> Option<i64> {
    let (mut hour, mut minute) = (from / 60, from % 60);
    while hour < 24 {
        if cron.hour & (1 << hour) != 0 {
            while minute < 60 {
                if cron.minute & (1 << minute) != 0 {
                    return Some(hour * 60 + minute);
                }
                minute += 1;
            }
        }
        hour += 1;
        minute = 0;
    }
    None
}

pub fn next_across(crons: &[Cron], after_ms: Ms) -> Option<Ms> {
    crons
        .iter()
        .filter_map(|cron| next_after(cron, after_ms))
        .min()
}

pub fn matching(crons: &[Cron], at_ms: Ms) -> Vec<usize> {
    crons
        .iter()
        .enumerate()
        .filter(|(_, cron)| matches(cron, at_ms))
        .map(|(index, _)| index)
        .collect()
}

pub fn cron_rearm(next_ms: Option<Ms>, retry_ms: Option<Ms>) -> Option<Ms> {
    match (next_ms, retry_ms) {
        (Some(next), Some(retry)) => Some(next.min(retry)),
        (next, None) => next,
        (None, retry) => retry,
    }
}

pub struct Plan {
    pub matching: Vec<usize>,
    pub arm_at: Option<Ms>,
    pub arm_is_retry: bool,
}

pub fn plan(crons: &[Cron], fired_ms: Option<Ms>, now_ms: Ms, retry: i64, failed: bool) -> Plan {
    let matching = fired_ms.map(|at| matching(crons, at)).unwrap_or_default();
    let next = next_across(crons, now_ms);
    let retry_at = failed
        .then(|| crate::alarm::alarm_retry(now_ms, retry, retry, true))
        .flatten();
    let arm_at = cron_rearm(next, retry_at);
    let arm_is_retry = match (arm_at, next) {
        (Some(at), Some(occurrence)) => at < occurrence,
        (Some(_), None) => true,
        (None, _) => false,
    };
    Plan {
        matching,
        arm_at,
        arm_is_retry,
    }
}
