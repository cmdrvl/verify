//! Whether a CSV date column can be read in only one way (bd-qgt).
//!
//! A column is judged from its own values, one file at a time. Only the date part of a value
//! counts: the text before the first space or `T`. A column whose values all start with a
//! four-digit year is not judged here. Otherwise every value must be three groups of digits
//! with one repeated separator, and the candidate orders are month-day-year and
//! day-month-year, plus year-month-day where the year has two digits. An order survives if
//! every value is a calendar date in it.
//!
//! The column is ambiguous if no order survives, if two surviving orders give some value two
//! different days, or if the day they give is not the day the typed reading holds.

#[derive(Debug, Clone, Copy)]
enum Order {
    MonthDayYear,
    DayMonthYear,
    YearMonthDay,
}

const ORDERS: [Order; 3] = [
    Order::MonthDayYear,
    Order::DayMonthYear,
    Order::YearMonthDay,
];

type Day = (u32, u32, u32);

/// What the values seen so far allow.
#[derive(Debug, Clone)]
pub(crate) struct DateColumn {
    year_first: bool,
    other: bool,
    survives: [bool; 3],
    /// Pairs of orders that have given one value two different days.
    disagree: [[bool; 3]; 3],
    /// Orders that have given a value another day than the typed reading holds.
    not_held: [bool; 3],
}

impl Default for DateColumn {
    fn default() -> Self {
        Self {
            year_first: false,
            other: false,
            survives: [true; 3],
            disagree: [[false; 3]; 3],
            not_held: [false; 3],
        }
    }
}

impl DateColumn {
    /// One value: as `written` in the file, and as `held` by the typed reading, in text.
    pub(crate) fn see(&mut self, written: &str, held: &str) {
        let written = written.trim();
        if starts_with_a_year(written) {
            self.year_first = true;
            return;
        }
        self.other = true;
        let parts = date_parts(written);
        let days = ORDERS.map(|order| parts.and_then(|parts| day(order, parts)));
        for (left, first) in days.iter().enumerate() {
            let Some((year, month, in_month)) = *first else {
                self.survives[left] = false;
                continue;
            };
            let text = format!("{year:04}-{month:02}-{in_month:02}");
            if held.get(..text.len()) != Some(text.as_str()) {
                self.not_held[left] = true;
            }
            for (right, second) in days.iter().enumerate() {
                if second.is_some() && second != first {
                    self.disagree[left][right] = true;
                }
            }
        }
    }

    /// Why the column cannot be relied on, if it cannot.
    pub(crate) fn problem(&self) -> Option<DateProblem> {
        if !self.other {
            return None;
        }
        let surviving: Vec<usize> = (0..ORDERS.len())
            .filter(|order| self.survives[*order])
            .collect();
        if self.year_first || surviving.is_empty() {
            return Some(DateProblem::Unreadable);
        }
        surviving
            .iter()
            .any(|left| {
                self.not_held[*left] || surviving.iter().any(|right| self.disagree[*left][*right])
            })
            .then_some(DateProblem::Ambiguous)
    }
}

/// What is wrong with a date column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateProblem {
    /// Some value has two possible days, or the typed reading holds another day.
    Ambiguous,
    /// No one order reads every value.
    Unreadable,
}

pub(crate) fn starts_with_a_year(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() > 4 && bytes[..4].iter().all(u8::is_ascii_digit) && !bytes[4].is_ascii_digit()
}

/// The three digit groups of the date part, if it has one repeated separator.
fn date_parts(written: &str) -> Option<[&str; 3]> {
    let date = written.split([' ', 'T']).next()?;
    let separator = date.chars().find(|found| !found.is_ascii_digit())?;
    if !matches!(separator, '/' | '-' | '.') {
        return None;
    }
    let mut groups = date.split(separator);
    let parts = [groups.next()?, groups.next()?, groups.next()?];
    let digits = |part: &&str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    (groups.next().is_none() && parts.iter().all(digits)).then_some(parts)
}

/// The calendar day `parts` name in `order`, if they name one.
fn day(order: Order, [first, second, third]: [&str; 3]) -> Option<Day> {
    let (year, month, in_month) = match order {
        Order::MonthDayYear => (third, first, second),
        Order::DayMonthYear => (third, second, first),
        // A four-digit year in front is the year-first shape, judged elsewhere.
        Order::YearMonthDay => (first, second, third),
    };
    let two_digit_year_only = matches!(order, Order::YearMonthDay);
    if month.len() > 2 || in_month.len() > 2 {
        return None;
    }
    let year = match year.len() {
        // As the typed reading takes them: 00-68 are 20xx, 69-99 are 19xx.
        2 => {
            let short: u32 = year.parse().ok()?;
            short + if short <= 68 { 2000 } else { 1900 }
        }
        4 if !two_digit_year_only => year.parse().ok()?,
        _ => return None,
    };
    let (month, in_month): (u32, u32) = (month.parse().ok()?, in_month.parse().ok()?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    (1..=length)
        .contains(&in_month)
        .then_some((year, month, in_month))
}
