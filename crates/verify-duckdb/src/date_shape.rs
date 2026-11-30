//! Text columns that may hold dates (bd-bap).
//!
//! A column the reader keeps as text is compared character by character. Two questions are
//! asked of its non-empty cells:
//!
//! * Is the column's text order its date order? Only where every cell has the one same
//!   fixed-width year-first shape, such as `2025-01-15` ([`TextColumn::year_first`]), and
//!   then only against values of that shape.
//! * Does it look like dates? Where some cell is written as a date: numbers in a date
//!   layout, a month name beside a day or a year, a quarter, a period, a week, a range of
//!   two dates, or a time of day with AM or PM or an offset
//!   ([`TextColumn::looks_like_dates`]).
//!
//! The second is a list of known layouts and cannot be complete. A cell counts only when it is
//! mostly the date: at most three words before it and two after, besides a time of day. A
//! date glued to other letters or digits, as in `LOAN-2025-01-15`, is part of a code.
//! Some layouts are left out because ordinary data is written the same way: bare years,
//! serial and epoch numbers, six-digit dates, `2024-064` (day of the year), `2024.03`, and
//! 24-hour times such as `12:30:00`, whose text order is their time order when every one is
//! written with the same width.

/// A run of digits, a run of letters, one other character, or a run of white space.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Piece<'a> {
    Number(&'a str),
    Word(&'a str),
    Mark(char),
    Space,
}

use Piece::{Mark, Number, Space, Word};

const MONTHS: &[&str] = &[
    // English
    "january",
    "jan",
    "february",
    "feb",
    "march",
    "mar",
    "april",
    "apr",
    "may",
    "june",
    "jun",
    "july",
    "jul",
    "august",
    "aug",
    "september",
    "sep",
    "sept",
    "october",
    "oct",
    "november",
    "nov",
    "december",
    "dec",
    // Spanish, French, German, Italian, Portuguese and Dutch names, and those short forms
    // that are not everyday English words.
    "enero",
    "ene",
    "febrero",
    "marzo",
    "abril",
    "abr",
    "mayo",
    "junio",
    "julio",
    "agosto",
    "septiembre",
    "setiembre",
    "octubre",
    "noviembre",
    "diciembre",
    "dic",
    "janvier",
    "janv",
    "février",
    "fevrier",
    "févr",
    "fevr",
    "mars",
    "avril",
    "mai",
    "juin",
    "juillet",
    "juil",
    "août",
    "aout",
    "septembre",
    "octobre",
    "novembre",
    "décembre",
    "decembre",
    "déc",
    "januar",
    "februar",
    "märz",
    "maerz",
    "mär",
    "mrz",
    "oktober",
    "okt",
    "dezember",
    "dez",
    "gennaio",
    "febbraio",
    "aprile",
    "maggio",
    "giugno",
    "luglio",
    "settembre",
    "ottobre",
    "dicembre",
    "janeiro",
    "fevereiro",
    "março",
    "maio",
    "junho",
    "julho",
    "setembro",
    "outubro",
    "novembro",
    "dezembro",
    "januari",
    "februari",
    "maart",
    "mei",
    "augustus",
];

/// Words that may stand between the parts of a written date.
const JOINERS: &[&str] = &["de", "del", "of", "st", "nd", "rd", "th", "er", "e", "º"];

/// Words after a date that belong to its time of day.
const TIME_WORDS: &[&str] = &[
    "t", "z", "am", "pm", "a", "p", "m", "h", "uhr", "utc", "gmt",
];

const WORDS_BEFORE: usize = 3;
const WORDS_AFTER: usize = 2;

fn pieces(text: &str) -> Vec<Piece<'_>> {
    let kind = |found: char| {
        if found.is_ascii_digit() {
            0
        } else if found.is_alphabetic() {
            1
        } else if found.is_whitespace() {
            2
        } else {
            3
        }
    };
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(first) = rest.chars().next() {
        let this = kind(first);
        let length = if this == 3 {
            first.len_utf8()
        } else {
            rest.find(|next| kind(next) != this).unwrap_or(rest.len())
        };
        let (run, tail) = rest.split_at(length);
        found.push(match this {
            0 => Number(run),
            1 => Word(run),
            2 => Space,
            _ => Mark(first),
        });
        rest = tail;
    }
    found
}

fn number<'a>(pieces: &[Piece<'a>], at: usize) -> Option<&'a str> {
    match pieces.get(at) {
        Some(Number(digits)) => Some(digits),
        _ => None,
    }
}

fn word(pieces: &[Piece<'_>], at: usize) -> Option<String> {
    match pieces.get(at) {
        Some(Word(letters)) => Some(letters.to_lowercase()),
        _ => None,
    }
}

fn value(digits: &str) -> u32 {
    digits.parse().unwrap_or(u32::MAX)
}

/// A four-digit year, including the placeholders `0000` and `9999`.
fn long_year(digits: &str) -> bool {
    digits.len() == 4 && matches!(value(digits), 0 | 1800..=2199 | 9999)
}

/// A day or a month written with one or two digits.
fn short_part(digits: &str) -> bool {
    digits.len() <= 2 && value(digits) <= 31
}

/// The mark between two numbers, with any space around it, and where the next number starts.
/// White space alone is the separator `' '`.
fn separator(pieces: &[Piece<'_>], at: usize) -> Option<(char, usize)> {
    let skip = |at: usize| at + usize::from(pieces.get(at) == Some(&Space));
    match (pieces.get(at)?, pieces.get(at + 1)) {
        (Space, Some(Mark(mark @ ('-' | '/' | '.')))) => Some((*mark, skip(at + 2))),
        (Space, _) => Some((' ', at + 1)),
        (Mark(mark @ ('-' | '/' | '.')), _) => Some((*mark, skip(at + 1))),
        _ => None,
    }
}

fn three_part_date(first: &str, second: &str, third: &str, mark: char) -> bool {
    let day_and_month = |left: &str, right: &str| {
        short_part(left) && short_part(right) && value(left).min(value(right)) <= 12
    };
    if long_year(first) {
        day_and_month(second, third)
    } else if long_year(third) {
        day_and_month(first, second)
    } else {
        // A two-digit year. Dotted ones are written with two digits throughout; shorter
        // dotted groups are version numbers.
        mark != ' '
            && third.len() == 2
            && day_and_month(first, second)
            && (mark != '.' || (first.len() == 2 && second.len() == 2))
    }
}

/// Numbers in a date layout starting at `at`: where they end.
fn numeric(pieces: &[Piece<'_>], at: usize) -> Option<usize> {
    let first = number(pieces, at)?;
    let (mark, next) = separator(pieces, at + 1)?;
    let second = number(pieces, next)?;
    if let Some((again, last)) = separator(pieces, next + 1)
        && again == mark
        && let Some(third) = number(pieces, last)
    {
        return three_part_date(first, second, third, mark).then_some(last + 1);
    }
    // A month and a year.
    let month_year = |month: &str, year: &str| {
        month.len() <= 2
            && (1..=12).contains(&value(month))
            && year.len() == 4
            && (1900..=2099).contains(&value(year))
    };
    (matches!(mark, '-' | '/') && (month_year(first, second) || month_year(second, first)))
        .then_some(next + 1)
}

/// `20250115`, or the same with six digits of time.
fn compact(digits: &str) -> bool {
    let field = |from: usize, to: usize| digits.get(from..to).map_or(u32::MAX, value);
    matches!(digits.len(), 8 | 14)
        && matches!(field(0, 4), 1800..=2199 | 9999)
        && (1..=12).contains(&field(4, 6))
        && (1..=31).contains(&field(6, 8))
        && (digits.len() == 8 || (field(8, 10) <= 23 && field(10, 12) <= 59 && field(12, 14) <= 60))
}

/// `03152024` or `15032024`: a day and a month in either order, then the year.
fn compact_year_last(digits: &str) -> bool {
    let field = |from: usize, to: usize| digits.get(from..to).map_or(u32::MAX, value);
    let (first, second) = (field(0, 2), field(2, 4));
    digits.len() == 8
        && matches!(field(4, 8), 1900..=2099)
        && first.min(second) >= 1
        && first.min(second) <= 12
        && first.max(second) <= 31
}

/// Past an optional `-`, `/`, `'` or space.
fn past_link(pieces: &[Piece<'_>], at: usize) -> usize {
    at + usize::from(matches!(
        pieces.get(at),
        Some(Space | Mark('-' | '/' | '\'' | '’'))
    ))
}

/// A quarter, a half year, a fiscal year or period, a month or a week, starting at `at`:
/// where it ends.
fn period(pieces: &[Piece<'_>], at: usize) -> Option<usize> {
    let year = |digits: &str| digits.len() == 2 || (digits.len() == 4 && long_year(digits));
    let part = |digits: &str| digits.len() == 1 && (1..=4).contains(&value(digits));
    let is = |at: usize, words: &[&str]| {
        word(pieces, at).is_some_and(|found| words.contains(&found.as_str()))
    };
    // Where the year stands, past an `FY` before it.
    let past_fy = |at: usize| {
        if is(at, &["fy"]) {
            past_link(pieces, at + 1)
        } else {
            at
        }
    };
    // FY2025 and FY2025/26
    if is(at, &["fy"]) {
        let next = past_link(pieces, at + 1);
        let range = matches!(pieces.get(next + 1), Some(Mark('/' | '-')))
            && number(pieces, next + 2).is_some_and(|second| second.len() == 2);
        return year(number(pieces, next)?).then_some(next + if range { 3 } else { 1 });
    }
    // Q1 2025 and Q1 FY2025
    if is(at, &["q", "h"]) {
        let digit = number(pieces, at + 1)?;
        let next = past_fy(past_link(pieces, at + 2));
        return (part(digit) && year(number(pieces, next)?)).then_some(next + 1);
    }
    // Period 03 FY2025
    if is(at, &["period"]) {
        let which = past_link(pieces, at + 1);
        let fiscal = past_link(pieces, which + 1);
        let next = past_fy(fiscal);
        return (short_part(number(pieces, which)?)
            && next > fiscal
            && year(number(pieces, next)?))
        .then_some(next + 1);
    }
    let first = number(pieces, at)?;
    // 1Q25
    if part(first) && is(at + 1, &["q"]) {
        let next = past_link(pieces, at + 2);
        return year(number(pieces, next)?).then_some(next + 1);
    }
    if !long_year(first) {
        return None;
    }
    let next = past_link(pieces, at + 1);
    // 2025-Q1
    if is(next, &["q", "h"]) {
        return part(number(pieces, next + 1)?).then_some(next + 2);
    }
    // 2025M03
    if is(next, &["m"]) {
        let month = number(pieces, next + 1)?;
        return (month.len() == 2 && (1..=12).contains(&value(month))).then_some(next + 2);
    }
    // 2025-W03 and 2025-W03-3, and 2025W033 written without the marks
    if is(next, &["w"]) {
        let written = number(pieces, next + 1)?;
        let (week, joined) = written.split_at_checked(2)?;
        if !(1..=53).contains(&value(week)) {
            return None;
        }
        if !joined.is_empty() {
            return (joined.len() == 1 && (1..=7).contains(&value(joined))).then_some(next + 2);
        }
        let day = matches!(pieces.get(next + 2), Some(Mark('-')))
            && number(pieces, next + 3).is_some_and(|day| day.len() == 1);
        return Some(next + if day { 4 } else { 2 });
    }
    None
}

/// `+012025-01-15`, the year written with a sign and six digits, starting at `at`.
fn expanded_year(pieces: &[Piece<'_>], at: usize) -> Option<usize> {
    let two = |at: usize, most: u32| {
        number(pieces, at).is_some_and(|part| part.len() == 2 && (1..=most).contains(&value(part)))
    };
    let dash = |at: usize| pieces.get(at) == Some(&Mark('-'));
    (pieces.get(at) == Some(&Mark('+'))
        && number(pieces, at + 1)?.len() == 6
        && dash(at + 2)
        && two(at + 3, 12)
        && dash(at + 4)
        && two(at + 5, 31))
    .then_some(at + 6)
}

/// Two year-first dates joined by a dash or a slash: where the second ends.
fn date_range(pieces: &[Piece<'_>], at: usize) -> Option<usize> {
    let starts_with_a_year = |at: usize| number(pieces, at).is_some_and(long_year);
    if !starts_with_a_year(at) {
        return None;
    }
    let end = numeric(pieces, at)?;
    (matches!(pieces.get(end), Some(Mark('–' | '—' | '/'))) && starts_with_a_year(end + 1))
        .then(|| numeric(pieces, end + 1))
        .flatten()
}

/// A time of day whose text order is not its time order: with AM or PM, or with seconds and
/// an offset. Where it ends.
fn time_of_day(pieces: &[Piece<'_>], at: usize) -> Option<usize> {
    let two = |at: usize, most: u32| {
        number(pieces, at).is_some_and(|part| part.len() == 2 && value(part) <= most)
    };
    let colon = |at: usize| pieces.get(at) == Some(&Mark(':'));
    let hour = number(pieces, at).filter(|hour| hour.len() <= 2 && value(hour) <= 23)?;
    if !(colon(at + 1) && two(at + 2, 59)) {
        return None;
    }
    let mut end = at + 3;
    let seconds = colon(end) && two(end + 1, 60);
    if seconds {
        end += 2;
        if pieces.get(end) == Some(&Mark('.')) && number(pieces, end + 1).is_some() {
            end += 2;
        }
    }
    let half = end + usize::from(pieces.get(end) == Some(&Space));
    if (1..=12).contains(&value(hour)) {
        match word(pieces, half).as_deref() {
            Some("am" | "pm") => return Some(half + 1),
            // a.m. and p.m.
            Some("a" | "p")
                if pieces.get(half + 1) == Some(&Mark('.'))
                    && word(pieces, half + 2).as_deref() == Some("m") =>
            {
                return Some(half + 3);
            }
            _ => {}
        }
    }
    (seconds
        && matches!(pieces.get(end), Some(Mark('+' | '-')))
        && two(end + 1, 14)
        && colon(end + 2)
        && two(end + 3, 59))
    .then_some(end + 4)
}

/// `2025年1月15日` and `2025년 1월 15일`, starting at `at`: where it ends.
fn east_asian(pieces: &[Piece<'_>], at: usize) -> Option<usize> {
    if !long_year(number(pieces, at)?) {
        return None;
    }
    let skip = |at: usize| at + usize::from(pieces.get(at) == Some(&Space));
    let marked = |at: usize, marks: [char; 2]| {
        word(pieces, at).is_some_and(|found| found.starts_with(marks))
    };
    let year = skip(at + 1);
    if !marked(year, ['年', '년']) {
        return None;
    }
    let month = skip(year + 1);
    if !(short_part(number(pieces, month)?) && marked(skip(month + 1), ['月', '월'])) {
        return None;
    }
    let mut end = skip(month + 1) + 1;
    let day = skip(end);
    if number(pieces, day).is_some_and(short_part) && marked(skip(day + 1), ['日', '일']) {
        end = skip(day + 1) + 1;
    }
    Some(end)
}

fn joins(piece: &Piece<'_>) -> bool {
    match piece {
        Space | Mark('-' | '/' | '.' | ',' | '\'' | '’') => true,
        Word(letters) => JOINERS.contains(&letters.to_lowercase().as_str()),
        _ => false,
    }
}

/// A number that can be the day or the year beside a month name.
fn beside_a_month(digits: &str) -> bool {
    match digits.len() {
        1 => value(digits) >= 1,
        2 => true,
        4 => long_year(digits),
        _ => false,
    }
}

/// A month name at `at` with a day or a year beside it: where the whole starts, and each
/// place it may end. A number after the name may be a time of day and not part of the date,
/// as in `04-MAR-2025 12.30.00`.
fn named(pieces: &[Piece<'_>], at: usize) -> Option<(usize, Vec<usize>)> {
    if !MONTHS.contains(&word(pieces, at)?.as_str()) {
        return None;
    }
    let (mut start, mut end) = (at, at + 1);
    // Up to two numbers on each side: a day and a year may both stand on one.
    for _ in 0..2 {
        let Some(found) = (0..start).rev().find(|before| !joins(&pieces[*before])) else {
            break;
        };
        if !number(pieces, found).is_some_and(beside_a_month) {
            break;
        }
        start = found;
    }
    let mut ends = vec![end];
    for _ in 0..2 {
        let Some(found) = (end..pieces.len()).find(|after| !joins(&pieces[*after])) else {
            break;
        };
        if !number(pieces, found).is_some_and(beside_a_month) {
            break;
        }
        end = found + 1;
        ends.push(end);
    }
    // The name alone is no date.
    ends.retain(|end| end - start > 1);
    Some((start, ends))
}

/// Whether `start..end` stands by itself in a cell that is mostly this date.
fn stands_alone(pieces: &[Piece<'_>], start: usize, end: usize) -> bool {
    let (before, after) = (&pieces[..start], &pieces[end..]);
    let open = match before.last() {
        None | Some(Space) => true,
        Some(Mark(mark)) => matches!(
            mark,
            ':' | '(' | '[' | '<' | '>' | '=' | '~' | ',' | '"' | '*'
        ),
        Some(_) => false,
    };
    let closed = match after.first() {
        None | Some(Space) => true,
        Some(Mark('.')) => !matches!(after.get(1), Some(Number(_))),
        Some(Mark(mark)) => matches!(
            mark,
            ',' | ';' | ':' | ')' | ']' | '>' | '*' | '+' | '†' | '"' | '!' | '?'
        ),
        Some(Word(letters)) => matches!(letters.to_lowercase().as_str(), "t" | "z"),
        Some(Number(_)) => false,
    };
    let words_before = before
        .iter()
        .filter(|piece| matches!(piece, Word(_)))
        .count();
    let words_after = after
        .iter()
        .filter(|piece| {
            matches!(piece, Word(letters) if !TIME_WORDS.contains(&letters.to_lowercase().as_str()))
        })
        .count();
    open && closed
        && words_before <= WORDS_BEFORE
        && words_after <= WORDS_AFTER
        && !before.iter().any(|piece| matches!(piece, Number(_)))
}

/// Whether the cell is written as a date.
fn written_as_a_date(cell: &str) -> bool {
    let pieces = pieces(cell);
    (0..pieces.len()).any(|at| {
        let from_here = [
            numeric(&pieces, at),
            number(&pieces, at)
                .filter(|digits| compact(digits))
                .map(|_| at + 1),
            period(&pieces, at),
            east_asian(&pieces, at),
            expanded_year(&pieces, at),
            date_range(&pieces, at),
            time_of_day(&pieces, at),
        ];
        from_here
            .into_iter()
            .flatten()
            .any(|end| stands_alone(&pieces, at, end))
            || named(&pieces, at).is_some_and(|(start, ends)| {
                ends.into_iter()
                    .any(|end| stands_alone(&pieces, start, end))
            })
    })
}

/// The cell with every digit written as `9`, if that is a fixed-width year-first date or
/// date and time whose fields are in range. Offsets are left out: under two of them, text
/// order is not time order. A trailing `Z` is one zone for all.
pub(crate) fn year_first_shape(cell: &str) -> Option<String> {
    let shape: String = cell
        .chars()
        .map(|found| if found.is_ascii_digit() { '9' } else { found })
        .collect();
    let field = |from: usize, to: usize| cell.get(from..to).map(value);
    let within = |from: usize, to: usize, range: std::ops::RangeInclusive<u32>| {
        field(from, to).is_some_and(|found| range.contains(&found))
    };
    if shape == "99999999" {
        return (within(4, 6, 1..=12) && within(6, 8, 1..=31)).then_some(shape);
    }
    if matches!(shape.as_str(), "9999-99" | "9999/99") {
        return within(5, 7, 1..=12).then_some(shape);
    }
    let (date, time) = shape.split_at_checked(10)?;
    if !matches!(date, "9999-99-99" | "9999/99/99" | "9999.99.99")
        || !(within(5, 7, 1..=12) && within(8, 10, 1..=31))
    {
        return None;
    }
    if time.is_empty() {
        return Some(shape);
    }
    let clock = time.strip_prefix([' ', 'T'])?;
    let clock = clock.strip_suffix('Z').unwrap_or(clock);
    let seconds = |clock: &str| {
        clock.strip_prefix("99:99:99").is_some_and(|fraction| {
            fraction.is_empty()
                || fraction.strip_prefix('.').is_some_and(|digits| {
                    !digits.is_empty() && digits.bytes().all(|byte| byte == b'9')
                })
        })
    };
    let to_the_minute = clock == "99:99";
    if !(to_the_minute || seconds(clock)) {
        return None;
    }
    (within(11, 13, 0..=23) && within(14, 16, 0..=59) && (to_the_minute || within(17, 19, 0..=60)))
        .then_some(shape)
}

/// What the non-empty cells of one text column say, seen one at a time.
#[derive(Debug, Clone, Default)]
pub(crate) struct TextColumn {
    /// The shape of the first cell, if it had the exempt kind.
    shape: Option<String>,
    cells: bool,
    mixed: bool,
    date: bool,
    /// A cell of bare digits that is a compact date, and one that is not. Digits alone are
    /// taken for dates only where no cell shows the column to hold other numbers.
    compact: bool,
    other_digits: bool,
}

impl TextColumn {
    pub(crate) fn see(&mut self, cell: &str) {
        if cell.is_empty() {
            return;
        }
        if !self.mixed {
            match year_first_shape(cell) {
                Some(shape) if !self.cells => self.shape = Some(shape),
                Some(shape) if self.shape.as_ref() == Some(&shape) => {}
                _ => self.mixed = true,
            }
        }
        self.cells = true;
        let trimmed = cell.trim();
        if !trimmed.is_empty() && trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
            if compact(trimmed) || compact_year_last(trimmed) {
                self.compact = true;
            } else {
                self.other_digits = true;
            }
        } else if !self.date {
            self.date = written_as_a_date(cell);
        }
    }

    /// The one year-first shape of every non-empty cell, if there is one. Between values of
    /// that shape, comparing text compares the dates. A column with no non-empty cell has
    /// none.
    pub(crate) fn year_first(&self) -> Option<&str> {
        self.shape.as_deref().filter(|_| !self.mixed)
    }

    pub(crate) fn looks_like_dates(&self) -> bool {
        self.date || (self.compact && !self.other_digits)
    }
}
