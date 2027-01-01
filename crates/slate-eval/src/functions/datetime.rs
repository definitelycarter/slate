//! CosmosDB date/time functions.
//!
//! Cosmos models an instant three ways:
//! - **DateTime**: an ISO 8601 string `YYYY-MM-DDTHH:MM:SS.fffffffZ` (UTC, 7
//!   fractional digits = 100-nanosecond precision).
//! - **Timestamp**: Unix epoch milliseconds (a number).
//! - **Ticks**: 100-nanosecond intervals since the Unix epoch (a number).
//!
//! We model every instant as `i128` ticks (100ns since 1970) and convert at the
//! edges, so the conversions are exact. `chrono` is used only for calendar math
//! and ISO parsing/formatting — never for the wall clock (the `clock` feature is
//! off), so this stays wasm-safe; `GETCURRENT*` instead read an injected `now`.
//!
//! Only instants in [`SUPPORTED_TICKS`] exist, as in Cosmos: an input or a result
//! outside it is undefined.

use std::ops::RangeInclusive;

use bson::Bson;
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Timelike};

use crate::error::Result;
use crate::value::Value;

use super::{arity, int_value, str_arg};

const TICKS_PER_SEC: i128 = 10_000_000;
const TICKS_PER_MS: i128 = 10_000;

/// The instants Cosmos supports: `1601-01-01T00:00:00.0000000Z` to
/// `9999-12-31T23:59:59.9999999Z`. Every date function has these same limits.
const SUPPORTED_TICKS: RangeInclusive<i128> = -116_444_736_000_000_000..=2_534_023_007_999_999_999;

fn supported(ticks: i128) -> Option<i128> {
    SUPPORTED_TICKS.contains(&ticks).then_some(ticks)
}

// ── tick <-> ISO conversions ─────────────────────────────────────

fn ndt_to_ticks(ndt: &NaiveDateTime) -> i128 {
    let utc = ndt.and_utc();
    utc.timestamp() as i128 * TICKS_PER_SEC + utc.timestamp_subsec_nanos() as i128 / 100
}

/// Parse an ISO string. `None` if it's malformed or outside [`SUPPORTED_TICKS`].
fn parse_ticks(s: &str) -> Option<i128> {
    let s = s.trim().trim_end_matches('Z');
    let ndt = NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S"))
        .ok()?;
    supported(ndt_to_ticks(&ndt))
}

fn ticks_to_ndt(ticks: i128) -> Option<NaiveDateTime> {
    let secs = i64::try_from(ticks.div_euclid(TICKS_PER_SEC)).ok()?;
    let nanos = (ticks.rem_euclid(TICKS_PER_SEC) * 100) as u32;
    DateTime::from_timestamp(secs, nanos).map(|dt| dt.naive_utc())
}

/// Format ticks as the Cosmos ISO string (7 fractional digits + `Z`). `None`
/// outside [`SUPPORTED_TICKS`].
fn format_ticks(ticks: i128) -> Option<String> {
    let ndt = ticks_to_ndt(supported(ticks)?)?;
    let frac = ticks.rem_euclid(TICKS_PER_SEC);
    Some(format!("{}.{frac:07}Z", ndt.format("%Y-%m-%dT%H:%M:%S")))
}

// ── date parts ───────────────────────────────────────────────────

const NANOS_PER_TICK: i128 = 100;

/// A date part, whichever of its names the query used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DatePart {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// Every name Cosmos documents for a part. Matching ignores ASCII case.
const PART_NAMES: [(&str, DatePart); 23] = [
    ("year", DatePart::Year),
    ("yyyy", DatePart::Year),
    ("yy", DatePart::Year),
    ("month", DatePart::Month),
    ("mm", DatePart::Month),
    ("m", DatePart::Month),
    ("day", DatePart::Day),
    ("dd", DatePart::Day),
    ("d", DatePart::Day),
    ("hour", DatePart::Hour),
    ("hh", DatePart::Hour),
    ("minute", DatePart::Minute),
    ("mi", DatePart::Minute),
    ("n", DatePart::Minute),
    ("second", DatePart::Second),
    ("ss", DatePart::Second),
    ("s", DatePart::Second),
    ("millisecond", DatePart::Millisecond),
    ("ms", DatePart::Millisecond),
    ("microsecond", DatePart::Microsecond),
    ("mcs", DatePart::Microsecond),
    ("nanosecond", DatePart::Nanosecond),
    ("ns", DatePart::Nanosecond),
];

/// The date part a function argument names, or `None` if it isn't one.
fn part_arg(v: &Value) -> Option<DatePart> {
    let name = str_arg(v)?;
    PART_NAMES
        .iter()
        .find(|(alias, _)| alias.eq_ignore_ascii_case(name))
        .map(|&(_, part)| part)
}

/// Ticks per whole-tick, fixed-duration part. `None` for the calendar parts
/// (year/month vary in length) and for nanoseconds (shorter than a tick), which
/// each caller handles itself.
fn fixed_part_ticks(part: DatePart) -> Option<i128> {
    match part {
        DatePart::Year | DatePart::Month | DatePart::Nanosecond => None,
        DatePart::Day => Some(86_400 * TICKS_PER_SEC),
        DatePart::Hour => Some(3_600 * TICKS_PER_SEC),
        DatePart::Minute => Some(60 * TICKS_PER_SEC),
        DatePart::Second => Some(TICKS_PER_SEC),
        DatePart::Millisecond => Some(TICKS_PER_MS),
        DatePart::Microsecond => Some(10),
    }
}

/// Nanoseconds to the nearest tick, halves away from zero, as Cosmos rounds a
/// `DATETIMEADD` amount.
fn round_nanos_to_ticks(nanos: i64) -> i128 {
    let half = NANOS_PER_TICK / 2 * i128::from(nanos.signum());
    (i128::from(nanos) + half) / NANOS_PER_TICK
}

fn dt(ticks: i128) -> Value {
    match format_ticks(ticks) {
        Some(s) => Value::Defined(Bson::String(s)),
        None => Value::Undefined,
    }
}

/// An `Int64` result, or undefined if it doesn't fit one.
fn int64(v: i128) -> Value {
    match i64::try_from(v) {
        Ok(v) => Value::Defined(Bson::Int64(v)),
        Err(_) => Value::Undefined,
    }
}

// ── GETCURRENT* (clock-dependent) ────────────────────────────────

/// Whether `name` is a `GETCURRENT*` function (including the `…STATIC` forms).
/// These read an injected "now" rather than a syscall, so they're evaluated in
/// the executor (which threads `now`) rather than the pure dispatch.
pub(super) fn is_current(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "GETCURRENTDATETIME"
            | "GETCURRENTDATETIMESTATIC"
            | "GETCURRENTTIMESTAMP"
            | "GETCURRENTTIMESTAMPSTATIC"
            | "GETCURRENTTICKS"
            | "GETCURRENTTICKSSTATIC"
    )
}

/// Resolve a `GETCURRENT*` function from `now_ms`. The plain and `…STATIC` forms
/// are equivalent here (now is fixed for the transaction). A clock outside
/// [`SUPPORTED_TICKS`] makes all of them undefined.
pub(super) fn current(name: &str, now_ms: i64) -> Value {
    let Some(ticks) = supported(i128::from(now_ms) * TICKS_PER_MS) else {
        return Value::Undefined;
    };
    match name.to_ascii_uppercase().as_str() {
        "GETCURRENTDATETIME" | "GETCURRENTDATETIMESTATIC" => dt(ticks),
        "GETCURRENTTIMESTAMP" | "GETCURRENTTIMESTAMPSTATIC" => Value::Defined(Bson::Int64(now_ms)),
        "GETCURRENTTICKS" | "GETCURRENTTICKSSTATIC" => int64(ticks),
        _ => Value::Undefined,
    }
}

// ── functions ────────────────────────────────────────────────────

pub(super) fn to_ticks(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(match str_arg(&args[0]).and_then(parse_ticks) {
        Some(t) => int64(t),
        None => Value::Undefined,
    })
}

pub(super) fn to_timestamp(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(match str_arg(&args[0]).and_then(parse_ticks) {
        Some(t) => int64(t.div_euclid(TICKS_PER_MS)),
        None => Value::Undefined,
    })
}

pub(super) fn from_timestamp(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(match int_value(&args[0]) {
        Some(ms) => dt(i128::from(ms) * TICKS_PER_MS),
        None => Value::Undefined,
    })
}

pub(super) fn from_ticks(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 1)?;
    Ok(match int_value(&args[0]) {
        Some(t) => dt(i128::from(t)),
        None => Value::Undefined,
    })
}

pub(super) fn part(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 2)?;
    let (Some(p), Some(s)) = (part_arg(&args[0]), str_arg(&args[1])) else {
        return Ok(Value::Undefined);
    };
    let Some(ticks) = parse_ticks(s) else {
        return Ok(Value::Undefined);
    };
    let Some(ndt) = ticks_to_ndt(ticks) else {
        return Ok(Value::Undefined);
    };
    let utc = ndt.and_utc();
    let v: i64 = match p {
        DatePart::Year => ndt.year() as i64,
        DatePart::Month => ndt.month() as i64,
        DatePart::Day => ndt.day() as i64,
        DatePart::Hour => ndt.hour() as i64,
        DatePart::Minute => ndt.minute() as i64,
        DatePart::Second => ndt.second() as i64,
        DatePart::Millisecond => utc.timestamp_subsec_millis() as i64,
        DatePart::Microsecond => utc.timestamp_subsec_micros() as i64,
        DatePart::Nanosecond => utc.timestamp_subsec_nanos() as i64,
    };
    Ok(Value::Defined(Bson::Int64(v)))
}

pub(super) fn from_parts(name: &str, args: Vec<Value>) -> Result<Value> {
    if !(3..=7).contains(&args.len()) {
        return Err(super::arity_err(name, "3 to 7"));
    }
    let part = |i: usize, default: i64| -> Option<i64> {
        match args.get(i) {
            Some(v) => int_value(v),
            None => Some(default),
        }
    };
    let (Some(y), Some(mo), Some(d), Some(h), Some(mi), Some(s), Some(frac)) = (
        part(0, 0),
        part(1, 0),
        part(2, 0),
        part(3, 0),
        part(4, 0),
        part(5, 0),
        part(6, 0),
    ) else {
        return Ok(Value::Undefined);
    };
    let built = i32::try_from(y)
        .ok()
        .zip(u32::try_from(mo).ok())
        .zip(u32::try_from(d).ok())
        .and_then(|((y, mo), d)| NaiveDate::from_ymd_opt(y, mo, d))
        .zip(
            u32::try_from(h)
                .ok()
                .zip(u32::try_from(mi).ok())
                .zip(u32::try_from(s).ok()),
        )
        .and_then(|(date, ((h, mi), s))| date.and_hms_opt(h, mi, s));
    let Some(ndt) = built else {
        return Ok(Value::Undefined);
    };
    let frac = i128::from(frac);
    if !(0..TICKS_PER_SEC).contains(&frac) {
        return Ok(Value::Undefined);
    }
    Ok(dt(ndt_to_ticks(&ndt) + frac))
}

pub(super) fn add(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 3)?;
    let (Some(p), Some(amount), Some(s)) =
        (part_arg(&args[0]), int_value(&args[1]), str_arg(&args[2]))
    else {
        return Ok(Value::Undefined);
    };
    let Some(ticks) = parse_ticks(s) else {
        return Ok(Value::Undefined);
    };
    // Year/month are calendar-aware; the rest are fixed durations on the tick line.
    if let Some(months) = match p {
        DatePart::Year => Some(amount.checked_mul(12)),
        DatePart::Month => Some(Some(amount)),
        _ => None,
    } {
        let Some(months) = months else {
            return Ok(Value::Undefined);
        };
        let Some(ndt) = ticks_to_ndt(ticks) else {
            return Ok(Value::Undefined);
        };
        // `unsigned_abs`, not `-months`: negating i64::MIN overflows.
        let shifted = u32::try_from(months.unsigned_abs())
            .ok()
            .map(chrono::Months::new)
            .and_then(|m| {
                if months >= 0 {
                    ndt.checked_add_months(m)
                } else {
                    ndt.checked_sub_months(m)
                }
            });
        return Ok(match shifted {
            Some(ndt) => dt(ndt_to_ticks(&ndt)),
            None => Value::Undefined,
        });
    }
    let delta = match fixed_part_ticks(p) {
        Some(size) => i128::from(amount) * size,
        // Only nanoseconds are left: year and month returned above.
        None => round_nanos_to_ticks(amount),
    };
    Ok(dt(ticks + delta))
}

pub(super) fn diff(name: &str, args: Vec<Value>) -> Result<Value> {
    arity(name, &args, 3)?;
    let (Some(p), Some(start), Some(end)) =
        (part_arg(&args[0]), str_arg(&args[1]), str_arg(&args[2]))
    else {
        return Ok(Value::Undefined);
    };
    let (Some(st), Some(et)) = (parse_ticks(start), parse_ticks(end)) else {
        return Ok(Value::Undefined);
    };
    // Calendar parts compare components; fixed parts count boundaries crossed.
    let v: i128 = match p {
        DatePart::Year | DatePart::Month => {
            let (Some(sn), Some(en)) = (ticks_to_ndt(st), ticks_to_ndt(et)) else {
                return Ok(Value::Undefined);
            };
            let years = en.year() as i128 - sn.year() as i128;
            if p == DatePart::Year {
                years
            } else {
                years * 12 + (en.month() as i128 - sn.month() as i128)
            }
        }
        _ => match fixed_part_ticks(p) {
            Some(size) => et.div_euclid(size) - st.div_euclid(size),
            // Only nanoseconds are left.
            None => (et - st) * NANOS_PER_TICK,
        },
    };
    // Nanoseconds pass i64 after about 292 years.
    Ok(int64(v))
}

pub(super) fn bin(name: &str, args: Vec<Value>) -> Result<Value> {
    if !(2..=4).contains(&args.len()) {
        return Err(super::arity_err(name, "2 to 4"));
    }
    let (Some(s), Some(p)) = (str_arg(&args[0]), part_arg(&args[1])) else {
        return Ok(Value::Undefined);
    };
    let bin_size = match args.get(2) {
        Some(v) => match int_value(v) {
            Some(n) if n > 0 => n as i128,
            _ => return Ok(Value::Undefined),
        },
        None => 1,
    };
    let origin = match args.get(3) {
        Some(v) => match str_arg(v).and_then(parse_ticks) {
            Some(t) => t,
            None => return Ok(Value::Undefined),
        },
        None => 0, // Unix epoch
    };
    let Some(ticks) = parse_ticks(s) else {
        return Ok(Value::Undefined);
    };
    let size = match p {
        DatePart::Year | DatePart::Month => None,
        // Cosmos drops the part of a bin that is smaller than a tick, and
        // rejects a bin with nothing left.
        DatePart::Nanosecond => Some(bin_size / NANOS_PER_TICK).filter(|&size| size > 0),
        _ => fixed_part_ticks(p).map(|unit| unit * bin_size),
    };
    let Some(size) = size else {
        return Ok(Value::Undefined);
    };
    let binned = origin + (ticks - origin).div_euclid(size) * size;
    Ok(dt(binned))
}

#[cfg(test)]
mod tests {
    use super::super::{call_cosmos as call, def};
    use bson::Bson;

    fn s(v: bson::Bson) -> String {
        match v {
            Bson::String(s) => s,
            other => panic!("expected string, got {other:?}"),
        }
    }
    fn defined(v: crate::value::Value) -> Bson {
        match v {
            crate::value::Value::Defined(b) => b,
            crate::value::Value::Undefined => panic!("undefined"),
        }
    }

    #[test]
    fn ticks_and_timestamp_round_trip() {
        assert_eq!(
            call("DATETIMETOTICKS", vec![def("2015-05-19T12:00:00.0000000")]).unwrap(),
            def(14320368000000000_i64)
        );
        assert_eq!(
            call(
                "DATETIMETOTIMESTAMP",
                vec![def("2015-05-19T12:00:00.0000000")]
            )
            .unwrap(),
            def(1432036800000_i64)
        );
        assert_eq!(
            s(defined(call("TIMESTAMPTODATETIME", vec![def(0)]).unwrap())),
            "1970-01-01T00:00:00.0000000Z"
        );
        assert_eq!(
            s(defined(
                call("TICKSTODATETIME", vec![def(15973607943002652_i64)]).unwrap()
            )),
            "2020-08-13T23:19:54.3002652Z"
        );
    }

    #[test]
    fn part_extraction() {
        let dt = "2016-05-29T08:30:00.1301617";
        assert_eq!(
            call("DATETIMEPART", vec![def("yyyy"), def(dt)]).unwrap(),
            def(2016_i64)
        );
        assert_eq!(
            call("DATETIMEPART", vec![def("ms"), def(dt)]).unwrap(),
            def(130_i64)
        );
        assert_eq!(
            call("DATETIMEPART", vec![def("ns"), def(dt)]).unwrap(),
            def(130161700_i64)
        );
    }

    #[test]
    fn add_months_at_the_i64_extremes_is_undefined() {
        for n in [i64::MIN, i64::MAX, i64::from(u32::MAX) + 1] {
            assert!(
                call(
                    "DATETIMEADD",
                    vec![def("mm"), def(n), def("2020-07-03T00:00:00.0000000")]
                )
                .unwrap()
                .is_undefined(),
                "{n}"
            );
        }
        assert_eq!(
            s(defined(
                call(
                    "DATETIMEADD",
                    vec![def("mm"), def(-1), def("2020-07-03T00:00:00.0000000")]
                )
                .unwrap()
            )),
            "2020-06-03T00:00:00.0000000Z"
        );
    }

    #[test]
    fn add_and_diff_and_bin() {
        assert_eq!(
            s(defined(
                call(
                    "DATETIMEADD",
                    vec![def("mm"), def(1), def("2020-07-03T00:00:00.0000000")]
                )
                .unwrap()
            )),
            "2020-08-03T00:00:00.0000000Z"
        );
        assert_eq!(
            call(
                "DATETIMEDIFF",
                vec![
                    def("mm"),
                    def("2018-03-05T05:00:00.0000000"),
                    def("2019-02-04T16:00:00.0000000")
                ]
            )
            .unwrap(),
            def(11_i64)
        );
        // yyyy is the calendar-year difference, not months/12.
        assert_eq!(
            call(
                "DATETIMEDIFF",
                vec![
                    def("yyyy"),
                    def("2018-03-05T05:00:00.0000000"),
                    def("2019-02-04T16:00:00.0000000")
                ]
            )
            .unwrap(),
            def(1_i64)
        );
        assert_eq!(
            s(defined(
                call(
                    "DATETIMEBIN",
                    vec![def("2021-01-08T18:35:00.0000000"), def("hh"), def(5)]
                )
                .unwrap()
            )),
            "2021-01-08T15:00:00.0000000Z"
        );
    }

    /// Every documented name, grouped by part.
    const NAMES: [&[&str]; 9] = [
        &["year", "yyyy", "yy"],
        &["month", "mm", "m"],
        &["day", "dd", "d"],
        &["hour", "hh"],
        &["minute", "mi", "n"],
        &["second", "ss", "s"],
        &["millisecond", "ms"],
        &["microsecond", "mcs"],
        &["nanosecond", "ns"],
    ];

    /// Check `run(name)` against each part's expected value (`None` for
    /// undefined), for every name in lower and upper case.
    fn assert_every_name(
        run: impl Fn(&str) -> crate::value::Value,
        expected: [Option<crate::value::Value>; 9],
    ) {
        for (names, want) in NAMES.iter().zip(expected) {
            let want = want.unwrap_or(crate::value::Value::Undefined);
            for name in *names {
                assert_eq!(run(name), want, "{name}");
                let upper = name.to_uppercase();
                assert_eq!(run(&upper), want, "{upper}");
            }
        }
        // `h`, `week` and the plurals are not Cosmos names.
        for name in ["h", "week", "years", " yyyy", "", "bogus"] {
            assert!(run(name).is_undefined(), "{name:?}");
        }
    }

    // The expected values below are the Cosmos emulator's results, unless a test
    // says otherwise.

    #[test]
    fn part_accepts_every_name() {
        assert_every_name(
            |p| {
                call(
                    "DATETIMEPART",
                    vec![def(p), def("2016-05-29T08:30:12.1301617Z")],
                )
                .unwrap()
            },
            [2016_i64, 5, 29, 8, 30, 12, 130, 130161, 130161700].map(|v| Some(def(v))),
        );
    }

    #[test]
    fn add_accepts_every_name() {
        assert_every_name(
            |p| add(p, 1, "2016-05-29T08:30:12.1301617Z"),
            [
                "2017-05-29T08:30:12.1301617Z",
                "2016-06-29T08:30:12.1301617Z",
                "2016-05-30T08:30:12.1301617Z",
                "2016-05-29T09:30:12.1301617Z",
                "2016-05-29T08:31:12.1301617Z",
                "2016-05-29T08:30:13.1301617Z",
                "2016-05-29T08:30:12.1311617Z",
                "2016-05-29T08:30:12.1301627Z",
                "2016-05-29T08:30:12.1301617Z",
            ]
            .map(|v| Some(def(v))),
        );
    }

    #[test]
    fn diff_accepts_every_name() {
        assert_every_name(
            |p| {
                diff(
                    p,
                    "2016-05-29T08:30:12.1301617Z",
                    "2018-07-30T10:45:50.2345678Z",
                )
            },
            [
                2_i64,
                26,
                792,
                19010,
                1140615,
                68436938,
                68436938104,
                68436938104406,
                68436938104406100,
            ]
            .map(|v| Some(def(v))),
        );
    }

    #[test]
    fn bin_accepts_every_fixed_length_name() {
        // 100, so that the nanosecond bin is one whole tick.
        assert_every_name(
            |p| bin("2020-01-01T00:00:00.1234567Z", p, 100, None),
            [
                None,
                None,
                Some("2019-10-31T00:00:00.0000000Z"),
                Some("2019-12-28T08:00:00.0000000Z"),
                Some("2019-12-31T22:40:00.0000000Z"),
                Some("2020-01-01T00:00:00.0000000Z"),
                Some("2020-01-01T00:00:00.1000000Z"),
                Some("2020-01-01T00:00:00.1234000Z"),
                Some("2020-01-01T00:00:00.1234567Z"),
            ]
            .map(|v| v.map(def)),
        );
    }

    fn add(part: &str, n: i64, date: &str) -> crate::value::Value {
        call("DATETIMEADD", vec![def(part), def(n), def(date)]).unwrap()
    }

    fn diff(part: &str, start: &str, end: &str) -> crate::value::Value {
        call("DATETIMEDIFF", vec![def(part), def(start), def(end)]).unwrap()
    }

    fn bin(date: &str, part: &str, size: i64, origin: Option<&str>) -> crate::value::Value {
        let mut args = vec![def(date), def(part), def(size)];
        args.extend(origin.map(def));
        call("DATETIMEBIN", args).unwrap()
    }

    #[test]
    fn add_nanoseconds_rounds_to_the_nearest_tick() {
        // (amount, last digit), starting from a last digit of 5.
        for (n, digit) in [
            (0, 5),
            (5, 5),
            (49, 5),
            (50, 6),
            (99, 6),
            (149, 6),
            (150, 7),
            (250, 8),
            (-1, 5),
            (-49, 5),
            (-50, 4),
            (-150, 3),
            (-250, 2),
        ] {
            for year in [1960, 2020] {
                assert_eq!(
                    add("ns", n, &format!("{year}-01-01T00:00:00.0000005Z")),
                    def(format!("{year}-01-01T00:00:00.000000{digit}Z").as_str()),
                    "{year}: {n}"
                );
            }
        }
    }

    #[test]
    fn diff_nanoseconds_counts_whole_ticks() {
        let start = "2020-01-01T00:00:00.0000005Z";
        for (end, want) in [
            (start, 0_i64),
            ("2020-01-01T00:00:00.0000006Z", 100),
            ("2020-01-01T00:00:00.0000004Z", -100),
            ("2312-01-01T00:00:00.0000000Z", 9214559999999999500),
        ] {
            assert_eq!(diff("ns", start, end), def(want), "{end}");
        }
    }

    #[test]
    fn bin_nanoseconds_floors_the_size_to_whole_ticks() {
        let date = "2020-01-01T00:00:00.1234567Z";
        for (size, want) in [
            (100, "2020-01-01T00:00:00.1234567Z"),
            (199, "2020-01-01T00:00:00.1234567Z"),
            (200, "2020-01-01T00:00:00.1234566Z"),
            (299, "2020-01-01T00:00:00.1234566Z"),
            (500, "2020-01-01T00:00:00.1234565Z"),
            (1050, "2020-01-01T00:00:00.1234560Z"),
        ] {
            assert_eq!(bin(date, "ns", size, None), def(want), "{size}");
        }
        for size in [1, 50, 99] {
            assert!(bin(date, "ns", size, None).is_undefined(), "{size}");
        }
        // The default size is 1, less than a tick.
        assert!(
            call("DATETIMEBIN", vec![def(date), def("ns")])
                .unwrap()
                .is_undefined()
        );
        assert_eq!(
            bin(date, "ns", 750, Some("2020-01-01T00:00:00.0000000Z")),
            def("2020-01-01T00:00:00.1234562Z")
        );
        assert_eq!(
            bin("1960-01-01T00:00:00.1234567Z", "ns", 300, None),
            def("1960-01-01T00:00:00.1234566Z")
        );
    }

    #[test]
    fn nanoseconds_at_the_i64_extremes() {
        let date = "2020-01-01T00:00:00.0000005Z";
        assert_eq!(
            add("ns", i64::MAX, date),
            def("2312-04-11T23:47:16.8547763Z")
        );
        assert_eq!(
            add("ns", -i64::MAX, date),
            def("1727-09-22T00:12:43.1452247Z")
        );
        assert_eq!(
            bin(date, "ns", i64::MAX, None),
            def("1970-01-01T00:00:00.0000000Z")
        );
        // Past i64 the emulator wraps around; Slate gives undefined.
        for end in [
            "2400-01-01T00:00:00.0000000Z",
            "9999-12-31T23:59:59.9999999Z",
            "1700-01-01T00:00:00.0000000Z",
        ] {
            assert!(diff("ns", date, end).is_undefined(), "{end}");
        }
    }

    #[test]
    fn fixed_parts_at_the_i64_extremes_are_undefined() {
        let date = "2020-01-01T00:00:00.0000000Z";
        for part in ["dd", "hh", "mi", "ss", "ms"] {
            for n in [i64::MIN, i64::MAX] {
                assert!(add(part, n, date).is_undefined(), "{part}: {n}");
            }
        }
        assert!(bin("1960-01-01T00:00:00.0000000Z", "dd", i64::MAX, None).is_undefined());
    }

    #[test]
    fn from_parts() {
        assert_eq!(
            s(defined(
                call(
                    "DATETIMEFROMPARTS",
                    vec![
                        def(2017),
                        def(4),
                        def(20),
                        def(13),
                        def(15),
                        def(20),
                        def(3456789)
                    ]
                )
                .unwrap()
            )),
            "2017-04-20T13:15:20.3456789Z"
        );
        assert!(
            call("DATETIMEFROMPARTS", vec![def(-2000), def(-1), def(-1)])
                .unwrap()
                .is_undefined()
        );
    }

    // ── supported range ──

    const FIRST: &str = "1601-01-01T00:00:00.0000000Z";
    const SECOND: &str = "1601-01-01T00:00:00.0000001Z";
    const PENULTIMATE: &str = "9999-12-31T23:59:59.9999998Z";
    const LAST: &str = "9999-12-31T23:59:59.9999999Z";
    const MID: &str = "2000-01-01T00:00:00.0000000Z";

    /// One tick outside each limit, then dates further out.
    const OUTSIDE: [&str; 8] = [
        "1600-12-31T23:59:59.9999999Z",
        "+10000-01-01T00:00:00.0000000Z",
        "10000-01-01T00:00:00.0000000Z",
        "1500-01-01T00:00:00.0000000Z",
        "0001-01-01T00:00:00.0000000Z",
        "-0005-01-01T00:00:00.0000000Z",
        "+40000-01-01T00:00:00.0000000Z",
        "-262143-01-01T00:00:00.0000000Z",
    ];

    const PARTS: [&str; 9] = ["yyyy", "mm", "dd", "hh", "mi", "ss", "ms", "mcs", "ns"];

    fn undefined() -> crate::value::Value {
        crate::value::Value::Undefined
    }

    fn one<T: Into<Bson>>(name: &str, arg: T) -> crate::value::Value {
        call(name, vec![def(arg)]).unwrap()
    }

    #[test]
    fn inputs_at_the_limits_are_accepted() {
        for (date, ticks, ms, year, ns) in [
            (FIRST, -116444736000000000_i64, -11644473600000_i64, 1601, 0),
            (SECOND, -116444735999999999, -11644473600000, 1601, 100),
            (
                PENULTIMATE,
                2534023007999999998,
                253402300799999,
                9999,
                999999800,
            ),
            (LAST, 2534023007999999999, 253402300799999, 9999, 999999900),
        ] {
            assert_eq!(one("DATETIMETOTICKS", date), def(ticks), "{date}");
            // Cosmos gives ...599999 for SECOND: it rounds dates before 1970 up
            // to a millisecond, and Slate rounds them down.
            assert_eq!(one("DATETIMETOTIMESTAMP", date), def(ms), "{date}");
            for (part, want) in [("yyyy", year), ("ns", ns)] {
                assert_eq!(
                    call("DATETIMEPART", vec![def(part), def(date)]).unwrap(),
                    def(i64::from(want)),
                    "{part} {date}"
                );
            }
            for part in PARTS {
                assert_eq!(add(part, 0, date), def(date), "{part} {date}");
                assert_eq!(diff(part, date, date), def(0_i64), "{part} {date}");
            }
            assert_eq!(bin(date, "ns", 100, None), def(date), "{date}");
            assert_eq!(bin(date, "dd", 7, Some(date)), def(date), "{date}");
            assert!(!bin(MID, "dd", 1, Some(date)).is_undefined(), "{date}");
        }
    }

    #[test]
    fn inputs_outside_the_limits_are_undefined() {
        for date in OUTSIDE {
            for name in ["DATETIMETOTICKS", "DATETIMETOTIMESTAMP"] {
                assert!(one(name, date).is_undefined(), "{name} {date}");
            }
            for part in PARTS {
                for result in [
                    call("DATETIMEPART", vec![def(part), def(date)]).unwrap(),
                    add(part, 0, date),
                    add(part, 1, date),
                    add(part, -1, date),
                    diff(part, date, MID),
                    diff(part, MID, date),
                    bin(date, part, 100, None),
                    bin(MID, part, 100, Some(date)),
                ] {
                    assert!(result.is_undefined(), "{part} {date}: {result:?}");
                }
            }
        }
    }

    #[test]
    fn ticks_and_timestamps_to_datetime_at_the_limits() {
        for (ticks, want) in [
            (i64::MIN, None),
            (-116444736000000001, None),
            (-116444736000000000, Some(FIRST)),
            (-116444735999999999, Some(SECOND)),
            (-1, Some("1969-12-31T23:59:59.9999999Z")),
            (2534023007999999998, Some(PENULTIMATE)),
            (2534023007999999999, Some(LAST)),
            (2534023008000000000, None),
            (i64::MAX, None),
        ] {
            let want = want.map_or_else(undefined, def);
            assert_eq!(one("TICKSTODATETIME", ticks), want, "{ticks}");
        }
        for (ms, want) in [
            (i64::MIN, None),
            (-11644473600001, None),
            (-11644473600000, Some(FIRST)),
            (-11644473599999, Some("1601-01-01T00:00:00.0010000Z")),
            (-1, Some("1969-12-31T23:59:59.9990000Z")),
            (253402300799998, Some("9999-12-31T23:59:59.9980000Z")),
            (253402300799999, Some("9999-12-31T23:59:59.9990000Z")),
            (253402300800000, None),
            (i64::MAX, None),
        ] {
            let want = want.map_or_else(undefined, def);
            assert_eq!(one("TIMESTAMPTODATETIME", ms), want, "{ms}");
        }
    }

    #[test]
    fn from_parts_at_the_limits() {
        for (parts, want) in [
            ([1600, 12, 31, 23, 59, 59, 9999999], None),
            ([1601, 1, 1, 0, 0, 0, 0], Some(FIRST)),
            ([1601, 1, 1, 0, 0, 0, 1], Some(SECOND)),
            ([9999, 12, 31, 23, 59, 59, 9999998], Some(PENULTIMATE)),
            ([9999, 12, 31, 23, 59, 59, 9999999], Some(LAST)),
            ([10000, 1, 1, 0, 0, 0, 0], None),
            ([1500, 1, 1, 0, 0, 0, 0], None),
            ([0, 1, 1, 0, 0, 0, 0], None),
            ([-5, 1, 1, 0, 0, 0, 0], None),
            ([i64::MIN, 1, 1, 0, 0, 0, 0], None),
            ([i64::MAX, 1, 1, 0, 0, 0, 0], None),
            // 2000 + 2^32, which the emulator wraps to 2000.
            ([4294969296, 1, 1, 0, 0, 0, 0], None),
        ] {
            assert_eq!(
                call("DATETIMEFROMPARTS", parts.map(def).to_vec()).unwrap(),
                want.map_or_else(undefined, def),
                "{parts:?}"
            );
        }
    }

    #[test]
    fn add_past_either_limit_is_undefined() {
        for part in PARTS {
            // 50ns is the smallest amount that rounds to a tick.
            let n = if part == "ns" { 50 } else { 1 };
            assert!(add(part, -n, FIRST).is_undefined(), "{part}");
            assert!(add(part, n, LAST).is_undefined(), "{part}");
            for n in [i64::MIN, i64::MAX] {
                let result = add(part, n, FIRST);
                assert!(
                    result.is_undefined() || (part == "ns" && n > 0),
                    "{part} {n}: {result:?}"
                );
            }
        }
        for (part, n, date, want) in [
            ("ns", -49, FIRST, Some(FIRST)),
            ("ns", 49, LAST, Some(LAST)),
            ("ns", -50, SECOND, Some(FIRST)),
            ("ns", 50, PENULTIMATE, Some(LAST)),
            ("ns", -150, SECOND, None),
            ("ns", 150, PENULTIMATE, None),
            ("yyyy", -399, MID, Some(FIRST)),
            ("yyyy", -400, MID, None),
            ("yyyy", 7999, "2000-12-31T23:59:59.9999999Z", Some(LAST)),
            ("yyyy", 8000, MID, None),
            ("mm", -4788, MID, Some(FIRST)),
            ("mm", -4789, MID, None),
            ("mm", 95988, "2000-12-31T23:59:59.9999999Z", Some(LAST)),
            ("mm", 96000, MID, None),
            ("dd", -145731, MID, Some(FIRST)),
            ("dd", -145732, MID, None),
            ("dd", 2921939, MID, Some("9999-12-31T00:00:00.0000000Z")),
            ("dd", 2921940, MID, None),
        ] {
            assert_eq!(
                add(part, n, date),
                want.map_or_else(undefined, def),
                "{part} {n} {date}"
            );
        }
    }

    #[test]
    fn bin_starting_before_the_first_instant_is_undefined() {
        for (date, part, size, origin, want) in [
            (SECOND, "dd", 1, None, Some(FIRST)),
            (FIRST, "dd", 7, None, None),
            (
                "1601-01-05T00:00:00.0000000Z",
                "dd",
                7,
                None,
                Some("1601-01-04T00:00:00.0000000Z"),
            ),
            // 1601-01-01 is 134,774 days before the default origin.
            (
                "1610-01-01T00:00:00.0000000Z",
                "dd",
                134774,
                None,
                Some(FIRST),
            ),
            ("1610-01-01T00:00:00.0000000Z", "dd", 134775, None, None),
            (FIRST, "ns", 300, Some(SECOND), None),
            (FIRST, "dd", 100000, Some(FIRST), Some(FIRST)),
            (LAST, "dd", 7, Some(LAST), Some(LAST)),
            (FIRST, "dd", i64::MAX, Some(LAST), None),
            (LAST, "dd", i64::MAX, Some(FIRST), Some(FIRST)),
        ] {
            assert_eq!(
                bin(date, part, size, origin),
                want.map_or_else(undefined, def),
                "{date} {part} {size} {origin:?}"
            );
        }
    }

    #[test]
    fn diff_across_the_whole_range() {
        for (part, want) in [
            ("yyyy", Some(8398_i64)),
            ("mm", Some(100787)),
            ("dd", Some(3067670)),
            ("hh", Some(73624103)),
            ("mi", Some(4417446239)),
            ("ss", Some(265046774399)),
            ("ms", Some(265046774399999)),
            ("mcs", Some(265046774399999999)),
            ("ns", None),
        ] {
            assert_eq!(
                diff(part, FIRST, LAST),
                want.map_or_else(undefined, def),
                "{part}"
            );
            assert_eq!(
                diff(part, LAST, FIRST),
                want.map_or_else(undefined, |n| def(-n)),
                "{part}"
            );
        }
    }

    #[test]
    fn current_time_is_undefined_when_the_clock_is_out_of_range() {
        use super::current;
        let all = |now_ms| {
            [
                "GETCURRENTDATETIME",
                "GETCURRENTTIMESTAMP",
                "GETCURRENTTICKS",
                "GETCURRENTDATETIMESTATIC",
                "GETCURRENTTIMESTAMPSTATIC",
                "GETCURRENTTICKSSTATIC",
            ]
            .map(|name| current(name, now_ms))
        };
        for (now_ms, date, ticks) in [
            (-11644473600000, FIRST, -116444736000000000_i64),
            (
                253402300799999,
                "9999-12-31T23:59:59.9990000Z",
                2534023007999990000,
            ),
        ] {
            let want = || [def(date), def(now_ms), def(ticks)];
            let got = all(now_ms);
            assert_eq!(got[..3], want());
            assert_eq!(got[3..], want());
        }
        for now_ms in [-11644473600001, 253402300800000, i64::MIN, i64::MAX] {
            for v in all(now_ms) {
                assert!(v.is_undefined(), "{now_ms}: {v:?}");
            }
        }
    }
}
