//! Vazi DB Phase 0: core data types + versioned binary encoding.
//!
//! A `Record` is keyed by stable [`FieldId`]s, never by field names, so a
//! rename in a later schema version does not rewrite stored records.
//! Every encoded value/record starts with [`ENCODING_VERSION`]; decoders
//! reject unknown versions instead of guessing.

use std::collections::BTreeMap;
use std::fmt;
use vazi_core::{FieldId, Result, VaziError, ENCODING_VERSION};

/// Decimal as scaled `i128`: value = scaled / 10^scale. Exact, no float error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decimal {
    pub scaled: i128,
    pub scale: u8,
}

impl Decimal {
    pub fn new(scaled: i128, scale: u8) -> Result<Self> {
        if scale > 38 {
            return Err(VaziError::invalid("decimal scale must be <= 38"));
        }
        Ok(Self { scaled, scale })
    }
    /// Parse e.g. "-123.45" exactly.
    pub fn parse(s: &str) -> Result<Self> {
        let (neg, s) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };
        let (int_part, frac_part) = match s.split_once('.') {
            Some((a, b)) => (a, b),
            None => (s, ""),
        };
        if int_part.is_empty() && frac_part.is_empty() {
            return Err(VaziError::invalid(format!("invalid decimal: {s}")));
        }
        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(VaziError::invalid(format!("invalid decimal: {s}")));
        }
        // The scale check must happen BEFORE the `as u8` cast
        // below: a 294-digit fraction used to wrap to scale 38 and
        // silently change the value by 10^256. Scale is otherwise
        // preserved exactly ("0.10" stays scale 2); only when the
        // fraction is over-long do trailing zeros (which carry no
        // value) get dropped before rejecting.
        let frac_part = if frac_part.len() > 38 {
            frac_part.trim_end_matches('0')
        } else {
            frac_part
        };
        if frac_part.len() > 38 {
            return Err(VaziError::invalid(format!(
                "decimal scale {} exceeds 38: {s}",
                frac_part.len()
            )));
        }
        let digits = format!("{int_part}{frac_part}");
        let trimmed = digits.trim_start_matches('0');
        let mut scaled: i128 = if trimmed.is_empty() {
            0
        } else {
            trimmed
                .parse()
                .map_err(|_| VaziError::invalid(format!("decimal out of range: {s}")))?
        };
        if neg {
            scaled = -scaled;
        }
        Self::new(scaled, frac_part.len() as u8)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 {
            return write!(f, "{}", self.scaled);
        }
        let neg = self.scaled < 0;
        let digits = format!(
            "{:0>width$}",
            self.scaled.unsigned_abs(),
            width = self.scale as usize + 1
        );
        let split = digits.len() - self.scale as usize;
        write!(
            f,
            "{}{}.{}",
            if neg { "-" } else { "" },
            &digits[..split],
            &digits[split..]
        )
    }
}

/// Money: minor units (e.g. piasters/cents) + ISO-4217-style 3-letter code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Money {
    pub minor: i128,
    pub currency: [u8; 3],
}

impl Money {
    pub fn new(minor: i128, currency: &str) -> Result<Self> {
        let b = currency.as_bytes();
        if b.len() != 3 || !b.iter().all(|c| c.is_ascii_uppercase()) {
            return Err(VaziError::invalid(format!(
                "currency must be 3 uppercase letters: {currency}"
            )));
        }
        Ok(Self {
            minor,
            currency: [b[0], b[1], b[2]],
        })
    }
    pub fn currency_str(&self) -> String {
        String::from_utf8_lossy(&self.currency).into_owned()
    }
}

/// Percentage stored as basis points of a percent: 12.5% = 1250 (exact).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Percentage(pub i64); // hundredths of a percent

impl Percentage {
    pub fn from_percent_x100(v: i64) -> Self {
        Self(v)
    }
    pub fn as_f64(&self) -> f64 {
        self.0 as f64 / 100.0
    }
}

/// Geographic point, validated ranges.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GeoPoint {
    pub lat: f64,
    pub lon: f64,
}

impl GeoPoint {
    pub fn new(lat: f64, lon: f64) -> Result<Self> {
        if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
            return Err(VaziError::invalid(format!(
                "geo out of range: lat={lat} lon={lon}"
            )));
        }
        Ok(Self { lat, lon })
    }
}

/// Interval: months + microseconds (Postgres-style; months are calendar
/// units and are NOT silently converted to days for storage/equality).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Interval {
    pub months: i32,
    pub micros: i64,
}
impl Interval {
    pub fn parse(s: &str) -> Result<Self> {
        let t = s.trim();
        if t.is_empty() {
            return Err(VaziError::invalid("empty interval"));
        }
        // Exact checked conversion: value * mul, truncated toward
        // zero at the target unit, as i64. Every overflow (huge
        // counts, i128 product, i64 range, running total) is an
        // error — the old f64/`as` casts saturated and wrapped
        // silently (e.g. "P99999999999999999D" became i64::MAX
        // micros, and adding a second component overflowed).
        fn scaled_mul(v: Decimal, mul: i128) -> Result<i64> {
            let product = v
                .scaled
                .checked_mul(mul)
                .ok_or_else(|| VaziError::invalid("interval overflow"))?;
            let divisor = 10i128
                .checked_pow(v.scale as u32)
                .ok_or_else(|| VaziError::invalid("interval overflow"))?;
            i64::try_from(product / divisor).map_err(|_| VaziError::invalid("interval overflow"))
        }
        fn add(total: &mut i64, delta: i64) -> Result<()> {
            *total = total
                .checked_add(delta)
                .ok_or_else(|| VaziError::invalid("interval overflow"))?;
            Ok(())
        }
        // ISO-8601 duration subset: P[nY][nM][nW][nD][T[nH][nM][nS]]
        if let Some(rest) = t.strip_prefix('P').or_else(|| t.strip_prefix("p")) {
            let (date, time) = match rest.split_once(['T', 't']) {
                Some((a, b)) => (a, Some(b)),
                None => (rest, None),
            };
            if date.is_empty() && time.map(|x| x.is_empty()).unwrap_or(true) {
                return Err(VaziError::invalid(format!("invalid interval {s}")));
            }
            let mut months = 0i64;
            let mut micros = 0i64;
            // One component run: (number unit)* with per-section units.
            let scan = |text: &str,
                        months: &mut i64,
                        micros: &mut i64,
                        in_time: bool|
             -> Result<()> {
                let mut num = String::new();
                for c in text.chars() {
                    if c.is_ascii_digit() || c == '.' || c == '-' {
                        num.push(c);
                    } else {
                        let v = Decimal::parse(&num)
                            .map_err(|_| VaziError::invalid(format!("invalid interval {s}")))?;
                        num.clear();
                        match (in_time, c) {
                            (false, 'Y' | 'y') => add(months, scaled_mul(v, 12)?)?,
                            (false, 'M' | 'm') => add(months, scaled_mul(v, 1)?)?,
                            (false, 'W' | 'w') => add(micros, scaled_mul(v, 7 * 86_400_000_000)?)?,
                            (false, 'D' | 'd') => add(micros, scaled_mul(v, 86_400_000_000)?)?,
                            (true, 'H' | 'h') => add(micros, scaled_mul(v, 3_600_000_000)?)?,
                            (true, 'M' | 'm') => add(micros, scaled_mul(v, 60_000_000)?)?,
                            (true, 'S' | 's') => add(micros, scaled_mul(v, 1_000_000)?)?,
                            _ => return Err(VaziError::invalid(format!("invalid interval {s}"))),
                        }
                    }
                }
                if !num.is_empty() {
                    // Trailing number with no unit ("P5") used to be
                    // silently dropped, yielding a zero interval.
                    return Err(VaziError::invalid(format!(
                        "invalid interval {s}: value without unit"
                    )));
                }
                Ok(())
            };
            scan(date, &mut months, &mut micros, false)?;
            if let Some(time) = time {
                if time.is_empty() {
                    return Err(VaziError::invalid(format!("invalid interval {s}")));
                }
                scan(time, &mut months, &mut micros, true)?;
            }
            return Ok(Self {
                months: i32::try_from(months)
                    .map_err(|_| VaziError::invalid("interval months overflow"))?,
                micros,
            });
        }
        // "1 year 2 mons 3 days 04:05:06.5" / "-2 hours" / "90 minutes"
        let mut months = 0i64;
        let mut micros = 0i64;
        let toks: Vec<&str> = t.split_whitespace().collect();
        let mut i = 0;
        while i < toks.len() {
            let tok = toks[i];
            if tok.contains(':') {
                // HH:MM:SS
                let neg = tok.starts_with('-');
                let parts: Vec<&str> = tok.trim_start_matches(['-', '+']).split(':').collect();
                if parts.len() != 3 {
                    return Err(VaziError::invalid(format!("invalid interval {s}")));
                }
                let h: i64 = parts[0]
                    .parse()
                    .map_err(|_| VaziError::invalid(format!("invalid interval {s}")))?;
                let m: i64 = parts[1]
                    .parse()
                    .map_err(|_| VaziError::invalid(format!("invalid interval {s}")))?;
                if h < 0 || m < 0 {
                    return Err(VaziError::invalid(format!("invalid interval {s}")));
                }
                let sec = Decimal::parse(parts[2])?;
                if sec.scaled < 0 {
                    return Err(VaziError::invalid(format!("invalid interval {s}")));
                }
                let sec_micros = scaled_mul(sec, 1_000_000)?;
                let v = h
                    .checked_mul(60)
                    .and_then(|x| x.checked_add(m))
                    .and_then(|x| x.checked_mul(60))
                    .and_then(|x| x.checked_mul(1_000_000))
                    .and_then(|x| x.checked_add(sec_micros))
                    .ok_or_else(|| VaziError::invalid("interval overflow"))?;
                add(&mut micros, if neg { -v } else { v })?;
                i += 1;
                continue;
            }
            let v = Decimal::parse(tok)
                .map_err(|_| VaziError::invalid(format!("invalid interval {s}")))?;
            if i + 1 >= toks.len() {
                return Err(VaziError::invalid(format!(
                    "interval value without unit: {s}"
                )));
            }
            let unit = toks[i + 1].to_lowercase();
            i += 2;
            match unit.as_str() {
                "year" | "years" | "yr" | "yrs" | "y" => add(&mut months, scaled_mul(v, 12)?)?,
                "month" | "months" | "mon" | "mons" => add(&mut months, scaled_mul(v, 1)?)?,
                "week" | "weeks" | "w" => add(&mut micros, scaled_mul(v, 7 * 86_400_000_000)?)?,
                "day" | "days" | "d" => add(&mut micros, scaled_mul(v, 86_400_000_000)?)?,
                "hour" | "hours" | "hr" | "hrs" | "h" => {
                    add(&mut micros, scaled_mul(v, 3_600_000_000)?)?
                }
                "minute" | "minutes" | "min" | "mins" => {
                    add(&mut micros, scaled_mul(v, 60_000_000)?)?
                }
                "second" | "seconds" | "sec" | "secs" | "s" => {
                    add(&mut micros, scaled_mul(v, 1_000_000)?)?
                }
                "millisecond" | "milliseconds" | "ms" => add(&mut micros, scaled_mul(v, 1_000)?)?,
                "microsecond" | "microseconds" | "us" => add(&mut micros, scaled_mul(v, 1)?)?,
                _ => return Err(VaziError::invalid(format!("unknown interval unit {unit}"))),
            }
        }
        Ok(Self {
            months: i32::try_from(months)
                .map_err(|_| VaziError::invalid("interval months overflow"))?,
            micros,
        })
    }
}
impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts = Vec::new();
        if self.months != 0 {
            let y = self.months / 12;
            let m = self.months % 12;
            if y != 0 {
                parts.push(format!("{y} year{}", if y.abs() == 1 { "" } else { "s" }));
            }
            if m != 0 {
                parts.push(format!("{m} mon{}", if m.abs() == 1 { "" } else { "s" }));
            }
        }
        if self.micros != 0 || parts.is_empty() {
            let neg = self.micros < 0;
            let a = self.micros.unsigned_abs();
            let days = a / 86_400_000_000;
            let rem = a % 86_400_000_000;
            if days != 0 {
                parts.push(format!(
                    "{}{} day{}",
                    if neg { "-" } else { "" },
                    days,
                    if days == 1 { "" } else { "s" }
                ));
            }
            if rem != 0 || days == 0 {
                let secs = rem / 1_000_000;
                let us = rem % 1_000_000;
                let sign = if neg && days == 0 { "-" } else { "" };
                if us != 0 {
                    parts.push(format!(
                        "{sign}{:02}:{:02}:{:02}.{:06}",
                        secs / 3600,
                        (secs % 3600) / 60,
                        secs % 60,
                        us
                    ));
                } else {
                    parts.push(format!(
                        "{sign}{:02}:{:02}:{:02}",
                        secs / 3600,
                        (secs % 3600) / 60,
                        secs % 60
                    ));
                }
            }
        }
        write!(f, "{}", parts.join(" "))
    }
}

/// Timestamp with time zone: instant (micros UTC) + display offset minutes.
/// Equality/ordering are by instant; the offset is preserved for display.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Timestamptz {
    pub micros_utc: i64,
    pub offset_minutes: i16,
}
impl PartialOrd for Timestamptz {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Timestamptz {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.micros_utc.cmp(&o.micros_utc)
    }
}

/// Semantic quantity: exact decimal amount + unit. Distinct Value variants
/// (Length/Weight/Temperature/Duration) keep dimensions from mixing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Quantity {
    pub amount: Decimal,
    pub unit: String,
}
impl Quantity {
    pub fn new(amount: Decimal, unit: &str) -> Result<Self> {
        Ok(Self {
            amount,
            unit: normalize_unit(unit)
                .ok_or_else(|| VaziError::invalid(format!("unknown unit {unit}")))?
                .to_string(),
        })
    }
    pub fn parse(s: &str, default_unit: &str) -> Result<Self> {
        let t = s.trim();
        let split = t.find(|c: char| c.is_alphabetic() || c == '°');
        match split {
            Some(i) => {
                let (num, unit) = t.split_at(i);
                Self::new(
                    Decimal::parse(num.trim())?,
                    unit.trim().trim_start_matches('°'),
                )
            }
            None => Self::new(Decimal::parse(t)?, default_unit),
        }
    }
    pub fn convert_to(&self, to: &str) -> Result<Self> {
        Ok(Self {
            amount: convert_quantity(self.amount, &self.unit, to)?,
            unit: normalize_unit(to).unwrap().to_string(),
        })
    }
    pub fn base_amount(&self) -> Decimal {
        let base = base_unit(&self.unit).unwrap_or("m");
        convert_quantity(self.amount, &self.unit, base).unwrap_or(self.amount)
    }
}
impl fmt::Display for Quantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.amount, self.unit)
    }
}

pub fn normalize_unit(u: &str) -> Option<&'static str> {
    Some(
        match u.trim().trim_start_matches('°').to_lowercase().as_str() {
            "mm" | "millimeter" | "millimeters" | "millimetre" | "millimetres" => "mm",
            "cm" | "centimeter" | "centimeters" | "centimetre" | "centimetres" => "cm",
            "m" | "meter" | "meters" | "metre" | "metres" => "m",
            "km" | "kilometer" | "kilometers" | "kilometre" | "kilometres" => "km",
            "in" | "inch" | "inches" => "in",
            "ft" | "foot" | "feet" => "ft",
            "mi" | "mile" | "miles" => "mi",
            "mg" | "milligram" | "milligrams" => "mg",
            "g" | "gram" | "grams" => "g",
            "kg" | "kilogram" | "kilograms" => "kg",
            "t" | "tonne" | "tonnes" | "ton" | "tons" => "t",
            "lb" | "lbs" | "pound" | "pounds" => "lb",
            "oz" | "ounce" | "ounces" => "oz",
            "c" | "celsius" | "centigrade" => "C",
            "f" | "fahrenheit" => "F",
            "k" | "kelvin" => "K",
            "ms" | "millisecond" | "milliseconds" => "ms",
            "s" | "sec" | "secs" | "second" | "seconds" => "s",
            "min" | "mins" | "minute" | "minutes" => "min",
            "h" | "hr" | "hrs" | "hour" | "hours" => "h",
            "day" | "days" | "d" => "day",
            _ => return None,
        },
    )
}
pub fn unit_dimension(u: &str) -> Option<&'static str> {
    Some(match normalize_unit(u)? {
        "mm" | "cm" | "m" | "km" | "in" | "ft" | "mi" => "length",
        "mg" | "g" | "kg" | "t" | "lb" | "oz" => "weight",
        "C" | "F" | "K" => "temperature",
        "ms" | "s" | "min" | "h" | "day" => "duration",
        _ => return None,
    })
}
pub fn base_unit(u: &str) -> Option<&'static str> {
    Some(match unit_dimension(u)? {
        "length" => "m",
        "weight" => "kg",
        "temperature" => "C",
        _ => "s",
    })
}
/// (factor num, factor den, offset num, offset den): base = amount*factor+offset.
fn unit_factor(u: &str) -> (i128, i128, i128, i128) {
    match u {
        "mm" => (1, 1000, 0, 1),
        "cm" => (1, 100, 0, 1),
        "m" => (1, 1, 0, 1),
        "km" => (1000, 1, 0, 1),
        "in" => (254, 10000, 0, 1),
        "ft" => (3048, 10000, 0, 1),
        "mi" => (1609344, 1000, 0, 1),
        "mg" => (1, 1_000_000, 0, 1),
        "g" => (1, 1000, 0, 1),
        "kg" => (1, 1, 0, 1),
        "t" => (1000, 1, 0, 1),
        "lb" => (45359237, 100_000_000, 0, 1),
        "oz" => (45359237, 1_600_000_000, 0, 1),
        "C" => (1, 1, 0, 1),
        "F" => (5, 9, -160, 9),
        "K" => (1, 1, -27315, 100),
        "ms" => (1, 1000, 0, 1),
        "s" => (1, 1, 0, 1),
        "min" => (60, 1, 0, 1),
        "h" => (3600, 1, 0, 1),
        "day" => (86400, 1, 0, 1),
        _ => (1, 1, 0, 1),
    }
}
fn gcd128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a.max(1)
}
/// Exact unit conversion via rational arithmetic. Results that terminate
/// are exact (1 m = 100 cm exactly); non-terminating results (e.g.
/// 100 °F -> °C) are rounded half-away-from-zero to 10 fractional digits
/// with trailing zeros trimmed — that is the documented precision.
pub fn convert_quantity(amount: Decimal, from: &str, to: &str) -> Result<Decimal> {
    let from =
        normalize_unit(from).ok_or_else(|| VaziError::invalid(format!("unknown unit {from}")))?;
    let to = normalize_unit(to).ok_or_else(|| VaziError::invalid(format!("unknown unit {to}")))?;
    if unit_dimension(from) != unit_dimension(to) {
        return Err(VaziError::invalid(format!(
            "cannot convert {from} to {to}: different dimensions"
        )));
    }
    if from == to {
        return Ok(amount);
    }
    let (ff, fd, fo, fod) = unit_factor(from);
    let (tf, td, to_, tod) = unit_factor(to);
    // rational value = amount.scaled/10^scale ; base = v*ff/fd + fo/fod ; out=(base-to_/tod)*td/tf
    let den0 = 10i128
        .checked_pow(amount.scale as u32)
        .ok_or_else(|| VaziError::invalid("quantity scale overflow"))?;
    // base num/den
    let bn = amount
        .scaled
        .checked_mul(ff)
        .and_then(|a| a.checked_mul(fod))
        .and_then(|a| {
            fo.checked_mul(den0)
                .and_then(|b| b.checked_mul(fd))
                .and_then(|b| a.checked_add(b))
        })
        .ok_or_else(|| VaziError::invalid("quantity conversion overflow"))?;
    let bd = den0
        .checked_mul(fd)
        .and_then(|a| a.checked_mul(fod))
        .ok_or_else(|| VaziError::invalid("quantity conversion overflow"))?;
    // out = (bn/bd - to_/tod) * td/tf
    let on = bn
        .checked_mul(tod)
        .and_then(|a| to_.checked_mul(bd).and_then(|b| a.checked_sub(b)))
        .and_then(|a| a.checked_mul(td))
        .ok_or_else(|| VaziError::invalid("quantity conversion overflow"))?;
    let od = bd
        .checked_mul(tod)
        .and_then(|a| a.checked_mul(tf))
        .ok_or_else(|| VaziError::invalid("quantity conversion overflow"))?;
    let (mut on, mut od) = if od < 0 { (-on, -od) } else { (on, od) };
    let g = gcd128(on.unsigned_abs(), od as u128) as i128;
    on /= g;
    od /= g;
    // Exact decimal if terminates within 18 digits, else round to 10.
    for scale in 0..=18u8 {
        let f = 10i128.pow(scale as u32);
        if let Some(n) = on.checked_mul(f) {
            if n % od == 0 {
                return Decimal::new(n / od, scale);
            }
        }
    }
    let scale = 10u8;
    let f = 10i128.pow(scale as u32);
    let n = on
        .checked_mul(f)
        .ok_or_else(|| VaziError::invalid("quantity conversion overflow"))?;
    let mut q = n / od;
    let r = n % od;
    if r.abs() * 2 >= od {
        q += if n >= 0 { 1 } else { -1 };
    }
    let mut d = Decimal { scaled: q, scale };
    while d.scale > 0 && d.scaled % 10 == 0 {
        d.scaled /= 10;
        d.scale -= 1;
    }
    Ok(d)
}

/// Calendar date as days since 1970-01-01 (proleptic Gregorian).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(pub i32);

impl Date {
    /// Days-from-civil algorithm (Howard Hinnant), exact for all
    /// years whose day count fits the stored i32. Computed in i64:
    /// the old i32 arithmetic overflowed (panic in debug, wrap in
    /// release) for extreme years like i32::MAX.
    pub fn from_ymd(year: i32, month: u32, day: u32) -> Result<Self> {
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
            return Err(VaziError::invalid(format!(
                "invalid date: {year}-{month}-{day}"
            )));
        }
        let year = year as i64;
        let y = if month <= 2 { year - 1 } else { year };
        let era = if y >= 0 { y } else { y - 399 } / 400;
        let yoe = y - era * 400;
        let mp = ((month + 9) % 12) as i64;
        let doy = (153 * mp + 2) / 5 + day as i64 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = era * 146_097 + doe - 719_468;
        let days = i32::try_from(days)
            .map_err(|_| VaziError::invalid(format!("date out of range: {year}-{month}-{day}")))?;
        // Round-trip check rejects e.g. Feb 30.
        let d = Date(days);
        if d.to_ymd() != (year as i32, month, day) {
            return Err(VaziError::invalid(format!(
                "invalid date: {year}-{month}-{day}"
            )));
        }
        Ok(d)
    }
    pub fn to_ymd(&self) -> (i32, u32, u32) {
        // i64 throughout: Date(i32::MAX).0 + 719_468 overflowed i32.
        let z = self.0 as i64 + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
        let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
        ((if m <= 2 { y + 1 } else { y }) as i32, m, d)
    }
}

/// Time of day as microseconds since midnight, 0 <= v < 86_400_000_000.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time(pub i64);

impl Time {
    pub fn from_hms_micros(h: u32, m: u32, s: u32, micros: u32) -> Result<Self> {
        if h >= 24 || m >= 60 || s >= 60 || micros >= 1_000_000 {
            return Err(VaziError::invalid(format!("invalid time {h}:{m}:{s}")));
        }
        Ok(Time(
            ((h as i64 * 60 + m as i64) * 60 + s as i64) * 1_000_000 + micros as i64,
        ))
    }
}

/// Timestamp as microseconds since Unix epoch (UTC).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(pub i64);

/// 128-bit UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    pub fn parse(s: &str) -> Result<Self> {
        // Byte-wise: 16 multibyte chars are 32 bytes, and slicing
        // the old collected String at byte offsets panicked on
        // non-char-boundaries instead of returning an error.
        let hex: Vec<u8> = s.bytes().filter(|b| *b != b'-').collect();
        if hex.len() != 32 || !hex.iter().all(|b| b.is_ascii_hexdigit()) {
            return Err(VaziError::invalid(format!("invalid uuid: {s}")));
        }
        let mut out = [0u8; 16];
        for i in 0..16 {
            out[i] = u8::from_str_radix(std::str::from_utf8(&hex[i * 2..i * 2 + 2]).unwrap(), 16)
                .map_err(|_| VaziError::invalid(format!("invalid uuid: {s}")))?;
        }
        Ok(Uuid(out))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let h: Vec<String> = self.0.iter().map(|b| format!("{b:02x}")).collect();
        write!(
            f,
            "{}-{}-{}-{}-{}",
            h[0..4].join(""),
            h[4..6].join(""),
            h[6..8].join(""),
            h[8..10].join(""),
            h[10..16].join("")
        )
    }
}

pub fn validate_email(s: &str) -> Result<()> {
    let mut parts = s.split('@');
    let (local, domain) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    if parts.next().is_some()
        || local.is_empty()
        || domain.is_empty()
        || !domain.contains('.')
        || domain.starts_with('.')
        || domain.ends_with('.')
        || s.contains(char::is_whitespace)
    {
        return Err(VaziError::invalid(format!("invalid email: {s}")));
    }
    Ok(())
}

pub fn validate_phone(s: &str) -> Result<()> {
    let digits = s.chars().filter(|c| c.is_ascii_digit()).count();
    let ok_chars = s
        .chars()
        .all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | ' ' | '(' | ')'));
    if !ok_chars || !(7..=15).contains(&digits) {
        return Err(VaziError::invalid(format!("invalid phone: {s}")));
    }
    Ok(())
}

/// Minimal structural JSON validation (balanced, valid string escapes).
/// Full JSON parsing/querying is a later phase; storage keeps the text exact.
pub fn validate_json(s: &str) -> Result<()> {
    let bytes = s.as_bytes();
    let mut stack: Vec<u8> = Vec::new();
    let mut i = 0;
    let mut saw_value = false;
    while i < bytes.len() {
        match bytes[i] {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'{' | b'[' => {
                stack.push(bytes[i]);
                saw_value = true;
                i += 1;
            }
            b'}' | b']' => {
                let want = if bytes[i] == b'}' { b'{' } else { b'[' };
                if stack.pop() != Some(want) {
                    return Err(VaziError::invalid("invalid json: unbalanced"));
                }
                i += 1;
            }
            b'"' => {
                saw_value = true;
                i += 1;
                loop {
                    if i >= bytes.len() {
                        return Err(VaziError::invalid("invalid json: unterminated string"));
                    }
                    match bytes[i] {
                        b'\\' => i += 2,
                        b'"' => {
                            i += 1;
                            break;
                        }
                        _ => i += 1,
                    }
                }
            }
            _ => {
                saw_value = true;
                i += 1;
            }
        }
    }
    if !saw_value || !stack.is_empty() {
        return Err(VaziError::invalid("invalid json"));
    }
    Ok(())
}

/// Maximum dense-vector dimension (VECTOR(n) with n above this is
/// rejected at DDL/coercion time rather than truncating silently).
pub const MAX_VECTOR_DIM: usize = 8192;

/// A dense embedding vector (f32 elements, pgvector-style). This is a
/// semantic wrapper: on disk a VECTOR column uses the existing ARRAY
/// value tag with Float32 elements, so no encoding version bump is
/// needed and old records stay readable.
#[derive(Debug, Clone, PartialEq)]
pub struct Vector(pub Vec<f32>);

impl Vector {
    pub fn new(values: Vec<f32>) -> Result<Self> {
        if values.is_empty() {
            return Err(VaziError::invalid("vector must not be empty"));
        }
        if values.len() > MAX_VECTOR_DIM {
            return Err(VaziError::invalid(format!(
                "vector dimension {} exceeds maximum {MAX_VECTOR_DIM}",
                values.len()
            )));
        }
        if values.iter().any(|x| !x.is_finite()) {
            return Err(VaziError::invalid(
                "vector elements must be finite (NaN/Infinity rejected)",
            ));
        }
        Ok(Self(values))
    }
    /// Parse `[1, 2.5, -3]` or `{1,2.5,-3}`.
    pub fn parse(s: &str) -> Result<Self> {
        let t = s.trim();
        let inner = t
            .strip_prefix('[')
            .and_then(|r| r.strip_suffix(']'))
            .or_else(|| t.strip_prefix('{').and_then(|r| r.strip_suffix('}')))
            .ok_or_else(|| VaziError::invalid(format!("invalid vector literal: {s}")))?;
        if inner.trim().is_empty() {
            return Err(VaziError::invalid("vector must not be empty"));
        }
        let mut out = Vec::new();
        for part in inner.split(',') {
            let x: f32 = part
                .trim()
                .parse()
                .map_err(|_| VaziError::invalid(format!("invalid vector element: {part:?}")))?;
            out.push(x);
        }
        Self::new(out)
    }
    pub fn from_value(v: &Value) -> Result<Self> {
        match v {
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(match item {
                        Value::Float32(x) => *x,
                        Value::Float64(x) => *x as f32,
                        Value::Int16(x) => *x as f32,
                        Value::Int32(x) => *x as f32,
                        Value::Int64(x) => *x as f32,
                        Value::UInt64(x) => *x as f32,
                        Value::Decimal(d) => d
                            .to_string()
                            .parse::<f32>()
                            .map_err(|_| VaziError::invalid("vector element out of f32 range"))?,
                        Value::Text(s) => s.trim().parse::<f32>().map_err(|_| {
                            VaziError::invalid(format!("invalid vector element: {s:?}"))
                        })?,
                        other => {
                            return Err(VaziError::new(
                                vazi_core::ErrorCode::TypeMismatch,
                                format!("vector element must be numeric, got {other:?}"),
                            ))
                        }
                    });
                }
                Self::new(out)
            }
            Value::Text(s) | Value::Json(s) => Self::parse(s),
            other => Err(VaziError::new(
                vazi_core::ErrorCode::TypeMismatch,
                format!("expected vector/array, got {other:?}"),
            )),
        }
    }
    pub fn to_value(&self) -> Value {
        Value::Array(self.0.iter().map(|x| Value::Float32(*x)).collect())
    }
    pub fn dim(&self) -> usize {
        self.0.len()
    }
    fn check_dim(&self, other: &Vector) -> Result<()> {
        if self.dim() != other.dim() {
            return Err(VaziError::new(
                vazi_core::ErrorCode::TypeMismatch,
                format!(
                    "vector dimension mismatch: {} vs {}",
                    self.dim(),
                    other.dim()
                ),
            ));
        }
        Ok(())
    }
    pub fn dot(&self, other: &Vector) -> Result<f64> {
        self.check_dim(other)?;
        Ok(self
            .0
            .iter()
            .zip(&other.0)
            .map(|(a, b)| *a as f64 * *b as f64)
            .sum())
    }
    pub fn norm(&self) -> f64 {
        self.0
            .iter()
            .map(|x| (*x as f64) * (*x as f64))
            .sum::<f64>()
            .sqrt()
    }
    pub fn normalized(&self) -> Result<Self> {
        let n = self.norm();
        if n == 0.0 {
            return Err(VaziError::invalid("cannot normalize a zero vector"));
        }
        Self::new(self.0.iter().map(|x| (*x as f64 / n) as f32).collect())
    }
    /// Cosine similarity in [-1, 1]; zero vectors error explicitly
    /// instead of returning a fabricated 0.
    pub fn cosine_similarity(&self, other: &Vector) -> Result<f64> {
        let (a, b) = (self.norm(), other.norm());
        if a == 0.0 || b == 0.0 {
            return Err(VaziError::invalid(
                "cosine similarity is undefined for a zero vector",
            ));
        }
        Ok((self.dot(other)? / (a * b)).clamp(-1.0, 1.0))
    }
    pub fn cosine_distance(&self, other: &Vector) -> Result<f64> {
        Ok(1.0 - self.cosine_similarity(other)?)
    }
    pub fn l2_distance(&self, other: &Vector) -> Result<f64> {
        self.check_dim(other)?;
        Ok(self
            .0
            .iter()
            .zip(&other.0)
            .map(|(a, b)| {
                let d = *a as f64 - *b as f64;
                d * d
            })
            .sum::<f64>()
            .sqrt())
    }
    pub fn l1_distance(&self, other: &Vector) -> Result<f64> {
        self.check_dim(other)?;
        Ok(self
            .0
            .iter()
            .zip(&other.0)
            .map(|(a, b)| (*a as f64 - *b as f64).abs())
            .sum())
    }
}

impl fmt::Display for Vector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[")?;
        for (i, x) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "{x}")?;
        }
        write!(f, "]")
    }
}

/// Declared type of a field (schema layer uses this in later phases).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataType {
    Bool,
    Int16,
    Int32,
    Int64,
    UInt64,
    Float64,
    Decimal,
    Text,
    Binary,
    Uuid,
    Json,
    Date,
    Time,
    Timestamp,
    Money,
    Percentage,
    Email,
    Phone,
    Geo,
    Float32,
    Varchar(u32),
    Array(Box<DataType>),
    Enum(Vec<String>),
    Interval,
    Timestamptz,
    Length(String),
    Weight(String),
    Temperature(String),
    Duration(String),
    /// Dense embedding vector, optionally dimension-checked. Stored
    /// with the existing ARRAY value tag (elements Float32), like
    /// OBJECT/LOCALDATE at the SQL layer: the catalog type name is
    /// what older binaries reject loudly, stored bytes stay readable.
    Vector(Option<u32>),
}

/// A typed value. Semantic types (money/email/geo/...) are distinct from
/// their physical storage so transformations can reason about meaning.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    Decimal(Decimal),
    Text(String),
    Binary(Vec<u8>),
    Uuid(Uuid),
    Json(String),
    Date(Date),
    Time(Time),
    Timestamp(Timestamp),
    Money(Money),
    Percentage(Percentage),
    Email(String),
    Phone(String),
    Geo(GeoPoint),
    Float32(f32),
    /// Enum label (membership enforced by the column type, not the value).
    Enum(String),
    Array(Vec<Value>),
    Interval(Interval),
    Timestamptz(Timestamptz),
    Length(Quantity),
    Weight(Quantity),
    Temperature(Quantity),
    Duration(Quantity),
}

impl Value {
    pub fn email(s: impl Into<String>) -> Result<Self> {
        let s = s.into();
        validate_email(&s)?;
        Ok(Value::Email(s))
    }
    pub fn phone(s: impl Into<String>) -> Result<Self> {
        let s = s.into();
        validate_phone(&s)?;
        Ok(Value::Phone(s))
    }
    pub fn json(s: impl Into<String>) -> Result<Self> {
        let s = s.into();
        validate_json(&s)?;
        Ok(Value::Json(s))
    }
    pub fn data_type(&self) -> Option<DataType> {
        Some(match self {
            Value::Null => return None,
            Value::Bool(_) => DataType::Bool,
            Value::Int16(_) => DataType::Int16,
            Value::Int32(_) => DataType::Int32,
            Value::Int64(_) => DataType::Int64,
            Value::UInt64(_) => DataType::UInt64,
            Value::Float64(_) => DataType::Float64,
            Value::Decimal(_) => DataType::Decimal,
            Value::Text(_) => DataType::Text,
            Value::Binary(_) => DataType::Binary,
            Value::Uuid(_) => DataType::Uuid,
            Value::Json(_) => DataType::Json,
            Value::Date(_) => DataType::Date,
            Value::Time(_) => DataType::Time,
            Value::Timestamp(_) => DataType::Timestamp,
            Value::Money(_) => DataType::Money,
            Value::Percentage(_) => DataType::Percentage,
            Value::Email(_) => DataType::Email,
            Value::Phone(_) => DataType::Phone,
            Value::Geo(_) => DataType::Geo,
            Value::Float32(_) => DataType::Float32,
            Value::Enum(_) => DataType::Enum(Vec::new()),
            Value::Array(items) => DataType::Array(Box::new(
                items
                    .first()
                    .and_then(|v| v.data_type())
                    .unwrap_or(DataType::Text),
            )),
            Value::Interval(_) => DataType::Interval,
            Value::Timestamptz(_) => DataType::Timestamptz,
            Value::Length(q) => DataType::Length(q.unit.clone()),
            Value::Weight(q) => DataType::Weight(q.unit.clone()),
            Value::Temperature(q) => DataType::Temperature(q.unit.clone()),
            Value::Duration(q) => DataType::Duration(q.unit.clone()),
        })
    }
}

/// A record: field values keyed by stable FieldId.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Record {
    pub fields: BTreeMap<FieldId, Value>,
}

impl Record {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn set(mut self, field: FieldId, value: Value) -> Self {
        self.fields.insert(field, value);
        self
    }
    pub fn get(&self, field: FieldId) -> Option<&Value> {
        self.fields.get(&field)
    }
}

// ---------------------------------------------------------------------------
// Versioned binary encoding.
// Value: [version u8][tag u8][payload little-endian]
// Record: [version u8][count u32][field_id u64][value without version]...
// ---------------------------------------------------------------------------

mod tags {
    pub const NULL: u8 = 0;
    pub const BOOL: u8 = 1;
    pub const INT16: u8 = 2;
    pub const INT32: u8 = 3;
    pub const INT64: u8 = 4;
    pub const UINT64: u8 = 5;
    pub const FLOAT64: u8 = 6;
    pub const DECIMAL: u8 = 7;
    pub const TEXT: u8 = 8;
    pub const BINARY: u8 = 9;
    pub const UUID: u8 = 10;
    pub const JSON: u8 = 11;
    pub const DATE: u8 = 12;
    pub const TIME: u8 = 13;
    pub const TIMESTAMP: u8 = 14;
    pub const MONEY: u8 = 15;
    pub const PERCENTAGE: u8 = 16;
    pub const EMAIL: u8 = 17;
    pub const PHONE: u8 = 18;
    pub const GEO: u8 = 19;
    pub const FLOAT32: u8 = 20;
    pub const ENUM: u8 = 21;
    pub const ARRAY: u8 = 22;
    pub const INTERVAL: u8 = 23;
    pub const TIMESTAMPTZ: u8 = 24;
    pub const LENGTH: u8 = 25;
    pub const WEIGHT: u8 = 26;
    pub const TEMPERATURE: u8 = 27;
    pub const DURATION: u8 = 28;
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn encode_value_body(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Null => out.push(tags::NULL),
        Value::Bool(b) => {
            out.push(tags::BOOL);
            out.push(u8::from(*b));
        }
        Value::Int16(x) => {
            out.push(tags::INT16);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Int32(x) => {
            out.push(tags::INT32);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Int64(x) => {
            out.push(tags::INT64);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::UInt64(x) => {
            out.push(tags::UINT64);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Float64(x) => {
            out.push(tags::FLOAT64);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Decimal(d) => {
            out.push(tags::DECIMAL);
            out.extend_from_slice(&d.scaled.to_le_bytes());
            out.push(d.scale);
        }
        Value::Text(s) => {
            out.push(tags::TEXT);
            put_bytes(out, s.as_bytes());
        }
        Value::Binary(b) => {
            out.push(tags::BINARY);
            put_bytes(out, b);
        }
        Value::Uuid(u) => {
            out.push(tags::UUID);
            out.extend_from_slice(&u.0);
        }
        Value::Json(s) => {
            out.push(tags::JSON);
            put_bytes(out, s.as_bytes());
        }
        Value::Date(d) => {
            out.push(tags::DATE);
            out.extend_from_slice(&d.0.to_le_bytes());
        }
        Value::Time(t) => {
            out.push(tags::TIME);
            out.extend_from_slice(&t.0.to_le_bytes());
        }
        Value::Timestamp(t) => {
            out.push(tags::TIMESTAMP);
            out.extend_from_slice(&t.0.to_le_bytes());
        }
        Value::Money(m) => {
            out.push(tags::MONEY);
            out.extend_from_slice(&m.minor.to_le_bytes());
            out.extend_from_slice(&m.currency);
        }
        Value::Percentage(p) => {
            out.push(tags::PERCENTAGE);
            out.extend_from_slice(&p.0.to_le_bytes());
        }
        Value::Email(s) => {
            out.push(tags::EMAIL);
            put_bytes(out, s.as_bytes());
        }
        Value::Phone(s) => {
            out.push(tags::PHONE);
            put_bytes(out, s.as_bytes());
        }
        Value::Geo(g) => {
            out.push(tags::GEO);
            out.extend_from_slice(&g.lat.to_le_bytes());
            out.extend_from_slice(&g.lon.to_le_bytes());
        }
        Value::Float32(x) => {
            out.push(tags::FLOAT32);
            out.extend_from_slice(&x.to_le_bytes());
        }
        Value::Enum(s) => {
            out.push(tags::ENUM);
            put_bytes(out, s.as_bytes());
        }
        Value::Array(items) => {
            out.push(tags::ARRAY);
            out.extend_from_slice(&(items.len() as u32).to_le_bytes());
            for it in items {
                encode_value_body(it, out);
            }
        }
        Value::Interval(iv) => {
            out.push(tags::INTERVAL);
            out.extend_from_slice(&iv.months.to_le_bytes());
            out.extend_from_slice(&iv.micros.to_le_bytes());
        }
        Value::Timestamptz(t) => {
            out.push(tags::TIMESTAMPTZ);
            out.extend_from_slice(&t.micros_utc.to_le_bytes());
            out.extend_from_slice(&t.offset_minutes.to_le_bytes());
        }
        Value::Length(q) => {
            out.push(tags::LENGTH);
            encode_quantity(q, out);
        }
        Value::Weight(q) => {
            out.push(tags::WEIGHT);
            encode_quantity(q, out);
        }
        Value::Temperature(q) => {
            out.push(tags::TEMPERATURE);
            encode_quantity(q, out);
        }
        Value::Duration(q) => {
            out.push(tags::DURATION);
            encode_quantity(q, out);
        }
    }
}

fn encode_quantity(q: &Quantity, out: &mut Vec<u8>) {
    out.extend_from_slice(&q.amount.scaled.to_le_bytes());
    out.push(q.amount.scale);
    put_bytes(out, q.unit.as_bytes());
}

pub fn encode_value(v: &Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded_value_len(v));
    out.push(ENCODING_VERSION);
    encode_value_body(v, &mut out);
    out
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(VaziError::encoding("truncated value encoding"));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize;
        self.take(len)
    }
    fn text(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| VaziError::encoding("invalid utf-8 in text value"))
    }
}

/// Maximum ARRAY nesting accepted by the value decoder. Adversarial
/// encodings nested tens of thousands deep otherwise overflow the
/// stack (found by the fuzz harness, Phase 5); 128 matches the JSON
/// depth cap and is far beyond legitimate data.
pub const MAX_VALUE_NESTING_DEPTH: usize = 128;

fn decode_value_body(r: &mut Reader) -> Result<Value> {
    decode_value_body_depth(r, 0)
}

fn decode_value_body_depth(r: &mut Reader, depth: usize) -> Result<Value> {
    if depth > MAX_VALUE_NESTING_DEPTH {
        return Err(VaziError::encoding("value nesting too deep"));
    }
    let tag = r.u8()?;
    Ok(match tag {
        tags::NULL => Value::Null,
        tags::BOOL => Value::Bool(r.u8()? != 0),
        tags::INT16 => Value::Int16(i16::from_le_bytes(r.take(2)?.try_into().unwrap())),
        tags::INT32 => Value::Int32(i32::from_le_bytes(r.take(4)?.try_into().unwrap())),
        tags::INT64 => Value::Int64(i64::from_le_bytes(r.take(8)?.try_into().unwrap())),
        tags::UINT64 => Value::UInt64(u64::from_le_bytes(r.take(8)?.try_into().unwrap())),
        tags::FLOAT64 => Value::Float64(f64::from_le_bytes(r.take(8)?.try_into().unwrap())),
        tags::DECIMAL => {
            let scaled = i128::from_le_bytes(r.take(16)?.try_into().unwrap());
            let scale = r.u8()?;
            Value::Decimal(Decimal::new(scaled, scale)?)
        }
        tags::TEXT => Value::Text(r.text()?),
        tags::BINARY => Value::Binary(r.bytes()?.to_vec()),
        tags::UUID => {
            let mut b = [0u8; 16];
            b.copy_from_slice(r.take(16)?);
            Value::Uuid(Uuid(b))
        }
        tags::JSON => Value::json(r.text()?)?,
        tags::DATE => Value::Date(Date(i32::from_le_bytes(r.take(4)?.try_into().unwrap()))),
        tags::TIME => Value::Time(Time(i64::from_le_bytes(r.take(8)?.try_into().unwrap()))),
        tags::TIMESTAMP => Value::Timestamp(Timestamp(i64::from_le_bytes(
            r.take(8)?.try_into().unwrap(),
        ))),
        tags::MONEY => {
            let minor = i128::from_le_bytes(r.take(16)?.try_into().unwrap());
            let mut cur = [0u8; 3];
            cur.copy_from_slice(r.take(3)?);
            Value::Money(Money {
                minor,
                currency: cur,
            })
        }
        tags::PERCENTAGE => Value::Percentage(Percentage(i64::from_le_bytes(
            r.take(8)?.try_into().unwrap(),
        ))),
        tags::EMAIL => Value::email(r.text()?)?,
        tags::PHONE => Value::phone(r.text()?)?,
        tags::GEO => {
            let lat = f64::from_le_bytes(r.take(8)?.try_into().unwrap());
            let lon = f64::from_le_bytes(r.take(8)?.try_into().unwrap());
            Value::Geo(GeoPoint::new(lat, lon)?)
        }
        tags::FLOAT32 => Value::Float32(f32::from_le_bytes(r.take(4)?.try_into().unwrap())),
        tags::ENUM => Value::Enum(r.text()?),
        tags::ARRAY => {
            let n = u32::from_le_bytes(r.take(4)?.try_into().unwrap());
            if n > 1_000_000 {
                return Err(VaziError::encoding("array too large"));
            }
            // Each element needs at least its 1-byte tag in the
            // remaining input, so a count beyond that is truncated
            // data — and must not pre-allocate n Values (a 5-byte
            // input claiming 1M elements used to allocate ~48 MiB).
            if n as usize > r.buf.len() - r.pos {
                return Err(VaziError::encoding("array count exceeds remaining input"));
            }
            let mut items = Vec::with_capacity(n as usize);
            for _ in 0..n {
                items.push(decode_value_body_depth(r, depth + 1)?);
            }
            Value::Array(items)
        }
        tags::INTERVAL => {
            let months = i32::from_le_bytes(r.take(4)?.try_into().unwrap());
            let micros = i64::from_le_bytes(r.take(8)?.try_into().unwrap());
            Value::Interval(Interval { months, micros })
        }
        tags::TIMESTAMPTZ => {
            let micros_utc = i64::from_le_bytes(r.take(8)?.try_into().unwrap());
            let offset_minutes = i16::from_le_bytes(r.take(2)?.try_into().unwrap());
            Value::Timestamptz(Timestamptz {
                micros_utc,
                offset_minutes,
            })
        }
        tags::LENGTH => Value::Length(decode_quantity(r)?),
        tags::WEIGHT => Value::Weight(decode_quantity(r)?),
        tags::TEMPERATURE => Value::Temperature(decode_quantity(r)?),
        tags::DURATION => Value::Duration(decode_quantity(r)?),
        other => return Err(VaziError::encoding(format!("unknown value tag {other}"))),
    })
}

fn decode_quantity(r: &mut Reader) -> Result<Quantity> {
    let scaled = i128::from_le_bytes(r.take(16)?.try_into().unwrap());
    let scale = r.u8()?;
    let unit = r.text()?;
    Quantity::new(Decimal::new(scaled, scale)?, &unit)
}

pub fn decode_value(buf: &[u8]) -> Result<Value> {
    let mut r = Reader { buf, pos: 0 };
    let version = r.u8()?;
    if version != ENCODING_VERSION {
        return Err(VaziError::new(
            vazi_core::ErrorCode::UnsupportedVersion,
            format!("unsupported encoding version {version}"),
        ));
    }
    let v = decode_value_body(&mut r)?;
    if r.pos != buf.len() {
        return Err(VaziError::encoding("trailing bytes after value"));
    }
    Ok(v)
}

pub fn encode_record(rec: &Record) -> Vec<u8> {
    let mut out = Vec::with_capacity(encoded_record_len(rec));
    out.push(ENCODING_VERSION);
    out.extend_from_slice(&(rec.fields.len() as u32).to_le_bytes());
    for (field, value) in &rec.fields {
        out.extend_from_slice(&field.0.to_le_bytes());
        encode_value_body(value, &mut out);
    }
    out
}

/// Exact byte length of [`encode_value`] without materialising it —
/// size-limit checks on a 128 MiB media value must not copy it first.
pub fn encoded_value_len(v: &Value) -> usize {
    1 + encoded_value_body_len(v)
}

/// Exact byte length of [`encode_record`] without materialising it.
pub fn encoded_record_len(rec: &Record) -> usize {
    1 + 4
        + rec
            .fields
            .values()
            .map(|v| 8 + encoded_value_body_len(v))
            .sum::<usize>()
}

fn encoded_value_body_len(v: &Value) -> usize {
    // 1 tag byte + payload, mirroring encode_value_body exactly.
    1 + match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int16(_) => 2,
        Value::Int32(_) | Value::Date(_) | Value::Float32(_) => 4,
        Value::Int64(_)
        | Value::UInt64(_)
        | Value::Float64(_)
        | Value::Time(_)
        | Value::Timestamp(_)
        | Value::Percentage(_) => 8,
        Value::Decimal(_) => 17,
        Value::Text(s) | Value::Json(s) | Value::Email(s) | Value::Phone(s) | Value::Enum(s) => {
            4 + s.len()
        }
        Value::Binary(b) => 4 + b.len(),
        Value::Uuid(_) => 16,
        Value::Money(_) => 19,
        Value::Geo(_) => 16,
        Value::Array(items) => 4 + items.iter().map(encoded_value_body_len).sum::<usize>(),
        Value::Interval(_) => 12,
        Value::Timestamptz(_) => 10,
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            17 + 4 + q.unit.len()
        }
    }
}

pub fn decode_record(buf: &[u8]) -> Result<Record> {
    let mut r = Reader { buf, pos: 0 };
    let version = r.u8()?;
    if version != ENCODING_VERSION {
        return Err(VaziError::new(
            vazi_core::ErrorCode::UnsupportedVersion,
            format!("unsupported encoding version {version}"),
        ));
    }
    let count = u32::from_le_bytes(r.take(4)?.try_into().unwrap());
    let mut fields = BTreeMap::new();
    for _ in 0..count {
        let field = FieldId(u64::from_le_bytes(r.take(8)?.try_into().unwrap()));
        let value = decode_value_body(&mut r)?;
        fields.insert(field, value);
    }
    if r.pos != buf.len() {
        return Err(VaziError::encoding("trailing bytes after record"));
    }
    Ok(Record { fields })
}

/// Skip one encoded value body without allocating (lazy-versions open
/// path): validates tag/structure bounds exactly like the decoder,
/// including the array nesting cap, but materialises nothing.
fn skip_value_body(r: &mut Reader, depth: usize) -> Result<()> {
    if depth > MAX_VALUE_NESTING_DEPTH {
        return Err(VaziError::encoding("value nesting too deep"));
    }
    let tag = r.u8()?;
    match tag {
        tags::NULL => {}
        tags::BOOL | tags::INT16 => {
            r.take(if tag == tags::BOOL { 1 } else { 2 })?;
        }
        tags::INT32 | tags::DATE | tags::FLOAT32 => {
            r.take(4)?;
        }
        tags::INT64
        | tags::UINT64
        | tags::FLOAT64
        | tags::TIME
        | tags::TIMESTAMP
        | tags::PERCENTAGE => {
            r.take(8)?;
        }
        tags::DECIMAL => {
            r.take(17)?;
        }
        tags::TEXT | tags::BINARY | tags::JSON | tags::EMAIL | tags::PHONE | tags::ENUM => {
            r.bytes()?;
        }
        tags::UUID | tags::GEO => {
            r.take(16)?;
        }
        tags::MONEY => {
            r.take(19)?;
        }
        tags::ARRAY => {
            let n = u32::from_le_bytes(r.take(4)?.try_into().unwrap());
            if n > 1_000_000 {
                return Err(VaziError::encoding("array too large"));
            }
            for _ in 0..n {
                skip_value_body(r, depth + 1)?;
            }
        }
        tags::INTERVAL => {
            r.take(12)?;
        }
        tags::TIMESTAMPTZ => {
            r.take(10)?;
        }
        tags::LENGTH | tags::WEIGHT | tags::TEMPERATURE | tags::DURATION => {
            r.take(17)?;
            r.bytes()?;
        }
        other => return Err(VaziError::encoding(format!("unknown value tag {other}"))),
    }
    Ok(())
}

/// Decode only `wanted` fields of an encoded record, skipping every
/// other value without allocating it. Used by engine open to read
/// MVCC metadata (kind/table/row/xmin/xmax) from heap records while
/// leaving payloads on disk (lazy versions). Structure is validated
/// to the same bounds as [`decode_record`]; skipped text/binary
/// payloads are not UTF-8/content validated until actually fetched.
pub fn decode_record_fields(buf: &[u8], wanted: &[FieldId]) -> Result<Record> {
    let mut r = Reader { buf, pos: 0 };
    let version = r.u8()?;
    if version != ENCODING_VERSION {
        return Err(VaziError::new(
            vazi_core::ErrorCode::UnsupportedVersion,
            format!("unsupported encoding version {version}"),
        ));
    }
    let count = u32::from_le_bytes(r.take(4)?.try_into().unwrap());
    let mut fields = BTreeMap::new();
    for _ in 0..count {
        let field = FieldId(u64::from_le_bytes(r.take(8)?.try_into().unwrap()));
        if wanted.contains(&field) {
            fields.insert(field, decode_value_body(&mut r)?);
        } else {
            skip_value_body(&mut r, 0)?;
        }
    }
    if r.pos != buf.len() {
        return Err(VaziError::encoding("trailing bytes after record"));
    }
    Ok(Record { fields })
}

/// Order-preserving decimal key: bytewise order == numeric order across
/// scales (1.5 < 1.55 < 2, -2 < -1.5). Format: sign byte (0x00 neg,
/// 0x80 zero, 0xFF pos), biased decimal exponent, normalised digits;
/// negative payloads are byte-inverted so order flips correctly.
pub fn encode_decimal_key(d: Decimal) -> Vec<u8> {
    if d.scaled == 0 {
        return vec![0x80];
    }
    let neg = d.scaled < 0;
    let digits_raw = d.scaled.unsigned_abs().to_string();
    let digits = digits_raw.trim_end_matches('0');
    // value = 0.<digits> * 10^exp  where exp = len(raw) - scale
    let exp: i32 = digits_raw.len() as i32 - d.scale as i32;
    let mut payload = Vec::new();
    payload.extend_from_slice(&((exp + 10000) as u16).to_be_bytes());
    payload.extend_from_slice(digits.as_bytes());
    payload.push(0);
    let mut out = vec![if neg { 0x00 } else { 0xFF }];
    if neg {
        payload.iter_mut().for_each(|b| *b = !*b);
    }
    out.extend_from_slice(&payload);
    out
}

fn escape_key_component(key: &[u8], out: &mut Vec<u8>) {
    for &b in key {
        if b == 0 {
            out.extend_from_slice(&[0, 0xFF]);
        } else {
            out.push(b);
        }
    }
    out.extend_from_slice(&[0, 0]);
}

/// Order-preserving key encoding for B+Tree indexes: bytewise comparison of
/// encoded keys matches value order. Quantities key by base-unit amount, so
/// Length 1 m and Length 100 cm have identical keys. Arrays key
/// lexicographically by element. Timestamptz keys by instant.
pub fn encode_sortable_key(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    match v {
        Value::Null => out.push(0),
        Value::Bool(b) => {
            out.push(1);
            out.push(u8::from(*b));
        }
        Value::Int16(x) => {
            out.push(2);
            out.extend_from_slice(&((*x as i64) ^ i64::MIN).to_be_bytes());
        }
        Value::Int32(x) => {
            out.push(2);
            out.extend_from_slice(&((*x as i64) ^ i64::MIN).to_be_bytes());
        }
        Value::Int64(x) => {
            out.push(2);
            out.extend_from_slice(&(*x ^ i64::MIN).to_be_bytes());
        }
        Value::UInt64(x) => {
            out.push(3);
            out.extend_from_slice(&x.to_be_bytes());
        }
        Value::Float64(x) => {
            out.push(4);
            let bits = x.to_bits();
            let ordered = if bits >> 63 == 1 {
                !bits
            } else {
                bits | (1 << 63)
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Float32(x) => {
            out.push(4);
            let bits = (*x as f64).to_bits();
            let ordered = if bits >> 63 == 1 {
                !bits
            } else {
                bits | (1 << 63)
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Decimal(d) => {
            out.push(9);
            out.extend_from_slice(&encode_decimal_key(*d));
        }
        Value::Percentage(p) => {
            out.push(9);
            out.extend_from_slice(&encode_decimal_key(Decimal {
                scaled: p.0 as i128,
                scale: 2,
            }));
        }
        Value::Money(m) => {
            out.push(10);
            out.extend_from_slice(&m.currency);
            out.extend_from_slice(&encode_decimal_key(Decimal {
                scaled: m.minor,
                scale: 2,
            }));
        }
        Value::Text(s) | Value::Email(s) | Value::Phone(s) | Value::Json(s) | Value::Enum(s) => {
            out.push(5);
            out.extend_from_slice(s.as_bytes());
            out.push(0);
        }
        Value::Binary(b) => {
            out.push(11);
            escape_key_component(b, &mut out);
        }
        Value::Date(d) => {
            out.push(6);
            out.extend_from_slice(&((d.0 as i64) ^ i64::MIN).to_be_bytes());
        }
        Value::Time(t) => {
            out.push(6);
            out.extend_from_slice(&(t.0 ^ i64::MIN).to_be_bytes());
        }
        Value::Timestamp(t) => {
            out.push(6);
            out.extend_from_slice(&(t.0 ^ i64::MIN).to_be_bytes());
        }
        Value::Timestamptz(t) => {
            out.push(6);
            out.extend_from_slice(&(t.micros_utc ^ i64::MIN).to_be_bytes());
        }
        Value::Interval(iv) => {
            out.push(12);
            out.extend_from_slice(&((iv.months as i64) ^ i64::MIN).to_be_bytes());
            out.extend_from_slice(&(iv.micros ^ i64::MIN).to_be_bytes());
        }
        Value::Uuid(u) => {
            out.push(7);
            out.extend_from_slice(&u.0);
        }
        Value::Array(items) => {
            out.push(13);
            for it in items {
                escape_key_component(&encode_sortable_key(it), &mut out);
            }
        }
        Value::Length(q) => {
            out.push(14);
            out.extend_from_slice(&encode_decimal_key(q.base_amount()));
        }
        Value::Weight(q) => {
            out.push(15);
            out.extend_from_slice(&encode_decimal_key(q.base_amount()));
        }
        Value::Temperature(q) => {
            out.push(16);
            out.extend_from_slice(&encode_decimal_key(q.base_amount()));
        }
        Value::Duration(q) => {
            out.push(17);
            out.extend_from_slice(&encode_decimal_key(q.base_amount()));
        }
        Value::Geo(g) => {
            out.push(8);
            out.extend_from_slice(&encode_sortable_key(&Value::Float64(g.lat)));
            out.extend_from_slice(&encode_sortable_key(&Value::Float64(g.lon)));
        }
    }
    out
}

/// Composite (multi-column) index key: escaped components concatenated, so
/// bytewise order is lexicographic tuple order and a prefix of components
/// is a byte prefix (usable for prefix range scans).
pub fn encode_composite_key(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    for v in values {
        escape_key_component(&encode_sortable_key(v), &mut out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(v: Value) {
        let enc = encode_value(&v);
        assert_eq!(enc[0], ENCODING_VERSION);
        assert_eq!(encoded_value_len(&v), enc.len(), "len mismatch for {v:?}");
        assert_eq!(decode_value(&enc).unwrap(), v);
    }

    #[test]
    fn encoded_record_len_matches_encoding() {
        let rec = Record::new()
            .set(FieldId(1), Value::Binary(vec![7u8; 100_000]))
            .set(FieldId(2), Value::Text("media".into()))
            .set(
                FieldId(3),
                Value::Array(vec![Value::Int64(1), Value::Binary(vec![1, 2])]),
            );
        assert_eq!(encoded_record_len(&rec), encode_record(&rec).len());
    }

    #[test]
    fn all_types_roundtrip() {
        roundtrip(Value::Null);
        roundtrip(Value::Bool(true));
        roundtrip(Value::Int16(-32000));
        roundtrip(Value::Int32(-2_000_000_000));
        roundtrip(Value::Int64(i64::MIN));
        roundtrip(Value::UInt64(u64::MAX));
        roundtrip(Value::Float64(-1.5));
        roundtrip(Value::Decimal(Decimal::parse("-123.45").unwrap()));
        roundtrip(Value::Text("مرحبا VAZI".into()));
        roundtrip(Value::Binary(vec![0, 1, 255]));
        roundtrip(Value::Uuid(
            Uuid::parse("550e8400-e29b-41d4-a716-446655440000").unwrap(),
        ));
        roundtrip(Value::json(r#"{"a":[1,2,{"b":"x"}]}"#).unwrap());
        roundtrip(Value::Date(Date::from_ymd(2026, 12, 19).unwrap()));
        roundtrip(Value::Time(Time::from_hms_micros(23, 59, 59, 999).unwrap()));
        roundtrip(Value::Timestamp(Timestamp(1_700_000_000_000_000)));
        roundtrip(Value::Money(Money::new(12345, "EGP").unwrap()));
        roundtrip(Value::Percentage(Percentage::from_percent_x100(1250)));
        roundtrip(Value::email("ibrahim@example.com").unwrap());
        roundtrip(Value::phone("+20 100 000 0000").unwrap());
        roundtrip(Value::Geo(GeoPoint::new(30.0444, 31.2357).unwrap()));
    }

    #[test]
    fn record_roundtrip_keyed_by_field_id() {
        let rec = Record::new()
            .set(FieldId(1), Value::Text("x".into()))
            .set(FieldId(99), Value::Int64(42));
        let dec = decode_record(&encode_record(&rec)).unwrap();
        assert_eq!(dec, rec);
        assert_eq!(dec.get(FieldId(99)), Some(&Value::Int64(42)));
    }

    #[test]
    fn validation_rejects_bad_values() {
        assert!(Value::email("not-an-email").is_err());
        assert!(Value::email("a@b").is_err());
        assert!(Value::phone("12").is_err());
        assert!(Value::json("{oops").is_err());
        assert!(GeoPoint::new(91.0, 0.0).is_err());
        assert!(Money::new(1, "egp").is_err());
        assert!(Date::from_ymd(2026, 2, 30).is_err());
        assert!(Decimal::parse("1.2.3").is_err());
    }

    #[test]
    fn decimal_exactness_and_date_math() {
        assert_eq!(Decimal::parse("0.10").unwrap().to_string(), "0.10");
        assert_eq!(Decimal::parse("-0.05").unwrap().to_string(), "-0.05");
        assert_eq!(Date::from_ymd(1970, 1, 1).unwrap(), Date(0));
        assert_eq!(
            Date::from_ymd(2026, 12, 19).unwrap().to_ymd(),
            (2026, 12, 19)
        );
        assert_eq!(Date::from_ymd(2000, 2, 29).unwrap().to_ymd(), (2000, 2, 29));
    }

    #[test]
    fn unknown_version_rejected() {
        let mut enc = encode_value(&Value::Int64(1));
        enc[0] = 99;
        let err = decode_value(&enc).unwrap_err();
        assert_eq!(err.code, vazi_core::ErrorCode::UnsupportedVersion);
    }

    #[test]
    fn sortable_keys_preserve_order() {
        let vals = [
            Value::Int64(-100),
            Value::Int64(-1),
            Value::Int64(0),
            Value::Int64(7),
            Value::Int64(1_000_000),
        ];
        let keys: Vec<Vec<u8>> = vals.iter().map(encode_sortable_key).collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
        assert!(
            encode_sortable_key(&Value::Text("apple".into()))
                < encode_sortable_key(&Value::Text("banana".into()))
        );
        assert!(
            encode_sortable_key(&Value::Float64(-2.5)) < encode_sortable_key(&Value::Float64(0.0))
        );
    }

    #[test]
    fn phase_a_types_roundtrip_and_convert() {
        roundtrip(Value::Float32(1.5));
        roundtrip(Value::Enum("active".into()));
        roundtrip(Value::Array(vec![
            Value::Int64(1),
            Value::Text("x".into()),
            Value::Null,
        ]));
        roundtrip(Value::Interval(
            Interval::parse("1 year 2 mons 3 days 04:05:06").unwrap(),
        ));
        roundtrip(Value::Timestamptz(Timestamptz {
            micros_utc: 1_700_000_000_000_000,
            offset_minutes: 120,
        }));
        roundtrip(Value::Length(Quantity::parse("1.5 m", "m").unwrap()));
        roundtrip(Value::Weight(Quantity::parse("2 kg", "kg").unwrap()));
        roundtrip(Value::Temperature(Quantity::parse("72 F", "C").unwrap()));
        roundtrip(Value::Duration(Quantity::parse("90 min", "s").unwrap()));
        // Exact conversions.
        assert_eq!(
            convert_quantity(Decimal::parse("1").unwrap(), "m", "cm").unwrap(),
            Decimal::parse("100").unwrap()
        );
        assert_eq!(
            convert_quantity(Decimal::parse("100").unwrap(), "cm", "m")
                .unwrap()
                .to_string(),
            "1"
        );
        assert_eq!(
            convert_quantity(Decimal::parse("2").unwrap(), "kg", "g").unwrap(),
            Decimal::parse("2000").unwrap()
        );
        assert_eq!(
            convert_quantity(Decimal::parse("90").unwrap(), "min", "h")
                .unwrap()
                .to_string(),
            "1.5"
        );
        assert_eq!(
            convert_quantity(Decimal::parse("0").unwrap(), "C", "F").unwrap(),
            Decimal::parse("32").unwrap()
        );
        assert_eq!(
            convert_quantity(Decimal::parse("212").unwrap(), "F", "C")
                .unwrap()
                .to_string(),
            "100"
        );
        // Non-terminating: documented 10-digit rounding.
        assert_eq!(
            convert_quantity(Decimal::parse("100").unwrap(), "F", "C")
                .unwrap()
                .to_string(),
            "37.7777777778"
        );
        assert!(convert_quantity(Decimal::parse("1").unwrap(), "m", "kg").is_err());
        // Interval parse/display.
        assert_eq!(Interval::parse("1 day").unwrap().micros, 86_400_000_000);
        assert_eq!(Interval::parse("P1Y2M3DT4H").unwrap().months, 14);
        assert!(Interval::parse("3 parsecs").is_err());
        // Sortable: cross-scale decimal, quantity base equality, composite order.
        assert!(
            encode_sortable_key(&Value::Decimal(Decimal::parse("1.5").unwrap()))
                < encode_sortable_key(&Value::Decimal(Decimal::parse("1.55").unwrap()))
        );
        assert!(
            encode_sortable_key(&Value::Decimal(Decimal::parse("-2").unwrap()))
                < encode_sortable_key(&Value::Decimal(Decimal::parse("-1.5").unwrap()))
        );
        assert_eq!(
            encode_sortable_key(&Value::Length(Quantity::parse("1 m", "m").unwrap())),
            encode_sortable_key(&Value::Length(Quantity::parse("100 cm", "m").unwrap()))
        );
        let a = encode_composite_key(&[Value::Int64(1), Value::Text("b".into())]);
        let b = encode_composite_key(&[Value::Int64(1), Value::Text("c".into())]);
        let c = encode_composite_key(&[Value::Int64(2), Value::Text("a".into())]);
        assert!(a < b && b < c);
        // Prefix property.
        let prefix = encode_composite_key(&[Value::Int64(1)]);
        assert!(a.starts_with(&prefix));
    }

    #[test]
    fn decode_record_fields_skips_unwanted_payloads() {
        let rec = Record::new()
            .set(FieldId(1), Value::Int64(7))
            .set(FieldId(2), Value::Text("payload".repeat(1000)))
            .set(
                FieldId(3),
                Value::Array(vec![Value::Int64(1), Value::Text("x".into())]),
            )
            .set(FieldId(4), Value::UInt64(42));
        let buf = encode_record(&rec);
        let meta = decode_record_fields(&buf, &[FieldId(1), FieldId(4)]).unwrap();
        assert_eq!(meta.fields.len(), 2);
        assert_eq!(meta.get(FieldId(1)), Some(&Value::Int64(7)));
        assert_eq!(meta.get(FieldId(4)), Some(&Value::UInt64(42)));
        // Truncation inside a skipped payload is still an error.
        assert!(decode_record_fields(&buf[..buf.len() - 3], &[FieldId(1)]).is_err());
        // Full decode is unchanged.
        assert_eq!(decode_record(&buf).unwrap(), rec);
    }

    #[test]
    fn decode_rejects_adversarial_array_nesting() {
        // Phase 5 fuzz finding: ~20k-deep ARRAY encoding overflowed
        // the stack. The decoder must error, not abort.
        let mut buf = vec![ENCODING_VERSION];
        for _ in 0..20_000 {
            buf.push(tags::ARRAY);
            buf.extend_from_slice(&1u32.to_le_bytes());
        }
        buf.push(tags::NULL);
        assert!(decode_value(&buf).is_err());
        // Legitimate nesting within the cap still round-trips.
        let mut v = Value::Null;
        for _ in 0..32 {
            v = Value::Array(vec![v]);
        }
        assert_eq!(decode_value(&encode_value(&v)).unwrap(), v);
    }

    #[test]
    fn overflow_and_panic_regressions() {
        // Interval: huge counts error instead of saturating/wrapping.
        assert!(Interval::parse("P99999999999999999D").is_err());
        assert!(Interval::parse("P100000000000D").is_err());
        assert!(Interval::parse("99999999999999999999 years").is_err());
        assert!(Interval::parse("100000000000 days").is_err());
        assert!(Interval::parse("999999999999:00:00").is_err());
        assert!(Interval::parse("P5").is_err(), "unit-less value dropped");
        assert!(Interval::parse("P").is_err());
        assert!(Interval::parse("PT").is_err());
        // Legitimate intervals still parse exactly.
        assert_eq!(Interval::parse("P1Y2M3DT4H5M6S").unwrap().months, 14);
        assert_eq!(
            Interval::parse("1.5 years").unwrap(),
            Interval {
                months: 18,
                micros: 0
            }
        );
        assert_eq!(
            Interval::parse("-2 hours").unwrap().micros,
            -2 * 3_600_000_000
        );
        // Decimal: over-long fraction must not wrap the u8 scale.
        let long_frac = format!("0.{}1", "0".repeat(293));
        assert!(Decimal::parse(&long_frac).is_err());
        assert_eq!(Decimal::parse("0.10").unwrap().scale, 2);
        // Trailing zeros beyond scale 38 carry no value.
        assert_eq!(
            Decimal::parse(&format!("1.1{}", "0".repeat(100))).unwrap(),
            Decimal::parse("1.1").unwrap()
        );
        // Uuid: multibyte input errors, never panics.
        assert!(Uuid::parse(&"é".repeat(16)).is_err());
        assert!(Uuid::parse("550e8400-e29b-41d4-a716-446655440000").is_ok());
        // Date: extreme years error / round-trip without overflow.
        assert!(Date::from_ymd(i32::MAX, 1, 1).is_err());
        assert!(Date::from_ymd(i32::MIN, 1, 1).is_err());
        let _ = Date(i32::MAX).to_ymd();
        let _ = Date(i32::MIN).to_ymd();
        assert_eq!(
            Date::from_ymd(9999, 12, 31).unwrap().to_ymd(),
            (9999, 12, 31)
        );
        // Array count beyond remaining input: error before allocating.
        let mut buf = vec![ENCODING_VERSION, tags::ARRAY];
        buf.extend_from_slice(&1_000_000u32.to_le_bytes());
        assert!(decode_value(&buf).is_err());
    }
}
