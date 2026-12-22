//! Value formatting, column-type coercion, comparison and arithmetic.

use std::cmp::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};
use vazi_catalog::{ColumnDef, SqlType};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_txn::as_f64;
use vazi_types::{
    convert_quantity, unit_dimension, Date, Decimal, GeoPoint, Interval, Money, Percentage,
    Quantity, Time, Timestamp, Timestamptz, Uuid, Value,
};

pub fn format_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Bool(b) => b.to_string(),
        Value::Int16(x) => x.to_string(),
        Value::Int32(x) => x.to_string(),
        Value::Int64(x) => x.to_string(),
        Value::UInt64(x) => x.to_string(),
        Value::Float64(x) => {
            if x.fract() == 0.0 && x.abs() < 1e15 {
                format!("{x:.1}")
            } else {
                x.to_string()
            }
        }
        Value::Decimal(d) => d.to_string(),
        Value::Text(s) | Value::Email(s) | Value::Phone(s) | Value::Json(s) => s.clone(),
        Value::Binary(b) => format!(
            "\\x{}",
            b.iter().map(|x| format!("{x:02x}")).collect::<String>()
        ),
        Value::Uuid(u) => u.to_string(),
        Value::Date(d) => format_date(*d),
        Value::Time(t) => format_time(*t),
        Value::Timestamp(t) => format_timestamp(*t),
        Value::Money(m) => format!(
            "{} {}",
            Decimal {
                scaled: m.minor,
                scale: 2
            },
            m.currency_str()
        ),
        Value::Percentage(p) => format!("{}%", trim_decimal(p.0, 2)),
        Value::Geo(g) => format!("({},{})", g.lat, g.lon),
        Value::Float32(x) => {
            if x.fract() == 0.0 && x.abs() < 1e15 {
                format!("{x:.1}")
            } else {
                x.to_string()
            }
        }
        Value::Enum(s) => s.clone(),
        Value::Array(items) => format!(
            "{{{}}}",
            items
                .iter()
                .map(|v| match v {
                    Value::Null => "NULL".to_string(),
                    Value::Text(t) | Value::Enum(t) => {
                        if t.contains([',', '{', '}', '"', ' ']) {
                            format!("\"{}\"", t.replace('\\', "\\\\").replace('"', "\\\""))
                        } else {
                            t.clone()
                        }
                    }
                    other => format_value(other),
                })
                .collect::<Vec<_>>()
                .join(",")
        ),
        Value::Interval(iv) => iv.to_string(),
        Value::Timestamptz(t) => format_timestamptz(*t),
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            q.to_string()
        }
    }
}

pub fn format_timestamptz(t: Timestamptz) -> String {
    let local = t.micros_utc + t.offset_minutes as i64 * 60_000_000;
    let sign = if t.offset_minutes < 0 { '-' } else { '+' };
    let a = t.offset_minutes.unsigned_abs();
    format!(
        "{} {sign}{:02}:{:02}",
        format_timestamp(Timestamp(local)),
        a / 60,
        a % 60
    )
}

/// Parse `2026-12-19 12:00:00+02`, `...T12:00:00Z`, with optional offset
/// (default +00). Returns instant + preserved display offset.
pub fn parse_timestamptz(s: &str) -> Result<Timestamptz> {
    let t = s.trim();
    let (body, offset_minutes) = if let Some(b) = t.strip_suffix(['Z', 'z']) {
        (b.trim_end(), 0i16)
    } else {
        // Find a trailing +HH[:MM] / -HH[:MM] after the time part.
        let bytes = t.as_bytes();
        let mut found = None;
        for i in (0..bytes.len()).rev() {
            if (bytes[i] == b'+' || bytes[i] == b'-') && i > 10 {
                found = Some(i);
                break;
            }
        }
        match found {
            Some(i) => {
                let sign: i16 = if bytes[i] == b'-' { -1 } else { 1 };
                let off = &t[i + 1..];
                let (hh, mm) = match off.split_once(':') {
                    Some((h, m)) => (h, m),
                    None => (off, "0"),
                };
                let hh: i16 = hh
                    .parse()
                    .map_err(|_| VaziError::invalid(format!("invalid timestamptz: {s}")))?;
                let mm: i16 = mm
                    .parse()
                    .map_err(|_| VaziError::invalid(format!("invalid timestamptz: {s}")))?;
                if hh > 15 || mm >= 60 {
                    return Err(VaziError::invalid(format!(
                        "invalid timestamptz offset: {s}"
                    )));
                }
                (&t[..i], sign * (hh * 60 + mm))
            }
            None => (t, 0),
        }
    };
    let local = parse_timestamp(body.trim())?;
    Ok(Timestamptz {
        micros_utc: local.0 - offset_minutes as i64 * 60_000_000,
        offset_minutes,
    })
}

fn trim_decimal(scaled: i64, scale: u8) -> String {
    let d = Decimal {
        scaled: scaled as i128,
        scale,
    }
    .to_string();
    d.trim_end_matches('0').trim_end_matches('.').to_string()
}

pub fn format_date(d: Date) -> String {
    let (y, m, day) = d.to_ymd();
    format!("{y:04}-{m:02}-{day:02}")
}
pub fn format_time(t: Time) -> String {
    let secs = t.0 / 1_000_000;
    format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}
pub fn format_timestamp(t: Timestamp) -> String {
    let days = t.0.div_euclid(86_400_000_000);
    let rem = t.0.rem_euclid(86_400_000_000);
    format!(
        "{} {}",
        format_date(Date(days as i32)),
        format_time(Time(rem))
    )
}

pub fn parse_date(s: &str) -> Result<Date> {
    let parts: Vec<&str> = s.trim().split('-').collect();
    if parts.len() != 3 {
        return Err(VaziError::invalid(format!("invalid date: {s}")));
    }
    let y: i32 = parts[0]
        .parse()
        .map_err(|_| VaziError::invalid(format!("invalid date: {s}")))?;
    let m: u32 = parts[1]
        .parse()
        .map_err(|_| VaziError::invalid(format!("invalid date: {s}")))?;
    let d: u32 = parts[2]
        .parse()
        .map_err(|_| VaziError::invalid(format!("invalid date: {s}")))?;
    Date::from_ymd(y, m, d)
}

pub fn parse_time(s: &str) -> Result<Time> {
    let (hms, micros) = match s.trim().split_once('.') {
        Some((a, frac)) => {
            let mut f = frac.to_string();
            while f.len() < 6 {
                f.push('0');
            }
            (
                a,
                f[..6]
                    .parse::<u32>()
                    .map_err(|_| VaziError::invalid(format!("invalid time: {s}")))?,
            )
        }
        None => (s.trim(), 0),
    };
    let parts: Vec<&str> = hms.split(':').collect();
    if parts.len() != 3 {
        return Err(VaziError::invalid(format!("invalid time: {s}")));
    }
    let parse = |x: &str| {
        x.parse::<u32>()
            .map_err(|_| VaziError::invalid(format!("invalid time: {s}")))
    };
    Time::from_hms_micros(parse(parts[0])?, parse(parts[1])?, parse(parts[2])?, micros)
}

pub fn parse_timestamp(s: &str) -> Result<Timestamp> {
    let s = s.trim().trim_end_matches('Z');
    let (date_part, time_part) = match s.split_once([' ', 'T']) {
        Some((d, t)) => (d, Some(t)),
        None => (s, None),
    };
    let date = parse_date(date_part)?;
    let time = match time_part {
        Some(t) => parse_time(t)?,
        None => Time(0),
    };
    Ok(Timestamp(date.0 as i64 * 86_400_000_000 + time.0))
}

pub fn now_timestamp() -> Timestamp {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    Timestamp(micros)
}

static UUID_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Time+counter+pid based UUID (version-4 shaped). Not cryptographic.
pub fn gen_uuid() -> Uuid {
    let n = UUID_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x =
        nanos ^ (n.wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ ((std::process::id() as u64) << 32);
    let mut bytes = [0u8; 16];
    for chunk in bytes.chunks_mut(8) {
        // xorshift64*
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let v = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
        chunk.copy_from_slice(&v.to_le_bytes()[..chunk.len()]);
    }
    bytes[6] = (bytes[6] & 0x0F) | 0x40;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    Uuid(bytes)
}

fn type_err(col: &ColumnDef, v: &Value) -> VaziError {
    VaziError::new(
        ErrorCode::TypeMismatch,
        format!(
            "value {v:?} does not fit column {} of type {}",
            col.name,
            col.ty.display()
        ),
    )
}

fn as_i128(v: &Value) -> Option<i128> {
    Some(match v {
        Value::Int16(x) => *x as i128,
        Value::Int32(x) => *x as i128,
        Value::Int64(x) => *x as i128,
        Value::UInt64(x) => *x as i128,
        Value::Decimal(d) => {
            let div = 10i128.checked_pow(d.scale as u32)?;
            if d.scaled % div != 0 {
                return None;
            }
            d.scaled / div
        }
        Value::Float64(x) if x.fract() == 0.0 => *x as i128,
        Value::Float32(x) if x.fract() == 0.0 => *x as i128,
        Value::Text(s) => s.trim().parse().ok()?,
        _ => return None,
    })
}

fn as_decimal(v: &Value) -> Option<Decimal> {
    Some(match v {
        Value::Int16(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::Int32(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::Int64(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::UInt64(x) => Decimal {
            scaled: *x as i128,
            scale: 0,
        },
        Value::Decimal(d) => *d,
        Value::Float64(x) => Decimal::parse(&format!("{x}")).ok()?,
        Value::Float32(x) => Decimal::parse(&format!("{x}")).ok()?,
        Value::Text(s) => Decimal::parse(s.trim()).ok()?,
        Value::Money(m) => Decimal {
            scaled: m.minor,
            scale: 2,
        },
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            q.base_amount()
        }
        _ => return None,
    })
}

/// Rescale a decimal to `scale`, rounding half away from zero.
pub fn rescale_decimal(d: Decimal, scale: u8) -> Decimal {
    if d.scale == scale {
        return d;
    }
    if d.scale < scale {
        Decimal {
            scaled: d.scaled * 10i128.pow((scale - d.scale) as u32),
            scale,
        }
    } else {
        let div = 10i128.pow((d.scale - scale) as u32);
        let mut q = d.scaled / div;
        let r = d.scaled % div;
        if r.abs() * 2 >= div {
            q += if d.scaled >= 0 { 1 } else { -1 };
        }
        Decimal { scaled: q, scale }
    }
}

fn coerce_quantity(v: &Value, col: &ColumnDef, unit: &str, dimension: &str) -> Result<Quantity> {
    let q = match v {
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            if unit_dimension(&q.unit) != Some(dimension) {
                return Err(type_err(col, v));
            }
            q.clone()
        }
        Value::Text(s) => Quantity::parse(s, unit)?,
        _ => {
            let d = as_decimal(v).ok_or_else(|| type_err(col, v))?;
            Quantity::new(d, unit)?
        }
    };
    // Store in the column's declared unit (exact conversion; temperature
    // non-terminating results rounded to 10 fractional digits).
    let amount = convert_quantity(q.amount, &q.unit, unit)?;
    Quantity::new(amount, unit)
}

/// Coerce a value into a column's type, enforcing NOT NULL.
pub fn coerce(v: Value, col: &ColumnDef) -> Result<Value> {
    if v == Value::Null {
        if col.nullable {
            return Ok(Value::Null);
        }
        return Err(VaziError::new(
            ErrorCode::ConstraintViolation,
            format!(
                "null value in column {} violates not-null constraint",
                col.name
            ),
        ));
    }
    let out = match &col.ty {
        SqlType::Bool => match &v {
            Value::Bool(b) => Value::Bool(*b),
            Value::Text(s) => match s.trim().to_lowercase().as_str() {
                "true" | "t" | "yes" | "1" => Value::Bool(true),
                "false" | "f" | "no" | "0" => Value::Bool(false),
                _ => return Err(type_err(col, &v)),
            },
            _ => match as_i128(&v) {
                Some(0) => Value::Bool(false),
                Some(1) => Value::Bool(true),
                _ => return Err(type_err(col, &v)),
            },
        },
        SqlType::Int16 => {
            let x = as_i128(&v).ok_or_else(|| type_err(col, &v))?;
            Value::Int16(i16::try_from(x).map_err(|_| type_err(col, &v))?)
        }
        SqlType::Int32 => {
            let x = as_i128(&v).ok_or_else(|| type_err(col, &v))?;
            Value::Int32(i32::try_from(x).map_err(|_| type_err(col, &v))?)
        }
        SqlType::Int64 => {
            let x = as_i128(&v).ok_or_else(|| type_err(col, &v))?;
            Value::Int64(i64::try_from(x).map_err(|_| type_err(col, &v))?)
        }
        SqlType::UInt64 => {
            let x = as_i128(&v).ok_or_else(|| type_err(col, &v))?;
            Value::UInt64(u64::try_from(x).map_err(|_| type_err(col, &v))?)
        }
        SqlType::Float64 => {
            let x = as_f64(&v)
                .or_else(|| match &v {
                    Value::Text(s) => s.trim().parse().ok(),
                    _ => None,
                })
                .ok_or_else(|| type_err(col, &v))?;
            Value::Float64(x)
        }
        SqlType::Decimal { precision, scale } => {
            let d = as_decimal(&v).ok_or_else(|| type_err(col, &v))?;
            let d = rescale_decimal(d, *scale);
            let digits = d.scaled.unsigned_abs().to_string().len();
            if digits > *precision as usize && d.scaled != 0 {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "numeric field overflow: {} exceeds DECIMAL({precision},{scale})",
                        format_value(&v)
                    ),
                ));
            }
            Value::Decimal(d)
        }
        SqlType::Text => Value::Text(match &v {
            Value::Text(s) => s.clone(),
            other => format_value(other),
        }),
        SqlType::Binary => match &v {
            Value::Binary(b) => Value::Binary(b.clone()),
            Value::Text(s) => Value::Binary(s.as_bytes().to_vec()),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Uuid => match &v {
            Value::Uuid(u) => Value::Uuid(*u),
            Value::Text(s) => Value::Uuid(Uuid::parse(s.trim())?),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Json => match &v {
            Value::Json(s) => Value::Json(s.clone()),
            Value::Text(s) => Value::json(s.clone())?,
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Object => {
            // OBJECT = JSON object only: arrays and scalars are rejected
            // on insert/update/cast (all go through coerce).
            let text = match &v {
                Value::Json(s) | Value::Text(s) => s.clone(),
                _ => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "OBJECT column {} requires a JSON object, got {v:?}",
                            col.name
                        ),
                    ))
                }
            };
            let parsed = parse_json(&text)?;
            match parsed {
                JsonVal::Obj(_) => Value::Json(text),
                JsonVal::Arr(_) => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "OBJECT column {} requires a JSON object, got a JSON array",
                            col.name
                        ),
                    ))
                }
                _ => {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "OBJECT column {} requires a JSON object, got a JSON scalar",
                            col.name
                        ),
                    ))
                }
            }
        }
        SqlType::LocalDate => match &v {
            // Date-only, no time zone: a timestamp is rejected rather
            // than silently truncated.
            Value::Date(d) => Value::Date(*d),
            Value::Text(s) => Value::Date(parse_date(s)?),
            Value::Timestamp(_) | Value::Timestamptz(_) => {
                return Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!(
                        "LOCALDATE column {} is date-only; cast the timestamp to DATE first if truncation is intended",
                        col.name
                    ),
                ))
            }
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Date => match &v {
            Value::Date(d) => Value::Date(*d),
            Value::Timestamp(t) => Value::Date(Date(t.0.div_euclid(86_400_000_000) as i32)),
            Value::Text(s) => Value::Date(parse_date(s)?),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Time => match &v {
            Value::Time(t) => Value::Time(*t),
            Value::Text(s) => Value::Time(parse_time(s)?),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Timestamp => match &v {
            Value::Timestamp(t) => Value::Timestamp(*t),
            Value::Timestamptz(t) => Value::Timestamp(Timestamp(t.micros_utc)),
            Value::Date(d) => Value::Timestamp(Timestamp(d.0 as i64 * 86_400_000_000)),
            Value::Text(s) => Value::Timestamp(parse_timestamp(s)?),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Money { currency } => match &v {
            Value::Money(m) => {
                if m.currency_str() != *currency {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "currency mismatch: {} into MONEY({currency}) column {}",
                            m.currency_str(),
                            col.name
                        ),
                    ));
                }
                Value::Money(*m)
            }
            Value::Text(s) => {
                let s = s.trim();
                let (amount, cur) = match s.rsplit_once(' ') {
                    Some((a, c)) if c.len() == 3 && c.chars().all(|x| x.is_ascii_alphabetic()) => {
                        (a, c.to_uppercase())
                    }
                    _ => (s, currency.clone()),
                };
                if cur != *currency {
                    return Err(type_err(col, &v));
                }
                let d = Decimal::parse(amount)?;
                Value::Money(Money::new(rescale_decimal(d, 2).scaled, currency)?)
            }
            _ => {
                let d = as_decimal(&v).ok_or_else(|| type_err(col, &v))?;
                Value::Money(Money::new(rescale_decimal(d, 2).scaled, currency)?)
            }
        },
        SqlType::Percentage => match &v {
            Value::Percentage(p) => Value::Percentage(*p),
            Value::Text(s) => {
                let d = Decimal::parse(s.trim().trim_end_matches('%'))?;
                Value::Percentage(Percentage(
                    i64::try_from(rescale_decimal(d, 2).scaled).map_err(|_| type_err(col, &v))?,
                ))
            }
            _ => {
                let d = as_decimal(&v).ok_or_else(|| type_err(col, &v))?;
                Value::Percentage(Percentage(
                    i64::try_from(rescale_decimal(d, 2).scaled).map_err(|_| type_err(col, &v))?,
                ))
            }
        },
        SqlType::Email => match &v {
            Value::Email(s) => Value::Email(s.clone()),
            Value::Text(s) => Value::email(s.clone())?,
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Phone => match &v {
            Value::Phone(s) => Value::Phone(s.clone()),
            Value::Text(s) => Value::phone(s.clone())?,
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Geo => match &v {
            Value::Geo(g) => Value::Geo(*g),
            Value::Text(s) => {
                let (lat, lon) = s
                    .trim()
                    .trim_matches(|c| c == '(' || c == ')')
                    .split_once(',')
                    .ok_or_else(|| type_err(col, &v))?;
                let lat: f64 = lat.trim().parse().map_err(|_| type_err(col, &v))?;
                let lon: f64 = lon.trim().parse().map_err(|_| type_err(col, &v))?;
                Value::Geo(GeoPoint::new(lat, lon)?)
            }
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Float32 => {
            let x = as_f64(&v)
                .or_else(|| match &v {
                    Value::Text(s) => s.trim().parse().ok(),
                    _ => None,
                })
                .ok_or_else(|| type_err(col, &v))?;
            if x.is_finite() && x.abs() > f32::MAX as f64 {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!("value {x} out of range for REAL column {}", col.name),
                ));
            }
            Value::Float32(x as f32)
        }
        SqlType::Varchar(n) => {
            let text = match &v {
                Value::Text(s) | Value::Enum(s) => s.clone(),
                other => format_value(other),
            };
            if text.chars().count() > *n as usize {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "value too long for VARCHAR({n}) column {} ({} characters)",
                        col.name,
                        text.chars().count()
                    ),
                ));
            }
            Value::Text(text)
        }
        SqlType::Array(inner) => {
            let items: Vec<Value> = match &v {
                Value::Array(items) => items.clone(),
                Value::Text(s) => parse_array_literal(s)?,
                _ => return Err(type_err(col, &v)),
            };
            let elem_col = ColumnDef {
                ty: (**inner).clone(),
                nullable: true,
                ..col.clone()
            };
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(coerce(item, &elem_col)?);
            }
            Value::Array(out)
        }
        SqlType::Enum(labels) => {
            let label = match &v {
                Value::Enum(s) | Value::Text(s) => s.clone(),
                _ => return Err(type_err(col, &v)),
            };
            if !labels.iter().any(|l| l == &label) {
                return Err(VaziError::new(
                    ErrorCode::ConstraintViolation,
                    format!(
                        "invalid input value {label:?} for enum column {} (allowed: {})",
                        col.name,
                        labels.join(", ")
                    ),
                ));
            }
            Value::Enum(label)
        }
        SqlType::Interval => match &v {
            Value::Interval(iv) => Value::Interval(*iv),
            Value::Text(s) => Value::Interval(Interval::parse(s)?),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Timestamptz => match &v {
            Value::Timestamptz(t) => Value::Timestamptz(*t),
            Value::Timestamp(t) => Value::Timestamptz(Timestamptz {
                micros_utc: t.0,
                offset_minutes: 0,
            }),
            Value::Text(s) => Value::Timestamptz(parse_timestamptz(s)?),
            _ => return Err(type_err(col, &v)),
        },
        SqlType::Vector(dim) => {
            let vector = vazi_types::Vector::from_value(&v).map_err(|e| {
                VaziError::new(
                    e.code,
                    format!("column {} of type {}: {}", col.name, col.ty.display(), e.message),
                )
            })?;
            if let Some(expected) = dim {
                if vector.dim() != *expected as usize {
                    return Err(VaziError::new(
                        ErrorCode::TypeMismatch,
                        format!(
                            "vector dimension {} does not match column {} of type VECTOR({expected})",
                            vector.dim(),
                            col.name
                        ),
                    ));
                }
            }
            vector.to_value()
        }
        SqlType::Length(unit) => Value::Length(coerce_quantity(&v, col, unit, "length")?),
        SqlType::Weight(unit) => Value::Weight(coerce_quantity(&v, col, unit, "weight")?),
        SqlType::Temperature(unit) => {
            Value::Temperature(coerce_quantity(&v, col, unit, "temperature")?)
        }
        SqlType::Duration(unit) => Value::Duration(coerce_quantity(&v, col, unit, "duration")?),
    };
    Ok(out)
}

/// Parse a Postgres-style array literal `{1,2,"a,b",NULL}` into values
/// (elements start as text/null; element coercion types them).
pub fn parse_array_literal(s: &str) -> Result<Vec<Value>> {
    let t = s.trim();
    let inner = t
        .strip_prefix('{')
        .and_then(|r| r.strip_suffix('}'))
        .ok_or_else(|| VaziError::invalid(format!("invalid array literal: {s}")))?;
    if inner.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let chars: Vec<char> = inner.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '"' {
            i += 1;
            let mut text = String::new();
            while i < chars.len() && chars[i] != '"' {
                if chars[i] == '\\' && i + 1 < chars.len() {
                    i += 1;
                }
                text.push(chars[i]);
                i += 1;
            }
            i += 1; // closing quote
            out.push(Value::Text(text));
        } else {
            let start = i;
            while i < chars.len() && chars[i] != ',' {
                i += 1;
            }
            let token: String = chars[start..i].iter().collect();
            let token = token.trim();
            if token.eq_ignore_ascii_case("null") {
                out.push(Value::Null);
            } else {
                out.push(Value::Text(token.to_string()));
            }
        }
        if i < chars.len() && chars[i] == ',' {
            i += 1;
        }
    }
    Ok(out)
}

/// Total comparison where SQL defines one; `Ok(None)` = NULL involved.
fn quantity_cmp(x: &Quantity, y: &Quantity) -> Ordering {
    let (a, b) = (x.base_amount(), y.base_amount());
    let scale = a.scale.max(b.scale);
    let sa = a.scaled * 10i128.pow((scale - a.scale) as u32);
    let sb = b.scaled * 10i128.pow((scale - b.scale) as u32);
    sa.cmp(&sb)
}

pub fn compare_values(a: &Value, b: &Value) -> Result<Option<Ordering>> {
    if *a == Value::Null || *b == Value::Null {
        return Ok(None);
    }
    // Numeric family (exact via decimal unless a float is involved).
    let numeric = |v: &Value| {
        matches!(
            v,
            Value::Int16(_)
                | Value::Int32(_)
                | Value::Int64(_)
                | Value::UInt64(_)
                | Value::Float64(_)
                | Value::Float32(_)
                | Value::Decimal(_)
                | Value::Percentage(_)
        )
    };
    if numeric(a) && numeric(b) {
        if matches!(a, Value::Float64(_) | Value::Float32(_))
            || matches!(b, Value::Float64(_) | Value::Float32(_))
        {
            let (x, y) = (as_f64(a).unwrap(), as_f64(b).unwrap());
            return Ok(x.partial_cmp(&y));
        }
        let da = as_decimal(a).unwrap();
        let db = as_decimal(b).unwrap();
        let scale = da.scale.max(db.scale);
        let sa = da.scaled * 10i128.pow((scale - da.scale) as u32);
        let sb = db.scaled * 10i128.pow((scale - db.scale) as u32);
        return Ok(Some(sa.cmp(&sb)));
    }
    let ord = match (a, b) {
        (Value::Money(x), Value::Money(y)) => {
            if x.currency != y.currency {
                return Err(VaziError::new(
                    ErrorCode::TypeMismatch,
                    format!(
                        "cannot compare money in {} with {}",
                        x.currency_str(),
                        y.currency_str()
                    ),
                ));
            }
            x.minor.cmp(&y.minor)
        }
        (Value::Money(_), other) | (other, Value::Money(_)) if numeric(other) => {
            let da = as_decimal(a).unwrap();
            let db = as_decimal(b).unwrap();
            let scale = da.scale.max(db.scale);
            let sa = da.scaled * 10i128.pow((scale - da.scale) as u32);
            let sb = db.scaled * 10i128.pow((scale - db.scale) as u32);
            sa.cmp(&sb)
        }
        (Value::Enum(x), Value::Enum(y))
        | (Value::Enum(x), Value::Text(y))
        | (Value::Text(x), Value::Enum(y))
        | (Value::Text(x), Value::Text(y))
        | (Value::Email(x), Value::Email(y))
        | (Value::Phone(x), Value::Phone(y))
        | (Value::Json(x), Value::Json(y))
        | (Value::Text(x), Value::Email(y))
        | (Value::Email(x), Value::Text(y))
        | (Value::Text(x), Value::Phone(y))
        | (Value::Phone(x), Value::Text(y)) => x.cmp(y),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Date(x), Value::Date(y)) => x.cmp(y),
        (Value::Time(x), Value::Time(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        (Value::Date(x), Value::Timestamp(y)) => Timestamp(x.0 as i64 * 86_400_000_000).cmp(y),
        (Value::Timestamp(x), Value::Date(y)) => x.cmp(&Timestamp(y.0 as i64 * 86_400_000_000)),
        (Value::Uuid(x), Value::Uuid(y)) => x.cmp(y),
        (Value::Uuid(x), Value::Text(y)) => x.cmp(&Uuid::parse(y)?),
        (Value::Text(x), Value::Uuid(y)) => Uuid::parse(x)?.cmp(y),
        (Value::Binary(x), Value::Binary(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Text(y)) => x.cmp(&parse_timestamp(y)?),
        (Value::Text(x), Value::Timestamp(y)) => parse_timestamp(x)?.cmp(y),
        (Value::Date(x), Value::Text(y)) => x.cmp(&parse_date(y)?),
        (Value::Text(x), Value::Date(y)) => parse_date(x)?.cmp(y),
        (Value::Interval(x), Value::Interval(y)) => x.cmp(y),
        (Value::Interval(x), Value::Text(y)) => x.cmp(&Interval::parse(y)?),
        (Value::Text(x), Value::Interval(y)) => Interval::parse(x)?.cmp(y),
        (Value::Timestamptz(x), Value::Timestamptz(y)) => x.cmp(y),
        (Value::Timestamptz(x), Value::Timestamp(y)) => x.micros_utc.cmp(&y.0),
        (Value::Timestamp(x), Value::Timestamptz(y)) => x.0.cmp(&y.micros_utc),
        (Value::Timestamptz(x), Value::Text(y)) => x.cmp(&parse_timestamptz(y)?),
        (Value::Text(x), Value::Timestamptz(y)) => parse_timestamptz(x)?.cmp(y),
        (Value::Array(x), Value::Array(y)) => {
            let mut ord = Ordering::Equal;
            for (a, b) in x.iter().zip(y.iter()) {
                match compare_values(a, b)? {
                    Some(Ordering::Equal) | None => {}
                    Some(o) => {
                        ord = o;
                        break;
                    }
                }
            }
            if ord == Ordering::Equal {
                x.len().cmp(&y.len())
            } else {
                ord
            }
        }
        (Value::Length(x), Value::Length(y))
        | (Value::Weight(x), Value::Weight(y))
        | (Value::Temperature(x), Value::Temperature(y))
        | (Value::Duration(x), Value::Duration(y)) => quantity_cmp(x, y),
        // Quantity vs text literal: parse the literal in the quantity's
        // dimension ('150 cm' = 1.5 m), erroring on a wrong dimension.
        (Value::Length(x), Value::Text(y))
        | (Value::Weight(x), Value::Text(y))
        | (Value::Temperature(x), Value::Text(y))
        | (Value::Duration(x), Value::Text(y)) => quantity_cmp(x, &Quantity::parse(y, &x.unit)?),
        (Value::Text(x), Value::Length(y))
        | (Value::Text(x), Value::Weight(y))
        | (Value::Text(x), Value::Temperature(y))
        | (Value::Text(x), Value::Duration(y)) => quantity_cmp(&Quantity::parse(x, &y.unit)?, y),
        _ => {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!("cannot compare {a:?} with {b:?}"),
            ))
        }
    };
    Ok(Some(ord))
}

/// SQL LIKE: `%` any run, `_` any single char, `\` escapes.
pub fn like_match(value: &str, pattern: &str) -> bool {
    fn inner(v: &[char], p: &[char]) -> bool {
        if p.is_empty() {
            return v.is_empty();
        }
        match p[0] {
            '%' => (0..=v.len()).any(|i| inner(&v[i..], &p[1..])),
            '_' => !v.is_empty() && inner(&v[1..], &p[1..]),
            '\\' if p.len() > 1 => !v.is_empty() && v[0] == p[1] && inner(&v[1..], &p[2..]),
            c => !v.is_empty() && v[0] == c && inner(&v[1..], &p[1..]),
        }
    }
    inner(
        &value.chars().collect::<Vec<_>>(),
        &pattern.chars().collect::<Vec<_>>(),
    )
}

// ---------------------------------------------------------------------------
// JSON path extraction (Phase A): a small strict JSON parser + path walk.
// `->` yields JSON, `->>` yields text; json_extract(col, '$.a.b[0]').
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum JsonVal {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<JsonVal>),
    Obj(Vec<(String, JsonVal)>),
}

pub fn parse_json(s: &str) -> Result<JsonVal> {
    let chars: Vec<char> = s.chars().collect();
    let mut pos = 0usize;
    let v = parse_json_value(&chars, &mut pos, 0)?;
    skip_ws(&chars, &mut pos);
    if pos != chars.len() {
        return Err(VaziError::invalid("invalid json: trailing characters"));
    }
    Ok(v)
}

fn skip_ws(chars: &[char], pos: &mut usize) {
    while *pos < chars.len() && chars[*pos].is_whitespace() {
        *pos += 1;
    }
}

fn parse_json_value(chars: &[char], pos: &mut usize, depth: usize) -> Result<JsonVal> {
    // Nesting cap (same order as serde_json's default): deeply
    // nested arrays/objects error instead of overflowing the stack
    // here, in json_to_string, or in JsonVal drop.
    if depth > 128 {
        return Err(VaziError::invalid(
            "invalid json: nesting too deep (limit 128)",
        ));
    }
    skip_ws(chars, pos);
    let err = |m: &str| VaziError::invalid(format!("invalid json: {m}"));
    match chars.get(*pos) {
        Some('{') => {
            *pos += 1;
            let mut obj = Vec::new();
            skip_ws(chars, pos);
            if chars.get(*pos) == Some(&'}') {
                *pos += 1;
                return Ok(JsonVal::Obj(obj));
            }
            loop {
                let key = match parse_json_value(chars, pos, depth + 1)? {
                    JsonVal::Str(s) => s,
                    _ => return Err(err("object key must be a string")),
                };
                skip_ws(chars, pos);
                if chars.get(*pos) != Some(&':') {
                    return Err(err("expected : in object"));
                }
                *pos += 1;
                let value = parse_json_value(chars, pos, depth + 1)?;
                obj.push((key, value));
                skip_ws(chars, pos);
                match chars.get(*pos) {
                    Some(',') => *pos += 1,
                    Some('}') => {
                        *pos += 1;
                        break;
                    }
                    _ => return Err(err("expected , or } in object")),
                }
            }
            Ok(JsonVal::Obj(obj))
        }
        Some('[') => {
            *pos += 1;
            let mut arr = Vec::new();
            skip_ws(chars, pos);
            if chars.get(*pos) == Some(&']') {
                *pos += 1;
                return Ok(JsonVal::Arr(arr));
            }
            loop {
                arr.push(parse_json_value(chars, pos, depth + 1)?);
                skip_ws(chars, pos);
                match chars.get(*pos) {
                    Some(',') => *pos += 1,
                    Some(']') => {
                        *pos += 1;
                        break;
                    }
                    _ => return Err(err("expected , or ] in array")),
                }
            }
            Ok(JsonVal::Arr(arr))
        }
        Some('"') => {
            *pos += 1;
            let mut out = String::new();
            loop {
                match chars.get(*pos) {
                    None => return Err(err("unterminated string")),
                    Some('"') => {
                        *pos += 1;
                        break;
                    }
                    Some('\\') => {
                        *pos += 1;
                        match chars.get(*pos) {
                            Some('n') => out.push('\n'),
                            Some('t') => out.push('\t'),
                            Some('r') => out.push('\r'),
                            Some('b') => out.push('\u{0008}'),
                            Some('f') => out.push('\u{000C}'),
                            Some('u') => {
                                let hex: String = chars.iter().skip(*pos + 1).take(4).collect();
                                let code = u32::from_str_radix(&hex, 16)
                                    .map_err(|_| err("bad \\u escape"))?;
                                out.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
                                *pos += 4;
                            }
                            Some(c) => out.push(*c),
                            None => return Err(err("unterminated escape")),
                        }
                        *pos += 1;
                    }
                    Some(c) => {
                        out.push(*c);
                        *pos += 1;
                    }
                }
            }
            Ok(JsonVal::Str(out))
        }
        Some(_) => {
            let start = *pos;
            while *pos < chars.len()
                && !matches!(chars[*pos], ',' | '}' | ']' | ':')
                && !chars[*pos].is_whitespace()
            {
                *pos += 1;
            }
            let token: String = chars[start..*pos].iter().collect();
            match token.as_str() {
                "null" => Ok(JsonVal::Null),
                "true" => Ok(JsonVal::Bool(true)),
                "false" => Ok(JsonVal::Bool(false)),
                _ => {
                    // Validate as a JSON number.
                    token.parse::<f64>().map_err(|_| err("bad literal"))?;
                    Ok(JsonVal::Num(token))
                }
            }
        }
        None => Err(err("unexpected end")),
    }
}

pub fn json_to_string(v: &JsonVal) -> String {
    match v {
        JsonVal::Null => "null".into(),
        JsonVal::Bool(b) => b.to_string(),
        JsonVal::Num(n) => n.clone(),
        JsonVal::Str(s) => format!("\"{}\"", escape_json_str(s)),
        JsonVal::Arr(items) => format!(
            "[{}]",
            items
                .iter()
                .map(json_to_string)
                .collect::<Vec<_>>()
                .join(",")
        ),
        JsonVal::Obj(pairs) => format!(
            "{{{}}}",
            pairs
                .iter()
                .map(|(k, v)| format!("\"{}\":{}", escape_json_str(k), json_to_string(v)))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

fn escape_json_str(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// One path step: object key or array index (negative = from the end).
#[derive(Debug, Clone)]
pub enum JsonStep {
    Key(String),
    Index(i64),
}

pub fn json_extract_steps(doc: &JsonVal, steps: &[JsonStep]) -> Option<JsonVal> {
    let mut current = doc.clone();
    for step in steps {
        current = match (step, &current) {
            (JsonStep::Key(k), JsonVal::Obj(pairs)) => pairs
                .iter()
                .find(|(key, _)| key == k)
                .map(|(_, v)| v.clone())?,
            (JsonStep::Index(i), JsonVal::Arr(items)) => {
                let idx = if *i < 0 { items.len() as i64 + i } else { *i };
                if idx < 0 {
                    return None;
                }
                items.get(idx as usize).cloned()?
            }
            (JsonStep::Key(k), JsonVal::Arr(_)) => {
                // Postgres: -> 'key' on array is null; keep strict-null.
                let _ = k;
                return None;
            }
            _ => return None,
        };
    }
    Some(current)
}

/// Parse a `$.a.b[0].c` path (also accepts plain `a.b`).
pub fn parse_json_path(path: &str) -> Result<Vec<JsonStep>> {
    let mut steps = Vec::new();
    let mut rest = path.trim();
    if let Some(r) = rest.strip_prefix('$') {
        rest = r;
    }
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix('.') {
            let end = r.find(['.', '[']).unwrap_or(r.len());
            let key = &r[..end];
            if key.is_empty() {
                return Err(VaziError::invalid(format!("invalid json path {path}")));
            }
            steps.push(JsonStep::Key(key.to_string()));
            rest = &r[end..];
        } else if let Some(r) = rest.strip_prefix('[') {
            let end = r
                .find(']')
                .ok_or_else(|| VaziError::invalid(format!("invalid json path {path}")))?;
            let inner = r[..end].trim().trim_matches(['\'', '"']);
            if let Ok(i) = inner.parse::<i64>() {
                steps.push(JsonStep::Index(i));
            } else {
                steps.push(JsonStep::Key(inner.to_string()));
            }
            rest = &r[end + 1..];
        } else if steps.is_empty() {
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            steps.push(JsonStep::Key(rest[..end].to_string()));
            rest = &rest[end..];
        } else {
            return Err(VaziError::invalid(format!("invalid json path {path}")));
        }
    }
    Ok(steps)
}

/// Extract from a JSON/text value. `as_text`: ->> semantics (scalar as
/// text, JSON null and missing path both SQL NULL); otherwise -> semantics
/// (JSON value; missing path SQL NULL, JSON null stays JSON 'null').
pub fn json_extract_value(doc: &Value, steps: &[JsonStep], as_text: bool) -> Result<Value> {
    let text = match doc {
        Value::Null => return Ok(Value::Null),
        Value::Json(s) | Value::Text(s) => s.clone(),
        other => {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!("json extraction requires JSON, got {other:?}"),
            ))
        }
    };
    let parsed = parse_json(&text)?;
    match json_extract_steps(&parsed, steps) {
        None => Ok(Value::Null),
        Some(JsonVal::Null) if as_text => Ok(Value::Null),
        Some(v) if as_text => Ok(Value::Text(match &v {
            JsonVal::Str(s) => s.clone(),
            other => json_to_string(other),
        })),
        Some(v) => Ok(Value::Json(json_to_string(&v))),
    }
}
