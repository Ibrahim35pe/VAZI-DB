//! Vazi DB Phase 5: semantic transformation engine.
//!
//! A canonical property (Phase 4 `CanonicalPropertyId`) can have several
//! **representations** (e.g. `price_cents BIGINT`, `price DECIMAL`,
//! `price MONEY(EGP)`). A **transform** is a deterministic expression
//! from one representation to another, optionally with an inverse.
//! Transforms form a graph; [`TransformGraph::find_path`] chooses the
//! safest route (lowest total classification severity, then fewest hops)
//! and errors clearly when no path exists.
//!
//! Classification: `Identity`, `MetadataOnly`, `Lossless`,
//! `ConditionallyLossless` (round-trips exactly whenever it succeeds, but
//! can fail: overflow / non-integral exact conversion), `Lossy`,
//! `NonDeterministic`, `Unsupported`. Classification combines static
//! analysis (exact rational arithmetic is provably lossless) with
//! **reversibility verification**: property-testing
//! `inverse(forward(x)) == x` over boundary + sampled values. A wrong
//! round-trip value proves `Lossy`; errors without wrong values prove
//! `ConditionallyLossless`. Lossy transforms are refused by the graph
//! unless an explicit [`LossyPolicy`] is recorded.
//!
//! Expressions are parsed, type-checked and evaluated by this crate —
//! deterministic only. `now()`, `random()`, environment/network access
//! and friends are rejected at validation with
//! `NonDeterministicTransform`. All numeric math is exact rational
//! (`i128` numerator/denominator, checked): money minor<->major, unit
//! conversions (m<->cm, kg<->g, °C<->°F, …) and decimal arithmetic never
//! go through `f64`. Unknown units/currencies are rejected.

use std::collections::{BTreeMap, HashMap};
use vazi_core::{CanonicalPropertyId, ErrorCode, Result, VaziError};
use vazi_types::{Decimal, Money};

pub const STATUS: &str = "implemented: Phase 5 semantic transformations";

// ---------------------------------------------------------------------------
// Exact rational arithmetic
// ---------------------------------------------------------------------------

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let t = a % b;
        a = b;
        b = t;
    }
    a.max(1)
}

/// Exact rational, normalised (denominator > 0, coprime). All ops checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Rational {
    pub num: i128,
    pub den: i128,
}

impl Rational {
    pub fn new(num: i128, den: i128) -> Result<Self> {
        if den == 0 {
            return Err(overflow("rational with zero denominator"));
        }
        let (num, den) = if den < 0 {
            (
                num.checked_neg().ok_or_else(|| overflow("rational sign"))?,
                den.checked_neg().ok_or_else(|| overflow("rational sign"))?,
            )
        } else {
            (num, den)
        };
        let g = gcd(num.unsigned_abs(), den as u128) as i128;
        Ok(Self {
            num: num / g,
            den: den / g,
        })
    }
    pub fn from_int(x: i128) -> Self {
        Self { num: x, den: 1 }
    }
    pub fn from_decimal(d: Decimal) -> Result<Self> {
        let den = 10i128
            .checked_pow(d.scale as u32)
            .ok_or_else(|| overflow("decimal scale too large"))?;
        Self::new(d.scaled, den)
    }
    /// Exact decimal if it terminates within `max_scale` digits.
    pub fn to_decimal(&self, max_scale: u8) -> Result<Decimal> {
        for scale in 0..=max_scale {
            let factor = 10i128
                .checked_pow(scale as u32)
                .ok_or_else(|| overflow("decimal scale too large"))?;
            let scaled_num = self
                .num
                .checked_mul(factor)
                .ok_or_else(|| overflow("decimal conversion overflow"))?;
            if scaled_num % self.den == 0 {
                return Decimal::new(scaled_num / self.den, scale);
            }
        }
        Err(VaziError::new(
            ErrorCode::TransformOverflow,
            format!(
                "value {}/{} is not an exact decimal within {max_scale} fractional digits (precision would be lost)",
                self.num, self.den
            ),
        ))
    }
    pub fn is_integer(&self) -> bool {
        self.den == 1
    }
    fn binop(self, other: Self, op: &str) -> Result<Self> {
        match op {
            "+" => Self::new(
                self.num
                    .checked_mul(other.den)
                    .and_then(|a| {
                        other
                            .num
                            .checked_mul(self.den)
                            .and_then(|b| a.checked_add(b))
                    })
                    .ok_or_else(|| overflow("addition overflow"))?,
                self.den
                    .checked_mul(other.den)
                    .ok_or_else(|| overflow("addition overflow"))?,
            ),
            "-" => self.binop(
                Self {
                    num: other
                        .num
                        .checked_neg()
                        .ok_or_else(|| overflow("negation overflow"))?,
                    den: other.den,
                },
                "+",
            ),
            "*" => Self::new(
                self.num
                    .checked_mul(other.num)
                    .ok_or_else(|| overflow("multiplication overflow"))?,
                self.den
                    .checked_mul(other.den)
                    .ok_or_else(|| overflow("multiplication overflow"))?,
            ),
            "/" => {
                if other.num == 0 {
                    return Err(VaziError::invalid("division by zero in transform"));
                }
                Self::new(
                    self.num
                        .checked_mul(other.den)
                        .ok_or_else(|| overflow("division overflow"))?,
                    self.den
                        .checked_mul(other.num)
                        .ok_or_else(|| overflow("division overflow"))?,
                )
            }
            _ => unreachable!(),
        }
    }
}

impl std::fmt::Display for Rational {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.to_decimal(18) {
            Ok(d) => write!(f, "{d}"),
            Err(_) => write!(f, "{}/{}", self.num, self.den),
        }
    }
}

fn overflow(msg: &str) -> VaziError {
    VaziError::new(ErrorCode::TransformOverflow, msg.to_string())
}

// ---------------------------------------------------------------------------
// Units and currencies (exact factors; unknown = rejected)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dimension {
    Length,
    Mass,
    Temperature,
    Volume,
    Duration,
}

/// (dimension, exact factor to base unit, affine offset in base units).
/// Temperature is affine: base = value*factor + offset (°C base).
fn unit_info(unit: &str) -> Option<(Dimension, Rational, Rational)> {
    let r = |n: i128, d: i128| Rational::new(n, d).unwrap();
    Some(match unit {
        "mm" => (Dimension::Length, r(1, 1000), r(0, 1)),
        "cm" => (Dimension::Length, r(1, 100), r(0, 1)),
        "m" => (Dimension::Length, r(1, 1), r(0, 1)),
        "km" => (Dimension::Length, r(1000, 1), r(0, 1)),
        "in" => (Dimension::Length, r(254, 10000), r(0, 1)),
        "ft" => (Dimension::Length, r(3048, 10000), r(0, 1)),
        "mi" => (Dimension::Length, r(1609344, 1000), r(0, 1)),
        "mg" => (Dimension::Mass, r(1, 1_000_000), r(0, 1)),
        "g" => (Dimension::Mass, r(1, 1000), r(0, 1)),
        "kg" => (Dimension::Mass, r(1, 1), r(0, 1)),
        "t" => (Dimension::Mass, r(1000, 1), r(0, 1)),
        "lb" => (Dimension::Mass, r(45359237, 100_000_000), r(0, 1)),
        "oz" => (Dimension::Mass, r(45359237, 1_600_000_000), r(0, 1)),
        "ml" => (Dimension::Volume, r(1, 1000), r(0, 1)),
        "l" => (Dimension::Volume, r(1, 1), r(0, 1)),
        "C" => (Dimension::Temperature, r(1, 1), r(0, 1)),
        // °C = (°F - 32) * 5/9  =>  base = F*5/9 - 160/9
        "F" => (Dimension::Temperature, r(5, 9), r(-160, 9)),
        // °C = K - 273.15
        "K" => (Dimension::Temperature, r(1, 1), r(-27315, 100)),
        "ms" => (Dimension::Duration, r(1, 1000), r(0, 1)),
        "s" => (Dimension::Duration, r(1, 1), r(0, 1)),
        "min" => (Dimension::Duration, r(60, 1), r(0, 1)),
        "h" => (Dimension::Duration, r(3600, 1), r(0, 1)),
        "day" => (Dimension::Duration, r(86400, 1), r(0, 1)),
        _ => return None,
    })
}

pub fn known_unit(unit: &str) -> bool {
    unit_info(unit).is_some()
}

/// Exact unit conversion. Rejects unknown units and cross-dimension.
pub fn convert_unit(value: Rational, from: &str, to: &str) -> Result<Rational> {
    let (dim_f, factor_f, offset_f) = unit_info(from).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UnknownUnitOrCurrency,
            format!("unknown unit {from:?}"),
        )
    })?;
    let (dim_t, factor_t, offset_t) = unit_info(to).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UnknownUnitOrCurrency,
            format!("unknown unit {to:?}"),
        )
    })?;
    if dim_f != dim_t {
        return Err(VaziError::invalid(format!(
            "cannot convert {from} to {to}: different dimensions"
        )));
    }
    let base = value.binop(factor_f, "*")?.binop(offset_f, "+")?;
    base.binop(offset_t, "-")?.binop(factor_t, "/")
}

/// Semantic field-type conversion (Phase A): Length/Weight/Temperature/
/// Duration values convert between units of the same dimension with exact
/// rational arithmetic. `to_decimal` then applies the documented decimal
/// precision (exact when terminating; an error, never silent rounding,
/// when it would not terminate within the requested scale — the SQL
/// layer's quantity conversion rounds to 10 fractional digits instead,
/// see vazi-types `convert_quantity`).
pub fn convert_semantic(value: Decimal, from_unit: &str, to_unit: &str) -> Result<Rational> {
    convert_unit(Rational::from_decimal(value)?, from_unit, to_unit)
}

pub fn length_convert(value: Decimal, from: &str, to: &str) -> Result<Rational> {
    let v = convert_semantic(value, from, to)?;
    match unit_info(from) {
        Some((Dimension::Length, _, _)) => Ok(v),
        _ => Err(VaziError::invalid(format!("{from} is not a length unit"))),
    }
}
pub fn weight_convert(value: Decimal, from: &str, to: &str) -> Result<Rational> {
    let v = convert_semantic(value, from, to)?;
    match unit_info(from) {
        Some((Dimension::Mass, _, _)) => Ok(v),
        _ => Err(VaziError::invalid(format!("{from} is not a weight unit"))),
    }
}
pub fn temperature_convert(value: Decimal, from: &str, to: &str) -> Result<Rational> {
    let v = convert_semantic(value, from, to)?;
    match unit_info(from) {
        Some((Dimension::Temperature, _, _)) => Ok(v),
        _ => Err(VaziError::invalid(format!(
            "{from} is not a temperature unit"
        ))),
    }
}
pub fn duration_convert(value: Decimal, from: &str, to: &str) -> Result<Rational> {
    let v = convert_semantic(value, from, to)?;
    match unit_info(from) {
        Some((Dimension::Duration, _, _)) => Ok(v),
        _ => Err(VaziError::invalid(format!("{from} is not a duration unit"))),
    }
}

/// Minor-unit exponent for known currencies; unknown currency rejected
/// (never guessed — a wrong exponent silently corrupts money).
pub fn currency_exponent(currency: &str) -> Result<u8> {
    Ok(match currency {
        "JPY" | "KRW" | "VND" => 0,
        "KWD" | "BHD" | "OMR" | "JOD" | "TND" => 3,
        "EGP" | "USD" | "EUR" | "GBP" | "SAR" | "AED" | "QAR" | "CHF" | "CAD" | "AUD" | "CNY"
        | "INR" | "TRY" | "ZAR" | "NGN" | "KES" | "MAD" | "DZD" | "IQD" | "LBP" | "SYP" | "YER"
        | "LYD" | "SDG" | "PKR" | "BDT" | "IDR" | "MYR" | "SGD" | "HKD" | "NZD" | "SEK" | "NOK"
        | "DKK" | "PLN" | "CZK" | "HUF" | "ILS" | "MXN" | "BRL" | "ARS" | "CLP" | "COP" | "PEN"
        | "UAH" | "RUB" => 2,
        other => {
            return Err(VaziError::new(
                ErrorCode::UnknownUnitOrCurrency,
                format!(
                "unknown currency {other:?}: minor-unit exponent is not known, refusing to guess"
            ),
            ))
        }
    })
}

/// minor -> major, exact (150050 piasters = 1500.50 EGP).
pub fn money_minor_to_major(minor: i128, currency: &str) -> Result<Decimal> {
    let exp = currency_exponent(currency)?;
    Decimal::new(minor, exp)
}

/// major -> minor, exact only: fractional minor units are an error,
/// never rounded silently.
pub fn money_major_to_minor_exact(major: Decimal, currency: &str) -> Result<i128> {
    let exp = currency_exponent(currency)?;
    let r = Rational::from_decimal(major)?;
    let factor = Rational::from_int(
        10i128
            .checked_pow(exp as u32)
            .ok_or_else(|| overflow("currency exponent"))?,
    );
    let minor = r.binop(factor, "*")?;
    if !minor.is_integer() {
        return Err(VaziError::new(
            ErrorCode::TransformOverflow,
            format!("{major} {currency} is not an exact number of minor units"),
        ));
    }
    Ok(minor.num)
}

// ---------------------------------------------------------------------------
// Values and types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum TVal {
    Null,
    Bool(bool),
    Int(i128),
    Decimal(Decimal),
    Text(String),
    Money(Money),
    Quantity { amount: Rational, unit: String },
    Enum(String),
}

impl TVal {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "bool",
            Self::Int(_) => "int",
            Self::Decimal(_) => "decimal",
            Self::Text(_) => "text",
            Self::Money(_) => "money",
            Self::Quantity { .. } => "quantity",
            Self::Enum(_) => "enum",
        }
    }
    fn as_rational(&self) -> Option<Rational> {
        match self {
            Self::Int(x) => Some(Rational::from_int(*x)),
            Self::Decimal(d) => Rational::from_decimal(*d).ok(),
            Self::Quantity { amount, .. } => Some(*amount),
            // Money in a numeric context is its exact major-unit amount
            // (Phase 6), so `to_int_exact(price * 100)` over Money<USD>
            // yields minor units exactly. Money*scalar still yields Money
            // (handled before the rational path in eval_binary).
            Self::Money(m) => {
                let exp = currency_exponent(&m.currency_str()).ok()?;
                Rational::new(m.minor, 10i128.pow(exp as u32)).ok()
            }
            _ => None,
        }
    }
    /// Semantic equality for round-trip verification: decimals compare by
    /// value (1.5 == 1.50), money needs same currency + minor units.
    pub fn semantically_equal(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Decimal(a), Self::Decimal(b)) => {
                Rational::from_decimal(*a).ok() == Rational::from_decimal(*b).ok()
            }
            (Self::Int(a), Self::Decimal(b)) | (Self::Decimal(b), Self::Int(a)) => {
                Rational::from_decimal(*b).ok() == Some(Rational::from_int(*a))
            }
            (
                Self::Quantity {
                    amount: a,
                    unit: ua,
                },
                Self::Quantity {
                    amount: b,
                    unit: ub,
                },
            ) => ua == ub && a == b,
            _ => self == other,
        }
    }
}

impl std::fmt::Display for TVal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int(x) => write!(f, "{x}"),
            Self::Decimal(d) => write!(f, "{d}"),
            Self::Text(s) | Self::Enum(s) => write!(f, "{s:?}"),
            Self::Money(m) => write!(
                f,
                "{} {}",
                money_minor_to_major(m.minor, &m.currency_str())
                    .map(|d| d.to_string())
                    .unwrap_or_else(|_| m.minor.to_string()),
                m.currency_str()
            ),
            Self::Quantity { amount, unit } => write!(f, "{amount} {unit}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TType {
    Null,
    Bool,
    Int,
    Decimal,
    Text,
    Money(String),
    Quantity(String),
    Enum(Vec<String>),
    /// Type not statically known (e.g. coalesce of nulls); runtime checks.
    Unknown,
}

impl TType {
    pub fn display(&self) -> String {
        match self {
            Self::Null => "null".into(),
            Self::Bool => "bool".into(),
            Self::Int => "int".into(),
            Self::Decimal => "decimal".into(),
            Self::Text => "text".into(),
            Self::Money(c) => format!("money({c})"),
            Self::Quantity(u) => format!("quantity({u})"),
            Self::Enum(v) => format!("enum({})", v.join("|")),
            Self::Unknown => "unknown".into(),
        }
    }
    fn is_numeric(&self) -> bool {
        matches!(self, Self::Int | Self::Decimal | Self::Unknown | Self::Null)
    }
}

// ---------------------------------------------------------------------------
// Classification and policy
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Classification {
    Identity,
    MetadataOnly,
    Lossless,
    ConditionallyLossless,
    Lossy,
    NonDeterministic,
    Unsupported,
}

impl Classification {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Identity => "identity",
            Self::MetadataOnly => "metadata-only",
            Self::Lossless => "lossless",
            Self::ConditionallyLossless => "conditionally-lossless",
            Self::Lossy => "lossy",
            Self::NonDeterministic => "non-deterministic",
            Self::Unsupported => "unsupported",
        }
    }
    /// Severity for pathfinding (lower = safer).
    pub fn severity(&self) -> u32 {
        match self {
            Self::Identity => 0,
            Self::MetadataOnly => 1,
            Self::Lossless => 2,
            Self::ConditionallyLossless => 5,
            Self::Lossy => 20,
            Self::NonDeterministic => 100,
            Self::Unsupported => 1000,
        }
    }
    pub fn worst(self, other: Self) -> Self {
        if self.severity() >= other.severity() {
            self
        } else {
            other
        }
    }
}

/// What to do with a lossy transform. `Block` is the default: the graph
/// refuses to register/apply it. The others must be chosen explicitly
/// and are recorded on the transform.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum LossyPolicy {
    #[default]
    Block,
    /// Old representation stays readable; new writes use the new form.
    OldReadonly,
    /// Original value is retained alongside the transformed value.
    RetainOriginal,
    /// Caller documented how the loss is handled (note required).
    ExplicitHandling(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverflowPolicy {
    /// Overflow / inexact exact-conversion is an error (default).
    #[default]
    Reject,
    /// Clamp integer results to i64 range instead of erroring.
    Saturate,
}

/// One representation of a canonical property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Representation {
    /// Unique node id in the graph, e.g. "price_cents".
    pub id: String,
    pub canonical_id: CanonicalPropertyId,
    /// Field/variable name expressions bind to (defaults to `id`).
    pub field_name: String,
    pub ty: TType,
}

impl Representation {
    pub fn new(id: &str, canonical_id: CanonicalPropertyId, ty: TType) -> Self {
        Self {
            id: id.to_string(),
            canonical_id,
            field_name: id.to_string(),
            ty,
        }
    }
}

// ---------------------------------------------------------------------------
// Deterministic expression language: AST + parser
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Null,
    Bool(bool),
    Int(i128),
    Decimal(Decimal),
    Text(String),
    Var(String),
    Neg(Box<Expr>),
    Not(Box<Expr>),
    Binary {
        op: String,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Call {
        name: String,
        args: Vec<Expr>,
    },
    Case {
        whens: Vec<(Expr, Expr)>,
        else_: Option<Box<Expr>>,
    },
}

const NONDETERMINISTIC: &[&str] = &[
    "now",
    "current_timestamp",
    "current_date",
    "current_time",
    "clock_timestamp",
    "random",
    "rand",
    "uuid",
    "gen_random_uuid",
    "env",
    "getenv",
    "network",
    "http",
    "http_get",
    "fetch",
    "read_file",
    "nextval",
];

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Int(i128),
    Decimal(Decimal),
    Text(String),
    Sym(String),
}

fn lex(src: &str) -> Result<Vec<Tok>> {
    let chars: Vec<char> = src.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c.is_ascii_digit() {
            let start = i;
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            let mut is_dec = false;
            if i < chars.len()
                && chars[i] == '.'
                && i + 1 < chars.len()
                && chars[i + 1].is_ascii_digit()
            {
                is_dec = true;
                i += 1;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
            }
            let text: String = chars[start..i].iter().collect();
            if is_dec {
                out.push(Tok::Decimal(Decimal::parse(&text)?));
            } else {
                out.push(Tok::Int(text.parse().map_err(|_| {
                    overflow(&format!("integer literal out of range: {text}"))
                })?));
            }
        } else if c == '\'' {
            i += 1;
            let mut s = String::new();
            loop {
                if i >= chars.len() {
                    return Err(VaziError::new(
                        ErrorCode::SyntaxError,
                        "unterminated string in transform expression",
                    ));
                }
                if chars[i] == '\'' {
                    if i + 1 < chars.len() && chars[i + 1] == '\'' {
                        s.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            out.push(Tok::Text(s));
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            out.push(Tok::Ident(
                chars[start..i].iter().collect::<String>().to_lowercase(),
            ));
        } else if "<>=!".contains(c) {
            let start = i;
            while i < chars.len() && "<>=!".contains(chars[i]) {
                i += 1;
            }
            out.push(Tok::Sym(chars[start..i].iter().collect()));
        } else if "+-*/(),".contains(c) {
            out.push(Tok::Sym(c.to_string()));
            i += 1;
        } else {
            return Err(VaziError::new(
                ErrorCode::SyntaxError,
                format!("unexpected character {c:?} in transform expression"),
            ));
        }
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    /// Recursion budget shared by nested parens/calls/CASE and unary
    /// chains, so adversarial input errors instead of overflowing
    /// the stack in the parser, typechecker, evaluator, or drop.
    depth: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }
    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.pos).cloned();
        if t.is_some() {
            self.pos += 1;
        }
        t
    }
    fn eat_sym(&mut self, s: &str) -> bool {
        if self.peek() == Some(&Tok::Sym(s.to_string())) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek() == Some(&Tok::Ident(kw.to_string())) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn expect_sym(&mut self, s: &str) -> Result<()> {
        if self.eat_sym(s) {
            Ok(())
        } else {
            Err(self.err(&format!("expected {s}")))
        }
    }
    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(self.err(&format!("expected {kw}")))
        }
    }
    fn err(&self, msg: &str) -> VaziError {
        VaziError::new(
            ErrorCode::SyntaxError,
            format!("transform expression: {msg} (at token {})", self.pos),
        )
    }

    fn enter_depth(&mut self) -> Result<()> {
        self.depth += 1;
        if self.depth > 64 {
            self.depth -= 1;
            return Err(self.err("expression nesting too deep (limit 64)"));
        }
        Ok(())
    }
    fn check_chain(&self, len: usize) -> Result<()> {
        if len > 64 {
            return Err(self.err("expression chain too long (limit 64 operators)"));
        }
        Ok(())
    }
    fn expr(&mut self) -> Result<Expr> {
        self.enter_depth()?;
        let result = self.or_expr();
        self.depth -= 1;
        result
    }
    fn or_expr(&mut self) -> Result<Expr> {
        let mut left = self.and_expr()?;
        let mut chain = 0usize;
        while self.eat_kw("or") {
            chain += 1;
            self.check_chain(chain)?;
            let right = self.and_expr()?;
            left = Expr::Binary {
                op: "or".into(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }
    fn and_expr(&mut self) -> Result<Expr> {
        let mut left = self.cmp_expr()?;
        let mut chain = 0usize;
        while self.eat_kw("and") {
            chain += 1;
            self.check_chain(chain)?;
            let right = self.cmp_expr()?;
            left = Expr::Binary {
                op: "and".into(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }
    fn cmp_expr(&mut self) -> Result<Expr> {
        let left = self.add_expr()?;
        if let Some(Tok::Sym(op)) = self.peek().cloned() {
            if ["=", "==", "!=", "<>", "<", "<=", ">", ">="].contains(&op.as_str()) {
                self.pos += 1;
                let right = self.add_expr()?;
                return Ok(Expr::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                });
            }
        }
        Ok(left)
    }
    fn add_expr(&mut self) -> Result<Expr> {
        let mut left = self.mul_expr()?;
        let mut chain = 0usize;
        loop {
            chain += 1;
            self.check_chain(chain)?;
            if self.eat_sym("+") {
                let right = self.mul_expr()?;
                left = Expr::Binary {
                    op: "+".into(),
                    left: Box::new(left),
                    right: Box::new(right),
                };
            } else if self.eat_sym("-") {
                let right = self.mul_expr()?;
                left = Expr::Binary {
                    op: "-".into(),
                    left: Box::new(left),
                    right: Box::new(right),
                };
            } else {
                return Ok(left);
            }
        }
    }
    fn mul_expr(&mut self) -> Result<Expr> {
        let mut left = self.unary()?;
        let mut chain = 0usize;
        loop {
            chain += 1;
            self.check_chain(chain)?;
            if self.eat_sym("*") {
                let right = self.unary()?;
                left = Expr::Binary {
                    op: "*".into(),
                    left: Box::new(left),
                    right: Box::new(right),
                };
            } else if self.eat_sym("/") {
                let right = self.unary()?;
                left = Expr::Binary {
                    op: "/".into(),
                    left: Box::new(left),
                    right: Box::new(right),
                };
            } else {
                return Ok(left);
            }
        }
    }
    fn unary(&mut self) -> Result<Expr> {
        if self.eat_sym("-") {
            self.enter_depth()?;
            let result = self.unary();
            self.depth -= 1;
            return Ok(Expr::Neg(Box::new(result?)));
        }
        if self.eat_kw("not") {
            self.enter_depth()?;
            let result = self.unary();
            self.depth -= 1;
            return Ok(Expr::Not(Box::new(result?)));
        }
        self.atom()
    }
    fn atom(&mut self) -> Result<Expr> {
        match self.next() {
            Some(Tok::Int(x)) => Ok(Expr::Int(x)),
            Some(Tok::Decimal(d)) => Ok(Expr::Decimal(d)),
            Some(Tok::Text(s)) => Ok(Expr::Text(s)),
            Some(Tok::Sym(s)) if s == "(" => {
                let e = self.expr()?;
                self.expect_sym(")")?;
                Ok(e)
            }
            Some(Tok::Ident(name)) => match name.as_str() {
                "null" => Ok(Expr::Null),
                "true" => Ok(Expr::Bool(true)),
                "false" => Ok(Expr::Bool(false)),
                "case" => {
                    let mut whens = Vec::new();
                    while self.eat_kw("when") {
                        let cond = self.expr()?;
                        self.expect_kw("then")?;
                        let val = self.expr()?;
                        whens.push((cond, val));
                    }
                    if whens.is_empty() {
                        return Err(self.err("CASE needs at least one WHEN"));
                    }
                    let else_ = if self.eat_kw("else") {
                        Some(Box::new(self.expr()?))
                    } else {
                        None
                    };
                    self.expect_kw("end")?;
                    Ok(Expr::Case { whens, else_ })
                }
                _ => {
                    if self.eat_sym("(") {
                        let mut args = Vec::new();
                        if !self.eat_sym(")") {
                            loop {
                                args.push(self.expr()?);
                                if self.eat_sym(",") {
                                    continue;
                                }
                                self.expect_sym(")")?;
                                break;
                            }
                        }
                        Ok(Expr::Call { name, args })
                    } else {
                        Ok(Expr::Var(name))
                    }
                }
            },
            other => Err(self.err(&format!("unexpected token {other:?}"))),
        }
    }
}

pub fn parse_expr(src: &str) -> Result<Expr> {
    let mut parser = Parser {
        toks: lex(src)?,
        pos: 0,
        depth: 0,
    };
    let expr = parser.expr()?;
    if parser.pos != parser.toks.len() {
        return Err(parser.err("trailing tokens"));
    }
    Ok(expr)
}

// ---------------------------------------------------------------------------
// Type-checking / validation (determinism enforced here)
// ---------------------------------------------------------------------------

fn type_err(msg: String) -> VaziError {
    VaziError::new(ErrorCode::TypeMismatch, msg)
}

fn literal_text(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Text(s) => Some(s),
        _ => None,
    }
}

/// Validate + type-check an expression against variable types.
/// Non-deterministic functions are rejected here, before any evaluation.
pub fn typecheck(expr: &Expr, env: &HashMap<String, TType>) -> Result<TType> {
    match expr {
        Expr::Null => Ok(TType::Null),
        Expr::Bool(_) => Ok(TType::Bool),
        Expr::Int(_) => Ok(TType::Int),
        Expr::Decimal(_) => Ok(TType::Decimal),
        Expr::Text(_) => Ok(TType::Text),
        Expr::Var(name) => env.get(name).cloned().ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("unknown variable {name:?} in transform expression"),
            )
        }),
        Expr::Neg(inner) => {
            let t = typecheck(inner, env)?;
            if t.is_numeric() || matches!(t, TType::Quantity(_) | TType::Money(_)) {
                Ok(t)
            } else {
                Err(type_err(format!("cannot negate {}", t.display())))
            }
        }
        Expr::Not(inner) => {
            let t = typecheck(inner, env)?;
            if matches!(t, TType::Bool | TType::Null | TType::Unknown) {
                Ok(TType::Bool)
            } else {
                Err(type_err(format!("NOT needs bool, got {}", t.display())))
            }
        }
        Expr::Binary { op, left, right } => {
            let lt = typecheck(left, env)?;
            let rt = typecheck(right, env)?;
            match op.as_str() {
                "+" | "-" | "*" | "/" => {
                    if lt.is_numeric() && rt.is_numeric() {
                        Ok(
                            if lt == TType::Decimal || rt == TType::Decimal || op == "/" {
                                TType::Decimal
                            } else {
                                TType::Int
                            },
                        )
                    } else if matches!(lt, TType::Quantity(_))
                        && rt.is_numeric()
                        && op != "+"
                        && op != "-"
                    {
                        Ok(lt)
                    } else if matches!(lt, TType::Quantity(_))
                        && matches!(rt, TType::Quantity(_))
                        && (op == "+" || op == "-")
                    {
                        if lt == rt {
                            Ok(lt)
                        } else {
                            Err(type_err(format!(
                                "cannot {op} {} and {} (convert units first)",
                                lt.display(),
                                rt.display()
                            )))
                        }
                    } else if matches!(lt, TType::Money(_)) && rt.is_numeric() && op == "*" {
                        Ok(lt)
                    } else {
                        Err(type_err(format!(
                            "cannot apply {op} to {} and {}",
                            lt.display(),
                            rt.display()
                        )))
                    }
                }
                "and" | "or" => {
                    if matches!(lt, TType::Bool | TType::Null | TType::Unknown)
                        && matches!(rt, TType::Bool | TType::Null | TType::Unknown)
                    {
                        Ok(TType::Bool)
                    } else {
                        Err(type_err(format!(
                            "{op} needs bools, got {} and {}",
                            lt.display(),
                            rt.display()
                        )))
                    }
                }
                _ => Ok(TType::Bool), // comparisons
            }
        }
        Expr::Case { whens, else_ } => {
            let mut result = TType::Null;
            for (cond, val) in whens {
                let ct = typecheck(cond, env)?;
                if !matches!(ct, TType::Bool | TType::Null | TType::Unknown) {
                    return Err(type_err(format!(
                        "CASE WHEN needs bool, got {}",
                        ct.display()
                    )));
                }
                let vt = typecheck(val, env)?;
                if result == TType::Null {
                    result = vt;
                }
            }
            if let Some(e) = else_ {
                let et = typecheck(e, env)?;
                if result == TType::Null {
                    result = et;
                }
            }
            Ok(result)
        }
        Expr::Call { name, args } => typecheck_call(name, args, env),
    }
}

fn arity(name: &str, args: &[Expr], min: usize, max: usize) -> Result<()> {
    if args.len() < min || args.len() > max {
        return Err(type_err(format!(
            "{name}() takes {min}..={max} arguments, got {}",
            args.len()
        )));
    }
    Ok(())
}

fn typecheck_call(name: &str, args: &[Expr], env: &HashMap<String, TType>) -> Result<TType> {
    if NONDETERMINISTIC.contains(&name) {
        return Err(VaziError::new(
            ErrorCode::NonDeterministicTransform,
            format!(
                "{name}() is non-deterministic and forbidden in semantic transforms (transforms must be reproducible and reversible-checkable)"
            ),
        ));
    }
    let arg_types: Vec<TType> = args
        .iter()
        .map(|a| typecheck(a, env))
        .collect::<Result<Vec<_>>>()?;
    let need_numeric = |i: usize| -> Result<()> {
        if arg_types[i].is_numeric() || matches!(arg_types[i], TType::Money(_)) {
            Ok(())
        } else {
            Err(type_err(format!(
                "{name}() argument {} must be numeric, got {}",
                i + 1,
                arg_types[i].display()
            )))
        }
    };
    let need_text = |i: usize| -> Result<()> {
        if matches!(
            arg_types[i],
            TType::Text | TType::Enum(_) | TType::Null | TType::Unknown
        ) {
            Ok(())
        } else {
            Err(type_err(format!(
                "{name}() argument {} must be text, got {}",
                i + 1,
                arg_types[i].display()
            )))
        }
    };
    Ok(match name {
        "decimal" => {
            arity(name, args, 1, 1)?;
            need_numeric(0)?;
            TType::Decimal
        }
        "to_int_exact" | "to_int_trunc" => {
            arity(name, args, 1, 1)?;
            need_numeric(0)?;
            TType::Int
        }
        "concat" => {
            arity(name, args, 1, 64)?;
            for i in 0..args.len() {
                need_text(i)?;
            }
            TType::Text
        }
        "substring" => {
            arity(name, args, 3, 3)?;
            need_text(0)?;
            need_numeric(1)?;
            need_numeric(2)?;
            TType::Text
        }
        "split_first" | "split_rest" => {
            arity(name, args, 2, 2)?;
            need_text(0)?;
            need_text(1)?;
            TType::Text
        }
        "coalesce" => {
            arity(name, args, 1, 64)?;
            arg_types
                .into_iter()
                .find(|t| *t != TType::Null)
                .unwrap_or(TType::Null)
        }
        "lower" | "upper" | "trim" => {
            arity(name, args, 1, 1)?;
            need_text(0)?;
            TType::Text
        }
        "length" => {
            arity(name, args, 1, 1)?;
            need_text(0)?;
            TType::Int
        }
        "abs" => {
            arity(name, args, 1, 1)?;
            need_numeric(0)?;
            arg_types[0].clone()
        }
        "convert_unit" => {
            arity(name, args, 3, 3)?;
            let from = literal_text(&args[1]).ok_or_else(|| {
                type_err("convert_unit() source unit must be a string literal".into())
            })?;
            let to = literal_text(&args[2]).ok_or_else(|| {
                type_err("convert_unit() target unit must be a string literal".into())
            })?;
            // Validate now (unknown unit / dimension mismatch) at typecheck.
            convert_unit(Rational::from_int(0), from, to)?;
            if !arg_types[0].is_numeric() && !matches!(arg_types[0], TType::Quantity(_)) {
                return Err(type_err(format!(
                    "convert_unit() needs a number/quantity, got {}",
                    arg_types[0].display()
                )));
            }
            TType::Quantity(to.to_string())
        }
        "quantity" => {
            arity(name, args, 2, 2)?;
            need_numeric(0)?;
            let unit = literal_text(&args[1])
                .ok_or_else(|| type_err("quantity() unit must be a string literal".into()))?;
            if !known_unit(unit) {
                return Err(VaziError::new(
                    ErrorCode::UnknownUnitOrCurrency,
                    format!("unknown unit {unit:?}"),
                ));
            }
            TType::Quantity(unit.to_string())
        }
        "amount" => {
            arity(name, args, 1, 1)?;
            if matches!(arg_types[0], TType::Quantity(_) | TType::Unknown) {
                TType::Decimal
            } else {
                return Err(type_err(format!(
                    "amount() needs a quantity, got {}",
                    arg_types[0].display()
                )));
            }
        }
        "money_minor" => {
            // money_minor(decimal_major, 'EGP') -> int minor units, exact
            arity(name, args, 2, 2)?;
            need_numeric(0)?;
            let cur = literal_text(&args[1])
                .ok_or_else(|| type_err("money_minor() currency must be a literal".into()))?;
            currency_exponent(cur)?;
            TType::Int
        }
        "money_major" => {
            // money_major(int_minor, 'EGP') -> decimal major units, exact
            arity(name, args, 2, 2)?;
            need_numeric(0)?;
            let cur = literal_text(&args[1])
                .ok_or_else(|| type_err("money_major() currency must be a literal".into()))?;
            currency_exponent(cur)?;
            TType::Decimal
        }
        "to_money" => {
            // to_money(decimal_major, 'EGP') -> money, exact
            arity(name, args, 2, 2)?;
            need_numeric(0)?;
            let cur = literal_text(&args[1])
                .ok_or_else(|| type_err("to_money() currency must be a literal".into()))?;
            currency_exponent(cur)?;
            TType::Money(cur.to_string())
        }
        "money_amount" => {
            arity(name, args, 1, 1)?;
            if matches!(arg_types[0], TType::Money(_) | TType::Unknown) {
                TType::Decimal
            } else {
                return Err(type_err(format!(
                    "money_amount() needs money, got {}",
                    arg_types[0].display()
                )));
            }
        }
        "enum_map" => {
            // enum_map(x, 'A->X', 'B->Y', ...) unmapped value = error
            arity(name, args, 2, 128)?;
            for a in &args[1..] {
                let s = literal_text(a).ok_or_else(|| {
                    type_err("enum_map() mappings must be 'FROM->TO' literals".into())
                })?;
                if !s.contains("->") {
                    return Err(type_err(format!(
                        "enum_map() mapping {s:?} must look like 'FROM->TO'"
                    )));
                }
            }
            let variants: Vec<String> = args[1..]
                .iter()
                .filter_map(|a| literal_text(a))
                .filter_map(|s| s.split_once("->").map(|(_, to)| to.to_string()))
                .collect();
            TType::Enum(variants)
        }
        other => {
            return Err(VaziError::new(
                ErrorCode::TransformUnsupported,
                format!("unsupported function {other}() in transform expression"),
            ))
        }
    })
}

// ---------------------------------------------------------------------------
// Evaluator (exact, null-propagating, overflow-checked)
// ---------------------------------------------------------------------------

pub fn eval(
    expr: &Expr,
    vars: &HashMap<String, TVal>,
    overflow_policy: OverflowPolicy,
) -> Result<TVal> {
    match expr {
        Expr::Null => Ok(TVal::Null),
        Expr::Bool(b) => Ok(TVal::Bool(*b)),
        Expr::Int(x) => Ok(TVal::Int(*x)),
        Expr::Decimal(d) => Ok(TVal::Decimal(*d)),
        Expr::Text(s) => Ok(TVal::Text(s.clone())),
        Expr::Var(name) => vars.get(name).cloned().ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedColumn,
                format!("no value bound for variable {name:?}"),
            )
        }),
        Expr::Neg(inner) => match eval(inner, vars, overflow_policy)? {
            TVal::Null => Ok(TVal::Null),
            TVal::Int(x) => Ok(TVal::Int(
                x.checked_neg()
                    .ok_or_else(|| overflow("negation overflow"))?,
            )),
            TVal::Decimal(d) => Ok(TVal::Decimal(Decimal::new(
                d.scaled
                    .checked_neg()
                    .ok_or_else(|| overflow("negation overflow"))?,
                d.scale,
            )?)),
            TVal::Quantity { amount, unit } => Ok(TVal::Quantity {
                amount: Rational::new(
                    amount
                        .num
                        .checked_neg()
                        .ok_or_else(|| overflow("negation overflow"))?,
                    amount.den,
                )?,
                unit,
            }),
            TVal::Money(m) => Ok(TVal::Money(Money {
                minor: m
                    .minor
                    .checked_neg()
                    .ok_or_else(|| overflow("negation overflow"))?,
                currency: m.currency,
            })),
            other => Err(type_err(format!("cannot negate {}", other.type_name()))),
        },
        Expr::Not(inner) => match eval(inner, vars, overflow_policy)? {
            TVal::Null => Ok(TVal::Null),
            TVal::Bool(b) => Ok(TVal::Bool(!b)),
            other => Err(type_err(format!(
                "NOT needs bool, got {}",
                other.type_name()
            ))),
        },
        Expr::Binary { op, left, right } => eval_binary(op, left, right, vars, overflow_policy),
        Expr::Case { whens, else_ } => {
            for (cond, val) in whens {
                if eval(cond, vars, overflow_policy)? == TVal::Bool(true) {
                    return eval(val, vars, overflow_policy);
                }
            }
            match else_ {
                Some(e) => eval(e, vars, overflow_policy),
                None => Ok(TVal::Null),
            }
        }
        Expr::Call { name, args } => eval_call(name, args, vars, overflow_policy),
    }
}

fn truthy(v: &TVal) -> Option<bool> {
    match v {
        TVal::Bool(b) => Some(*b),
        _ => None,
    }
}

fn eval_binary(
    op: &str,
    left: &Expr,
    right: &Expr,
    vars: &HashMap<String, TVal>,
    policy: OverflowPolicy,
) -> Result<TVal> {
    let l = eval(left, vars, policy)?;
    let r = eval(right, vars, policy)?;
    match op {
        "and" => {
            return Ok(match (truthy(&l), truthy(&r)) {
                (Some(false), _) | (_, Some(false)) => TVal::Bool(false),
                (Some(true), Some(true)) => TVal::Bool(true),
                _ => TVal::Null,
            })
        }
        "or" => {
            return Ok(match (truthy(&l), truthy(&r)) {
                (Some(true), _) | (_, Some(true)) => TVal::Bool(true),
                (Some(false), Some(false)) => TVal::Bool(false),
                _ => TVal::Null,
            })
        }
        "=" | "==" | "!=" | "<>" | "<" | "<=" | ">" | ">=" => {
            if l == TVal::Null || r == TVal::Null {
                return Ok(TVal::Null);
            }
            let ord = compare(&l, &r)?;
            let b = match op {
                "=" | "==" => ord == std::cmp::Ordering::Equal,
                "!=" | "<>" => ord != std::cmp::Ordering::Equal,
                "<" => ord == std::cmp::Ordering::Less,
                "<=" => ord != std::cmp::Ordering::Greater,
                ">" => ord == std::cmp::Ordering::Greater,
                _ => ord != std::cmp::Ordering::Less,
            };
            return Ok(TVal::Bool(b));
        }
        _ => {}
    }
    if l == TVal::Null || r == TVal::Null {
        return Ok(TVal::Null);
    }
    // Quantity arithmetic keeps the unit; same-unit +,- ; scalar * /.
    if let (TVal::Quantity { amount, unit }, Some(scalar)) = (&l, r.as_rational()) {
        if !matches!(r, TVal::Quantity { .. }) {
            let amount = amount.binop(scalar, op)?;
            return Ok(TVal::Quantity {
                amount,
                unit: unit.clone(),
            });
        }
    }
    if let (
        TVal::Quantity {
            amount: a,
            unit: ua,
        },
        TVal::Quantity {
            amount: b,
            unit: ub,
        },
    ) = (&l, &r)
    {
        if ua != ub {
            return Err(type_err(format!(
                "cannot {op} quantities in {ua} and {ub} (convert units first)"
            )));
        }
        return Ok(TVal::Quantity {
            amount: a.binop(*b, op)?,
            unit: ua.clone(),
        });
    }
    if let (TVal::Money(m), Some(scalar)) = (&l, r.as_rational()) {
        if op == "*" {
            let minor = Rational::from_int(m.minor).binop(scalar, "*")?;
            if !minor.is_integer() {
                return Err(overflow("money multiplication is not exact in minor units"));
            }
            return Ok(TVal::Money(Money {
                minor: minor.num,
                currency: m.currency,
            }));
        }
    }
    let (Some(a), Some(b)) = (l.as_rational(), r.as_rational()) else {
        return Err(type_err(format!(
            "cannot apply {op} to {} and {}",
            l.type_name(),
            r.type_name()
        )));
    };
    let result = a.binop(b, op)?;
    let both_int = matches!(l, TVal::Int(_)) && matches!(r, TVal::Int(_)) && op != "/";
    if both_int && result.is_integer() {
        Ok(TVal::Int(result.num))
    } else {
        // Decimal result must be exact within 18 fractional digits.
        Ok(TVal::Decimal(result.to_decimal(18)?))
    }
}

fn compare(l: &TVal, r: &TVal) -> Result<std::cmp::Ordering> {
    if let (Some(a), Some(b)) = (l.as_rational(), r.as_rational()) {
        if !matches!(l, TVal::Quantity { .. }) && !matches!(r, TVal::Quantity { .. }) {
            return Ok(a.cmp(&b));
        }
    }
    match (l, r) {
        (TVal::Text(a), TVal::Text(b))
        | (TVal::Enum(a), TVal::Enum(b))
        | (TVal::Text(a), TVal::Enum(b))
        | (TVal::Enum(a), TVal::Text(b)) => Ok(a.cmp(b)),
        (TVal::Bool(a), TVal::Bool(b)) => Ok(a.cmp(b)),
        (TVal::Money(a), TVal::Money(b)) => {
            if a.currency != b.currency {
                Err(type_err(
                    "cannot compare money in different currencies".into(),
                ))
            } else {
                Ok(a.minor.cmp(&b.minor))
            }
        }
        (
            TVal::Quantity {
                amount: a,
                unit: ua,
            },
            TVal::Quantity {
                amount: b,
                unit: ub,
            },
        ) => {
            if ua != ub {
                Err(type_err(format!(
                    "cannot compare quantities in {ua} and {ub}"
                )))
            } else {
                Ok(a.cmp(b))
            }
        }
        _ => Err(type_err(format!(
            "cannot compare {} and {}",
            l.type_name(),
            r.type_name()
        ))),
    }
}

fn text_of(v: &TVal) -> Result<Option<String>> {
    Ok(match v {
        TVal::Null => None,
        TVal::Text(s) | TVal::Enum(s) => Some(s.clone()),
        other => {
            return Err(type_err(format!(
                "expected text, got {}",
                other.type_name()
            )))
        }
    })
}

fn eval_call(
    name: &str,
    args: &[Expr],
    vars: &HashMap<String, TVal>,
    policy: OverflowPolicy,
) -> Result<TVal> {
    if NONDETERMINISTIC.contains(&name) {
        return Err(VaziError::new(
            ErrorCode::NonDeterministicTransform,
            format!("{name}() is non-deterministic and forbidden in semantic transforms"),
        ));
    }
    // coalesce is lazy and null-skipping.
    if name == "coalesce" {
        for a in args {
            let v = eval(a, vars, policy)?;
            if v != TVal::Null {
                return Ok(v);
            }
        }
        return Ok(TVal::Null);
    }
    let vals: Vec<TVal> = args
        .iter()
        .map(|a| eval(a, vars, policy))
        .collect::<Result<Vec<_>>>()?;
    // Null propagation for strict functions.
    if vals.contains(&TVal::Null) && name != "enum_map" {
        return Ok(TVal::Null);
    }
    match name {
        "decimal" => {
            let r = vals[0]
                .as_rational()
                .ok_or_else(|| type_err("decimal() needs a number".into()))?;
            Ok(TVal::Decimal(r.to_decimal(18)?))
        }
        "to_int_exact" => {
            let r = vals[0]
                .as_rational()
                .ok_or_else(|| type_err("to_int_exact() needs a number".into()))?;
            if !r.is_integer() {
                return Err(VaziError::new(
                    ErrorCode::TransformOverflow,
                    format!("to_int_exact({r}) would lose the fractional part"),
                ));
            }
            Ok(TVal::Int(clamp_int(r.num, policy)?))
        }
        "to_int_trunc" => {
            let r = vals[0]
                .as_rational()
                .ok_or_else(|| type_err("to_int_trunc() needs a number".into()))?;
            Ok(TVal::Int(clamp_int(r.num / r.den, policy)?))
        }
        "concat" => {
            let mut out = String::new();
            for v in &vals {
                out.push_str(&text_of(v)?.unwrap_or_default());
            }
            Ok(TVal::Text(out))
        }
        "substring" => {
            let s = text_of(&vals[0])?.unwrap_or_default();
            let start = int_arg(&vals[1], name)?;
            let len = int_arg(&vals[2], name)?;
            if start < 1 || len < 0 {
                return Err(VaziError::invalid(
                    "substring() start is 1-based and length must be >= 0",
                ));
            }
            let out: String = s
                .chars()
                .skip((start - 1) as usize)
                .take(len as usize)
                .collect();
            Ok(TVal::Text(out))
        }
        "split_first" | "split_rest" => {
            let s = text_of(&vals[0])?.unwrap_or_default();
            let sep = text_of(&vals[1])?.unwrap_or_default();
            if sep.is_empty() {
                return Err(VaziError::invalid("split separator must not be empty"));
            }
            Ok(TVal::Text(match s.split_once(&sep) {
                Some((first, rest)) => {
                    if name == "split_first" {
                        first.to_string()
                    } else {
                        rest.to_string()
                    }
                }
                None => {
                    if name == "split_first" {
                        s
                    } else {
                        String::new()
                    }
                }
            }))
        }
        "lower" => Ok(TVal::Text(
            text_of(&vals[0])?.unwrap_or_default().to_lowercase(),
        )),
        "upper" => Ok(TVal::Text(
            text_of(&vals[0])?.unwrap_or_default().to_uppercase(),
        )),
        "trim" => Ok(TVal::Text(
            text_of(&vals[0])?.unwrap_or_default().trim().to_string(),
        )),
        "length" => Ok(TVal::Int(
            text_of(&vals[0])?.unwrap_or_default().chars().count() as i128,
        )),
        "abs" => match &vals[0] {
            TVal::Int(x) => Ok(TVal::Int(
                x.checked_abs().ok_or_else(|| overflow("abs overflow"))?,
            )),
            TVal::Decimal(d) => Ok(TVal::Decimal(Decimal::new(
                d.scaled
                    .checked_abs()
                    .ok_or_else(|| overflow("abs overflow"))?,
                d.scale,
            )?)),
            other => Err(type_err(format!(
                "abs() needs a number, got {}",
                other.type_name()
            ))),
        },
        "convert_unit" => {
            let from = literal_text(&args[1]).unwrap_or("");
            let to = literal_text(&args[2]).unwrap_or("");
            let amount = vals[0]
                .as_rational()
                .ok_or_else(|| type_err("convert_unit() needs a number/quantity".into()))?;
            Ok(TVal::Quantity {
                amount: convert_unit(amount, from, to)?,
                unit: to.to_string(),
            })
        }
        "quantity" => {
            let unit = literal_text(&args[1]).unwrap_or("");
            if !known_unit(unit) {
                return Err(VaziError::new(
                    ErrorCode::UnknownUnitOrCurrency,
                    format!("unknown unit {unit:?}"),
                ));
            }
            let amount = vals[0]
                .as_rational()
                .ok_or_else(|| type_err("quantity() needs a number".into()))?;
            Ok(TVal::Quantity {
                amount,
                unit: unit.to_string(),
            })
        }
        "amount" => match &vals[0] {
            TVal::Quantity { amount, .. } => Ok(TVal::Decimal(amount.to_decimal(18)?)),
            other => Err(type_err(format!(
                "amount() needs a quantity, got {}",
                other.type_name()
            ))),
        },
        "money_minor" => {
            let cur = literal_text(&args[1]).unwrap_or("");
            let major = match &vals[0] {
                TVal::Decimal(d) => *d,
                TVal::Int(x) => Decimal::new(*x, 0)?,
                other => {
                    return Err(type_err(format!(
                        "money_minor() needs a decimal, got {}",
                        other.type_name()
                    )))
                }
            };
            Ok(TVal::Int(money_major_to_minor_exact(major, cur)?))
        }
        "money_major" => {
            let cur = literal_text(&args[1]).unwrap_or("");
            let minor = int_arg(&vals[0], name)?;
            Ok(TVal::Decimal(money_minor_to_major(minor, cur)?))
        }
        "to_money" => {
            let cur = literal_text(&args[1]).unwrap_or("");
            let major = match &vals[0] {
                TVal::Decimal(d) => *d,
                TVal::Int(x) => Decimal::new(*x, 0)?,
                other => {
                    return Err(type_err(format!(
                        "to_money() needs a decimal, got {}",
                        other.type_name()
                    )))
                }
            };
            let minor = money_major_to_minor_exact(major, cur)?;
            Ok(TVal::Money(Money::new(minor, cur)?))
        }
        "money_amount" => match &vals[0] {
            TVal::Money(m) => Ok(TVal::Decimal(money_minor_to_major(
                m.minor,
                &m.currency_str(),
            )?)),
            other => Err(type_err(format!(
                "money_amount() needs money, got {}",
                other.type_name()
            ))),
        },
        "enum_map" => {
            if vals[0] == TVal::Null {
                return Ok(TVal::Null);
            }
            let input = text_of(&vals[0])?.unwrap_or_default();
            for a in &args[1..] {
                if let Some((from, to)) = literal_text(a).and_then(|s| s.split_once("->")) {
                    if from == input {
                        return Ok(TVal::Enum(to.to_string()));
                    }
                }
            }
            Err(VaziError::invalid(format!(
                "enum_map() has no mapping for value {input:?} (unmapped values are never guessed)"
            )))
        }
        other => Err(VaziError::new(
            ErrorCode::TransformUnsupported,
            format!("unsupported function {other}() in transform expression"),
        )),
    }
}

fn int_arg(v: &TVal, func: &str) -> Result<i128> {
    match v {
        TVal::Int(x) => Ok(*x),
        TVal::Decimal(d) => {
            let r = Rational::from_decimal(*d)?;
            if r.is_integer() {
                Ok(r.num)
            } else {
                Err(type_err(format!("{func}() needs an integer, got {d}")))
            }
        }
        other => Err(type_err(format!(
            "{func}() needs an integer, got {}",
            other.type_name()
        ))),
    }
}

fn clamp_int(x: i128, policy: OverflowPolicy) -> Result<i128> {
    match policy {
        OverflowPolicy::Reject => Ok(x),
        OverflowPolicy::Saturate => Ok(x.clamp(i64::MIN as i128, i64::MAX as i128)),
    }
}

// ---------------------------------------------------------------------------
// Transform definitions, classification, reversibility verification
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TransformDef {
    pub name: String,
    pub from: Representation,
    pub to: Representation,
    pub forward: Expr,
    pub inverse: Option<Expr>,
    pub lossy_policy: LossyPolicy,
    pub overflow_policy: OverflowPolicy,
}

impl TransformDef {
    pub fn new(
        name: &str,
        from: Representation,
        to: Representation,
        forward_src: &str,
        inverse_src: Option<&str>,
    ) -> Result<Self> {
        Ok(Self {
            name: name.to_string(),
            from,
            to,
            forward: parse_expr(forward_src)?,
            inverse: inverse_src.map(parse_expr).transpose()?,
            lossy_policy: LossyPolicy::Block,
            overflow_policy: OverflowPolicy::Reject,
        })
    }
    pub fn with_lossy_policy(mut self, policy: LossyPolicy) -> Self {
        self.lossy_policy = policy;
        self
    }
    pub fn canonical_id(&self) -> CanonicalPropertyId {
        self.from.canonical_id
    }
    fn forward_env(&self) -> HashMap<String, TType> {
        HashMap::from([(self.from.field_name.clone(), self.from.ty.clone())])
    }
    fn inverse_env(&self) -> HashMap<String, TType> {
        HashMap::from([(self.to.field_name.clone(), self.to.ty.clone())])
    }
    /// Parse-time + type + determinism validation of both directions.
    pub fn validate(&self) -> Result<()> {
        if self.from.canonical_id != self.to.canonical_id {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "transform {} connects different canonical properties ({} -> {})",
                    self.name, self.from.canonical_id, self.to.canonical_id
                ),
            ));
        }
        typecheck(&self.forward, &self.forward_env())?;
        if let Some(inv) = &self.inverse {
            typecheck(inv, &self.inverse_env())?;
        }
        Ok(())
    }
    pub fn apply(&self, value: &TVal) -> Result<TVal> {
        self.validate()?;
        let vars = HashMap::from([(self.from.field_name.clone(), value.clone())]);
        let out = eval(&self.forward, &vars, self.overflow_policy)?;
        coerce_to_type(out, &self.to.ty)
    }
    pub fn apply_inverse(&self, value: &TVal) -> Result<TVal> {
        let inv = self.inverse.as_ref().ok_or_else(|| {
            VaziError::new(
                ErrorCode::TransformUnsupported,
                format!("transform {} has no inverse", self.name),
            )
        })?;
        self.validate()?;
        let vars = HashMap::from([(self.to.field_name.clone(), value.clone())]);
        let out = eval(inv, &vars, self.overflow_policy)?;
        coerce_to_type(out, &self.from.ty)
    }
}

/// Coerce a transform result to the target representation type (Phase 6):
/// a decimal major amount becomes exact Money (fractional minor units are
/// an error, never rounded), Money becomes its decimal major amount, ints
/// widen to decimal, enum/text interchange. Anything else is a type error.
pub fn coerce_to_type(value: TVal, ty: &TType) -> Result<TVal> {
    if value == TVal::Null {
        return Ok(TVal::Null);
    }
    Ok(match (value, ty) {
        (v @ TVal::Money(_), TType::Money(_)) => v,
        (TVal::Decimal(d), TType::Money(cur)) => {
            TVal::Money(Money::new(money_major_to_minor_exact(d, cur)?, cur)?)
        }
        (TVal::Int(x), TType::Money(cur)) => TVal::Money(Money::new(
            money_major_to_minor_exact(Decimal::new(x, 0)?, cur)?,
            cur,
        )?),
        (TVal::Money(m), TType::Decimal) => {
            TVal::Decimal(money_minor_to_major(m.minor, &m.currency_str())?)
        }
        (TVal::Int(x), TType::Decimal) => TVal::Decimal(Decimal::new(x, 0)?),
        (TVal::Decimal(d), TType::Int) => {
            let r = Rational::from_decimal(d)?;
            if !r.is_integer() {
                return Err(VaziError::new(
                    ErrorCode::TransformOverflow,
                    format!("decimal {d} is not an exact integer"),
                ));
            }
            TVal::Int(r.num)
        }
        (TVal::Money(m), TType::Int) => TVal::Int(m.minor),
        (TVal::Enum(s), TType::Text) => TVal::Text(s),
        (TVal::Text(s), TType::Enum(_)) => TVal::Enum(s),
        (v, TType::Unknown) => v,
        (v, _) => {
            let ok = matches!(
                (&v, ty),
                (TVal::Bool(_), TType::Bool)
                    | (TVal::Int(_), TType::Int)
                    | (TVal::Decimal(_), TType::Decimal)
                    | (TVal::Text(_), TType::Text)
                    | (TVal::Enum(_), TType::Enum(_))
                    | (TVal::Quantity { .. }, TType::Quantity(_))
            );
            if ok {
                v
            } else {
                return Err(type_err(format!(
                    "transform result {} does not fit target type {}",
                    v.type_name(),
                    ty.display()
                )));
            }
        }
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct VerificationReport {
    pub classification: Classification,
    pub samples_tested: usize,
    /// First value that did not round-trip (proof of lossiness).
    pub counterexample: Option<(TVal, TVal)>,
    /// Samples that errored instead of producing a wrong value.
    pub error_samples: usize,
    pub note: String,
}

fn is_identity(expr: &Expr, field: &str) -> bool {
    matches!(expr, Expr::Var(name) if name == field)
}

/// Static lossiness signals: operations that destroy information for some
/// inputs regardless of sampling luck.
fn static_classification(def: &TransformDef) -> Option<Classification> {
    fn contains_lossy(expr: &Expr) -> bool {
        match expr {
            Expr::Call { name, args } => {
                matches!(
                    name.as_str(),
                    "concat"
                        | "substring"
                        | "split_first"
                        | "split_rest"
                        | "to_int_trunc"
                        | "lower"
                        | "upper"
                        | "trim"
                        | "length"
                ) || args.iter().any(contains_lossy)
            }
            Expr::Binary { left, right, .. } => contains_lossy(left) || contains_lossy(right),
            Expr::Neg(e) | Expr::Not(e) => contains_lossy(e),
            Expr::Case { whens, else_ } => {
                whens
                    .iter()
                    .any(|(c, v)| contains_lossy(c) || contains_lossy(v))
                    || else_.as_ref().map(|e| contains_lossy(e)).unwrap_or(false)
            }
            _ => false,
        }
    }
    if is_identity(&def.forward, &def.from.field_name) {
        return Some(if def.from.ty == def.to.ty && def.from.id == def.to.id {
            Classification::Identity
        } else if def.from.ty == def.to.ty {
            Classification::MetadataOnly
        } else {
            // Same value, new declared type: only safe if types are
            // value-compatible; treat as metadata-only for text<->enum.
            match (&def.from.ty, &def.to.ty) {
                (TType::Text, TType::Enum(_)) | (TType::Enum(_), TType::Text) => {
                    Classification::MetadataOnly
                }
                _ => Classification::ConditionallyLossless,
            }
        });
    }
    if contains_lossy(&def.forward) {
        return Some(Classification::Lossy);
    }
    None
}

/// Boundary + sample values for a representation type.
pub fn sample_values(ty: &TType) -> Vec<TVal> {
    let mut out = vec![TVal::Null];
    match ty {
        TType::Int => {
            for x in [
                0i128,
                1,
                -1,
                99,
                100,
                101,
                -100,
                -101,
                123_456_789,
                -123_456_789,
                i64::MAX as i128,
                i64::MIN as i128,
                9_007_199_254_740_993, // 2^53+1: f64 would corrupt this
            ] {
                out.push(TVal::Int(x));
            }
        }
        TType::Decimal => {
            for s in [
                "0",
                "0.01",
                "-0.01",
                "1.00",
                "1500.50",
                "-1500.50",
                "999999999999.99",
                "0.10",
                "123.456",
            ] {
                out.push(TVal::Decimal(Decimal::parse(s).unwrap()));
            }
        }
        TType::Text => {
            for s in [
                "",
                "a",
                "Ibrahim",
                "Ibrahim Mohamed",
                "a b c",
                "  padded  ",
                "MiXeD CaSe",
                "مرحبا بالعالم",
                "x,y,z",
            ] {
                out.push(TVal::Text(s.to_string()));
            }
        }
        TType::Bool => {
            out.push(TVal::Bool(true));
            out.push(TVal::Bool(false));
        }
        TType::Money(cur) => {
            for minor in [0i128, 1, -1, 99, 100, 150_050, -150_050, i64::MAX as i128] {
                if let Ok(m) = Money::new(minor, cur) {
                    out.push(TVal::Money(m));
                }
            }
        }
        TType::Quantity(unit) => {
            for s in ["0", "1", "-1", "100", "2.5", "-40", "37"] {
                out.push(TVal::Quantity {
                    amount: Rational::from_decimal(Decimal::parse(s).unwrap()).unwrap(),
                    unit: unit.clone(),
                });
            }
        }
        TType::Enum(variants) => {
            for v in variants {
                out.push(TVal::Enum(v.clone()));
            }
        }
        TType::Null | TType::Unknown => {}
    }
    out
}

/// Classify a transform: validation, static analysis, then reversibility
/// property-testing over boundary/sample values (plus caller samples).
pub fn classify(def: &TransformDef, extra_samples: &[TVal]) -> VerificationReport {
    if let Err(e) = def.validate() {
        let classification = match e.code {
            ErrorCode::NonDeterministicTransform => Classification::NonDeterministic,
            _ => Classification::Unsupported,
        };
        return VerificationReport {
            classification,
            samples_tested: 0,
            counterexample: None,
            error_samples: 0,
            note: e.message,
        };
    }
    if let Some(c) = static_classification(def) {
        if c == Classification::Identity || c == Classification::MetadataOnly {
            return VerificationReport {
                classification: c,
                samples_tested: 0,
                counterexample: None,
                error_samples: 0,
                note: "identity expression: value unchanged".into(),
            };
        }
        if c == Classification::Lossy {
            // Still run verification to produce a concrete counterexample.
            let mut report = verify_roundtrip(def, extra_samples);
            report.classification = Classification::Lossy;
            if report.note.is_empty() {
                report.note =
                    "forward expression contains an information-destroying operation".into();
            }
            return report;
        }
    }
    if def.inverse.is_none() {
        return VerificationReport {
            classification: Classification::Lossy,
            samples_tested: 0,
            counterexample: None,
            error_samples: 0,
            note: "no inverse provided: reversibility cannot be established".into(),
        };
    }
    verify_roundtrip(def, extra_samples)
}

fn verify_roundtrip(def: &TransformDef, extra_samples: &[TVal]) -> VerificationReport {
    let mut samples = sample_values(&def.from.ty);
    samples.extend(extra_samples.iter().cloned());
    let mut tested = 0usize;
    let mut error_samples = 0usize;
    for sample in &samples {
        tested += 1;
        let forward = match def.apply(sample) {
            Ok(v) => v,
            Err(_) => {
                error_samples += 1;
                continue;
            }
        };
        match def.apply_inverse(&forward) {
            Ok(back) => {
                if !back.semantically_equal(sample) {
                    return VerificationReport {
                        classification: Classification::Lossy,
                        samples_tested: tested,
                        counterexample: Some((sample.clone(), back)),
                        error_samples,
                        note: format!(
                            "inverse(forward({sample})) != {sample}: information is lost"
                        ),
                    };
                }
            }
            Err(_) => {
                error_samples += 1;
            }
        }
    }
    if error_samples > 0 {
        VerificationReport {
            classification: Classification::ConditionallyLossless,
            samples_tested: tested,
            counterexample: None,
            error_samples,
            note: "round-trips exactly whenever it succeeds; some inputs error (overflow / inexact) instead of losing data".into(),
        }
    } else {
        VerificationReport {
            classification: Classification::Lossless,
            samples_tested: tested,
            counterexample: None,
            error_samples: 0,
            note: "exact arithmetic; round-trip verified on boundary + sampled values".into(),
        }
    }
}

// ---------------------------------------------------------------------------
// Transformation graph
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TransformPath {
    pub steps: Vec<TransformDef>,
    pub classification: Classification,
}

impl TransformPath {
    pub fn apply(&self, value: &TVal) -> Result<TVal> {
        let mut current = value.clone();
        for step in &self.steps {
            current = step.apply(&current)?;
        }
        Ok(current)
    }
    pub fn describe(&self) -> String {
        if self.steps.is_empty() {
            return "identity (no transform needed)".to_string();
        }
        let mut parts = vec![self.steps[0].from.id.clone()];
        for s in &self.steps {
            parts.push(s.to.id.clone());
        }
        format!("{} [{}]", parts.join(" -> "), self.classification.as_str())
    }
}

/// Graph whose nodes are representations of canonical properties and
/// whose edges are validated, classified transforms.
#[derive(Debug, Default)]
pub struct TransformGraph {
    nodes: BTreeMap<String, Representation>,
    edges: Vec<(TransformDef, Classification)>,
}

impl TransformGraph {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_representation(&mut self, repr: Representation) -> Result<()> {
        if let Some(existing) = self.nodes.get(&repr.id) {
            if existing != &repr {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "representation {:?} already exists with a different definition",
                        repr.id
                    ),
                ));
            }
            return Ok(());
        }
        self.nodes.insert(repr.id.clone(), repr);
        Ok(())
    }

    /// Register a transform. Validates determinism/types, classifies it,
    /// and enforces the lossy policy: `Lossy` + `Block` (the default) is
    /// refused; `ExplicitHandling` requires a non-empty note;
    /// non-deterministic/unsupported transforms are always refused.
    pub fn add_transform(&mut self, def: TransformDef) -> Result<Classification> {
        self.add_representation(def.from.clone())?;
        self.add_representation(def.to.clone())?;
        let report = classify(&def, &[]);
        match report.classification {
            Classification::NonDeterministic => {
                return Err(VaziError::new(
                    ErrorCode::NonDeterministicTransform,
                    format!("transform {} rejected: {}", def.name, report.note),
                ))
            }
            Classification::Unsupported => {
                return Err(VaziError::new(
                    ErrorCode::TransformUnsupported,
                    format!("transform {} rejected: {}", def.name, report.note),
                ))
            }
            Classification::Lossy => match &def.lossy_policy {
                LossyPolicy::Block => {
                    return Err(VaziError::new(
                        ErrorCode::LossyTransform,
                        format!(
                            "transform {} is lossy ({}) and its policy is Block; choose OldReadonly, RetainOriginal or ExplicitHandling to proceed",
                            def.name, report.note
                        ),
                    ))
                }
                LossyPolicy::ExplicitHandling(note) if note.trim().is_empty() => {
                    return Err(VaziError::new(
                        ErrorCode::LossyTransform,
                        format!(
                            "transform {} is lossy and ExplicitHandling requires a note describing how the loss is handled",
                            def.name
                        ),
                    ))
                }
                _ => {}
            },
            _ => {}
        }
        let classification = report.classification;
        self.edges.push((def, classification));
        Ok(classification)
    }

    pub fn transforms(&self) -> Vec<(&TransformDef, Classification)> {
        self.edges.iter().map(|(d, c)| (d, *c)).collect()
    }

    /// Safest path between two representations of the same canonical
    /// property: Dijkstra over (total severity, hops), so a longer
    /// lossless route beats a short lossy one. Clear error if none.
    pub fn find_path(&self, from: &str, to: &str) -> Result<TransformPath> {
        let from_node = self.nodes.get(from).ok_or_else(|| {
            VaziError::new(
                ErrorCode::TransformUnsupported,
                format!("unknown representation {from:?}"),
            )
        })?;
        let to_node = self.nodes.get(to).ok_or_else(|| {
            VaziError::new(
                ErrorCode::TransformUnsupported,
                format!("unknown representation {to:?}"),
            )
        })?;
        if from_node.canonical_id != to_node.canonical_id {
            return Err(VaziError::new(
                ErrorCode::TransformUnsupported,
                format!(
                    "no transformation path from {from} to {to}: different canonical properties ({} vs {})",
                    from_node.canonical_id, to_node.canonical_id
                ),
            ));
        }
        if from == to {
            return Ok(TransformPath {
                steps: Vec::new(),
                classification: Classification::Identity,
            });
        }
        // Dijkstra: cost = (severity sum, hops).
        let mut best: HashMap<String, (u32, usize, Vec<usize>)> = HashMap::new();
        best.insert(from.to_string(), (0, 0, Vec::new()));
        let mut frontier = vec![from.to_string()];
        while let Some(node) = frontier.pop() {
            let (cost, hops, path) = best.get(&node).cloned().unwrap();
            for (idx, (def, classification)) in self.edges.iter().enumerate() {
                if def.from.id != node {
                    continue;
                }
                let new_cost = cost + classification.severity();
                let new_hops = hops + 1;
                let better = match best.get(&def.to.id) {
                    None => true,
                    Some((c, h, _)) => (new_cost, new_hops) < (*c, *h),
                };
                if better {
                    let mut new_path = path.clone();
                    new_path.push(idx);
                    best.insert(def.to.id.clone(), (new_cost, new_hops, new_path));
                    frontier.push(def.to.id.clone());
                }
            }
        }
        match best.get(to) {
            Some((_, _, path)) if !path.is_empty() => {
                let steps: Vec<TransformDef> =
                    path.iter().map(|i| self.edges[*i].0.clone()).collect();
                let classification = path
                    .iter()
                    .map(|i| self.edges[*i].1)
                    .fold(Classification::Identity, |a, b| a.worst(b));
                Ok(TransformPath {
                    steps,
                    classification,
                })
            }
            _ => Err(VaziError::new(
                ErrorCode::TransformUnsupported,
                format!(
                    "no transformation path from {from} to {to} for {} ({} representation(s), {} transform(s) registered)",
                    from_node.canonical_id,
                    self.nodes.len(),
                    self.edges.len()
                ),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canon() -> CanonicalPropertyId {
        CanonicalPropertyId(7)
    }
    fn repr(id: &str, ty: TType) -> Representation {
        Representation::new(id, canon(), ty)
    }
    fn eval_src(src: &str, vars: Vec<(&str, TVal)>) -> Result<TVal> {
        let expr = parse_expr(src)?;
        let env: HashMap<String, TType> = vars
            .iter()
            .map(|(n, v)| {
                (
                    n.to_string(),
                    match v {
                        TVal::Int(_) => TType::Int,
                        TVal::Decimal(_) => TType::Decimal,
                        TVal::Text(_) => TType::Text,
                        TVal::Bool(_) => TType::Bool,
                        TVal::Money(m) => TType::Money(m.currency_str()),
                        TVal::Quantity { unit, .. } => TType::Quantity(unit.clone()),
                        TVal::Enum(_) => TType::Enum(vec![]),
                        TVal::Null => TType::Null,
                    },
                )
            })
            .collect();
        typecheck(&expr, &env)?;
        eval(
            &expr,
            &vars.into_iter().map(|(n, v)| (n.to_string(), v)).collect(),
            OverflowPolicy::Reject,
        )
    }

    #[test]
    fn money_roundtrip_property_including_boundaries_and_negatives() {
        // price_cents (int minor) <-> price (decimal major), EGP.
        let def = TransformDef::new(
            "cents_to_price",
            repr("price_cents", TType::Int),
            repr("price", TType::Decimal),
            "decimal(price_cents) / 100",
            Some("to_int_exact(price * 100)"),
        )
        .unwrap();
        let report = classify(&def, &[]);
        assert_eq!(
            report.classification,
            Classification::Lossless,
            "note: {} counterexample: {:?}",
            report.note,
            report.counterexample
        );
        // Exhaustive-ish sweep incl. negatives and boundaries.
        for cents in (-100_000i128..=100_000).step_by(37) {
            let fwd = def.apply(&TVal::Int(cents)).unwrap();
            let back = def.apply_inverse(&fwd).unwrap();
            assert_eq!(back, TVal::Int(cents));
        }
        for cents in [i64::MAX as i128, i64::MIN as i128, 9_007_199_254_740_993] {
            let fwd = def.apply(&TVal::Int(cents)).unwrap();
            assert_eq!(def.apply_inverse(&fwd).unwrap(), TVal::Int(cents));
        }
        assert!(def
            .apply(&TVal::Int(150_050))
            .unwrap()
            .semantically_equal(&TVal::Decimal(Decimal::parse("1500.50").unwrap())));
        // Money helpers: exponents, unknown currency, fractional minor.
        assert_eq!(
            money_minor_to_major(150_050, "EGP").unwrap().to_string(),
            "1500.50"
        );
        assert_eq!(money_minor_to_major(500, "JPY").unwrap().to_string(), "500");
        assert_eq!(
            money_major_to_minor_exact(Decimal::parse("1.234").unwrap(), "KWD").unwrap(),
            1234
        );
        assert!(money_major_to_minor_exact(Decimal::parse("1.001").unwrap(), "EGP").is_err());
        assert_eq!(
            money_minor_to_major(1, "XXX").unwrap_err().code,
            ErrorCode::UnknownUnitOrCurrency
        );
    }

    #[test]
    fn unit_conversions_exact_rational() {
        assert_eq!(
            convert_unit(Rational::from_int(1), "m", "cm").unwrap(),
            Rational::from_int(100)
        );
        assert_eq!(
            convert_unit(Rational::from_int(2500), "g", "kg").unwrap(),
            Rational::new(5, 2).unwrap()
        );
        // -40 is the crossover; 100C = 212F; round-trip exact even for
        // values whose decimal expansion does not terminate.
        let f = convert_unit(Rational::from_int(-40), "C", "F").unwrap();
        assert_eq!(f, Rational::from_int(-40));
        let c = convert_unit(Rational::from_int(100), "F", "C").unwrap();
        assert_eq!(convert_unit(c, "C", "F").unwrap(), Rational::from_int(100));
        // Phase A semantic types: exact length/weight/duration, affine
        // temperature with exact rational round-trip.
        assert_eq!(
            length_convert(Decimal::parse("1.5").unwrap(), "m", "cm").unwrap(),
            Rational::from_int(150)
        );
        assert_eq!(
            weight_convert(Decimal::parse("1").unwrap(), "lb", "kg")
                .unwrap()
                .to_decimal(8)
                .unwrap(),
            Decimal::parse("0.45359237").unwrap()
        );
        assert_eq!(
            duration_convert(Decimal::parse("90").unwrap(), "min", "h").unwrap(),
            Rational::new(3, 2).unwrap()
        );
        assert_eq!(
            temperature_convert(Decimal::parse("37").unwrap(), "C", "F")
                .unwrap()
                .to_decimal(4)
                .unwrap(),
            Decimal::parse("98.6").unwrap()
        );
        assert!(length_convert(Decimal::parse("1").unwrap(), "kg", "g").is_err());
        assert_eq!(
            convert_unit(Rational::from_int(1), "m", "kg")
                .unwrap_err()
                .code,
            ErrorCode::InvalidValue
        );
        assert_eq!(
            convert_unit(Rational::from_int(1), "furlong", "m")
                .unwrap_err()
                .code,
            ErrorCode::UnknownUnitOrCurrency
        );
        // Expression form.
        let v = eval_src(
            "convert_unit(height_m, 'm', 'cm')",
            vec![("height_m", TVal::Decimal(Decimal::parse("1.75").unwrap()))],
        )
        .unwrap();
        assert_eq!(
            v,
            TVal::Quantity {
                amount: Rational::from_int(175),
                unit: "cm".into()
            }
        );
    }

    #[test]
    fn expression_runtime_features_and_null_handling() {
        assert_eq!(
            eval_src(
                "concat(first_name, ' ', last_name)",
                vec![
                    ("first_name", TVal::Text("Ibrahim".into())),
                    ("last_name", TVal::Text("Mohamed".into()))
                ]
            )
            .unwrap(),
            TVal::Text("Ibrahim Mohamed".into())
        );
        assert_eq!(
            eval_src(
                "split_first(full_name, ' ')",
                vec![("full_name", TVal::Text("Ibrahim Mohamed".into()))]
            )
            .unwrap(),
            TVal::Text("Ibrahim".into())
        );
        assert_eq!(
            eval_src(
                "substring(code, 2, 3)",
                vec![("code", TVal::Text("ABCDE".into()))]
            )
            .unwrap(),
            TVal::Text("BCD".into())
        );
        assert_eq!(
            eval_src(
                "coalesce(nickname, name, 'unknown')",
                vec![
                    ("nickname", TVal::Null),
                    ("name", TVal::Text("Sara".into()))
                ]
            )
            .unwrap(),
            TVal::Text("Sara".into())
        );
        assert_eq!(
            eval_src(
                "case when score >= 50 then 'pass' else 'fail' end",
                vec![("score", TVal::Int(80))]
            )
            .unwrap(),
            TVal::Text("pass".into())
        );
        assert_eq!(
            eval_src(
                "case when score >= 50 then 'pass' end",
                vec![("score", TVal::Null)]
            )
            .unwrap(),
            TVal::Null
        );
        // Null propagation.
        assert_eq!(
            eval_src("price_cents / 100", vec![("price_cents", TVal::Null)]).unwrap(),
            TVal::Null
        );
        assert_eq!(
            eval_src(
                "concat(a, b)",
                vec![("a", TVal::Text("x".into())), ("b", TVal::Null)]
            )
            .unwrap(),
            TVal::Null
        );
        // Enum mapping, unmapped rejected.
        assert_eq!(
            eval_src(
                "enum_map(status, 'A->active', 'I->inactive')",
                vec![("status", TVal::Enum("A".into()))]
            )
            .unwrap(),
            TVal::Enum("active".into())
        );
        assert!(eval_src(
            "enum_map(status, 'A->active')",
            vec![("status", TVal::Enum("Z".into()))]
        )
        .is_err());
        // Exact decimal arithmetic, no float error.
        assert_eq!(
            eval_src("decimal(x) / 3", vec![("x", TVal::Int(1))])
                .unwrap_err()
                .code,
            ErrorCode::TransformOverflow,
            "1/3 is not an exact decimal: precision loss is an error, not silent"
        );
    }

    #[test]
    fn nondeterministic_and_unsupported_rejected_at_validation() {
        for src in [
            "now()",
            "random()",
            "price + random()",
            "env('HOME')",
            "gen_random_uuid()",
        ] {
            let def = TransformDef::new(
                "bad",
                repr("price", TType::Decimal),
                repr("price2", TType::Decimal),
                src,
                None,
            )
            .unwrap();
            assert_eq!(
                classify(&def, &[]).classification,
                Classification::NonDeterministic,
                "{src}"
            );
            assert_eq!(
                def.validate().unwrap_err().code,
                ErrorCode::NonDeterministicTransform
            );
            let mut graph = TransformGraph::new();
            assert!(graph.add_transform(def).is_err());
        }
        let def = TransformDef::new(
            "bad2",
            repr("price", TType::Decimal),
            repr("price2", TType::Decimal),
            "frobnicate(price)",
            None,
        )
        .unwrap();
        assert_eq!(
            classify(&def, &[]).classification,
            Classification::Unsupported
        );
    }

    #[test]
    fn lossy_detection_and_policy_enforcement() {
        // full_name -> first_name via split: classic lossy.
        let def = TransformDef::new(
            "first_name_of",
            repr("full_name", TType::Text),
            repr("first_name", TType::Text),
            "split_first(full_name, ' ')",
            Some("first_name"),
        )
        .unwrap();
        let report = classify(&def, &[]);
        assert_eq!(report.classification, Classification::Lossy);
        assert!(report.counterexample.is_some(), "concrete counterexample");

        // Concat names then split back is lossy too.
        let def2 = TransformDef::new(
            "join_names",
            repr("pair", TType::Text),
            repr("joined", TType::Text),
            "concat(pair, ' x')",
            Some("split_first(joined, ' ' )"),
        )
        .unwrap();
        assert_eq!(classify(&def2, &[]).classification, Classification::Lossy);

        // Policy: Block (default) refuses registration.
        let mut graph = TransformGraph::new();
        let err = graph.add_transform(def.clone()).unwrap_err();
        assert_eq!(err.code, ErrorCode::LossyTransform);
        // Explicit policy allows it and is recorded.
        let allowed = def.clone().with_lossy_policy(LossyPolicy::RetainOriginal);
        assert_eq!(graph.add_transform(allowed).unwrap(), Classification::Lossy);
        // ExplicitHandling without a note is refused.
        let mut graph2 = TransformGraph::new();
        assert!(graph2
            .add_transform(def.with_lossy_policy(LossyPolicy::ExplicitHandling("  ".into())))
            .is_err());
    }

    #[test]
    fn conditionally_lossless_and_overflow() {
        // decimal -> int exact: round-trips when integral, errors otherwise.
        let def = TransformDef::new(
            "dec_to_int",
            repr("amount", TType::Decimal),
            repr("amount_int", TType::Int),
            "to_int_exact(amount)",
            Some("decimal(amount_int)"),
        )
        .unwrap();
        let report = classify(&def, &[]);
        assert_eq!(
            report.classification,
            Classification::ConditionallyLossless,
            "note {}",
            report.note
        );
        // Overflow: checked i128 arithmetic errors instead of wrapping.
        let big = eval_src("x * x", vec![("x", TVal::Int(i128::MAX / 2))]);
        assert_eq!(big.unwrap_err().code, ErrorCode::TransformOverflow);
    }

    #[test]
    fn graph_pathfinding_safest_multihop_and_no_path() {
        let mut graph = TransformGraph::new();
        // cents -> decimal -> money(EGP); plus a direct lossy shortcut
        // cents -> money via truncating division, with explicit policy.
        graph
            .add_transform(
                TransformDef::new(
                    "cents_dec",
                    repr("price_cents", TType::Int),
                    repr("price_dec", TType::Decimal),
                    "decimal(price_cents) / 100",
                    Some("to_int_exact(price_dec * 100)"),
                )
                .unwrap(),
            )
            .unwrap();
        graph
            .add_transform(
                TransformDef::new(
                    "dec_money",
                    repr("price_dec", TType::Decimal),
                    repr("price_money", TType::Money("EGP".into())),
                    "to_money(price_dec, 'EGP')",
                    Some("money_amount(price_money)"),
                )
                .unwrap(),
            )
            .unwrap();
        graph
            .add_transform(
                TransformDef::new(
                    "cents_money_lossy",
                    repr("price_cents", TType::Int),
                    repr("price_money", TType::Money("EGP".into())),
                    "to_money(decimal(to_int_trunc(decimal(price_cents) / 100)), 'EGP')",
                    Some("money_minor(money_amount(price_money), 'EGP')"),
                )
                .unwrap()
                .with_lossy_policy(LossyPolicy::OldReadonly),
            )
            .unwrap();

        let path = graph.find_path("price_cents", "price_money").unwrap();
        assert_eq!(
            path.steps.len(),
            2,
            "safest path is the 2-hop one: {}",
            path.describe()
        );
        // decimal->money errors on fractional minor units instead of
        // rounding, so the path is conditionally lossless, still far
        // safer than the direct lossy shortcut.
        assert_eq!(path.classification, Classification::ConditionallyLossless);
        assert_eq!(
            path.apply(&TVal::Int(150_050)).unwrap(),
            TVal::Money(Money::new(150_050, "EGP").unwrap())
        );
        // Identity path.
        assert!(graph
            .find_path("price_cents", "price_cents")
            .unwrap()
            .steps
            .is_empty());
        // No path: clear error.
        graph
            .add_representation(repr("unreachable", TType::Text))
            .unwrap();
        let err = graph.find_path("price_cents", "unreachable").unwrap_err();
        assert_eq!(err.code, ErrorCode::TransformUnsupported);
        assert!(err.message.contains("no transformation path"));
    }

    #[test]
    fn rename_is_metadata_only() {
        let def = TransformDef::new(
            "rename",
            repr("name", TType::Text),
            repr("full_name", TType::Text),
            "name",
            Some("full_name"),
        )
        .unwrap();
        assert_eq!(
            classify(&def, &[]).classification,
            Classification::MetadataOnly
        );
    }
}
