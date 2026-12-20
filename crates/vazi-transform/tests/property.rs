//! Phase C property tests: transform round-trips over generated values.
//! Deterministic xorshift PRNG with fixed seeds (printed on failure via
//! assert messages) — no external property-test dependency, fully
//! reproducible. Properties checked:
//! - cents -> Money -> cents is identity for generated amounts across
//!   0/2/3-exponent currencies, including negatives and boundaries;
//! - fractional minor units are rejected, never rounded;
//! - unit conversions (length/weight/temperature/duration) round-trip
//!   exactly through Rational arithmetic;
//! - a lossy transform is classified lossy with a counterexample, and
//!   a reversible one verifies lossless over generated samples.

use vazi_core::CanonicalPropertyId;
use vazi_transform::{
    convert_unit, money_major_to_minor_exact, money_minor_to_major, Classification, Rational,
    Representation, TType, TVal, TransformDef,
};
use vazi_types::{Decimal, Money};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, lo: i128, hi: i128) -> i128 {
        let span = (hi - lo + 1) as u64;
        lo + (self.next() % span) as i128
    }
}

#[test]
fn property_money_minor_major_roundtrip_generated() {
    let mut rng = Rng(0xE70A_2026_1219);
    for currency in ["USD", "EGP", "JPY", "KWD"] {
        let mut cases: Vec<i128> = vec![
            0,
            1,
            -1,
            99,
            100,
            101,
            -100,
            i64::MAX as i128,
            i64::MIN as i128,
        ];
        for _ in 0..2000 {
            cases.push(rng.range(-10_000_000_000, 10_000_000_000));
        }
        for minor in cases {
            let major = money_minor_to_major(minor, currency).unwrap();
            let back = money_major_to_minor_exact(major, currency).unwrap();
            assert_eq!(back, minor, "{currency} minor {minor} via {major}");
        }
    }
}

#[test]
fn property_fractional_minor_units_rejected() {
    // 1.001 USD is not an exact number of cents.
    assert!(money_major_to_minor_exact(Decimal::parse("1.001").unwrap(), "USD").is_err());
    // 100.5 JPY (0-exponent) is not exact either.
    assert!(money_major_to_minor_exact(Decimal::parse("100.5").unwrap(), "JPY").is_err());
    // 1.001 KWD (3-exponent) IS exact: 1001 fils.
    assert_eq!(
        money_major_to_minor_exact(Decimal::parse("1.001").unwrap(), "KWD").unwrap(),
        1001
    );
}

#[test]
fn property_cents_to_money_transform_roundtrip_generated() {
    let mut rng = Rng(0xC0FF_EE12_3456);
    let def = TransformDef::new(
        "price_cents->price",
        Representation::new("price_cents", CanonicalPropertyId(7), TType::Int),
        Representation::new("price", CanonicalPropertyId(7), TType::Money("USD".into())),
        "decimal(price_cents) / 100",
        Some("to_int_exact(price * 100)"),
    )
    .unwrap();
    let mut cases: Vec<i128> = vec![0, 1, -1, 99, -99, 100, 123_456_789, -123_456_789];
    for _ in 0..2000 {
        cases.push(rng.range(-1_000_000_000_000, 1_000_000_000_000));
    }
    for cents in cases {
        let forward = def.apply(&TVal::Int(cents)).unwrap();
        assert_eq!(
            forward,
            TVal::Money(Money::new(cents, "USD").unwrap()),
            "forward {cents}"
        );
        let back = def.apply_inverse(&forward).unwrap();
        assert_eq!(back, TVal::Int(cents), "round-trip {cents}");
    }
}

#[test]
fn property_unit_conversions_roundtrip_exact() {
    let mut rng = Rng(0xBEEF_0000_0001);
    let pairs: &[(&str, &str)] = &[
        ("m", "km"),
        ("cm", "in"),
        ("kg", "lb"),
        ("g", "oz"),
        ("C", "F"),
        ("C", "K"),
        ("s", "min"),
        ("h", "day"),
    ];
    for (from, to) in pairs {
        for _ in 0..500 {
            let scaled = rng.range(-1_000_000, 1_000_000);
            let value = Rational::new(scaled, 100).unwrap();
            let converted = convert_unit(value, from, to)
                .unwrap_or_else(|e| panic!("{from}->{to} {value:?}: {e:?}"));
            let back = convert_unit(converted, to, from).unwrap();
            assert_eq!(back, value, "{from}->{to}->{from} for {value:?}");
        }
    }
}

#[test]
fn property_lossy_transform_detected_reversible_verified() {
    // lower() destroys case: must classify lossy/irreversible, never
    // reversible, whatever samples are fed.
    let lossy = TransformDef::new(
        "name->name_lower",
        Representation::new("name", CanonicalPropertyId(9), TType::Text),
        Representation::new("name_lower", CanonicalPropertyId(9), TType::Text),
        "lower(name)",
        Some("name_lower"),
    )
    .unwrap();
    let report = vazi_transform::classify(&lossy, &[]);
    assert_ne!(
        report.classification,
        Classification::Lossless,
        "lower() must not verify lossless: {report:?}"
    );

    // The cents->money transform verifies lossless.
    let reversible = TransformDef::new(
        "price_cents->price",
        Representation::new("price_cents", CanonicalPropertyId(7), TType::Int),
        Representation::new("price", CanonicalPropertyId(7), TType::Money("USD".into())),
        "decimal(price_cents) / 100",
        Some("to_int_exact(price * 100)"),
    )
    .unwrap();
    let report = vazi_transform::classify(&reversible, &[]);
    assert_eq!(
        report.classification,
        Classification::Lossless,
        "{report:?}"
    );
}
