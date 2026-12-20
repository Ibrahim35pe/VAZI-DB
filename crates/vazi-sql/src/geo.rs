//! SQL geospatial scalar functions (wave-2 workstream F).
//!
//! The engine already had a `GEO`/`GEO_POINT` column type, an embedded
//! radius search (`VaziDb::geo_near`, phase_d) and a persistent grid
//! index (`search_geo_index`, phase_f), but no way to use distance in
//! an ordinary SQL query — so geo could not participate in a unified
//! multi-model statement. This module adds that missing piece only:
//!
//! - `geo_point(lat, lon)` -> GEO value (range-validated)
//! - `geo_lat(point)` / `geo_lon(point)` -> DOUBLE
//! - `geo_distance_km(a, b)` or `geo_distance_km(lat1, lon1, lat2, lon2)`
//!   -> DOUBLE kilometres (haversine, mean Earth radius 6371.0088 km,
//!   the same formula as `phase_d::haversine_km`)
//! - `geo_within_km(point, center, radius_km)` or
//!   `geo_within_km(point, lat, lon, radius_km)` -> BOOLEAN
//! - `geo_in_bbox(point, min_lat, min_lon, max_lat, max_lon)` -> BOOLEAN
//!   (a box with `min_lon > max_lon` wraps across the antimeridian)
//!
//! A "point" argument may be a GEO value or the text form `'lat,lon'`
//! accepted on INSERT into a GEO column. NULL in -> NULL out. Invalid
//! coordinates are an error, never silently clamped. These are plain
//! scalar functions over the scan: they do not use the grid index
//! (that stays an embedded-API accelerator, `search_geo_index`), so
//! a geo predicate in SQL is exact but scan-priced unless another
//! predicate drives an index.

use vazi_core::{ErrorCode, Result, VaziError};
use vazi_types::{GeoPoint, Value};

/// Function names owned by this module (registered in
/// `advanced::eval_advanced_func`).
pub const GEO_FUNCTIONS: &[&str] = &[
    "geo_point",
    "geo_lat",
    "geo_lon",
    "geo_distance_km",
    "geo_distance",
    "geo_within_km",
    "geo_within",
    "geo_in_bbox",
];

fn type_err(msg: String) -> VaziError {
    VaziError::new(ErrorCode::TypeMismatch, msg)
}

fn as_f64(v: &Value, what: &str) -> Result<f64> {
    match v {
        Value::Float64(x) => Ok(*x),
        Value::Float32(x) => Ok(*x as f64),
        Value::Int64(x) => Ok(*x as f64),
        Value::Int32(x) => Ok(*x as f64),
        // SQL decimal literals (30.0444) arrive as Decimal.
        Value::Decimal(d) => Ok(d.scaled as f64 / 10f64.powi(d.scale as i32)),
        other => Err(type_err(format!("{what} must be numeric, got {other:?}"))),
    }
}

/// Coerce a value to a validated point: GEO value, or `'lat,lon'` text.
pub fn point_from_value(v: &Value) -> Result<GeoPoint> {
    match v {
        Value::Geo(p) => Ok(*p),
        Value::Text(s) => {
            let mut parts = s.splitn(2, ',');
            let lat: f64 = parts
                .next()
                .and_then(|x| x.trim().parse().ok())
                .ok_or_else(|| type_err(format!("geo text must be 'lat,lon', got {s:?}")))?;
            let lon: f64 = parts
                .next()
                .and_then(|x| x.trim().parse().ok())
                .ok_or_else(|| type_err(format!("geo text must be 'lat,lon', got {s:?}")))?;
            GeoPoint::new(lat, lon)
        }
        other => Err(type_err(format!(
            "expected a GEO point or 'lat,lon' text, got {other:?}"
        ))),
    }
}

/// Great-circle distance in kilometres (haversine). Identical formula
/// and radius to `phase_d::haversine_km` so SQL and the embedded
/// radius search agree bit-for-bit on the same inputs.
pub fn distance_km(a: GeoPoint, b: GeoPoint) -> f64 {
    crate::phase_d::haversine_km(a.lat, a.lon, b.lat, b.lon)
}

/// Bounding-box test. Latitude bounds must be ordered; longitude may
/// wrap (`min_lon > max_lon` means the box crosses ±180°).
pub fn in_bbox(p: GeoPoint, min_lat: f64, min_lon: f64, max_lat: f64, max_lon: f64) -> bool {
    if p.lat < min_lat || p.lat > max_lat {
        return false;
    }
    if min_lon <= max_lon {
        p.lon >= min_lon && p.lon <= max_lon
    } else {
        p.lon >= min_lon || p.lon <= max_lon
    }
}

/// Evaluate a geo scalar function over already-evaluated arguments.
/// Returns `None` for names this module does not own.
pub fn eval_geo_func(name: &str, vals: &[Value]) -> Option<Result<Value>> {
    if !GEO_FUNCTIONS.contains(&name) {
        return None;
    }
    Some(eval_geo(name, vals))
}

fn eval_geo(name: &str, vals: &[Value]) -> Result<Value> {
    if vals.contains(&Value::Null) {
        return Ok(Value::Null);
    }
    match name {
        "geo_point" => {
            if vals.len() != 2 {
                return Err(VaziError::invalid(
                    "geo_point(lat, lon) takes two arguments",
                ));
            }
            let lat = as_f64(&vals[0], "geo_point latitude")?;
            let lon = as_f64(&vals[1], "geo_point longitude")?;
            Ok(Value::Geo(GeoPoint::new(lat, lon)?))
        }
        "geo_lat" | "geo_lon" => {
            if vals.len() != 1 {
                return Err(VaziError::invalid(format!(
                    "{name}(point) takes one argument"
                )));
            }
            let p = point_from_value(&vals[0])?;
            Ok(Value::Float64(if name == "geo_lat" {
                p.lat
            } else {
                p.lon
            }))
        }
        "geo_distance_km" | "geo_distance" => {
            let (a, b) =
                match vals.len() {
                    2 => (point_from_value(&vals[0])?, point_from_value(&vals[1])?),
                    4 => (
                        GeoPoint::new(
                            as_f64(&vals[0], "latitude")?,
                            as_f64(&vals[1], "longitude")?,
                        )?,
                        GeoPoint::new(
                            as_f64(&vals[2], "latitude")?,
                            as_f64(&vals[3], "longitude")?,
                        )?,
                    ),
                    _ => return Err(VaziError::invalid(
                        "geo_distance_km(point, point) or geo_distance_km(lat1, lon1, lat2, lon2)",
                    )),
                };
            Ok(Value::Float64(distance_km(a, b)))
        }
        "geo_within_km" | "geo_within" => {
            let (point, center, radius) = match vals.len() {
                3 => (
                    point_from_value(&vals[0])?,
                    point_from_value(&vals[1])?,
                    as_f64(&vals[2], "radius_km")?,
                ),
                4 => (
                    point_from_value(&vals[0])?,
                    GeoPoint::new(
                        as_f64(&vals[1], "latitude")?,
                        as_f64(&vals[2], "longitude")?,
                    )?,
                    as_f64(&vals[3], "radius_km")?,
                ),
                _ => {
                    return Err(VaziError::invalid(
                        "geo_within_km(point, center, radius_km) or geo_within_km(point, lat, lon, radius_km)",
                    ))
                }
            };
            if radius < 0.0 || !radius.is_finite() {
                return Err(VaziError::invalid("geo radius_km must be finite and >= 0"));
            }
            Ok(Value::Bool(distance_km(point, center) <= radius))
        }
        "geo_in_bbox" => {
            if vals.len() != 5 {
                return Err(VaziError::invalid(
                    "geo_in_bbox(point, min_lat, min_lon, max_lat, max_lon)",
                ));
            }
            let p = point_from_value(&vals[0])?;
            let min_lat = as_f64(&vals[1], "min_lat")?;
            let min_lon = as_f64(&vals[2], "min_lon")?;
            let max_lat = as_f64(&vals[3], "max_lat")?;
            let max_lon = as_f64(&vals[4], "max_lon")?;
            if min_lat > max_lat {
                return Err(VaziError::invalid("geo_in_bbox min_lat must be <= max_lat"));
            }
            // Validate bound ranges via GeoPoint (lon wrap is expressed
            // by min_lon > max_lon, both still inside [-180, 180]).
            GeoPoint::new(min_lat, min_lon)?;
            GeoPoint::new(max_lat, max_lon)?;
            Ok(Value::Bool(in_bbox(p, min_lat, min_lon, max_lat, max_lon)))
        }
        _ => unreachable!("eval_geo called with unowned name {name}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cairo() -> GeoPoint {
        GeoPoint::new(30.0444, 31.2357).unwrap()
    }
    fn alexandria() -> GeoPoint {
        GeoPoint::new(31.2001, 29.9187).unwrap()
    }

    #[test]
    fn cairo_alexandria_distance_is_about_180km() {
        let d = distance_km(cairo(), alexandria());
        assert!((175.0..185.0).contains(&d), "distance {d}");
        assert_eq!(distance_km(cairo(), cairo()), 0.0);
        // Symmetric.
        assert!((distance_km(alexandria(), cairo()) - d).abs() < 1e-9);
    }

    #[test]
    fn bbox_and_antimeridian_wrap() {
        assert!(in_bbox(cairo(), 29.0, 30.0, 32.0, 33.0));
        assert!(!in_bbox(cairo(), 31.0, 30.0, 32.0, 33.0));
        let fiji = GeoPoint::new(-17.7, 178.0).unwrap();
        let samoa = GeoPoint::new(-13.8, -172.0).unwrap();
        // Box crossing the antimeridian: lon in [170, -170].
        assert!(in_bbox(fiji, -20.0, 170.0, -10.0, -170.0));
        assert!(in_bbox(samoa, -20.0, 170.0, -10.0, -170.0));
        assert!(!in_bbox(cairo(), -20.0, 170.0, -10.0, -170.0));
    }

    #[test]
    fn eval_nulls_errors_and_text_points() {
        assert_eq!(
            eval_geo_func("geo_distance_km", &[Value::Null, Value::Geo(cairo())])
                .unwrap()
                .unwrap(),
            Value::Null
        );
        assert!(
            eval_geo_func("geo_point", &[Value::Float64(91.0), Value::Float64(0.0)])
                .unwrap()
                .is_err()
        );
        let d = eval_geo_func(
            "geo_distance_km",
            &[
                Value::Text("30.0444,31.2357".into()),
                Value::Geo(alexandria()),
            ],
        )
        .unwrap()
        .unwrap();
        match d {
            Value::Float64(x) => assert!((175.0..185.0).contains(&x)),
            other => panic!("{other:?}"),
        }
        assert!(eval_geo_func("not_geo", &[]).is_none());
    }
}
