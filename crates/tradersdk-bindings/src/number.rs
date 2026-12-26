//! Decimals as parameters: text, or a number of a language without decimals.

use rust_decimal::Decimal;
use serde::de::{self, Deserializer, Visitor};
use std::fmt;

/// Digits that a 64-bit float holds without an error of its own.
const FLOAT_DIGITS: usize = 15;

/// Read a number such as 1.5e-7. Unlike `Decimal::from_scientific` it refuses a
/// number with too many digits instead of rounding it.
fn scientific(digits: &str, exponent: &str) -> Option<Decimal> {
    let mut number = Decimal::from_str_exact(digits).ok()?.normalize();
    let exponent: i32 = exponent.parse().ok()?;
    if number.is_zero() {
        return Some(Decimal::ZERO);
    }
    let scale = i64::from(number.scale()) - i64::from(exponent);
    number.set_scale(scale.max(0).try_into().ok()?).ok()?;
    for _ in scale..0 {
        number = number.checked_mul(Decimal::TEN)?;
    }
    Some(number)
}

struct Number;

impl Visitor<'_> for Number {
    type Value = Decimal;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a decimal number as text")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Decimal, E> {
        let read = match text.split_once(['e', 'E']) {
            Some((digits, exponent)) => scientific(digits, exponent),
            None => Decimal::from_str_exact(text).ok(),
        };
        read.ok_or_else(|| E::custom(format!("`{text}` is not a decimal number")))
    }

    fn visit_u64<E: de::Error>(self, number: u64) -> Result<Decimal, E> {
        Ok(number.into())
    }

    fn visit_i64<E: de::Error>(self, number: i64) -> Result<Decimal, E> {
        Ok(number.into())
    }

    /// 0.1 + 0.2 is 0.30000000000000004 as a float, and 0.3 is what was meant.
    fn visit_f64<E: de::Error>(self, number: f64) -> Result<Decimal, E> {
        Decimal::from_scientific(&format!("{number:.*e}", FLOAT_DIGITS - 1))
            .map(|decimal| decimal.normalize())
            .map_err(|_| E::custom(format!("{number} is out of range")))
    }
}

/// A required decimal.
pub fn required<'de, D: Deserializer<'de>>(from: D) -> Result<Decimal, D::Error> {
    from.deserialize_any(Number)
}

/// A decimal that may be absent or null.
pub fn optional<'de, D: Deserializer<'de>>(from: D) -> Result<Option<Decimal>, D::Error> {
    struct Maybe;
    impl<'de> Visitor<'de> for Maybe {
        type Value = Option<Decimal>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            Number.expecting(f)
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(self, from: D) -> Result<Self::Value, D::Error> {
            required(from).map(Some)
        }
    }
    from.deserialize_option(Maybe)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct Sizes {
        #[serde(deserialize_with = "required")]
        size: Decimal,
        #[serde(default, deserialize_with = "optional")]
        other: Option<Decimal>,
    }

    fn size(json: &str) -> Result<String, String> {
        serde_json::from_str::<Sizes>(&format!(r#"{{"size": {json}}}"#))
            .map(|sizes| sizes.size.to_string())
            .map_err(|error| error.to_string())
    }

    #[test]
    fn text_keeps_every_digit() {
        assert_eq!(size(r#""0.10""#).unwrap(), "0.10");
        assert_eq!(
            size(r#""1234567890.123456789012345678""#).unwrap(),
            "1234567890.123456789012345678"
        );
        // Python writes small decimals this way.
        assert_eq!(size(r#""1E-7""#).unwrap(), "0.0000001");
        assert_eq!(size(r#""1.50e+3""#).unwrap(), "1500");
        assert_eq!(size(r#""-12.5E1""#).unwrap(), "-125");
        assert_eq!(size(r#""0e99""#).unwrap(), "0");
    }

    #[test]
    fn a_number_means_what_was_typed() {
        assert_eq!(size("3").unwrap(), "3");
        assert_eq!(size("-3").unwrap(), "-3");
        assert_eq!(size("0.1").unwrap(), "0.1");
        assert_eq!(size("1e-7").unwrap(), "0.0000001");
        assert_eq!(size("0.30000000000000004").unwrap(), "0.3");
        assert_eq!(size("47000.5").unwrap(), "47000.5");
        assert_eq!(size("1e20").unwrap(), "100000000000000000000");
    }

    #[test]
    fn anything_else_is_an_error() {
        for wrong in [r#""""#, r#""a lot""#, r#""1,5""#, "true", "null", "1e40"] {
            assert!(size(wrong).is_err(), "{wrong}");
        }
        // More digits than a decimal has: refused, not rounded.
        for exponent in ["", "e1", "e-1"] {
            let long = format!(r#""0.{}{exponent}""#, "1".repeat(40));
            assert!(size(&long).is_err());
        }
        for wrong in [
            "0.10000000000000000000000000001e1",
            "1e29",
            "1e-29",
            "1e",
            "e5",
            "1e5.5",
            "1e2e3",
            "1e99999999999",
        ] {
            assert!(size(&format!("\"{wrong}\"")).is_err(), "{wrong}");
        }
    }

    #[test]
    fn an_optional_number_can_be_left_out() {
        let read = |json: &str| serde_json::from_str::<Sizes>(json).unwrap().other;
        assert_eq!(read(r#"{"size": 1}"#), None);
        assert_eq!(read(r#"{"size": 1, "other": null}"#), None);
        assert_eq!(
            read(r#"{"size": 1, "other": "2.5"}"#),
            Some(Decimal::new(25, 1))
        );
        assert_eq!(
            read(r#"{"size": 1, "other": 2.5}"#),
            Some(Decimal::new(25, 1))
        );
    }
}
