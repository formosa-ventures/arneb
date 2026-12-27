//! Exact PostgreSQL `NUMERIC` conversion for pgwire parameters and binary COPY.
//!
//! A pair `(value, scale)` represents `value * 10^(-scale)`. pgwire uses
//! [`parse_parameter`] for text and [`decode_parameter`] for binary input.
//! Both preserve the parameter's scale, including trailing fractional zeros.
//! The PostgreSQL connector uses [`decode_numeric`] to produce an unscaled
//! integer at the destination Arrow column's scale.
//!
//! Callers handle SQL NULL before decoding. `FLOAT4` and `FLOAT8` have separate
//! wire formats and follow the floating-point paths in each caller.
//!
//! ```
//! use arneb_common::pg_numeric::{decode_numeric, decode_parameter, parse_parameter};
//!
//! // 12.3400 has two base-10,000 digits (12 and 3400) and a wire scale of 4.
//! let bytes = [0, 2, 0, 0, 0, 0, 0, 4, 0, 12, 13, 72];
//! assert_eq!(parse_parameter("12.3400")?, (123400, 4));
//! assert_eq!(decode_parameter(&bytes)?, (123400, 4));
//! assert_eq!(decode_numeric(&bytes, 8, 2)?, 1234);
//! assert!(decode_numeric(&bytes, 8, 1).is_err());
//! # Ok::<(), arneb_common::pg_numeric::NumericError>(())
//! ```

/// A PostgreSQL NUMERIC that cannot be read exactly into Decimal128.
#[derive(Debug, thiserror::Error)]
pub enum NumericError {
    /// The text or binary representation is invalid.
    #[error("{0}")]
    Invalid(&'static str),
    /// The requested precision or scale would lose information.
    #[error("{0}")]
    OutOfRange(String),
    /// Decimal128 cannot represent NaN or infinity.
    #[error("numeric {0} cannot be represented as DECIMAL")]
    NonFinite(&'static str),
}

/// Decode a bound value at its wire scale, preserving trailing fractional zeros.
///
/// Returns the unscaled integer and scale. Both precision and scale are
/// limited to 38 digits, even when reducing the scale would be lossless.
pub fn decode_parameter(v: &[u8]) -> Result<(i128, i8), NumericError> {
    decode(v, 38, None)
}

/// Decode a binary COPY field into the unscaled integer for `DECIMAL(precision, scale)`.
///
/// Reducing the scale is allowed only when the discarded digits are zero.
/// A value that needs rounding or exceeds the column's precision returns
/// [`NumericError::OutOfRange`].
pub fn decode_numeric(v: &[u8], precision: u8, scale: i8) -> Result<i128, NumericError> {
    decode(v, precision, Some(scale)).map(|(value, _)| value)
}

fn decode(v: &[u8], precision: u8, target_scale: Option<i8>) -> Result<(i128, i8), NumericError> {
    use NumericError::{Invalid, NonFinite, OutOfRange};

    if v.len() < 8 {
        return Err(Invalid("truncated numeric"));
    }

    // The four big-endian 16-bit header fields precede the base-10,000
    // digits. The signed weight gives the exponent of the first digit.
    let ndigits = u16::from_be_bytes([v[0], v[1]]) as usize;
    let weight = i16::from_be_bytes([v[2], v[3]]) as i32;
    let sign = u16::from_be_bytes([v[4], v[5]]);
    let wire_scale = u16::from_be_bytes([v[6], v[7]]);

    if v.len() != 8 + 2 * ndigits {
        return Err(Invalid("invalid numeric length"));
    }

    // Only the low 14 bits of dscale are valid, even when COPY rescales.
    if wire_scale > 0x3fff {
        return Err(Invalid("invalid numeric scale"));
    }

    match sign {
        0x0000 | 0x4000 => {}
        0xC000 => return Err(NonFinite("NaN")),
        0xD000 | 0xF000 => return Err(NonFinite("infinity")),
        _ => return Err(Invalid("invalid numeric sign")),
    }

    // COPY supplies a destination scale. Bind preserves the transmitted scale.
    let scale = match target_scale {
        Some(scale) => scale,
        None if wire_scale <= 38 => wire_scale as i8,
        None => return Err(OutOfRange("numeric scale exceeds 38".into())),
    };

    if !(1..=38).contains(&precision) || scale > precision as i8 {
        return Err(OutOfRange(format!("invalid DECIMAL({precision},{scale})")));
    }

    let overflow = || {
        OutOfRange(format!(
            "numeric value does not fit DECIMAL({precision},{scale})"
        ))
    };

    let mut acc: i128 = 0;

    for i in 0..ndigits {
        let digit = u16::from_be_bytes([v[8 + 2 * i], v[9 + 2 * i]]) as i128;

        if digit >= 10_000 {
            return Err(Invalid("invalid numeric digit"));
        }

        if digit == 0 {
            continue;
        }

        // This base-10000 digit is worth digit × 10^(4·(weight−i)); at the
        // target scale, × 10^exp with exp = 4·(weight−i) + scale.
        let exp = 4 * (weight - i as i32) + scale as i32;
        let term = if exp >= 0 {
            let factor = 10i128.checked_pow(exp as u32).ok_or_else(overflow)?;
            digit.checked_mul(factor).ok_or_else(overflow)?
        } else {
            let divisor = 10i128.pow((-exp).min(4) as u32);

            if (-exp) >= 4 || digit % divisor != 0 {
                return Err(OutOfRange(format!(
                    "numeric value has more than {scale} fractional digits; \
                     it cannot be read as DECIMAL({precision},{scale}) without rounding"
                )));
            }
            digit / divisor
        };
        acc = acc.checked_add(term).ok_or_else(overflow)?;
    }

    if acc >= 10i128.pow(precision as u32) {
        return Err(overflow());
    }

    Ok((if sign == 0x4000 { -acc } else { acc }, scale))
}

/// Parse a finite decimal parameter without rounding through a floating-point
/// value. The exponent moves the decimal point, preserving the resulting scale.
///
/// Accepts an optional sign, a decimal point and an optional `e` or `E`
/// exponent. For example, `1.20e-2` returns `(120, 4)`, representing `0.0120`.
/// A positive exponent that moves the point past the last digit produces
/// an integer with scale zero.
pub fn parse_parameter(text: &str) -> Result<(i128, i8), NumericError> {
    let invalid = || NumericError::Invalid("invalid input syntax for type numeric");
    let overflow = || NumericError::OutOfRange("numeric value exceeds Decimal128".into());

    let text = text.trim();
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);

    if unsigned.eq_ignore_ascii_case("nan") {
        return Err(NumericError::NonFinite("NaN"));
    }

    if unsigned.eq_ignore_ascii_case("inf") || unsigned.eq_ignore_ascii_case("infinity") {
        return Err(NumericError::NonFinite("infinity"));
    }

    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (
            m,
            e.parse::<i32>().map_err(|err| match err.kind() {
                std::num::IntErrorKind::NegOverflow | std::num::IntErrorKind::PosOverflow => {
                    overflow()
                }
                _ => invalid(),
            })?,
        ),
        None => (unsigned, 0),
    };

    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));

    if whole.is_empty() && fraction.is_empty() {
        return Err(invalid());
    }

    let mut value = 0i128;

    for digit in whole.bytes().chain(fraction.bytes()) {
        if !digit.is_ascii_digit() {
            return Err(invalid());
        }

        value = value
            .checked_mul(10)
            .and_then(|n| n.checked_add(i128::from(digit - b'0')))
            .ok_or_else(overflow)?;
    }

    let scale = fraction.len() as i64 - i64::from(exponent);

    if scale < 0 && value != 0 {
        let factor = 10i128.checked_pow((-scale) as u32).ok_or_else(overflow)?;
        value = value.checked_mul(factor).ok_or_else(overflow)?;
    }

    if scale > 38 || value >= 10i128.pow(38) {
        return Err(overflow());
    }

    Ok((
        if text.starts_with('-') { -value } else { value },
        scale.max(0) as i8,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_parameters_keep_precision_and_scale() {
        for (text, expected) in [
            (" -001.2300 ", (-12300, 4)),
            ("+.5", (5, 1)),
            ("1.2e3", (1200, 0)),
            ("1.20E-2", (120, 4)),
            ("1e-38", (1, 38)),
            (
                "99999999999999999999999999999999999999",
                (10i128.pow(38) - 1, 0),
            ),
        ] {
            assert_eq!(parse_parameter(text).unwrap(), expected, "{text}");
        }

        for text in ["", ".", "1.2.3", "123x", "--4", "1e", "1e2e3"] {
            assert!(
                matches!(parse_parameter(text), Err(NumericError::Invalid(_))),
                "{text}"
            );
        }

        for text in ["1e38", "1e-39", "1e99999999999", "1e-2147483648"] {
            assert!(
                matches!(parse_parameter(text), Err(NumericError::OutOfRange(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn binary_parameters_validate_the_header_before_applying_the_decimal_limit() {
        for scale in [0x4000u16, 0xffff] {
            let mut bytes = [0u8; 8];
            bytes[6..].copy_from_slice(&scale.to_be_bytes());

            assert!(matches!(
                decode_parameter(&bytes),
                Err(NumericError::Invalid(_))
            ));
            assert!(matches!(
                decode_numeric(&bytes, 8, 2),
                Err(NumericError::Invalid(_))
            ));
        }

        let bytes = [0, 0, 0, 0, 0, 0, 0, 39];

        assert!(matches!(
            decode_parameter(&bytes),
            Err(NumericError::OutOfRange(_))
        ));
        assert_eq!(decode_numeric(&bytes, 8, 2).unwrap(), 0);

        let negative = [0, 1, 255, 255, 64, 0, 0, 2, 1, 244];

        assert_eq!(decode_parameter(&negative).unwrap(), (-5, 2));
        assert_eq!(decode_numeric(&negative, 8, 4).unwrap(), -500);
    }
}
