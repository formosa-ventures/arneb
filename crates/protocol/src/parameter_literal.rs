//! SQL literals shared by pgwire and Flight SQL parameter binding.

/// A negative number goes in parentheses: inlined after a minus sign
/// (`5-$1` with `$1 = -1`) it would otherwise start a `--` comment and
/// drop the rest of the statement.
pub(crate) fn signed_literal(text: String) -> String {
    if text.starts_with('-') {
        format!("({text})")
    } else {
        text
    }
}

/// SQL exponent literals are doubles. Widen exactly before printing, then
/// restore the parameter's width in the bound expression.
pub(crate) fn float4_literal(value: f32) -> String {
    format!("CAST({} AS REAL)", float_literal(f64::from(value)))
}

/// Exponent notation forces a DOUBLE literal even for whole numbers,
/// avoiding integer overflow and preserving the sign of negative zero.
pub(crate) fn float_literal(value: f64) -> String {
    if value.is_nan() {
        "nan()".to_string()
    } else if value.is_infinite() {
        if value > 0.0 {
            "infinity()"
        } else {
            "(-infinity())"
        }
        .to_string()
    } else {
        signed_literal(format!("{value:e}"))
    }
}

/// `X'...'`, whatever the bytes are.
pub(crate) fn binary_literal(value: &[u8]) -> String {
    arneb_common::types::ScalarValue::Binary(value.to_vec()).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float_literals_preserve_width_and_negative_zero() {
        assert_eq!(float_literal(-2.5), "(-2.5e0)");
        assert_eq!(float_literal(-0.0), "(-0e0)");

        assert_eq!(float4_literal(-0.0), "CAST((-0e0) AS REAL)");
        assert_eq!(float4_literal(1.25), "CAST(1.25e0 AS REAL)");

        assert_eq!(float_literal(f64::NAN), "nan()");
        assert_eq!(float_literal(f64::INFINITY), "infinity()");
        assert_eq!(float_literal(f64::NEG_INFINITY), "(-infinity())");
    }
}
