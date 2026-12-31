//! Reading BSON's `Decimal128`, an IEEE 754-2008 decimal in its binary
//! integer encoding.

/// The largest coefficient: 34 nines. The encoding has room for more, which
/// the standard reads as zero.
const MAX_COEFFICIENT: u128 = 10u128.pow(34) - 1;

/// `coefficient * 10^exponent`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Decimal {
    coefficient: i128,
    exponent: i32,
}

impl Decimal {
    /// `None` for NaN and the infinities.
    pub(crate) fn from_bson(value: bson::Decimal128) -> Option<Self> {
        let bits = u128::from_le_bytes(value.bytes());
        let negative = bits >> 127 == 1;
        // The combination field: 11110 is an infinity, 11111 NaN.
        if (bits >> 123) & 0b1111 == 0b1111 {
            return None;
        }
        let (exponent, coefficient) = if (bits >> 125) & 0b11 == 0b11 {
            // Always more than 34 digits.
            ((bits >> 111) & 0x3fff, 0)
        } else {
            ((bits >> 113) & 0x3fff, bits & ((1 << 113) - 1))
        };
        let coefficient = match coefficient {
            c if c > MAX_COEFFICIENT => 0,
            c => c as i128,
        };
        Some(Self {
            coefficient: if negative { -coefficient } else { coefficient },
            exponent: exponent as i32 - 6176,
        })
    }

    /// `(digits before the point, digits after it)` that hold the value as
    /// it is written: `1.50` has two after it.
    pub(crate) fn size(self) -> (u32, u32) {
        if self.coefficient == 0 {
            return (0, 0);
        }
        let digits = self.coefficient.unsigned_abs().ilog10() as i32 + 1;
        (
            (digits + self.exponent).max(0) as u32,
            (-self.exponent).max(0) as u32,
        )
    }

    /// The value times `10^scale`, if that is a whole number of at most
    /// `precision` digits.
    pub(crate) fn unscaled(self, precision: u8, scale: u8) -> Option<i128> {
        if self.coefficient == 0 {
            return Some(0);
        }
        let shift = self.exponent + i32::from(scale);
        let power = 10i128.checked_pow(shift.unsigned_abs())?;
        let value = if shift >= 0 {
            self.coefficient.checked_mul(power)?
        } else if self.coefficient % power == 0 {
            self.coefficient / power
        } else {
            return None;
        };
        (value.unsigned_abs() < 10u128.pow(precision.into())).then_some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Option<Decimal> {
        Decimal::from_bson(text.parse().unwrap())
    }

    #[test]
    fn values() {
        for (text, scale, wanted) in [
            ("1.50", 2, Some(150)),
            ("-1.50", 1, Some(-15)),
            ("1.55", 1, None),
            ("0", 0, Some(0)),
            ("-0E-6176", 0, Some(0)),
            ("0E+6111", 3, Some(0)),
            ("12E+3", 1, Some(120_000)),
            ("1E+37", 0, Some(10i128.pow(37))),
            ("1E+38", 0, None),
            ("1E+6144", 0, None),
            ("1E-6176", 10, None),
            (
                "9999999999999999999999999999999999",
                0,
                Some(MAX_COEFFICIENT as i128),
            ),
            (
                "-0.9999999999999999999999999999999999",
                34,
                Some(-(MAX_COEFFICIENT as i128)),
            ),
        ] {
            assert_eq!(
                decimal(text).unwrap().unscaled(38, scale),
                wanted,
                "{text} with scale {scale}"
            );
        }
        assert_eq!(decimal("100").unwrap().unscaled(2, 0), None);
        for text in ["NaN", "Infinity", "-Infinity"] {
            assert_eq!(decimal(text), None, "{text}");
        }
    }

    #[test]
    fn sizes() {
        for (text, wanted) in [
            ("1.50", (1, 2)),
            ("0.001", (0, 3)),
            ("12E+3", (5, 0)),
            ("0.00", (0, 0)),
            ("-123.4", (3, 1)),
        ] {
            assert_eq!(decimal(text).unwrap().size(), wanted, "{text}");
        }
    }
}
