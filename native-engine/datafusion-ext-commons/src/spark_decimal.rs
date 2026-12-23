// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Decimal semantics helpers mirroring Spark's `org.apache.spark.sql.types.Decimal`.
//!
//! All helpers work on the *unscaled* `i128` representation used by arrow's
//! `Decimal128`, so they can be shared by native scalar functions, aggregate kernels and
//! scan adapters. Semantics are aligned with Spark 3.4.2:
//!
//! - `Decimal.changePrecision(precision, scale, roundMode)` (`Decimal.scala:361-446`)
//! - `Decimal./` = `BigDecimal.divide(divisor, 39, DOWN)` then `toPrecision(p, s, HALF_UP)`
//! - `DecimalType.bounded(p, s)` = `DecimalType(min(p, 38), min(s, 38))`

pub use bigdecimal::num_bigint;
use bigdecimal::num_bigint::BigInt;

/// `DecimalType.MAX_PRECISION`
pub const SPARK_MAX_PRECISION: u8 = 38;
/// `DecimalType.MAX_SCALE`
pub const SPARK_MAX_SCALE: i8 = 38;
/// `Decimal.MAX_LONG_DIGITS`
pub const SPARK_MAX_LONG_DIGITS: u8 = 18;
/// The number of fractional digits Spark's `Decimal./` keeps before the final rescale:
/// `DecimalType.MAX_SCALE + 1` (`Decimal.scala:498-500`).
pub const SPARK_DIVIDE_SCALE: i32 = SPARK_MAX_SCALE as i32 + 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecimalRoundingMode {
    HalfUp,
    HalfEven,
    Floor,
    Ceiling,
    Down,
}

/// `DecimalType.bounded(precision, scale)`.
pub fn bounded_decimal_type(precision: i32, scale: i32) -> (u8, i8) {
    (
        precision.min(SPARK_MAX_PRECISION as i32) as u8,
        scale.min(SPARK_MAX_SCALE as i32) as i8,
    )
}

/// `Sum`/`Average.sumDataType` result type for a decimal input of `(precision, scale)`:
/// `DecimalType.bounded(precision + 10, scale)`.
pub fn sum_type_of_decimal(precision: u8, scale: i8) -> (u8, i8) {
    bounded_decimal_type(precision as i32 + 10, scale as i32)
}

/// `Average.resultType` for a decimal input of `(precision, scale)`:
/// `DecimalType.bounded(precision + 4, scale + 4)`.
pub fn avg_result_type_of_decimal(precision: u8, scale: i8) -> (u8, i8) {
    bounded_decimal_type(precision as i32 + 4, scale as i32 + 4)
}

/// `10^min(precision, 38)` as `i128`.
///
/// Spark's precision overflow check is `|unscaled| >= 10^precision`; `10^38` still fits in
/// `i128` (`i128::MAX ≈ 1.70e38`), so this never overflows.
pub fn decimal_precision_bound(precision: u8) -> i128 {
    i128::pow(10, precision.min(SPARK_MAX_PRECISION) as u32)
}

/// Spark's precision check: `unscaled <= -p || unscaled >= p` with `p = 10^precision`.
pub fn decimal_fits_precision(unscaled: i128, precision: u8) -> bool {
    let bound = decimal_precision_bound(precision);
    unscaled > -bound && unscaled < bound
}

/// `BigInt` power of ten.
pub fn bigint_pow10(exponent: u32) -> BigInt {
    BigInt::from(10u8).pow(exponent)
}

/// Round `unscaled` from `from_scale` to `to_scale` using `mode`, keeping arbitrary precision.
pub fn rescale_bigint(
    unscaled: &BigInt,
    from_scale: i32,
    to_scale: i32,
    mode: DecimalRoundingMode,
) -> BigInt {
    use bigdecimal::num_bigint::Sign;

    if from_scale == to_scale {
        return unscaled.clone();
    }
    if to_scale < from_scale {
        let pow10 = bigint_pow10((from_scale - to_scale) as u32);
        let quotient = unscaled / &pow10;
        let remainder = unscaled % &pow10;
        if remainder == BigInt::from(0u8) {
            return quotient;
        }
        let negative = unscaled.sign() == Sign::Minus;
        let abs_remainder = if remainder.sign() == Sign::Minus {
            -remainder
        } else {
            remainder
        };
        let increment = match mode {
            DecimalRoundingMode::Down => false,
            DecimalRoundingMode::HalfUp => abs_remainder * BigInt::from(2u8) >= pow10,
            DecimalRoundingMode::HalfEven => {
                let doubled = abs_remainder * BigInt::from(2u8);
                doubled > pow10 || (doubled == pow10 && (&quotient % 2u8) != BigInt::from(0u8))
            }
            // FLOOR rounds towards -inf, CEILING towards +inf
            DecimalRoundingMode::Floor => negative,
            DecimalRoundingMode::Ceiling => !negative,
        };
        if increment {
            if negative { quotient - 1 } else { quotient + 1 }
        } else {
            quotient
        }
    } else {
        unscaled * bigint_pow10((to_scale - from_scale) as u32)
    }
}

/// Spark `Decimal.changePrecision(precision, scale, roundMode)` on an unscaled value.
///
/// Returns `None` when the rescaled value does not fit into `to_precision` digits (Spark returns
/// `false` from `changePrecision`, and callers decide between `null` and an exception).
pub fn change_precision(
    unscaled: i128,
    scale: i8,
    to_precision: u8,
    to_scale: i8,
    mode: DecimalRoundingMode,
) -> Option<i128> {
    if to_precision == 0 {
        return None;
    }
    let value = if to_scale == scale {
        unscaled
    } else if to_scale < scale {
        let diff = (scale as i32 - to_scale as i32) as u32;
        match 10i128.checked_pow(diff) {
            Some(pow10) => {
                let quotient = unscaled / pow10;
                let dropped = unscaled % pow10;
                // `pow10` is even for `diff >= 1`, so `pow10 / 2` is exact and this comparison
                // cannot overflow the way `abs(dropped) * 2` can.
                let half = pow10 / 2;
                let round_up = match mode {
                    DecimalRoundingMode::Down => false,
                    DecimalRoundingMode::HalfUp => dropped.abs() >= half,
                    DecimalRoundingMode::HalfEven => {
                        let dropped_abs = dropped.abs();
                        dropped_abs > half || (dropped_abs == half && (quotient & 1) != 0)
                    }
                    // handled below, they need the sign of the dropped digits
                    DecimalRoundingMode::Floor | DecimalRoundingMode::Ceiling => false,
                };
                let mut value = if round_up {
                    quotient + dropped.signum()
                } else {
                    quotient
                };
                match mode {
                    DecimalRoundingMode::Floor if dropped < 0 => value -= 1,
                    DecimalRoundingMode::Ceiling if dropped > 0 => value += 1,
                    _ => {}
                }
                value
            }
            // `diff` beyond the range of i128 (only reachable with scales that Spark rejects):
            // the value collapses to 0, or to +-1 for directed rounding modes.
            None => match mode {
                DecimalRoundingMode::Floor if unscaled < 0 => -1,
                DecimalRoundingMode::Ceiling if unscaled > 0 => 1,
                _ => 0,
            },
        }
    } else {
        let diff = (to_scale as i32 - scale as i32) as u32;
        unscaled.checked_mul(10i128.checked_pow(diff)?)?
    };
    decimal_fits_precision(value, to_precision).then_some(value)
}

/// Convenience wrapper for the most common HALF_UP rescale.
pub fn change_precision_half_up(
    unscaled: i128,
    scale: i8,
    to_precision: u8,
    to_scale: i8,
) -> Option<i128> {
    change_precision(
        unscaled,
        scale,
        to_precision,
        to_scale,
        DecimalRoundingMode::HalfUp,
    )
}

/// Spark `Decimal./` followed by `Decimal.toPrecision(target, HALF_UP)`.
///
/// `Decimal.scala:498-500` divides with `scale = MAX_SCALE + 1 = 39` and `RoundingMode.DOWN`
/// (i.e. truncation towards zero); `BinaryArithmetic` then rescales the result to the target
/// `(precision, scale)` with HALF_UP. Both steps are kept separate here to avoid double rounding.
///
/// Returns `None` on division by zero or when the result overflows the target precision.
pub fn divide_decimal_half_up(
    dividend_unscaled: i128,
    dividend_scale: i8,
    divisor_unscaled: i128,
    divisor_scale: i8,
    target_precision: u8,
    target_scale: i8,
) -> Option<i128> {
    let unscaled = divide_decimal_unscaled(
        dividend_unscaled,
        dividend_scale,
        divisor_unscaled,
        divisor_scale,
        SPARK_DIVIDE_SCALE,
    )?;
    decimal_from_unscaled_bigint(
        &unscaled,
        SPARK_DIVIDE_SCALE,
        target_precision,
        target_scale,
    )
}

/// Exact division truncated to `result_scale` fractional digits (`RoundingMode.DOWN`),
/// returned as a `BigInt` unscaled value at `result_scale`.
pub fn divide_decimal_unscaled(
    dividend_unscaled: i128,
    dividend_scale: i8,
    divisor_unscaled: i128,
    divisor_scale: i8,
    result_scale: i32,
) -> Option<BigInt> {
    if divisor_unscaled == 0 {
        return None;
    }
    // (a * 10^-s1) / (b * 10^-s2) = a * 10^(result_scale - s1 + s2) / b
    let exponent = result_scale - dividend_scale as i32 + divisor_scale as i32;
    let dividend = BigInt::from(dividend_unscaled);
    let numerator = if exponent >= 0 {
        dividend * bigint_pow10(exponent as u32)
    } else {
        dividend / bigint_pow10((-exponent) as u32)
    };
    // num_bigint's `Div` truncates towards zero, matching `BigDecimal`'s `RoundingMode.DOWN`.
    Some(numerator / BigInt::from(divisor_unscaled))
}

/// Spark non-ANSI decimal -> string: `Decimal.toString` == `BigDecimal.toString`.
///
/// `java.math.BigDecimal#toString` uses scientific notation when the adjusted exponent is below
/// -6 (`0.0000001` -> `1E-7`), while ANSI mode uses `toPlainString`. Trailing zeros implied by the
/// scale are preserved (`1.50`, `0.000`).
pub fn spark_decimal_to_string(unscaled: i128, scale: i8) -> String {
    let negative = unscaled < 0;
    // `unsigned_abs` avoids overflowing on `i128::MIN`
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if negative { "-" } else { "" };

    // Spark decimals reject negative scales by default; normalize defensively.
    if scale <= 0 {
        if scale == 0 {
            return format!("{sign}{digits}");
        }
        let normalized = unscaled.checked_mul(10i128.pow((-scale) as u32));
        return match normalized {
            Some(v) => format!("{sign}{}", v.unsigned_abs()),
            None => format!("{sign}{digits}E+{}", -scale),
        };
    }
    let scale = scale as usize;
    let num_digits = digits.len();
    // adjusted exponent of a non-zero BigDecimal: (digits - 1) - scale
    let adjusted_exponent = num_digits as i64 - 1 - scale as i64;
    if adjusted_exponent < -6 {
        // scientific notation: d.dddE<adjusted>
        let mut out = String::with_capacity(num_digits + 8);
        out.push_str(sign);
        out.push(digits.as_bytes()[0] as char);
        if num_digits > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('E');
        out.push_str(&adjusted_exponent.to_string());
        out
    } else {
        let mut out = String::with_capacity(num_digits + scale + 2);
        out.push_str(sign);
        if num_digits > scale {
            out.push_str(&digits[..num_digits - scale]);
            out.push('.');
            out.push_str(&digits[num_digits - scale..]);
        } else {
            out.push_str("0.");
            for _ in 0..(scale - num_digits) {
                out.push('0');
            }
            out.push_str(&digits);
        }
        out
    }
}

/// Rescale a `BigInt` unscaled value and narrow it into an `i128` decimal, checking precision.
pub fn decimal_from_unscaled_bigint(
    unscaled: &BigInt,
    from_scale: i32,
    target_precision: u8,
    target_scale: i8,
) -> Option<i128> {
    let rescaled = rescale_bigint(
        unscaled,
        from_scale,
        target_scale as i32,
        DecimalRoundingMode::HalfUp,
    );
    let bound = BigInt::from(decimal_precision_bound(target_precision));
    if rescaled <= -bound.clone() || rescaled >= bound {
        return None;
    }
    use bigdecimal::num_traits::ToPrimitive;
    rescaled.to_i128()
}

/// Rescale an `i128` unscaled value using arbitrary precision intermediates, then narrow it back
/// and check the target precision. Useful for Add/Sub/Remainder where the natural-scale
/// intermediate can exceed `i128` even though the final result is representable.
pub fn rescale_decimal_i128(
    unscaled: &BigInt,
    from_scale: i32,
    target_precision: u8,
    target_scale: i8,
) -> Option<i128> {
    decimal_from_unscaled_bigint(unscaled, from_scale, target_precision, target_scale)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bounded_types() {
        assert_eq!(bounded_decimal_type(10, 2), (10, 2));
        assert_eq!(bounded_decimal_type(48, 38), (38, 38));
        assert_eq!(sum_type_of_decimal(38, 18), (38, 18));
        assert_eq!(sum_type_of_decimal(10, 2), (20, 2));
        assert_eq!(avg_result_type_of_decimal(10, 2), (14, 6));
        assert_eq!(avg_result_type_of_decimal(38, 20), (38, 24));
        assert_eq!(avg_result_type_of_decimal(10, 36), (14, 38));
    }

    #[test]
    fn test_precision_bound() {
        assert_eq!(decimal_precision_bound(1), 10);
        assert_eq!(
            decimal_precision_bound(38),
            1_00000000000000000000000000000000000000
        );
        assert!(decimal_precision_bound(38) > 0);
        assert!(decimal_fits_precision(0, 1));
        assert!(decimal_fits_precision(9, 1));
        assert!(!decimal_fits_precision(10, 1));
        assert!(!decimal_fits_precision(-10, 1));
        assert!(decimal_fits_precision(-9, 1));
        // 1.4e38 > 10^38 but still smaller than i128::MAX: must be rejected for precision 38.
        assert!(!decimal_fits_precision(
            140000000000000000000000000000000000000,
            38
        ));
        assert!(decimal_fits_precision(
            99999999999999999999999999999999999999,
            38
        ));
    }

    #[test]
    fn test_change_precision_down_scale() {
        // (10,2) -> (5,0): HALF_UP
        assert_eq!(change_precision_half_up(12345, 2, 5, 0), Some(123));
        assert_eq!(change_precision_half_up(-12345, 2, 5, 0), Some(-123));
        assert_eq!(change_precision_half_up(12355, 2, 5, 0), Some(124));
        assert_eq!(change_precision_half_up(-12355, 2, 5, 0), Some(-124));
        // floor / ceiling are not truncation
        assert_eq!(
            change_precision(125, 2, 5, 0, DecimalRoundingMode::Floor),
            Some(1)
        );
        assert_eq!(
            change_precision(-125, 2, 5, 0, DecimalRoundingMode::Floor),
            Some(-2)
        );
        assert_eq!(
            change_precision(125, 2, 5, 0, DecimalRoundingMode::Ceiling),
            Some(2)
        );
        assert_eq!(
            change_precision(-125, 2, 5, 0, DecimalRoundingMode::Ceiling),
            Some(-1)
        );
        // half even: exactly .5 rounds to the even neighbour
        assert_eq!(
            change_precision(149, 2, 5, 0, DecimalRoundingMode::HalfEven),
            Some(1)
        );
        assert_eq!(
            change_precision(150, 2, 5, 0, DecimalRoundingMode::HalfEven),
            Some(2)
        );
        assert_eq!(
            change_precision(250, 2, 5, 0, DecimalRoundingMode::HalfEven),
            Some(2)
        );
        assert_eq!(
            change_precision(350, 2, 5, 0, DecimalRoundingMode::HalfEven),
            Some(4)
        );
        assert_eq!(
            change_precision(151, 2, 5, 0, DecimalRoundingMode::HalfEven),
            Some(2)
        );
    }

    #[test]
    fn test_change_precision_overflow() {
        // (38,18) -> (38,20): scaling up 1e20 overflows i128 and precision
        assert_eq!(change_precision_half_up(i128::MAX, 18, 38, 20), None);
        // (38,38) -> (38,0) with 0.999... must round up to 1 (abs*2 based comparison overflows)
        let value = 99999999999999999999999999999999999999i128; // 38 nines at scale 38
        assert_eq!(change_precision_half_up(value, 38, 38, 0), Some(1));
        let negative = -value;
        assert_eq!(change_precision_half_up(negative, 38, 38, 0), Some(-1));
        // 0.4999... at scale 38 rounds down to 0
        let value = 49999999999999999999999999999999999999i128;
        assert_eq!(change_precision_half_up(value, 38, 38, 0), Some(0));
    }

    #[test]
    fn test_divide_decimal() {
        // avg of decimal(10,6): 1.000001 / 3 with result (14,10) => 0.3333336667
        // 1.000001 -> unscaled 1000001 at scale 6
        let result = divide_decimal_half_up(1000001, 6, 3, 0, 14, 10).expect("expected a quotient");
        assert_eq!(result, 3333336667);
        // target scale 6 would give 0.333334
        let result = divide_decimal_half_up(1000001, 6, 3, 0, 14, 6).expect("expected a quotient");
        assert_eq!(result, 333334);
        // negative dividend truncates toward zero first, then rounds half up
        let result =
            divide_decimal_half_up(-1000001, 6, 3, 0, 14, 10).expect("expected a quotient");
        assert_eq!(result, -3333336667);
        // division by zero
        assert_eq!(divide_decimal_half_up(1, 0, 0, 0, 10, 0), None);
        // 39 fractional digits then HALF_UP: 1/3 at scale 38
        let result = divide_decimal_half_up(1, 0, 3, 0, 38, 38).expect("expected a quotient");
        assert_eq!(
            result,
            33333333333333333333333333333333333333i128 // 0.3333... (38 threes)
        );
        // 2/3 rounds up on the 38th digit
        let result = divide_decimal_half_up(2, 0, 3, 0, 38, 38).expect("expected a quotient");
        assert_eq!(result, 66666666666666666666666666666666666667i128);
    }

    #[test]
    fn test_decimal_to_string_matches_bigdecimal() {
        // `BigDecimal.toString` (Spark non-ANSI) semantics
        assert_eq!(spark_decimal_to_string(0, 0), "0");
        assert_eq!(spark_decimal_to_string(150, 2), "1.50");
        assert_eq!(spark_decimal_to_string(-150, 2), "-1.50");
        assert_eq!(spark_decimal_to_string(1000, 3), "1.000");
        assert_eq!(spark_decimal_to_string(0, 3), "0.000");
        assert_eq!(spark_decimal_to_string(1, 6), "0.000001");
        // adjusted exponent < -6 switches to scientific notation
        assert_eq!(spark_decimal_to_string(1, 7), "1E-7");
        assert_eq!(spark_decimal_to_string(-1, 7), "-1E-7");
        assert_eq!(spark_decimal_to_string(15, 7), "0.0000015");
        assert_eq!(spark_decimal_to_string(15, 8), "1.5E-7");
        assert_eq!(spark_decimal_to_string(0, 7), "0E-7");
        assert_eq!(spark_decimal_to_string(123456789, 8), "1.23456789");
        assert_eq!(
            spark_decimal_to_string(9_999_999_999_999_999_999, 2),
            "99999999999999999.99"
        );
    }

    #[test]
    fn test_divide_decimal_large_scale() {
        // 10^38 - 1 at scale 0 divided by 1 stays representable
        let value = 99999999999999999999999999999999999999i128;
        assert_eq!(divide_decimal_half_up(value, 0, 1, 0, 38, 0), Some(value));
        // 10^38 at the 39-digit stage is rounded half-up and overflows precision 38
        assert_eq!(divide_decimal_half_up(value, 0, 1, 0, 38, 1), None);
    }
}
