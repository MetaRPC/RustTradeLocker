//! Exact decimals. Binary floating point never reaches the wire.

use rust_decimal::Decimal;

use super::error::{Error, Result};
use crate::proto::DecimalValue;

/// Exact decimal text for a request. Takes [`Decimal`] and integers.
///
/// ```
/// use metarpc_tradelocker::{dec, Decimal};
/// assert_eq!(dec(1000).value, "1000");
/// assert_eq!(dec(Decimal::new(110001, 5)).value, "1.10001");
/// ```
///
/// A float does not compile, because it cannot hold most prices exactly:
///
/// ```compile_fail,E0277
/// metarpc_tradelocker::dec(1.5);
/// ```
pub fn dec(value: impl Into<Decimal>) -> DecimalValue {
    DecimalValue {
        value: value.into().normalize().to_string(),
    }
}

/// The decimal of a reply. `None` means "not available", never zero.
///
/// A text that is no decimal, or that has more digits than [`Decimal`] can hold (28), is an error and never a rounded number.
/// The exact text is always in `value.value`.
pub fn to_decimal(value: &Option<DecimalValue>) -> Result<Option<Decimal>> {
    match value {
        None => Ok(None),
        Some(v) if v.value.is_empty() => Ok(None),
        Some(v) => {
            check(&v.value)?;
            match Decimal::from_str_exact(&v.value) {
                Ok(d) => Ok(Some(d)),
                Err(e) => Err(Error::InvalidArgument(format!(
                    "{:?} does not fit into a Decimal: {e}",
                    v.value
                ))),
            }
        }
    }
}

/// Refuses anything but plain decimal text such as `-12.5`: no exponent, no NaN, no infinity.
pub(crate) fn check(text: &str) -> Result<()> {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, "0"));
    let number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if number(whole) && number(fraction) {
        Ok(())
    } else {
        Err(Error::InvalidArgument(format!(
            "{text:?} is not a decimal number"
        )))
    }
}

/// Refuses a price or quantity that is no plain decimal or not above zero. A value left out is fine.
pub(crate) fn above_zero(name: &str, value: Option<&DecimalValue>) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    check(&value.value)?;
    let has_digit = value.value.bytes().any(|b| (b'1'..=b'9').contains(&b));
    if value.value.starts_with('-') || !has_digit {
        return Err(Error::InvalidArgument(format!("{name} must be above zero")));
    }
    Ok(())
}
