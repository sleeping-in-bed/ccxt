//! Fixed-point order inputs. Keep the original decimal coefficient through
//! divisibility, contract conversion and notional checks. There is no rounding.
use super::Reject;
use num_bigint::BigUint;
use num_traits::Zero;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::{cmp::Ordering, fmt, str::FromStr};

/// Non-negative decimal. The input bound limits untrusted exponent expansion.
/// Intermediate products are not constrained to the size of either input.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Decimal {
    coefficient: BigUint,
    scale: u32,
}

fn power(n: u32) -> BigUint {
    BigUint::from(10u8).pow(n)
}

impl Decimal {
    pub(super) fn zero(&self) -> bool {
        self.coefficient.is_zero()
    }
    pub(super) fn one(&self) -> bool {
        self.scale == 0 && self.coefficient == BigUint::from(1u8)
    }
    pub(super) fn integer(&self) -> bool {
        self.scale == 0
    }

    fn aligned(&self, other: &Self) -> (BigUint, BigUint) {
        let scale = self.scale.max(other.scale);
        (
            &self.coefficient * power(scale - self.scale),
            &other.coefficient * power(scale - other.scale),
        )
    }

    pub(super) fn times(&self, other: &Self) -> Self {
        Self::normalized(
            &self.coefficient * &other.coefficient,
            self.scale + other.scale,
        )
    }

    pub(super) fn units(&self, step: &Self) -> Result<Self, Reject> {
        if step.zero() {
            return Err(Reject::InvalidMarket);
        }
        let (a, b) = self.aligned(step);
        if !(&a % &b).is_zero() {
            return Err(Reject::OffStep);
        }
        Ok(Self {
            coefficient: a / b,
            scale: 0,
        })
    }

    fn normalized(mut coefficient: BigUint, mut scale: u32) -> Self {
        while scale > 0 && (&coefficient % 10u8).is_zero() {
            coefficient /= 10u8;
            scale -= 1;
        }
        Self { coefficient, scale }
    }

    /// Only for the existing f64 method ABI. This is never the signed value.
    pub(super) fn projection(&self) -> Result<f64, Reject> {
        let n = self
            .to_string()
            .parse::<f64>()
            .map_err(|_| Reject::PrecisionLoss)?;
        if n.is_finite() && n > 0.0 {
            Ok(n)
        } else {
            Err(Reject::PrecisionLoss)
        }
    }
}

impl FromStr for Decimal {
    type Err = Reject;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        const MAX: usize = 128;
        if s.is_empty() || s.len() > MAX {
            return Err(Reject::InvalidDecimal);
        }
        let (mantissa, exponent) = match s.split_once(['e', 'E']) {
            None => (s, 0),
            Some((m, exp)) => {
                let n = exp.parse::<i32>().map_err(|_| Reject::InvalidDecimal)?;
                if n.unsigned_abs() > MAX as u32 {
                    return Err(Reject::InvalidDecimal);
                }
                (m, n)
            }
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if whole.is_empty()
            || mantissa.ends_with('.')
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|c| c.is_ascii_digit())
        {
            return Err(Reject::InvalidDecimal);
        }
        let mut coefficient =
            BigUint::from_str(&format!("{whole}{fraction}")).map_err(|_| Reject::InvalidDecimal)?;
        let scale = fraction.len() as i32 - exponent;
        if scale > MAX as i32 || whole.len() as i32 - scale.min(0) > MAX as i32 {
            return Err(Reject::InvalidDecimal);
        }
        if scale < 0 {
            coefficient *= power((-scale) as u32);
        }
        Ok(Self::normalized(coefficient, scale.max(0) as u32))
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.integer() {
            return self.coefficient.fmt(f);
        }
        let digits = format!(
            "{:0>width$}",
            self.coefficient.to_string(),
            width = self.scale as usize + 1
        );
        let (a, b) = digits.split_at(digits.len() - self.scale as usize);
        write!(f, "{a}.{b}")
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        let (a, b) = self.aligned(other);
        a.cmp(&b)
    }
}

impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        let s = raw.get();
        let s = s
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(s);
        s.parse()
            .map_err(|_| serde::de::Error::custom("invalid exact decimal"))
    }
}
