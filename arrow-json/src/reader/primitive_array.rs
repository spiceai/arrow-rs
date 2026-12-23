// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::builder::PrimitiveBuilder;
use arrow_array::{ArrayRef, ArrowPrimitiveType};
use arrow_cast::parse::Parser;
use arrow_schema::{ArrowError, DataType};
use half::f16;
use num_traits::NumCast;

use crate::reader::tape::{Tape, TapeElement};
use crate::reader::{ArrayDecoder, DecoderContext};

/// A trait for JSON-specific primitive parsing logic
///
/// According to the specification unquoted fields should be parsed as a double-precision
/// floating point numbers, including scientific representation such as `2e3`
///
/// In practice, it is common to serialize numbers outside the range of an `f64` and expect
/// them to round-trip correctly. As such when parsing integers we first parse as the integer
/// and fallback to evaluating the decimal or scientific notation exactly if this fails, so
/// `2.0` and `2e3` are integers
///
/// A number with a fractional part is `None` for an integer, unless `truncate` is set, which
/// it is for the temporal types: they drop the part of a number below their unit
trait ParseJsonNumber: Sized {
    fn parse(s: &[u8], truncate: bool) -> Option<Self>;

    /// Convert a floating point value by the same rule
    fn from_f64(v: f64, truncate: bool) -> Option<Self>;
}

/// The part of `s` before the decimal point, if only zeros follow it
fn strip_zero_fraction(s: &[u8]) -> Option<&[u8]> {
    let zeros = s.iter().rev().take_while(|b| **b == b'0').count();
    s[..s.len() - zeros].strip_suffix(b".")
}

/// The value of the JSON number `s` if it is an integer, computed without going through a
/// floating point number, which would round an integer above 2^53
///
/// Returns `None` for a number with a fractional part, or one that does not fit an `i128`
fn parse_exact_integer(s: &[u8]) -> Option<i128> {
    // The tape holds any run of number characters, so `-` or `0e+` can reach here
    lexical_core::parse::<f64>(s).ok()?;

    let (negative, s) = match s {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, s),
    };
    let (mantissa, exponent) = match s.iter().position(|b| matches!(b, b'e' | b'E')) {
        Some(idx) => (&s[..idx], Some(&s[idx + 1..])),
        None => (s, None),
    };
    let (whole, fraction) = match mantissa.iter().position(|b| *b == b'.') {
        Some(idx) => (&mantissa[..idx], &mantissa[idx + 1..]),
        None => (mantissa, &[][..]),
    };

    // The digits up to the last non-zero one, so that a trailing zero is never a fraction
    let mut value = 0_i128;
    let mut trailing_zeros = 0_u32;
    for digit in whole.iter().chain(fraction) {
        if !digit.is_ascii_digit() {
            return None;
        }
        if *digit == b'0' {
            trailing_zeros += 1;
            continue;
        }
        value = match value {
            0 => 0,
            v => v.checked_mul(10_i128.checked_pow(trailing_zeros + 1)?)?,
        };
        value = value.checked_add((digit - b'0').into())?;
        trailing_zeros = 0;
    }
    if value == 0 {
        return Some(0);
    }

    let exponent: i64 = match exponent {
        Some(e) => lexical_core::parse::<i32>(e).ok()?.into(),
        None => 0,
    };
    let scale = exponent + trailing_zeros as i64 - i64::try_from(fraction.len()).ok()?;
    let value = value.checked_mul(10_i128.checked_pow(u32::try_from(scale).ok()?)?)?;
    Some(if negative { -value } else { value })
}

macro_rules! primitive_parse {
    ($($t:ty),+) => {
        $(impl ParseJsonNumber for $t {
            fn parse(s: &[u8], truncate: bool) -> Option<Self> {
                if let Ok(v) = lexical_core::parse::<Self>(s) {
                    return Some(v);
                }
                // `2.0` is by far the most common spelling of an integer to get here
                let whole = strip_zero_fraction(s);
                if let Some(v) = whole.and_then(|w| lexical_core::parse::<Self>(w).ok()) {
                    return Some(v);
                }
                match parse_exact_integer(s) {
                    Some(v) => NumCast::from(v),
                    None if truncate => lexical_core::parse::<f64>(s).ok().and_then(NumCast::from),
                    None => None,
                }
            }

            fn from_f64(v: f64, truncate: bool) -> Option<Self> {
                if truncate || v.fract() == 0.0 {
                    NumCast::from(v)
                } else {
                    None
                }
            }
        })+
    };
}

primitive_parse!(i8, i16, i32, i64, u8, u16, u32, u64);

impl ParseJsonNumber for f16 {
    fn parse(s: &[u8], _truncate: bool) -> Option<Self> {
        lexical_core::parse::<f32>(s).ok().map(f16::from_f32)
    }

    fn from_f64(v: f64, _truncate: bool) -> Option<Self> {
        Some(f16::from_f64(v))
    }
}

impl ParseJsonNumber for f32 {
    fn parse(s: &[u8], _truncate: bool) -> Option<Self> {
        lexical_core::parse::<Self>(s).ok()
    }

    fn from_f64(v: f64, _truncate: bool) -> Option<Self> {
        NumCast::from(v)
    }
}

impl ParseJsonNumber for f64 {
    fn parse(s: &[u8], _truncate: bool) -> Option<Self> {
        lexical_core::parse::<Self>(s).ok()
    }

    fn from_f64(v: f64, _truncate: bool) -> Option<Self> {
        Some(v)
    }
}

pub struct PrimitiveArrayDecoder<P: ArrowPrimitiveType> {
    data_type: DataType,
    ignore_type_conflicts: bool,
    // Invariant and Send
    phantom: PhantomData<fn(P) -> P>,
}

impl<P: ArrowPrimitiveType> PrimitiveArrayDecoder<P> {
    pub fn new(ctx: &DecoderContext, data_type: &DataType) -> Self {
        Self {
            data_type: data_type.clone(),
            ignore_type_conflicts: ctx.ignore_type_conflicts(),
            phantom: Default::default(),
        }
    }
}

impl<P> ArrayDecoder for PrimitiveArrayDecoder<P>
where
    P: ArrowPrimitiveType + Parser,
    P::Native: ParseJsonNumber + NumCast,
{
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let mut builder =
            PrimitiveBuilder::<P>::with_capacity(pos.len()).with_data_type(self.data_type.clone());
        let d = &self.data_type;
        let truncate = d.is_temporal();

        for p in pos {
            let value = match tape.get(*p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    P::parse(s).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse \"{s}\" as {d}",))
                    })
                }
                TapeElement::Number(idx) => {
                    let s = tape.get_string(idx);
                    ParseJsonNumber::parse(s.as_bytes(), truncate).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse {s} as {d}",))
                    })
                }
                TapeElement::F32(v) => {
                    let v = f32::from_bits(v);
                    ParseJsonNumber::from_f64(v.into(), truncate).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse {v} as {d}",))
                    })
                }
                TapeElement::I32(v) => NumCast::from(v)
                    .ok_or_else(|| ArrowError::JsonError(format!("failed to parse {v} as {d}",))),
                TapeElement::F64(high) => match tape.get(p + 1) {
                    TapeElement::F32(low) => {
                        let v = f64::from_bits(((high as u64) << 32) | low as u64);
                        ParseJsonNumber::from_f64(v, truncate).ok_or_else(|| {
                            ArrowError::JsonError(format!("failed to parse {v} as {d}",))
                        })
                    }
                    _ => unreachable!(),
                },
                TapeElement::I64(high) => match tape.get(p + 1) {
                    TapeElement::I32(low) => {
                        let v = ((high as i64) << 32) | (low as u32) as i64;
                        NumCast::from(v).ok_or_else(|| {
                            ArrowError::JsonError(format!("failed to parse {v} as {d}",))
                        })
                    }
                    _ => unreachable!(),
                },
                _ => Err(tape.error(*p, "primitive")),
            };

            match value {
                Ok(value) => builder.append_value(value),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }

        Ok(Arc::new(builder.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_integer_accepts_only_integers() {
        for (s, expected) in [
            ("0", Some(0)),
            ("-0.0", Some(0)),
            ("0e999999", Some(0)),
            ("2.0", Some(2)),
            ("-2.0", Some(-2)),
            ("100", Some(100)),
            ("10.50e1", Some(105)),
            ("2e3", Some(2_000)),
            ("2E+3", Some(2_000)),
            ("1.25e2", Some(125)),
            ("1200e-2", Some(12)),
            ("9007199254740993.0", Some(9_007_199_254_740_993)),
            ("9223372036854775807.000", Some(i64::MAX as i128)),
            ("", None),
            ("-", None),
            ("0e+", None),
            ("0.0.0", None),
            ("2.5", None),
            ("-0.5", None),
            ("1.25e1", None),
            ("120e-2", None),
            ("1e-1", None),
            ("1e400", None),
            ("1e99999999999", None),
        ] {
            assert_eq!(parse_exact_integer(s.as_bytes()), expected, "{s}");
        }
    }
}
