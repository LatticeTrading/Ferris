//! One market, one field, one day: 1,440 values in about a kilobyte.
//!
//! A value keeps six significant digits. All of a day share one power of ten,
//! so that they are whole numbers; each is written as its difference to the
//! one before in a variable-length integer, and zstd takes what repeats. A
//! minute without a value is a zero byte.

use super::MINUTES;

/// Whole numbers over one power of ten, as described above.
const SCALED: u8 = 0;
/// Plain floats, for a day whose values are more than twelve powers of ten apart.
const PLAIN: u8 = 1;
const MAX_SPREAD: i32 = 12;
const ZSTD_LEVEL: i32 = 9;

pub(super) type Values = [f32; MINUTES];

pub(super) fn empty() -> Box<Values> {
    Box::new([f32::NAN; MINUTES])
}

/// `value` as a whole number of at most six digits times a power of ten,
/// without trailing zeros.
fn significant(value: f64) -> (i64, i32) {
    if value == 0.0 {
        return (0, 0);
    }
    let mut exponent = value.abs().log10().floor() as i32 - 5;
    let mut digits = scale(value, -exponent).round_ties_even() as i64;
    while digits != 0 && digits % 10 == 0 {
        digits /= 10;
        exponent += 1;
    }
    (digits, exponent)
}

fn scale(value: f64, exponent: i32) -> f64 {
    if exponent >= 0 {
        value * 10f64.powi(exponent)
    } else {
        value / 10f64.powi(-exponent)
    }
}

/// The number as it reads with six significant digits: 32-bit floats carry
/// about seven, and the rest is noise in an answer.
pub(super) fn six_digits(value: f64) -> f64 {
    if !value.is_finite() {
        return value;
    }
    let (digits, exponent) = significant(value);
    scale(digits as f64, exponent)
}

pub(super) struct Encoder {
    zstd: zstd::bulk::Compressor<'static>,
    plain: Vec<u8>,
}

impl Encoder {
    pub fn new() -> std::io::Result<Self> {
        Ok(Self {
            zstd: zstd::bulk::Compressor::new(ZSTD_LEVEL)?,
            plain: Vec::with_capacity(4 * MINUTES),
        })
    }

    /// `None` for a day without a single value: it gets no block.
    pub fn encode(&mut self, values: &Values) -> std::io::Result<Option<Vec<u8>>> {
        let digits = values.map(|value| (!value.is_nan()).then(|| significant(value.into())));
        if digits.iter().all(Option::is_none) {
            return Ok(None);
        }
        let exponents = || {
            digits
                .iter()
                .flatten()
                .filter(|(digits, _)| *digits != 0)
                .map(|(_, exponent)| *exponent)
        };
        let least = exponents().min().unwrap_or(0);
        self.plain.clear();
        if exponents().max().unwrap_or(0) - least > MAX_SPREAD {
            self.plain.push(PLAIN);
            for value in values {
                self.plain.extend_from_slice(&value.to_le_bytes());
            }
        } else {
            // f32 spans 1e-45 to 3e38, so the exponent fits a byte.
            self.plain.extend([SCALED, least as i8 as u8]);
            let mut before = 0;
            for entry in digits {
                let Some((digits, exponent)) = entry else {
                    self.plain.push(0);
                    continue;
                };
                let whole = if digits == 0 {
                    0
                } else {
                    digits * 10i64.pow((exponent - least) as u32)
                };
                let step = whole - before;
                before = whole;
                varint(&mut self.plain, ((step << 1) ^ (step >> 63)) as u64 + 1);
            }
        }
        self.zstd.compress(&self.plain).map(Some)
    }
}

fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

pub(super) fn decode(data: &[u8]) -> Result<Box<Values>, String> {
    // Ten bytes a varint is the most there can be.
    let plain = zstd::bulk::decompress(data, 2 + 10 * MINUTES).map_err(|e| e.to_string())?;
    let mut values = empty();
    match plain.split_first() {
        Some((&PLAIN, floats)) if floats.len() == 4 * MINUTES => {
            for (value, bytes) in values.iter_mut().zip(floats.chunks_exact(4)) {
                *value = f32::from_le_bytes(bytes.try_into().expect("four bytes"));
            }
        }
        Some((&SCALED, [exponent, steps @ ..])) => {
            let exponent = i32::from(*exponent as i8);
            let mut steps = steps.iter();
            let mut whole = 0i64;
            for value in values.iter_mut() {
                let mut number = 0u64;
                let mut shift = 0;
                loop {
                    let byte = *steps.next().ok_or("block ends early")?;
                    number |= u64::from(byte & 0x7f)
                        .checked_shl(shift)
                        .ok_or("block has an endless number")?;
                    shift += 7;
                    if byte & 0x80 == 0 {
                        break;
                    }
                }
                let Some(zigzag) = number.checked_sub(1) else {
                    continue;
                };
                whole = whole.wrapping_add((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64));
                *value = scale(whole as f64, exponent) as f32;
            }
        }
        _ => return Err("block has an unknown form".into()),
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(values: &Values) -> (Box<Values>, usize) {
        let data = Encoder::new().unwrap().encode(values).unwrap().unwrap();
        (decode(&data).unwrap(), data.len())
    }

    fn assert_six_digits(left: &Values, right: &Values) {
        for (minute, (left, right)) in left.iter().zip(right).enumerate() {
            assert_eq!(left.is_nan(), right.is_nan(), "minute {minute}");
            if !left.is_nan() {
                assert_eq!(format!("{left:.5e}"), format!("{right:.5e}"), "{minute}");
            }
        }
    }

    #[test]
    fn a_day_reads_back_to_six_digits_with_its_gaps() {
        let mut values = *empty();
        for (minute, value) in values.iter_mut().enumerate() {
            if minute % 5 != 3 && !(600..700).contains(&minute) {
                *value = (49_300.0 + (minute as f64 * 0.7).sin() * 913.37) as f32;
            }
        }
        let (read, size) = round_trip(&values);
        assert_six_digits(&values, &read);
        assert!(size < 4 * MINUTES, "{size}");
    }

    #[test]
    fn small_negative_zero_and_far_apart_values_survive() {
        let mut values = *empty();
        values[0] = -10.95;
        values[1] = 0.0;
        values[2] = 0.000_012_345_6;
        values[3] = 1_234_560_000.0;
        values[1439] = f32::MIN_POSITIVE;
        assert_six_digits(&values, &round_trip(&values).0);
        // Without the outlier the spread fits the scaled form.
        values[1439] = -999_999.0;
        values[3] = 999.999;
        assert_six_digits(&values, &round_trip(&values).0);
    }

    #[test]
    fn a_constant_day_is_tiny_and_an_empty_one_has_no_block() {
        assert!(round_trip(&[10.95; MINUTES]).1 < 40);
        assert!(round_trip(&[0.0; MINUTES]).0.iter().all(|v| *v == 0.0));
        assert_eq!(Encoder::new().unwrap().encode(&empty()).unwrap(), None);
    }

    #[test]
    fn a_damaged_block_is_an_error() {
        assert!(decode(b"not zstd").is_err());
        let short = zstd::bulk::compress(&[SCALED, 0, 1, 1], 1).unwrap();
        assert!(decode(&short).is_err());
    }

    #[test]
    fn answers_lose_the_noise_of_32_bits() {
        assert_eq!(six_digits(f64::from(0.000_003_762_f32)), 0.000_003_762);
        assert_eq!(six_digits(f64::from(49_327.5_f32)), 49_327.5);
        assert_eq!(six_digits(f64::from(-1.21_f32)), -1.21);
    }
}
