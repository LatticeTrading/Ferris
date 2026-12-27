//! Black-76 with the rate 0, and what is read from a chain with it.
//!
//! Volatilities are fractions here, 0.58 for 58%, and times are years of 365
//! days. Prices are dollars per coin.

use std::f64::consts::PI;

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Greeks {
    pub delta: Option<f64>,
    /// Change of delta for one dollar.
    pub gamma: Option<f64>,
    /// Dollars for one point of volatility.
    pub vega: Option<f64>,
    /// Dollars a day.
    pub theta: Option<f64>,
}

fn density(x: f64) -> f64 {
    (-x * x / 2.0).exp() / (2.0 * PI).sqrt()
}

/// The normal distribution to 15 digits, also far out: Hart's algorithm 5666 as
/// in G. West, "Better approximations to cumulative normal functions" (2005).
fn normal(x: f64) -> f64 {
    const TOP: [f64; 7] = [
        3.526_249_659_989_11e-2,
        0.700_383_064_443_688,
        6.373_962_203_531_65,
        33.912_866_078_383,
        112.079_291_497_871,
        221.213_596_169_931,
        220.206_867_912_376,
    ];
    const BOTTOM: [f64; 8] = [
        8.838_834_764_831_84e-2,
        1.755_667_163_182_64,
        16.064_177_579_207,
        86.780_732_202_946_1,
        296.564_248_779_674,
        637.333_633_378_831,
        793.826_512_519_948,
        440.413_735_824_752,
    ];
    let z = x.abs();
    let tail = if z < 7.071_067_811_865_47 {
        let polynomial = |terms: &[f64]| terms.iter().fold(0.0, |sum, term| sum * z + term);
        (-z * z / 2.0).exp() * polynomial(&TOP) / polynomial(&BOTTOM)
    } else {
        density(z) / (z + 1.0 / (z + 2.0 / (z + 3.0 / (z + 4.0 / (z + 0.65)))))
    };
    if x > 0.0 {
        1.0 - tail
    } else {
        tail
    }
}

/// `d1` for `spread`, the volatility times the root of the time.
fn d1(forward: f64, strike: f64, spread: f64) -> f64 {
    (forward / strike).ln() / spread + spread / 2.0
}

/// Delta of a call. A put's is this minus 1.
pub(super) fn call_delta(forward: f64, strike: f64, years: f64, volatility: f64) -> f64 {
    normal(d1(forward, strike, volatility * years.sqrt()))
}

pub(super) fn greeks(
    forward: f64,
    strike: f64,
    years: f64,
    volatility: f64,
    is_call: bool,
) -> Greeks {
    let root = years.sqrt();
    let d1 = d1(forward, strike, volatility * root);
    let delta = if is_call { normal(d1) } else { -normal(-d1) };
    let slope = density(d1);
    Greeks {
        delta: Some(delta),
        gamma: Some(slope / (forward * volatility * root)),
        vega: Some(forward * slope * root / 100.0),
        theta: Some(-forward * slope * volatility / (2.0 * root) / 365.0),
    }
}

/// The price of the call or the put, whichever is out of the money.
fn time_value(forward: f64, strike: f64, spread: f64) -> f64 {
    let d1 = d1(forward, strike, spread);
    let d2 = d1 - spread;
    if strike >= forward {
        forward * normal(d1) - strike * normal(d2)
    } else {
        strike * normal(-d2) - forward * normal(-d1)
    }
}

/// The volatility at which an option costs `price`. `None` where there is none:
/// at or below what exercising it would pay, and at or above what it can pay.
pub(super) fn implied_volatility(
    price: f64,
    forward: f64,
    strike: f64,
    years: f64,
    is_call: bool,
) -> Option<f64> {
    let intrinsic = if is_call {
        forward - strike
    } else {
        strike - forward
    };
    let wanted = price - intrinsic.max(0.0);
    if !(wanted > 0.0 && wanted < forward.min(strike)) {
        return None;
    }
    // Newton's steps on the logarithm, which is nearly straight where prices
    // are tiny. A step that leaves the bracket is replaced by its middle.
    let (mut low, mut high) = (0.0, 20.0);
    let mut spread = (2.0 * (forward / strike).ln().abs()).sqrt().max(0.01);
    for _ in 0..100 {
        let value = time_value(forward, strike, spread);
        if value < wanted {
            low = spread;
        } else {
            high = spread;
        }
        let slope = forward * density(d1(forward, strike, spread));
        let mut next = spread - (value / wanted).ln() * value / slope;
        if !(next > low && next < high) {
            next = (low + high) / 2.0;
        }
        let is_close = (next - spread).abs() <= 1e-10 * spread;
        spread = next;
        if is_close {
            break;
        }
    }
    Some(spread / years.sqrt())
}

/// `y` at `x`, on the straight line between the first two neighbours with `x`
/// between them.
fn between(points: impl Iterator<Item = (f64, f64)>, x: f64) -> Option<f64> {
    let mut before: Option<(f64, f64)> = None;
    for (right, y) in points {
        if right == x {
            return Some(y);
        }
        if let Some((left, was)) = before {
            if (left < x) != (right < x) {
                return Some(was + (y - was) * (x - left) / (right - left));
            }
        }
        before = Some((right, y));
    }
    None
}

#[derive(Debug, Default, PartialEq)]
pub(super) struct Smile {
    /// Volatility at the forward.
    pub atm: Option<f64>,
    /// Volatility of the call with a delta of 0.25.
    pub call25: Option<f64>,
    /// Volatility of the put with a delta of -0.25.
    pub put25: Option<f64>,
}

/// `points` are strikes, lowest first, with the volatility of the option that
/// is out of the money there. A value the strikes don't reach is `None`.
pub(super) fn smile(points: &[(f64, f64)], forward: f64, years: f64) -> Smile {
    let above = points.partition_point(|(strike, _)| *strike < forward);
    let delta = |(strike, volatility): &(f64, f64)| {
        (
            call_delta(forward, *strike, years, *volatility),
            *volatility,
        )
    };
    let log = |(strike, volatility): &(f64, f64)| ((strike / forward).ln(), *volatility);
    // From the forward outwards: far out, delta can turn back where volatility
    // climbs.
    let calls = &points[above.saturating_sub(1)..];
    let puts = &points[..(above + 1).min(points.len())];
    Smile {
        atm: between(points.iter().map(log), 0.0),
        call25: between(calls.iter().map(delta), 0.25),
        put25: between(puts.iter().rev().map(delta), 0.75),
    }
}

/// The strike at which all options of an expiry together pay the least, the
/// lowest if several do. `strikes` are strike, open calls and open puts. `None`
/// if nothing is open.
pub(super) fn max_pain(strikes: &[(f64, f64, f64)]) -> Option<f64> {
    if !strikes
        .iter()
        .any(|(_, calls, puts)| *calls > 0.0 || *puts > 0.0)
    {
        return None;
    }
    let payout = |at: f64| -> f64 {
        strikes
            .iter()
            .map(|(strike, calls, puts)| {
                calls * (at - strike).max(0.0) + puts * (strike - at).max(0.0)
            })
            .sum()
    };
    strikes
        .iter()
        .map(|(strike, ..)| (*strike, payout(*strike)))
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(strike, _)| strike)
}

pub(super) fn median(mut values: Vec<f64>) -> Option<f64> {
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    match values.len() {
        0 => None,
        n if n % 2 == 1 => Some(values[middle]),
        _ => Some((values[middle - 1] + values[middle]) / 2.0),
    }
}

/// `value` with so many significant digits.
pub(super) fn digits(value: f64, count: i32) -> f64 {
    if value == 0.0 {
        return 0.0;
    }
    let places = count - 1 - value.abs().log10().floor() as i32;
    if places >= 0 {
        let scale = 10f64.powi(places);
        (value * scale).round() / scale
    } else {
        let scale = 10f64.powi(-places);
        (value / scale).round() * scale
    }
}

/// `value` with so many decimals.
pub(super) fn decimals(value: f64, count: i32) -> f64 {
    let scale = 10f64.powi(count);
    // Adding zero takes the sign off a zero.
    (value * scale).round() / scale + 0.0
}
