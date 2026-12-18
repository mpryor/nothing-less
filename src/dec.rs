//! Python's `decimal.Decimal` for finite values: an exact coefficient and a
//! power-of-ten exponent, with arithmetic rounded to a context's precision
//! the way `_pydecimal` does it (`_fix`, `_normalize`, `_divide`,
//! `_rescale`).  Infinities and NaNs never reach nless's arithmetic
//! (`looks_numeric` turns them away), so they are not represented.
//!
//! The coefficient is a `u128` while it fits, so the common case (cells of
//! a few dozen digits) never allocates; past that it is a `BigUint`.

use std::cmp::Ordering;
use std::fmt;

use num_bigint::BigUint;
use num_integer::Integer;
use num_traits::{ToPrimitive, Zero};

/// Python's default context precision: what unary minus, `abs()` and
/// `normalize()` round to when nless gives them no context.
pub const DEFAULT_PREC: u32 = 28;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rounding {
    HalfEven,
    HalfUp,
}

#[derive(Clone, Debug)]
enum Coef {
    S(u128),
    B(BigUint),
}

fn pow10_u128(k: u32) -> Option<u128> {
    10u128.checked_pow(k)
}

fn pow10_big(k: u64) -> BigUint {
    BigUint::from(10u32).pow(k as u32)
}

impl Coef {
    fn from_big(b: BigUint) -> Coef {
        match b.to_u128() {
            Some(s) => Coef::S(s),
            None => Coef::B(b),
        }
    }

    fn big(&self) -> BigUint {
        match self {
            Coef::S(s) => BigUint::from(*s),
            Coef::B(b) => b.clone(),
        }
    }

    fn is_zero(&self) -> bool {
        matches!(self, Coef::S(0))
    }

    /// Decimal digits; zero has one.
    fn digits(&self) -> u64 {
        match self {
            Coef::S(0) => 1,
            Coef::S(s) => s.ilog10() as u64 + 1,
            Coef::B(b) => {
                // bits * log10(2) is within one of the answer
                let est = ((b.bits() - 1) as f64 * std::f64::consts::LOG10_2) as u64 + 1;
                if *b >= pow10_big(est) { est + 1 } else { est }
            }
        }
    }

    fn mul_pow10(&self, k: u64) -> Coef {
        if k == 0 {
            return self.clone();
        }
        if let Coef::S(s) = self {
            if let Some(p) = u32::try_from(k).ok().and_then(pow10_u128) {
                if let Some(v) = s.checked_mul(p) {
                    return Coef::S(v);
                }
            }
        }
        Coef::from_big(self.big() * pow10_big(k))
    }

    fn add(&self, o: &Coef) -> Coef {
        if let (Coef::S(a), Coef::S(b)) = (self, o) {
            if let Some(v) = a.checked_add(*b) {
                return Coef::S(v);
            }
        }
        Coef::from_big(self.big() + o.big())
    }

    /// `self - o`, with `self >= o`.
    fn sub(&self, o: &Coef) -> Coef {
        if let (Coef::S(a), Coef::S(b)) = (self, o) {
            return Coef::S(a - b);
        }
        Coef::from_big(self.big() - o.big())
    }

    fn mul(&self, o: &Coef) -> Coef {
        if let (Coef::S(a), Coef::S(b)) = (self, o) {
            if let Some(v) = a.checked_mul(*b) {
                return Coef::S(v);
            }
        }
        Coef::from_big(self.big() * o.big())
    }

    fn cmp(&self, o: &Coef) -> Ordering {
        match (self, o) {
            (Coef::S(a), Coef::S(b)) => a.cmp(b),
            (Coef::S(_), Coef::B(_)) => Ordering::Less,
            (Coef::B(_), Coef::S(_)) => Ordering::Greater,
            (Coef::B(a), Coef::B(b)) => a.cmp(b),
        }
    }

    fn is_odd(&self) -> bool {
        match self {
            Coef::S(s) => s & 1 == 1,
            Coef::B(b) => b.is_odd(),
        }
    }

    fn rem10(&self) -> u32 {
        match self {
            Coef::S(s) => (s % 10) as u32,
            Coef::B(b) => (b % 10u32).to_u32().unwrap(),
        }
    }

    fn div10(&self) -> Coef {
        match self {
            Coef::S(s) => Coef::S(s / 10),
            Coef::B(b) => Coef::from_big(b / 10u32),
        }
    }

    fn incr(&self) -> Coef {
        self.add(&Coef::S(1))
    }

    /// Drop the last `k` digits, rounding.  Returns the kept digits and
    /// whether anything nonzero was dropped.
    fn drop_digits(&self, k: u64, mode: Rounding) -> (Coef, bool) {
        if k == 0 {
            return (self.clone(), false);
        }
        let (q, cmp_half, inexact) = match (self, u32::try_from(k).ok().and_then(pow10_u128)) {
            (Coef::S(s), Some(p)) => {
                let (q, r) = (s / p, s % p);
                // r vs p/2, without losing the half: compare 2r with p
                (Coef::S(q), (r * 2).cmp(&p), r != 0)
            }
            _ => {
                let p = pow10_big(k);
                let (q, r) = self.big().div_rem(&p);
                let c = (&r * 2u32).cmp(&p);
                (Coef::from_big(q), c, !r.is_zero())
            }
        };
        let up = match cmp_half {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => mode == Rounding::HalfUp || q.is_odd(),
        };
        (if up { q.incr() } else { q }, inexact)
    }
}

impl fmt::Display for Coef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Coef::S(s) => write!(f, "{s}"),
            Coef::B(b) => write!(f, "{b}"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Dec {
    neg: bool,
    c: Coef,
    exp: i64,
}

impl Default for Dec {
    fn default() -> Self {
        Dec::zero()
    }
}

impl Dec {
    pub fn zero() -> Dec {
        Dec { neg: false, c: Coef::S(0), exp: 0 }
    }

    pub fn from_u64(n: u64) -> Dec {
        Dec { neg: false, c: Coef::S(n as u128), exp: 0 }
    }

    pub fn is_zero(&self) -> bool {
        self.c.is_zero()
    }

    pub fn is_negative(&self) -> bool {
        self.neg
    }

    /// `as_tuple().exponent`.
    pub fn exponent(&self) -> i64 {
        self.exp
    }

    /// `adjusted()`: the exponent of the most significant digit.
    pub fn adjusted(&self) -> i64 {
        self.exp + self.c.digits() as i64 - 1
    }

    /// `Decimal(text)` for finite numbers: optional sign, digits with an
    /// optional point, optional exponent.  Surrounding whitespace allowed.
    pub fn parse(text: &str) -> Option<Dec> {
        let t = text.trim();
        let (neg, t) = match t.as_bytes().first()? {
            b'-' => (true, &t[1..]),
            b'+' => (false, &t[1..]),
            _ => (false, t),
        };
        let (mant, e) = match t.find(['e', 'E']) {
            Some(i) => (&t[..i], Some(&t[i + 1..])),
            None => (t, None),
        };
        let (int, frac) = match mant.find('.') {
            Some(i) => (&mant[..i], &mant[i + 1..]),
            None => (mant, ""),
        };
        if int.is_empty() && frac.is_empty() {
            return None;
        }
        if !int.bytes().all(|b| b.is_ascii_digit()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut exp: i64 = match e {
            Some(e) => {
                let (en, ed) = match e.as_bytes().first()? {
                    b'-' => (true, &e[1..]),
                    b'+' => (false, &e[1..]),
                    _ => (false, e),
                };
                if ed.is_empty() || !ed.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                let v: i64 = ed.parse().unwrap_or(i64::MAX / 4).min(i64::MAX / 4);
                if en { -v } else { v }
            }
            None => 0,
        };
        exp -= frac.len() as i64;
        let int = int.trim_start_matches('0');
        let c = if int.len() + frac.len() <= 38 {
            // fits a u128: no allocation
            let mut v = 0u128;
            for b in int.bytes().chain(frac.bytes()) {
                v = v * 10 + (b - b'0') as u128;
            }
            Coef::S(v)
        } else {
            let digits = format!("{int}{frac}");
            Coef::from_big(BigUint::parse_bytes(digits.as_bytes(), 10)?)
        };
        Some(Dec { neg, c, exp })
    }

    /// `_fix`: round to `prec` significant digits.  Returns whether
    /// anything was lost (`Inexact`).
    fn fix(mut self, prec: u32, mode: Rounding) -> (Dec, bool) {
        let n = self.c.digits();
        if n <= prec as u64 {
            return (self, false);
        }
        let drop = n - prec as u64;
        let (mut c, inexact) = self.c.drop_digits(drop, mode);
        self.exp += drop as i64;
        // 999.5 -> 1000: one digit too many
        if c.digits() > prec as u64 {
            c = c.div10();
            self.exp += 1;
        }
        self.c = c;
        (self, inexact)
    }

    pub fn round_to(self, prec: u32) -> Dec {
        self.fix(prec, Rounding::HalfEven).0
    }

    /// `ctx.add(a, b)` with ROUND_HALF_EVEN; returns (sum, inexact).
    pub fn add(&self, o: &Dec, prec: u32) -> (Dec, bool) {
        let exp = self.exp.min(o.exp);
        if self.is_zero() && o.is_zero() {
            return (Dec { neg: self.neg && o.neg, c: Coef::S(0), exp }, false);
        }
        if self.is_zero() || o.is_zero() {
            let x = if self.is_zero() { o } else { self };
            let exp = exp.max(x.exp - prec as i64 - 1);
            return x.rescale_exact(exp).fix(prec, Rounding::HalfEven);
        }
        // `_normalize`: line the two up, shrinking a far smaller operand to
        // a sticky digit so the shift stays bounded
        let (tmp, other) = if self.exp < o.exp { (o, self) } else { (self, o) };
        let tmp_len = tmp.c.digits() as i64;
        let other_len = other.c.digits() as i64;
        let lim = tmp.exp + (-1i64).min(tmp_len - prec as i64 - 2);
        let (oc, oexp) = if other_len + other.exp - 1 < lim { (Coef::S(1), lim) } else { (other.c.clone(), other.exp) };
        let tc = tmp.c.mul_pow10((tmp.exp - oexp) as u64);
        let (tneg, oneg) = (tmp.neg, other.neg);
        let (neg, c) = if tneg == oneg {
            (tneg, tc.add(&oc))
        } else {
            match tc.cmp(&oc) {
                Ordering::Equal => return (Dec { neg: false, c: Coef::S(0), exp: oexp }, false),
                Ordering::Greater => (tneg, tc.sub(&oc)),
                Ordering::Less => (oneg, oc.sub(&tc)),
            }
        };
        Dec { neg, c, exp: oexp }.fix(prec, Rounding::HalfEven)
    }

    pub fn sub(&self, o: &Dec, prec: u32) -> (Dec, bool) {
        self.add(&o.negated_exact(), prec)
    }

    pub fn mul(&self, o: &Dec, prec: u32) -> Dec {
        let r = Dec { neg: self.neg != o.neg, c: self.c.mul(&o.c), exp: self.exp + o.exp };
        r.fix(prec, Rounding::HalfEven).0
    }

    /// `ctx.divide`; None for division by zero.
    pub fn div(&self, o: &Dec, prec: u32) -> Option<Dec> {
        if o.is_zero() {
            return None;
        }
        let neg = self.neg != o.neg;
        let ideal = self.exp - o.exp;
        if self.is_zero() {
            return Some(Dec { neg, c: Coef::S(0), exp: ideal });
        }
        let shift = o.c.digits() as i64 - self.c.digits() as i64 + prec as i64 + 1;
        let mut exp = ideal - shift;
        let (a, b) = if shift >= 0 {
            (self.c.mul_pow10(shift as u64), o.c.clone())
        } else {
            (self.c.clone(), o.c.mul_pow10((-shift) as u64))
        };
        let (mut q, rem) = match (&a, &b) {
            (Coef::S(x), Coef::S(y)) => (Coef::S(x / y), x % y != 0),
            _ => {
                let (q, r) = a.big().div_rem(&b.big());
                (Coef::from_big(q), !r.is_zero())
            }
        };
        if rem {
            // a sticky digit so the rounding below sees the remainder
            if q.rem10() % 5 == 0 {
                q = q.incr();
            }
        } else {
            while exp < ideal && q.rem10() == 0 {
                q = q.div10();
                exp += 1;
            }
        }
        Some(Dec { neg, c: q, exp }.fix(prec, Rounding::HalfEven).0)
    }

    fn negated_exact(&self) -> Dec {
        Dec { neg: !self.neg, c: self.c.clone(), exp: self.exp }
    }

    /// Unary minus: rounded to the default context; `-0` is `0`.
    pub fn neg(&self) -> Dec {
        let neg = !self.is_zero() && !self.neg;
        Dec { neg, c: self.c.clone(), exp: self.exp }.round_to(DEFAULT_PREC)
    }

    /// `abs()`: rounded to the default context.
    pub fn abs(&self) -> Dec {
        Dec { neg: false, c: self.c.clone(), exp: self.exp }.round_to(DEFAULT_PREC)
    }

    /// The same value at a smaller exponent (`exp <= self.exp`).
    fn rescale_exact(&self, exp: i64) -> Dec {
        Dec { neg: self.neg, c: self.c.mul_pow10((self.exp - exp) as u64), exp }
    }

    /// `_rescale(exp, rounding)`: any exponent, rounding when digits go.
    fn rescale(&self, exp: i64, mode: Rounding) -> Dec {
        if self.is_zero() {
            return Dec { neg: self.neg, c: Coef::S(0), exp };
        }
        if exp <= self.exp {
            return self.rescale_exact(exp);
        }
        let (c, _) = self.c.drop_digits((exp - self.exp) as u64, mode);
        Dec { neg: self.neg, c, exp }
    }

    /// `quantize(Decimal(1).scaleb(exp), rounding, context(prec))`; None
    /// when the result needs more than `prec` digits (InvalidOperation).
    pub fn quantize(&self, exp: i64, mode: Rounding, prec: u32) -> Option<Dec> {
        let r = self.rescale(exp, mode);
        if r.c.digits() > prec as u64 {
            return None;
        }
        Some(r)
    }

    /// `normalize()` in the default context: rounded to 28 digits, trailing
    /// zeros dropped.
    pub fn normalize(&self) -> Dec {
        let mut r = self.clone().round_to(DEFAULT_PREC);
        if r.is_zero() {
            r.exp = 0;
            return r;
        }
        while r.c.rem10() == 0 {
            r.c = r.c.div10();
            r.exp += 1;
        }
        r
    }

    /// `format(d, "f")`.
    pub fn to_plain(&self) -> String {
        let digits = self.c.to_string();
        let mut s = String::with_capacity(digits.len() + 4);
        if self.neg {
            s.push('-');
        }
        if self.exp >= 0 {
            s.push_str(&digits);
            // format(Decimal('0E+3'), 'f') is '0'
            if !self.is_zero() {
                s.extend(std::iter::repeat_n('0', self.exp as usize));
            }
        } else {
            let point = digits.len() as i64 + self.exp;
            if point > 0 {
                s.push_str(&digits[..point as usize]);
                s.push('.');
                s.push_str(&digits[point as usize..]);
            } else {
                s.push_str("0.");
                s.extend(std::iter::repeat_n('0', (-point) as usize));
                s.push_str(&digits);
            }
        }
        s
    }

    /// `format(d, "E")`: every digit, one before the point.
    pub fn to_sci(&self) -> String {
        let digits = self.c.to_string();
        let adj = self.adjusted();
        let mut s = String::new();
        if self.neg {
            s.push('-');
        }
        s.push_str(&digits[..1]);
        if digits.len() > 1 {
            s.push('.');
            s.push_str(&digits[1..]);
        }
        s.push_str(&format!("E{}{}", if adj < 0 { '-' } else { '+' }, adj.abs()));
        s
    }

    /// `format(d, ",f")`: plain, with thousands separators.
    pub fn to_plain_grouped(&self) -> String {
        let p = self.to_plain();
        let (sign, rest) = p.strip_prefix('-').map_or(("", p.as_str()), |r| ("-", r));
        let (int, frac) = rest.split_once('.').map_or((rest, None), |(i, f)| (i, Some(f)));
        let mut g = String::new();
        for (i, ch) in int.chars().enumerate() {
            if i > 0 && (int.len() - i) % 3 == 0 {
                g.push(',');
            }
            g.push(ch);
        }
        match frac {
            Some(f) => format!("{sign}{g}.{f}"),
            None => format!("{sign}{g}"),
        }
    }

    pub fn to_f64(&self) -> f64 {
        self.to_plain().parse().unwrap_or(f64::NAN)
    }

    fn cmp_num(&self, o: &Dec) -> Ordering {
        match (self.is_zero(), o.is_zero()) {
            (true, true) => return Ordering::Equal,
            (true, false) => return if o.neg { Ordering::Greater } else { Ordering::Less },
            (false, true) => return if self.neg { Ordering::Less } else { Ordering::Greater },
            _ => {}
        }
        if self.neg != o.neg {
            return if self.neg { Ordering::Less } else { Ordering::Greater };
        }
        let mag = match self.adjusted().cmp(&o.adjusted()) {
            Ordering::Equal => {
                let e = self.exp.min(o.exp);
                self.c.mul_pow10((self.exp - e) as u64).cmp(&o.c.mul_pow10((o.exp - e) as u64))
            }
            c => c,
        };
        if self.neg { mag.reverse() } else { mag }
    }
}

impl PartialEq for Dec {
    fn eq(&self, o: &Dec) -> bool {
        self.cmp_num(o) == Ordering::Equal
    }
}

impl Eq for Dec {}

impl PartialOrd for Dec {
    fn partial_cmp(&self, o: &Dec) -> Option<Ordering> {
        Some(self.cmp_num(o))
    }
}

impl Ord for Dec {
    fn cmp(&self, o: &Dec) -> Ordering {
        self.cmp_num(o)
    }
}

impl fmt::Display for Dec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_plain())
    }
}

impl From<u64> for Dec {
    fn from(n: u64) -> Dec {
        Dec::from_u64(n)
    }
}

impl From<usize> for Dec {
    fn from(n: usize) -> Dec {
        Dec::from_u64(n as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Dec {
        Dec::parse(s).unwrap()
    }

    #[test]
    fn python_decimal_examples() {
        // values from CPython's decimal module, prec=34 unless noted
        let p = 34;
        assert_eq!(d("12.5").div(&d("3"), p).unwrap().to_plain(), "4.166666666666666666666666666666667");
        assert_eq!(d("100").div(&d("3"), p).unwrap().to_plain(), "33.33333333333333333333333333333333");
        assert_eq!(d("100").div(&d("10"), p).unwrap().to_plain(), "10");
        assert_eq!(d("1.0").div(&d("4"), p).unwrap().to_plain(), "0.25");
        assert_eq!(d("1").div(&d("8"), p).unwrap().to_plain(), "0.125");
        assert_eq!(d("6").div(&d("2"), p).unwrap().to_plain(), "3");
        assert_eq!(d("6.00").div(&d("2"), p).unwrap().to_plain(), "3.00");
        assert_eq!(d("1e30").mul(&d("3"), p).to_plain(), "3000000000000000000000000000000");
        assert_eq!(
            d("0.1234567890123456789012345678901").mul(&d("3"), p).to_plain(),
            "0.3703703670370370367037037036703"
        );
        assert_eq!(
            d("99999999999999999999999999999").div(&d("7"), p).unwrap().to_plain(),
            "14285714285714285714285714285.57143"
        );
        assert_eq!(
            d("0.1234567890123456789012345678901").div(&d("7"), p).unwrap().to_plain(),
            "0.01763668414462081127160493827001429"
        );
        assert_eq!(d("0.1").add(&d("0.2"), p).0.to_plain(), "0.3");
        assert_eq!(d("1.50").add(&d("0"), p).0.to_plain(), "1.50");
        assert_eq!(d("5").sub(&d("5.00"), p).0.to_plain(), "0.00");
        assert_eq!(d("1e40").add(&d("1"), p).0.to_plain(), "10000000000000000000000000000000000000000");
        assert_eq!(d("2").div(&d("3"), 50).unwrap().to_plain(), "0.66666666666666666666666666666666666666666666666667");
        assert_eq!(d("2.5").quantize(0, Rounding::HalfUp, 34).unwrap().to_plain(), "3");
        assert_eq!(d("2.5").quantize(0, Rounding::HalfEven, 34).unwrap().to_plain(), "2");
        assert_eq!(d("1234").quantize(2, Rounding::HalfUp, 34).unwrap().to_plain(), "1200");
        assert_eq!(d("0.125").quantize(-2, Rounding::HalfEven, 34).unwrap().to_plain(), "0.12");
        assert_eq!(d("0.125").quantize(-2, Rounding::HalfUp, 34).unwrap().to_plain(), "0.13");
        assert!(d("1e40").quantize(-2, Rounding::HalfUp, 34).is_none());
        assert_eq!(d("-0.1234567890123456789012345678901").neg().to_plain(), "0.1234567890123456789012345679");
        assert_eq!(d("0").neg().to_plain(), "0");
        assert_eq!(d("1.5E+300").normalize().to_sci(), "1.5E+300");
        assert_eq!(d("1E+300").normalize().to_sci(), "1E+300");
        assert_eq!(d("12000").normalize().to_sci(), "1.2E+4");
        assert_eq!(d("-1234567.891").to_plain_grouped(), "-1,234,567.891");
        assert_eq!(d("1e-7").to_plain(), "0.0000001");
        assert_eq!(d("1E+2").to_plain(), "100");
        assert_eq!(d("0.000").to_plain(), "0.000");
        assert!(d("1.0") == d("1"));
        assert!(d("-2") < d("1e-9"));
        assert!(d("1e30") > d("99999999999999999999999999999"));
        assert_eq!(d("3.000").exponent(), -3);
    }

    #[test]
    fn sums_past_u128() {
        let mut t = Dec::zero();
        for _ in 0..1000 {
            t = t.add(&d("99999999999999999999999999999999999999"), 200).0;
        }
        assert_eq!(t.to_plain(), "99999999999999999999999999999999999999000");
        let (r, inexact) = d("1").add(&d("1e-250"), 200);
        assert!(inexact);
        assert_eq!(r.to_plain(), format!("1.{}", "0".repeat(199)));
    }
}

#[cfg(test)]
mod fuzz {
    use super::*;

    /// `NLESS_DEC_CASES=cases.tsv cargo test dec::fuzz -- --ignored`:
    /// lines of `op prec a b expected` written by CPython.
    #[test]
    #[ignore]
    fn against_cpython() {
        let Ok(path) = std::env::var("NLESS_DEC_CASES") else { return };
        let text = std::fs::read_to_string(path).unwrap();
        let mut bad = 0;
        for line in text.lines() {
            let f: Vec<&str> = line.split('\t').collect();
            let (op, prec, a, b, want) = (f[0], f[1].parse::<u32>().unwrap(), f[2], f[3], f[4]);
            let x = Dec::parse(a).unwrap();
            let r = match op {
                "+" => Some(x.add(&Dec::parse(b).unwrap(), prec).0),
                "-" => Some(x.sub(&Dec::parse(b).unwrap(), prec).0),
                "*" => Some(x.mul(&Dec::parse(b).unwrap(), prec)),
                "/" => x.div(&Dec::parse(b).unwrap(), prec),
                "n" => Some(x.neg()),
                "a" => Some(x.abs()),
                "q" => x.quantize(-b.parse::<i64>().unwrap(), Rounding::HalfUp, 34),
                _ => Some(x.normalize()),
            };
            let got = r.map_or("ERR".to_string(), |r| format!("{} {}", r.to_plain(), r.exponent()));
            if got != want {
                bad += 1;
                if bad < 15 {
                    eprintln!("{op} prec={prec} {a} {b}\n  want {want}\n  got  {got}");
                }
            }
        }
        assert_eq!(bad, 0);
    }
}
