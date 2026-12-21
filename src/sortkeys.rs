//! The sort keys of a view, held so that two of them compare cheaply.
//!
//! A sort makes a key for each row and sorts the row numbers by the keys.
//! With a [`SortKey`] for each, a comparison follows two pointers and
//! takes a branch on what the keys are; with a million rows that is most
//! of the sort.  So the keys of a column are held in the plainest form
//! that orders them the same way:
//!
//! - a number column, as one `u64` a key whose order is the numbers'
//!   ([`Keys::Num`]);
//! - a text column, as bytes that compare as the natural keys do, end to
//!   end in one allocation ([`Keys::Bytes`]);
//! - anything else (a number column with words in it, an integer past what
//!   a float holds), as the keys themselves ([`Keys::Any`]).
//!
//! What is sorted is a list of (eight bytes of the key, row): most
//! comparisons end there, without a look at the key.

use std::borrow::Cow;
use std::cmp::Ordering;

use rayon::prelude::*;

use crate::types::SortKey;

/// Keys are made this many at a time, a piece on each thread.
const PIECE: usize = 8192;

#[derive(Clone, Debug)]
pub enum Keys {
    /// Blanks and numbers a float holds exactly: [`bits`] of each.
    Num(Vec<u64>),
    /// Natural keys, as [`natural_bytes`] writes them.
    Bytes(ByteKeys),
    Any(Vec<SortKey>),
}

/// Keys as bytes, in one allocation.
#[derive(Clone, Debug, Default)]
pub struct ByteKeys {
    bytes: Vec<u8>,
    /// Where each key starts and ends in `bytes`.
    at: Vec<(usize, usize)>,
}

impl ByteKeys {
    #[inline]
    fn get(&self, i: usize) -> &[u8] {
        let (a, b) = self.at[i];
        &self.bytes[a..b]
    }

    /// How many bytes every key starts with alike (`name` of `name0012`):
    /// they decide nothing, and are left out of what is compared first.
    fn shared(&self) -> usize {
        let Some(&(a, b)) = self.at.first() else { return 0 };
        let first = &self.bytes[a..b];
        self.at
            .par_chunks(PIECE)
            .map(|piece| {
                let mut n = first.len();
                for &(a, b) in piece {
                    let key = &self.bytes[a..b];
                    n = first[..n].iter().zip(key).take_while(|(x, y)| x == y).count();
                    if n == 0 {
                        break;
                    }
                }
                n
            })
            .min()
            .unwrap_or(0)
    }
}

/// Bits that order as floats do, above 0 (a blank).
#[inline]
fn bits(f: f64) -> u64 {
    // (-0.0 + 0.0 is 0.0: the two are one number)
    let b = (f + 0.0).to_bits();
    if b >> 63 == 1 { !b } else { b | 1 << 63 }
}

/// A key as [`bits`], where that is the whole of it.
#[inline]
fn exact(k: &SortKey) -> Option<u64> {
    match k {
        SortKey::Blank => Some(0),
        SortKey::Int(i) if i.unsigned_abs() <= 1 << 53 => Some(bits(*i as f64)),
        SortKey::Float(f) if !f.is_nan() => Some(bits(*f)),
        _ => None,
    }
}

/// The key that [`exact`] made these bits from, or one that orders as it.
fn widen(b: u64) -> SortKey {
    if b == 0 {
        return SortKey::Blank;
    }
    SortKey::Float(f64::from_bits(if b >> 63 == 1 { b & !(1 << 63) } else { !b }))
}

/// A number that is no larger for a key that is no larger: keys that
/// differ in it are in order by it, and those alike in it are compared.
#[inline]
fn rough(k: &SortKey) -> u64 {
    match k {
        SortKey::Blank => 0,
        SortKey::Int(i) => bits(*i as f64),
        SortKey::Float(f) => bits(*f),
        SortKey::Text(_) => u64::MAX - 1,
        SortKey::Natural(_) => u64::MAX,
    }
}

/// The first eight bytes, as a number that orders as the bytes do.
#[inline]
fn head(key: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    let n = key.len().min(8);
    b[..n].copy_from_slice(&key[..n]);
    u64::from_be_bytes(b)
}

/// `natural_key(value)` as bytes: two of these compare as the two lists of
/// parts do.  A text part ends in a 0 (a 0 or a 1 in the text is written
/// as 1 1 or 1 2, so that nothing in it is as low); a number is its length
/// and then its digits, without leading zeros, so that a longer number is
/// the larger one.
pub fn natural_bytes(value: &str, out: &mut Vec<u8>) {
    if value.is_ascii() {
        write_natural(value.as_bytes(), true, out);
    } else {
        write_natural(value.to_lowercase().as_bytes(), false, out);
    }
}

fn write_natural(s: &[u8], fold: bool, out: &mut Vec<u8>) {
    let mut i = 0;
    loop {
        while i < s.len() && !s[i].is_ascii_digit() {
            match if fold { s[i].to_ascii_lowercase() } else { s[i] } {
                0 => out.extend_from_slice(&[1, 1]),
                1 => out.extend_from_slice(&[1, 2]),
                b => out.push(b),
            }
            i += 1;
        }
        out.push(0);
        if i == s.len() {
            return;
        }
        let from = i;
        while i < s.len() && s[i].is_ascii_digit() {
            i += 1;
        }
        let mut digits = &s[from..i];
        while digits.len() > 1 && digits[0] == b'0' {
            digits = &digits[1..];
        }
        if digits.len() < 255 {
            out.push(digits.len() as u8);
        } else {
            out.push(255);
            out.extend_from_slice(&(digits.len() as u64).to_be_bytes());
        }
        out.extend_from_slice(digits);
    }
}

fn pieces(n: usize) -> impl IndexedParallelIterator<Item = std::ops::Range<usize>> {
    (0..n.div_ceil(PIECE)).into_par_iter().map(move |p| p * PIECE..((p + 1) * PIECE).min(n))
}

impl Keys {
    /// The natural keys of `n` cells of text.
    pub fn natural<'a>(n: usize, cell: impl Fn(usize) -> Cow<'a, str> + Sync) -> Keys {
        let made: Vec<(Vec<u8>, Vec<usize>)> = pieces(n)
            .map(|rows| {
                let mut bytes = Vec::with_capacity(rows.len() * 16);
                let mut ends = Vec::with_capacity(rows.len());
                for i in rows {
                    natural_bytes(&cell(i), &mut bytes);
                    ends.push(bytes.len());
                }
                (bytes, ends)
            })
            .collect();
        let mut keys = ByteKeys {
            bytes: Vec::with_capacity(made.iter().map(|(b, _)| b.len()).sum()),
            at: Vec::with_capacity(n),
        };
        for (bytes, ends) in made {
            let base = keys.bytes.len();
            let mut from = base;
            keys.at.extend(ends.into_iter().map(|e| (std::mem::replace(&mut from, base + e), base + e)));
            keys.bytes.extend_from_slice(&bytes);
        }
        Keys::Bytes(keys)
    }

    /// `n` keys of a column that is not text, as `key` makes them.
    pub fn typed(n: usize, key: impl Fn(usize) -> SortKey + Sync) -> Keys {
        enum Piece {
            Num(Vec<u64>),
            Any(Vec<SortKey>),
        }
        let made: Vec<Piece> = pieces(n)
            .map(|rows| {
                let mut num = Vec::with_capacity(rows.len());
                for i in rows.clone() {
                    let k = key(i);
                    match exact(&k) {
                        Some(b) => num.push(b),
                        None => {
                            let mut any: Vec<SortKey> = num.into_iter().map(widen).collect();
                            any.push(k);
                            any.extend((i + 1..rows.end).map(&key));
                            return Piece::Any(any);
                        }
                    }
                }
                Piece::Num(num)
            })
            .collect();
        if made.iter().all(|p| matches!(p, Piece::Num(_))) {
            let mut all = Vec::with_capacity(n);
            for p in made {
                if let Piece::Num(v) = p {
                    all.extend_from_slice(&v);
                }
            }
            return Keys::Num(all);
        }
        let mut all = Vec::with_capacity(n);
        for p in made {
            match p {
                Piece::Num(v) => all.extend(v.into_iter().map(widen)),
                Piece::Any(mut v) => all.append(&mut v),
            }
        }
        Keys::Any(all)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        match self {
            Keys::Num(v) => v.len(),
            Keys::Bytes(b) => b.at.len(),
            Keys::Any(v) => v.len(),
        }
    }

    /// The order that sorts the keys: for each place, which key goes
    /// there.  Keys that are equal stay in the order they are in, also
    /// when the largest come first.
    pub fn order(&self, desc: bool) -> Vec<u32> {
        // the row is compared last: an unstable sort leaves equal keys in order
        let way = |o: Ordering| if desc { o.reverse() } else { o };
        let mut pairs: Vec<(u64, u32)> = match self {
            Keys::Num(v) => {
                let mut p: Vec<(u64, u32)> =
                    v.par_iter().enumerate().map(|(i, &k)| (if desc { !k } else { k }, i as u32)).collect();
                p.par_sort_unstable();
                p
            }
            Keys::Bytes(b) => {
                let skip = b.shared();
                let mut p: Vec<(u64, u32)> =
                    (0..b.at.len()).into_par_iter().map(|i| (head(&b.get(i)[skip..]), i as u32)).collect();
                p.par_sort_unstable_by(|x, y| {
                    way(x.0.cmp(&y.0).then_with(|| {
                        let (kx, ky) = (&b.get(x.1 as usize)[skip..], &b.get(y.1 as usize)[skip..]);
                        // (a key shorter than the eight bytes was filled with zeros)
                        if kx.len() >= 8 && ky.len() >= 8 { kx[8..].cmp(&ky[8..]) } else { kx.cmp(ky) }
                    }))
                    .then(x.1.cmp(&y.1))
                });
                p
            }
            Keys::Any(v) => {
                if v.iter().any(|k| matches!(k, SortKey::Float(f) if f.is_nan())) {
                    // nothing orders a NaN: as it was sorted before
                    let mut idx: Vec<u32> = (0..v.len() as u32).collect();
                    idx.par_sort_by(|&a, &b| way(v[a as usize].cmp(&v[b as usize])));
                    return idx;
                }
                let mut p: Vec<(u64, u32)> = v.par_iter().enumerate().map(|(i, k)| (rough(k), i as u32)).collect();
                p.par_sort_unstable_by(|x, y| {
                    way(x.0.cmp(&y.0).then_with(|| v[x.1 as usize].cmp(&v[y.1 as usize]))).then(x.1.cmp(&y.1))
                });
                p
            }
        };
        let idx = pairs.iter().map(|p| p.1).collect();
        pairs.clear();
        idx
    }

    /// The keys in the order [`Keys::order`] gave.
    pub fn in_order(self, idx: &[u32]) -> Keys {
        match self {
            Keys::Num(v) => Keys::Num(idx.iter().map(|&i| v[i as usize]).collect()),
            Keys::Bytes(b) => Keys::Bytes(ByteKeys { at: idx.iter().map(|&i| b.at[i as usize]).collect(), bytes: b.bytes }),
            Keys::Any(mut v) => Keys::Any(idx.iter().map(|&i| std::mem::take(&mut v[i as usize])).collect()),
        }
    }

    fn widened(self) -> Keys {
        match self {
            Keys::Num(v) => Keys::Any(v.into_iter().map(widen).collect()),
            k => k,
        }
    }

    /// Put rows that came later into a sorted view.  `self` holds the keys
    /// of `order`, which is sorted; `new` those of `rows`, in the order
    /// they came.  Where keys are equal the row that was there stays
    /// first.  `Err` gives `order` back when the two kinds of key do not
    /// compare (the type of the column has changed): sort again.
    pub fn merge(self, order: Vec<u32>, new: Keys, rows: &[u32], desc: bool) -> Result<(Vec<u32>, Keys), Vec<u32>> {
        let idx = new.order(desc);
        match (self, new) {
            (Keys::Num(old), Keys::Num(new)) => {
                let (order, keys) = merge_by(old, order, new, rows, &idx, desc, |a, b| a.cmp(b));
                Ok((order, Keys::Num(keys)))
            }
            (Keys::Bytes(mut old), Keys::Bytes(new)) => {
                let base = old.bytes.len();
                old.bytes.extend_from_slice(&new.bytes);
                let new_at: Vec<(usize, usize)> = new.at.iter().map(|&(a, b)| (a + base, b + base)).collect();
                let bytes = &old.bytes;
                let (order, at) =
                    merge_by(old.at, order, new_at, rows, &idx, desc, |a, b| bytes[a.0..a.1].cmp(&bytes[b.0..b.1]));
                Ok((order, Keys::Bytes(ByteKeys { bytes: old.bytes, at })))
            }
            (Keys::Bytes(_), _) | (_, Keys::Bytes(_)) => Err(order),
            (old, new) => {
                let (Keys::Any(old), Keys::Any(new)) = (old.widened(), new.widened()) else { unreachable!() };
                let (order, keys) = merge_by(old, order, new, rows, &idx, desc, |a, b| a.cmp(b));
                Ok((order, Keys::Any(keys)))
            }
        }
    }
}

/// The merge of [`Keys::merge`]: the place of each new key is looked up
/// in what is left of the old ones, and the old ones before it are moved
/// in one piece.
fn merge_by<K: Default>(
    old: Vec<K>,
    order: Vec<u32>,
    mut new: Vec<K>,
    rows: &[u32],
    idx: &[u32],
    desc: bool,
    cmp: impl Fn(&K, &K) -> Ordering,
) -> (Vec<u32>, Vec<K>) {
    let mut out_order = Vec::with_capacity(order.len() + rows.len());
    let mut out_keys = Vec::with_capacity(old.len() + new.len());
    let mut done = 0;
    {
        let mut left = old.into_iter();
        for &i in idx {
            let k = std::mem::take(&mut new[i as usize]);
            // an old key that is equal goes first
            let before = left.as_slice().partition_point(|o| {
                let c = cmp(o, &k);
                if desc { c != Ordering::Less } else { c != Ordering::Greater }
            });
            out_keys.extend(left.by_ref().take(before));
            out_order.extend_from_slice(&order[done..done + before]);
            done += before;
            out_keys.push(k);
            out_order.push(rows[i as usize]);
        }
        out_keys.extend(left);
    }
    out_order.extend_from_slice(&order[done..]);
    (out_order, out_keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnType, natural_key, sort_key};

    struct Dice(u64);
    impl Dice {
        fn roll(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }

        fn text(&mut self, pieces: &[&str], most: usize) -> String {
            (0..self.roll(most + 1)).map(|_| pieces[self.roll(pieces.len())]).collect()
        }
    }

    const TEXT: &[&str] = &["a", "B", "b", "z", "0", "00", "1", "9", "10", "007", " ", "-", ".", "é", "É", "ß", "\0", "\x01", "\x02", "name", "N"];
    const NUMBERS: &[&str] = &["0", "1", "9", "-", "+", ".", "5", "e", "E", "00", "x", "9007199254740993", "1,000", ",", ""];

    #[test]
    fn natural_bytes_order_as_natural_keys_do() {
        let mut dice = Dice(0x2545_F491_4F6C_DD1D);
        let mut long = "9".repeat(300);
        let texts: Vec<String> = (0..3000)
            .map(|_| dice.text(TEXT, 6))
            .chain([format!("a{long}"), format!("a{long}b"), "a".to_string() + &"9".repeat(254), "a".to_string() + &"9".repeat(255)])
            .collect();
        long.push('1');
        let bytes: Vec<Vec<u8>> = texts
            .iter()
            .map(|t| {
                let mut b = vec![];
                natural_bytes(t, &mut b);
                b
            })
            .collect();
        let keys: Vec<_> = texts.iter().map(|t| natural_key(t)).collect();
        for _ in 0..200_000 {
            let (i, j) = (dice.roll(texts.len()), dice.roll(texts.len()));
            assert_eq!(bytes[i].cmp(&bytes[j]), keys[i].cmp(&keys[j]), "{:?} and {:?}", texts[i], texts[j]);
        }
    }

    /// The order a stable sort of the keys themselves gives.
    fn plain(keys: &[SortKey], desc: bool) -> Vec<u32> {
        let mut idx: Vec<u32> = (0..keys.len() as u32).collect();
        if desc {
            idx.sort_by(|&a, &b| keys[b as usize].cmp(&keys[a as usize]));
        } else {
            idx.sort_by(|&a, &b| keys[a as usize].cmp(&keys[b as usize]));
        }
        idx
    }

    fn columns(dice: &mut Dice, n: usize) -> Vec<(Option<ColumnType>, Vec<String>)> {
        let numbers = |dice: &mut Dice, words: usize| -> Vec<String> {
            (0..n)
                .map(|_| match dice.roll(20) {
                    0 => String::new(),
                    1 if words > 0 => dice.text(NUMBERS, 3),
                    2 => format!("{}.{}", dice.roll(50), dice.roll(100)),
                    3 => format!("-{}", dice.roll(50)),
                    _ => dice.roll(200).to_string(),
                })
                .collect()
        };
        vec![
            (Some(ColumnType::Numeric), numbers(dice, 0)),
            (Some(ColumnType::Numeric), numbers(dice, 1)),
            (None, numbers(dice, 1)),
            (Some(ColumnType::String), (0..n).map(|_| dice.text(TEXT, 4)).collect()),
            (Some(ColumnType::String), (0..n).map(|_| format!("name{:04}", dice.roll(3000))).collect()),
            (Some(ColumnType::String), (0..n).map(|_| ["active", "idle", "error"][dice.roll(3)].to_string()).collect()),
        ]
    }

    fn keys_of(ty: Option<ColumnType>, cells: &[String]) -> (Keys, Vec<SortKey>) {
        let plain: Vec<SortKey> = cells.iter().map(|c| sort_key(c, ty, None)).collect();
        let keys = match ty {
            Some(ColumnType::String) => Keys::natural(cells.len(), |i| Cow::Borrowed(cells[i].as_str())),
            _ => Keys::typed(cells.len(), |i| sort_key(&cells[i], ty, None)),
        };
        (keys, plain)
    }

    #[test]
    fn sorted_as_the_keys_themselves_sort() {
        let mut dice = Dice(0x9E37_79B9_7F4A_7C15);
        // more than one piece, so that pieces of both kinds are put together
        for (c, (ty, cells)) in columns(&mut dice, PIECE * 2 + 500).into_iter().enumerate() {
            let (keys, was) = keys_of(ty, &cells);
            assert_eq!(keys.len(), cells.len());
            match c {
                0 => assert!(matches!(keys, Keys::Num(_))),
                1 | 2 => assert!(matches!(keys, Keys::Any(_))),
                _ => assert!(matches!(keys, Keys::Bytes(_))),
            }
            for desc in [false, true] {
                assert_eq!(keys.order(desc), plain(&was, desc), "column {c}, desc {desc}");
            }
        }
    }

    #[test]
    fn merged_as_sorted_again() {
        let mut dice = Dice(0xD1B5_4A32_D192_ED03);
        for (c, (ty, cells)) in columns(&mut dice, 4000).into_iter().enumerate() {
            for desc in [false, true] {
                // rows 0..3000 are in the view, and the rest come in three batches
                let (keys, _) = keys_of(ty, &cells[..3000]);
                let idx = keys.order(desc);
                let mut order = idx.clone();
                let mut keys = keys.in_order(&idx);
                for (a, b) in [(3000, 3001), (3001, 3600), (3600, 4000)] {
                    let rows: Vec<u32> = (a as u32..b as u32).collect();
                    let (new, _) = keys_of(ty, &cells[a..b]);
                    (order, keys) = keys.merge(order, new, &rows, desc).unwrap();
                }
                let (all, was) = keys_of(ty, &cells);
                assert_eq!(order, plain(&was, desc), "column {c}, desc {desc}");
                // and the keys are those of the rows, in that order
                let again = all.in_order(&order);
                assert_eq!(keys.order(false), again.order(false), "column {c}, desc {desc}");
            }
        }
    }

    #[test]
    fn numbers_and_words_merge() {
        // the view holds numbers alone, and then a word comes
        let cells: Vec<String> = ["3", "1", "", "2.5", "x", "2", "-0", "0"].iter().map(|s| s.to_string()).collect();
        let ty = Some(ColumnType::Numeric);
        let (keys, _) = keys_of(ty, &cells[..4]);
        assert!(matches!(keys, Keys::Num(_)));
        let idx = keys.order(false);
        let (new, _) = keys_of(ty, &cells[4..]);
        let (order, keys) = keys.in_order(&idx).merge(idx, new, &[4, 5, 6, 7], false).unwrap();
        assert!(matches!(keys, Keys::Any(_)));
        assert_eq!(order, plain(&cells.iter().map(|c| sort_key(c, ty, None)).collect::<Vec<_>>(), false));
        assert_eq!(order, [2, 6, 7, 1, 5, 3, 0, 4]);
        // text keys and number keys do not compare
        let (text, _) = keys_of(Some(ColumnType::String), &cells[..4]);
        let (num, _) = keys_of(ty, &cells[4..]);
        assert_eq!(text.merge(vec![0, 1, 2, 3], num, &[4, 5, 6, 7], false).unwrap_err(), [0, 1, 2, 3]);
    }
}
