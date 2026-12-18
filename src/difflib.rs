//! Python's `difflib.get_close_matches`, for "Did you mean" hints.

use std::collections::HashMap;

/// `SequenceMatcher(None, a, b).ratio()`: 2·M / (|a| + |b|), M from the
/// recursive longest-matching-block split. Autojunk only applies to b of
/// 200+ items, which names never are.
pub fn ratio(a: &str, b: &str) -> f64 {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let total = a.len() + b.len();
    if total == 0 {
        return 1.0;
    }
    let mut b2j: HashMap<char, Vec<usize>> = HashMap::new();
    for (j, c) in b.iter().enumerate() {
        b2j.entry(*c).or_default().push(j);
    }
    let m = matches(&a, &b2j, 0, a.len(), 0, b.len());
    2.0 * m as f64 / total as f64
}

fn longest(a: &[char], b2j: &HashMap<char, Vec<usize>>, alo: usize, ahi: usize, blo: usize, bhi: usize) -> (usize, usize, usize) {
    let (mut bi, mut bj, mut bs) = (alo, blo, 0);
    let mut j2len: HashMap<usize, usize> = HashMap::new();
    for (i, ch) in a.iter().enumerate().take(ahi).skip(alo) {
        let mut new: HashMap<usize, usize> = HashMap::new();
        if let Some(js) = b2j.get(ch) {
            for &j in js {
                if j < blo {
                    continue;
                }
                if j >= bhi {
                    break;
                }
                let k = j.checked_sub(1).and_then(|p| j2len.get(&p)).copied().unwrap_or(0) + 1;
                new.insert(j, k);
                if k > bs {
                    bi = i + 1 - k;
                    bj = j + 1 - k;
                    bs = k;
                }
            }
        }
        j2len = new;
    }
    (bi, bj, bs)
}

fn matches(a: &[char], b2j: &HashMap<char, Vec<usize>>, alo: usize, ahi: usize, blo: usize, bhi: usize) -> usize {
    let (i, j, k) = longest(a, b2j, alo, ahi, blo, bhi);
    if k == 0 {
        return 0;
    }
    let mut n = k;
    if alo < i && blo < j {
        n += matches(a, b2j, alo, i, blo, j);
    }
    if i + k < ahi && j + k < bhi {
        n += matches(a, b2j, i + k, ahi, j + k, bhi);
    }
    n
}

/// `get_close_matches(word, possibilities, n, cutoff)`: best first, ties by
/// the later string first (Python sorts (score, x) descending).
pub fn close_matches<'a>(word: &str, options: impl IntoIterator<Item = &'a str>, n: usize, cutoff: f64) -> Vec<String> {
    let mut scored: Vec<(f64, &str)> =
        options.into_iter().map(|o| (ratio(word, o), o)).filter(|(r, _)| *r >= cutoff).collect();
    scored.sort_by(|x, y| y.0.partial_cmp(&x.0).unwrap().then_with(|| y.1.cmp(x.1)));
    scored.into_iter().take(n).map(|(_, s)| s.to_string()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn like_python() {
        assert!((ratio("srot", "sort") - 0.75).abs() < 1e-9);
        let all = ["sort", "set", "filter", "f", "where"];
        assert_eq!(close_matches("srot", all, 2, 0.6), vec!["sort"]);
        assert_eq!(close_matches("filtre", all, 2, 0.6), vec!["filter"]);
        assert!(close_matches("xyzzy", all, 2, 0.6).is_empty());
    }
}
